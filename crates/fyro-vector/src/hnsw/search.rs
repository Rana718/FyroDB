use super::*;

/// In-flight exact scan count gating threadpool fan-out.
static BRUTE_INFLIGHT: AtomicUsize = AtomicUsize::new(0);

/// Exact scans below this many vectors never fan out.
const PARALLEL_SCAN_MIN: usize = 4096;

/// Queries one batched exact pass serves at most.
const FLAT_BATCH_MAX: usize = 32;

/// Graphs with fewer slots are scanned instead of traversed.
const EXACT_MAX: usize = 500;

/// A range that matches more than one in this many nodes is scanned.
const RANGE_SCAN_SHARE: usize = 12;

pub(crate) struct FlatReq {
   q: Vec<f32>,
   k: usize,
   ready: AtomicBool,
   waiter: std::thread::Thread,
   result: std::cell::UnsafeCell<Option<Vec<(f32, usize)>>>,
}
unsafe impl Sync for FlatReq {}

// Lock-free MPSC: CAS winner does the scan, others spin-yield on their ready flag.
pub(crate) struct FlatBatch {
   queue: crossbeam_queue::SegQueue<Arc<FlatReq>>,
   scanning: AtomicBool,
}

impl Default for FlatBatch {
   fn default() -> Self {
      Self {
         queue: crossbeam_queue::SegQueue::new(),
         scanning: AtomicBool::new(false),
      }
   }
}

/// What a range walk has found so far.
struct RangeHits<'a> {
   radius: f32,
   ef: usize,
   out: &'a mut Vec<(f32, u32)>,
   /// The nearest nodes outside the radius, a max-heap.
   beyond: BinaryHeap<(Dist, u32)>,
   /// Nodes farther than this are not worth a visit. Only ever shrinks, and
   /// never below `radius`.
   limit: f32,
}

impl RangeHits<'_> {
   #[inline(always)]
   fn add(&mut self, d: f32, id: u32) {
      if d <= self.radius {
         self.out.push((d, id));
      } else {
         self.beyond.push((Dist(d), id));
      }
      // The first hits use up the beam, so a small range costs what a KNN of
      // `ef` does; a large one needs a beam in proportion.
      let (ef, hits) = (self.ef, self.out.len());
      let width = if hits < ef {
         (ef - hits).max(ef / 2)
      } else {
         (hits * 2).min(ef * 8)
      };
      while self.beyond.len() > width {
         self.beyond.pop();
      }
      if self.beyond.len() == width {
         self.limit = self.beyond.peek().map_or(self.limit, |w| w.0.0);
      }
   }
}

impl HnswGraph {
   /// Approximate top-`k` by graph traversal with beam width `ef`.
   pub fn search(&self, q: &[f32], k: usize, ef: usize) -> Vec<(f32, usize)> {
      self.search_with(q, k, ef.max(k), Collect::Query)
   }

   /// Candidate depth to forward to `rerank` for final top-`k`, tuned
   /// by quantization precision (e.g. RaBitQ requires deeper re-ranking).
   pub fn rerank_depth(&self, k: usize, ef: usize) -> usize {
      match self.quant {
         Quant::None => k,
         Quant::Int8 => ef.max(k * 2),
         Quant::RaBitQ => (k * 16).max(ef).max(k),
      }
   }

   #[inline]
   pub fn rerank_by_fn<F>(
      &self,
      cands: Vec<(f32, usize)>,
      k: usize,
      mut score: F,
   ) -> Vec<(f32, usize)>
   where
      F: FnMut(usize) -> Option<f32>,
   {
      let mut out: Vec<(f32, usize)> = cands
         .into_iter()
         .filter_map(|(_, id)| score(id).map(|d| (d, id)))
         .collect();
      out.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
      out.truncate(k);
      out
   }

   pub fn rerank(
      &self,
      q: &[f32],
      cands: Vec<(f32, usize)>,
      k: usize,
      fetch: &dyn Fn(usize) -> Option<Vec<f32>>,
   ) -> Vec<(f32, usize)> {
      self.rerank_by(cands, k, &|id| {
         fetch(id).map(|v| crate::distance::distance(self.metric, q, &v))
      })
   }

   /// Scores candidates without requiring an owned vector per fetch.
   pub fn rerank_by(
      &self,
      cands: Vec<(f32, usize)>,
      k: usize,
      score: &dyn Fn(usize) -> Option<f32>,
   ) -> Vec<(f32, usize)> {
      self.rerank_by_fn(cands, k, score)
   }

   /// Visits candidates by distance lower bound, stopping once the next bound exceeds `top[k-1]`.
   pub fn rerank_bounded(
      &self,
      q: &[f32],
      cands: Vec<(f32, usize)>,
      k: usize,
      score: &dyn Fn(usize) -> Option<f32>,
   ) -> Vec<(f32, usize)> {
      if self.quant != Quant::Int8 || cands.len() <= k {
         return self.rerank_by(cands, k, score);
      }
      let mut bounded = self.lower_bounds(q, &cands);
      bounded.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
      // Max-heap of the k best exact distances so far.
      let mut best: BinaryHeap<(Dist, usize)> = BinaryHeap::with_capacity(k + 1);
      for (lower, id) in bounded {
         if best.len() == k && best.peek().is_some_and(|top| lower > top.0.0) {
            break;
         }
         let Some(d) = score(id) else { continue };
         if best.len() < k {
            best.push((Dist(d), id));
         } else if best.peek().is_some_and(|top| d < top.0.0) {
            best.pop();
            best.push((Dist(d), id));
         }
      }
      let mut out: Vec<(f32, usize)> = best.into_iter().map(|(Dist(d), id)| (d, id)).collect();
      out.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
      out
   }

   /// (lower bound, id) per candidate; −∞ where no bound exists (an id that is
   /// gone, or non-finite values), so those are always scored.
   fn lower_bounds(&self, q: &[f32], cands: &[(f32, usize)]) -> Vec<(f32, usize)> {
      let g = self.inner.read();
      let enc = self.encode_query(q);
      if q.len() != g.dims {
         return cands
            .iter()
            .map(|&(_, id)| (f32::NEG_INFINITY, id))
            .collect();
      }
      self.lower_bounds_with(&g, &enc, cands)
   }

   isa_dispatch!(fn lower_bounds_with => lower_bounds_gen(g: &Inner, enc: &QEnc, cands: &[(f32, usize)]) -> Vec<(f32, usize)>);

   #[inline(always)]
   fn lower_bounds_gen<K: Kernel>(
      &self,
      kern: K,
      g: &Inner,
      enc: &QEnc,
      cands: &[(f32, usize)],
   ) -> Vec<(f32, usize)> {
      cands
         .iter()
         .map(|&(_, id)| {
            let lower = (id < g.len && g.flag(id as u32) & F_DELETED == 0)
               .then(|| {
                  quant::int8_lower_bound(kern, self.metric, enc, g.payload(id as u32), g.dims)
               })
               .flatten()
               .unwrap_or(f32::NEG_INFINITY);
            (lower, id)
         })
         .collect()
   }

   // ACORN-1 (Patel SIGMOD'24): non-members bridge two-hop to member neighbors.
   pub fn search_in_set(
      &self,
      q: &[f32],
      k: usize,
      ef: usize,
      set: &IdSet,
      acorn: bool,
   ) -> Vec<(f32, usize)> {
      if k == 0 || set.is_empty() {
         return Vec::new();
      }
      if acorn {
         let norm = self.norm_of(q);
         let g = self.inner.read();
         if norm == 0.0 || g.dims != q.len() {
            return Vec::new();
         }
         let enc = self.encode_query(q);
         let query = Query {
            v: q,
            norm,
            enc: &enc,
         };
         let mut out = Vec::with_capacity(ef);
         with_scratch(|sc| self.acorn(&g, sc, (query, k, ef.max(k), set), &mut out));
         if out.len() >= k.min(set.len()) {
            return out
               .into_iter()
               .map(|(d, id)| (self.report(d), id as usize))
               .collect();
         }
      }
      self.search_with(q, k, ef.max(k).max(k * 8), Collect::Set(set))
   }

   isa_dispatch!(fn acorn => acorn_gen(g: &Inner, sc: &mut Scratch, spec: (Query, usize, usize, &IdSet), out: &mut Vec<(f32, u32)>) -> ());

   #[inline(always)]
   fn acorn_gen<K: Kernel>(
      &self,
      kern: K,
      g: &Inner,
      sc: &mut Scratch,
      spec: (Query, usize, usize, &IdSet),
      out: &mut Vec<(f32, u32)>,
   ) {
      let (q, k, ef, set) = spec;
      out.clear();
      let e = self.entry.load(Ordering::Acquire);
      if e == NO_ENTRY {
         return;
      }
      let (mut cur, top) = unpack(e);
      if cur as usize >= g.len {
         return;
      }
      let mut cur_d = self.dist(kern, g, q, cur);
      for level in (1..=top).rev() {
         (cur, cur_d) = self.greedy(kern, g, sc, (q, cur, cur_d), level);
      }
      let collect = Collect::Set(set);
      let epoch = sc.begin(g.len);
      let mut cand = std::mem::take(&mut sc.cand);
      let mut res = std::mem::take(&mut sc.res);
      let mut links = std::mem::take(&mut sc.links);
      let mut hop = std::mem::take(&mut sc.acorn_hop);
      let mut frontier = std::mem::take(&mut sc.acorn_frontier);
      frontier.clear();
      cand.clear();
      res.clear();
      sc.visit(cur, epoch);
      cand.push(Reverse((Dist(cur_d), cur)));
      if collect.accepts(g, cur) {
         res.push((Dist(cur_d), cur));
      }
      let cap = self.m0 * 2;
      while let Some(Reverse((Dist(d), node))) = cand.pop() {
         if res.len() >= ef && res.peek().is_some_and(|w| d > w.0.0) {
            break;
         }
         self.read_links(g, node, 0, &mut links);
         frontier.clear();
         for &nb in &links {
            if frontier.len() >= cap {
               break;
            }
            if set.contains(nb as usize) {
               if !sc.visit(nb, epoch) {
                  frontier.push(nb);
               }
               continue;
            }
            // Two-hop: a non-member bridges to its member neighbors.
            if sc.visit(nb, epoch) {
               continue;
            }
            self.read_links(g, nb, 0, &mut hop);
            for &nb2 in &hop {
               if frontier.len() >= cap {
                  break;
               }
               if set.contains(nb2 as usize) && !sc.visit(nb2, epoch) {
                  frontier.push(nb2);
               }
            }
         }
         for &x in &frontier {
            g.prefetch(x);
         }
         for &x in &frontier {
            let nd = self.dist(kern, g, q, x);
            if res.len() < ef || res.peek().is_some_and(|w| nd < w.0.0) {
               cand.push(Reverse((Dist(nd), x)));
               if collect.accepts(g, x) {
                  res.push((Dist(nd), x));
                  if res.len() > ef {
                     res.pop();
                  }
               }
            }
         }
      }
      out.extend(res.drain().map(|(Dist(d), id)| (d, id)));
      out.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
      out.truncate(k);
      sc.cand = cand;
      sc.res = res;
      sc.links = links;
      sc.acorn_hop = hop;
      sc.acorn_frontier = frontier;
   }

   /// Every live node within `radius` that a traversal reaches, unordered. Quantized
   /// graphs also return nodes near the radius: the caller re-scores and filters.
   pub fn range(
      &self,
      q: &[f32],
      radius: f32,
      ef: usize,
      set: Option<&IdSet>,
      linked: bool,
   ) -> Vec<(f32, usize)> {
      if linked
         && set.is_none_or(|s| s.len() > 4096)
         && let Some(hits) = self.range_walk(q, radius, ef, set)
      {
         return hits;
      }
      let all = match set {
         Some(s) => self.brute_search_ids(q, s.len(), &s.ids()),
         None => self.brute_search(q, self.len()),
      };
      if !self.is_quantized() {
         return all.into_iter().filter(|r| r.0 <= radius).collect();
      }
      let bound = self.internal_radius(radius);
      self
         .lower_bounds(q, &all)
         .into_iter()
         .zip(all)
         .filter(|(lower, _)| lower.0 <= bound)
         .map(|(_, hit)| hit)
         .collect()
   }

   /// `radius` as a ranking distance (see `dist`), rounded up: callers still
   /// compare the reported distance.
   fn internal_radius(&self, radius: f32) -> f32 {
      match self.metric {
         DistanceMetric::L2 => radius * radius * (1.0 + 1e-6),
         _ => radius,
      }
   }

   /// `range` by graph traversal; None when an exact scan is the better plan.
   fn range_walk(
      &self,
      q: &[f32],
      radius: f32,
      ef: usize,
      set: Option<&IdSet>,
   ) -> Option<Vec<(f32, usize)>> {
      let norm = self.norm_of(q);
      let g = self.inner.read();
      if g.len < EXACT_MAX || norm == 0.0 || g.dims != q.len() {
         return None;
      }
      let enc = self.encode_query(q);
      let query = Query {
         v: q,
         norm,
         enc: &enc,
      };
      let collect = set.map_or(Collect::Query, Collect::Set);
      // Members of a set are thinly spread, and one-bit estimates rank poorly:
      // both need a wider beam to find the same share of the hits.
      let for_set = if set.is_some() { 8 } else { 1 };
      let for_quant = if self.quant == Quant::RaBitQ { 4 } else { 1 };
      let ef = ef * for_set * for_quant;
      let mut out = Vec::new();
      let spec = (query, self.internal_radius(radius), ef, collect);
      if !with_scratch(|sc| self.range_layer(&g, sc, spec, &mut out)) {
         return None;
      }
      let quantized = self.is_quantized();
      Some(
         out.into_iter()
            .map(|(d, id)| (self.report(d), id as usize))
            .filter(|r| quantized || r.0 <= radius)
            .collect(),
      )
   }

   isa_dispatch!(fn range_layer => range_layer_gen(g: &Inner, sc: &mut Scratch, spec: (Query, f32, usize, Collect), out: &mut Vec<(f32, u32)>) -> bool);

   /// Level-0 walk over every node within `radius` plus a beam of the nearest beyond it,
   /// which leads around gaps in the links. False when a scan is cheaper.
   #[inline(always)]
   fn range_layer_gen<K: Kernel>(
      &self,
      kern: K,
      g: &Inner,
      sc: &mut Scratch,
      spec: (Query, f32, usize, Collect),
      out: &mut Vec<(f32, u32)>,
   ) -> bool {
      let (q, radius, ef, collect) = spec;
      let Some((eps, n_eps)) = self.entry_points(kern, g, sc, q) else {
         return false;
      };
      let max_hits = self.len() / RANGE_SCAN_SHARE;
      let epoch = sc.begin(g.len);
      let mut cand = std::mem::take(&mut sc.cand);
      let mut beyond = std::mem::take(&mut sc.res);
      let mut links = std::mem::take(&mut sc.links);
      cand.clear();
      beyond.clear();
      let mut hits = RangeHits {
         radius,
         ef,
         out,
         beyond,
         limit: f32::INFINITY,
      };
      for &(d, ep) in &eps[..n_eps] {
         if !sc.visit(ep, epoch) {
            cand.push(Reverse((Dist(d), ep)));
            if collect.accepts(g, ep) {
               hits.add(d, ep);
            }
         }
      }
      while let Some(Reverse((Dist(d), cur))) = cand.pop() {
         if d > hits.limit || hits.out.len() > max_hits {
            break;
         }
         if let Some(Reverse((_, next))) = cand.peek() {
            g.prefetch_links(*next);
         }
         self.read_links(g, cur, 0, &mut links);
         let mut np = 0;
         for i in 0..links.len() {
            let nb = links[i];
            if !sc.visit(nb, epoch) {
               g.prefetch(nb);
               g.prefetch_links(nb);
               links[np] = nb;
               np += 1;
            }
         }
         for &nb in &links[..np] {
            let nd = self.dist(kern, g, q, nb);
            if nd < hits.limit {
               cand.push(Reverse((Dist(nd), nb)));
               if collect.accepts(g, nb) {
                  hits.add(nd, nb);
               }
            }
         }
      }
      let RangeHits {
         mut beyond, out, ..
      } = hits;
      let done = out.len() <= max_hits;
      if self.is_quantized() {
         out.extend(beyond.drain().map(|(Dist(d), id)| (d, id)));
      }
      trim_heap(&mut cand);
      trim_heap(&mut beyond);
      sc.cand = cand;
      sc.res = beyond;
      sc.links = links;
      done
   }

   fn search_with(&self, q: &[f32], k: usize, ef: usize, collect: Collect) -> Vec<(f32, usize)> {
      if k == 0 {
         return Vec::new();
      }
      let norm = self.norm_of(q);
      if norm == 0.0 {
         return Vec::new();
      }
      let g = self.inner.read();
      if g.dims != q.len() {
         return Vec::new();
      }
      let enc = self.encode_query(q);
      let query = Query {
         v: q,
         norm,
         enc: &enc,
      };
      let mut out = Vec::with_capacity(ef);
      with_scratch(|sc| self.knn(&g, sc, (query, k, ef, collect), &mut out));
      out.into_iter()
         .map(|(d, id)| (self.report(d), id as usize))
         .collect()
   }

   isa_dispatch!(fn knn => knn_gen(g: &Inner, sc: &mut Scratch, spec: (Query, usize, usize, Collect), out: &mut Vec<(f32, u32)>) -> ());

   #[inline(always)]
   fn knn_gen<K: Kernel>(
      &self,
      kern: K,
      g: &Inner,
      sc: &mut Scratch,
      spec: (Query, usize, usize, Collect),
      out: &mut Vec<(f32, u32)>,
   ) {
      let (q, k, ef, collect) = spec;
      out.clear();
      if g.len < EXACT_MAX || k >= self.len() {
         let mut heap: BinaryHeap<(Dist, u32)> = BinaryHeap::with_capacity(k.min(g.len));
         for id in 0..g.len as u32 {
            if g.flag(id) & F_DELETED != 0 || !collect.accepts(g, id) {
               continue;
            }
            let d = Dist(self.dist(kern, g, q, id));
            if heap.len() < k {
               heap.push((d, id));
            } else if heap.peek().is_some_and(|top| d < top.0) {
               heap.pop();
               heap.push((d, id));
            }
         }
         out.extend(heap.into_iter().map(|(Dist(d), id)| (d, id)));
         out.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
         return;
      }
      let Some((eps, n_eps)) = self.entry_points(kern, g, sc, q) else {
         return;
      };
      self.search_layer(kern, g, sc, (q, &eps[..n_eps]), (ef, 0, collect), out);
      out.truncate(k);
   }

   /// Level-0 starting nodes for a query: the greedy descent's result plus, in
   /// larger graphs, two nodes at fixed ids.
   #[inline(always)]
   fn entry_points<K: Kernel>(
      &self,
      kern: K,
      g: &Inner,
      sc: &mut Scratch,
      q: Query,
   ) -> Option<([(f32, u32); 3], usize)> {
      let e = self.entry.load(Ordering::Acquire);
      if e == NO_ENTRY {
         return None;
      }
      let (mut cur, top) = unpack(e);
      if cur as usize >= g.len {
         return None;
      }
      let mut cur_d = self.dist(kern, g, q, cur);
      for level in (1..=top).rev() {
         (cur, cur_d) = self.greedy(kern, g, sc, (q, cur, cur_d), level);
      }
      let mut eps = [(cur_d, cur); 3];
      let mut n = 1;
      if g.len >= 2000 {
         let stride = g.len / 3;
         for s in 1..3usize {
            let hint = (stride * s) as u32;
            if hint != cur && (g.flag(hint) & F_DELETED == 0) {
               eps[n] = (self.dist(kern, g, q, hint), hint);
               n += 1;
            }
         }
      }
      Some((eps, n))
   }

   // Concurrent calls batch: one memory sweep serves up to FLAT_BATCH_MAX queries.
   pub fn brute_search(&self, q: &[f32], k: usize) -> Vec<(f32, usize)> {
      if k == 0 {
         return Vec::new();
      }
      let req = Arc::new(FlatReq {
         q: q.to_vec(),
         k,
         ready: AtomicBool::new(false),
         waiter: std::thread::current(),
         result: std::cell::UnsafeCell::new(None),
      });
      self.flat.queue.push(Arc::clone(&req));
      loop {
         if req.ready.load(Ordering::Acquire) {
            return unsafe { (*req.result.get()).take().unwrap_or_default() };
         }
         // Try to become the scanner.
         if self
            .flat
            .scanning
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
         {
            let mut batch = Vec::with_capacity(FLAT_BATCH_MAX);
            while let Some(r) = self.flat.queue.pop() {
               batch.push(r);
               if batch.len() >= FLAT_BATCH_MAX {
                  break;
               }
            }
            if batch.is_empty() {
               self.flat.scanning.store(false, Ordering::Release);
               if req.ready.load(Ordering::Acquire) {
                  return unsafe { (*req.result.get()).take().unwrap_or_default() };
               }
               std::hint::spin_loop();
               continue;
            }
            let results = {
               let g = self.inner.read();
               self.exact_batch(&g, &batch)
            };
            for (r, res) in batch.iter().zip(results) {
               unsafe {
                  *r.result.get() = Some(res);
               }
               r.ready.store(true, Ordering::Release);
               r.waiter.unpark();
            }
            self.flat.scanning.store(false, Ordering::Release);
         } else {
            // Another thread is scanning — help with pool work or spin.
            if !pool::global().try_run_ticket() {
               for _ in 0..32 {
                  std::hint::spin_loop();
                  if req.ready.load(Ordering::Acquire) {
                     return unsafe { (*req.result.get()).take().unwrap_or_default() };
                  }
               }
               // The scanner unparks whoever it answers; the timeout covers the rest.
               std::thread::park_timeout(std::time::Duration::from_micros(50));
            }
         }
      }
   }

   /// One exact pass for several queries, split across the pool.
   fn exact_batch(&self, g: &Inner, reqs: &[Arc<FlatReq>]) -> Vec<Vec<(f32, usize)>> {
      let encs: Vec<QEnc> = reqs.iter().map(|r| self.encode_query(&r.q)).collect();
      let queries: Vec<(Query, usize)> = reqs
         .iter()
         .zip(&encs)
         .map(|(r, e)| {
            (
               Query {
                  v: &r.q,
                  norm: self.norm_of(&r.q),
                  enc: e,
               },
               r.k.min(g.len),
            )
         })
         .collect();
      let valid: Vec<bool> = queries
         .iter()
         .map(|(q, _)| q.norm != 0.0 && q.v.len() == g.dims)
         .collect();
      let n = g.len;
      let pool = pool::global();
      let threads = if n >= PARALLEL_SCAN_MIN {
         pool.threads().min(n / 1024).max(1)
      } else {
         1
      };
      if let Some(sketches) = self.sketch_queries(g, &queries, &valid, n) {
         return self.exact_batch_sketched(g, &queries, &sketches, n, threads);
      }
      let per = n.div_ceil(threads.max(1));
      type PartResults = Vec<Mutex<Vec<Vec<(f32, u32)>>>>;
      let parts: PartResults = (0..threads).map(|_| Mutex::new(Vec::new())).collect();
      pool.parallel(threads, |t| {
         let lo = (t * per).min(n);
         let hi = ((t + 1) * per).min(n);
         *parts[t].lock() = self.scan_batch(g, &queries, &valid, lo..hi);
      });
      let mut merged: Vec<Vec<(f32, u32)>> = vec![Vec::new(); reqs.len()];
      for p in parts {
         for (i, v) in p.into_inner().into_iter().enumerate() {
            merged[i].extend(v);
         }
      }
      merged
         .into_iter()
         .zip(reqs)
         .map(|(mut v, r)| {
            v.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
            v.truncate(r.k);
            v.into_iter()
               .map(|(d, id)| (self.report(d), id as usize))
               .collect()
         })
         .collect()
   }

   isa_dispatch!(fn scan_batch => scan_batch_gen(g: &Inner, queries: &[(Query, usize)], valid: &[bool], range: Range<usize>) -> Vec<Vec<(f32, u32)>>);

   #[inline(always)]
   fn scan_batch_gen<K: Kernel>(
      &self,
      kern: K,
      g: &Inner,
      queries: &[(Query, usize)],
      valid: &[bool],
      range: Range<usize>,
   ) -> Vec<Vec<(f32, u32)>> {
      let (lo, hi) = (range.start, range.end);
      let mut heaps: Vec<BinaryHeap<(Dist, u32)>> = queries
         .iter()
         .map(|(_, k)| BinaryHeap::with_capacity(k + 1))
         .collect();
      for id in lo..hi {
         if id + 4 < hi {
            g.prefetch((id + 4) as u32);
         }
         let id = id as u32;
         if g.flag(id) & F_DELETED != 0 {
            continue;
         }
         // The vector stays in L1 while every query in the batch uses it.
         for (i, (q, k)) in queries.iter().enumerate() {
            if !valid[i] {
               continue;
            }
            let d = Dist(self.dist(kern, g, *q, id));
            let heap = &mut heaps[i];
            if heap.len() < *k {
               heap.push((d, id));
            } else if heap.peek().is_some_and(|top| d < top.0) {
               heap.pop();
               heap.push((d, id));
            }
         }
      }
      heaps
         .into_iter()
         .map(|h| {
            h.into_vec()
               .into_iter()
               .map(|(Dist(d), id)| (d, id))
               .collect()
         })
         .collect()
   }

   /// Exact top-`k` over every live node, without batching across callers.
   pub fn exact_search(&self, q: &[f32], k: usize) -> Vec<(f32, usize)> {
      let g = self.inner.read();
      self.exact(&g, q, k, None)
   }

   /// Exact top-`k` over an explicit id subset (postings-resolved filter).
   pub fn brute_search_ids(&self, q: &[f32], k: usize, ids: &[usize]) -> Vec<(f32, usize)> {
      let g = self.inner.read();
      self.exact(&g, q, k, Some(ids))
   }

   /// Shared exact scan over all slots (`ids = None`) or an id subset,
   /// splitting across the pool if idle and the range is sufficiently large.
   fn exact(&self, g: &Inner, q: &[f32], k: usize, ids: Option<&[usize]>) -> Vec<(f32, usize)> {
      let n = ids.map_or(g.len, <[usize]>::len);
      // A caller's k may be far larger than the set.
      let k = k.min(n);
      let norm = self.norm_of(q);
      if k == 0 || norm == 0.0 || g.dims != q.len() {
         return Vec::new();
      }
      let enc = self.encode_query(q);
      let query = Query {
         v: q,
         norm,
         enc: &enc,
      };
      let pool = pool::global();
      let prev = BRUTE_INFLIGHT.fetch_add(1, Ordering::Relaxed);
      let threads = if prev == 0 && n >= PARALLEL_SCAN_MIN {
         pool.threads().min(n / 1024).max(1)
      } else {
         1
      };
      if let Some(Some(sq)) = self
         .sketch_queries(g, &[(query, k)], &[true], n)
         .map(|mut s| s.pop().flatten())
      {
         let out = self.exact_sketched(g, query, &sq, k, ids, threads);
         BRUTE_INFLIGHT.fetch_sub(1, Ordering::Relaxed);
         return out;
      }
      let mut out: Vec<(f32, u32)> = if threads <= 1 {
         self.scan(g, query, k, 0..n, ids)
      } else {
         let per = n.div_ceil(threads);
         let parts: Vec<Mutex<Vec<(f32, u32)>>> =
            (0..threads).map(|_| Mutex::new(Vec::new())).collect();
         pool.parallel(threads, |t| {
            let lo = (t * per).min(n);
            let hi = ((t + 1) * per).min(n);
            *parts[t].lock() = self.scan(g, query, k, lo..hi, ids);
         });
         parts
            .into_iter()
            .flat_map(parking_lot::lock_api::Mutex::into_inner)
            .collect()
      };
      BRUTE_INFLIGHT.fetch_sub(1, Ordering::Relaxed);
      out.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
      out.truncate(k);
      out.into_iter()
         .map(|(d, id)| (self.report(d), id as usize))
         .collect()
   }

   isa_dispatch!(fn scan => scan_gen(g: &Inner, q: Query, k: usize, range: Range<usize>, ids: Option<&[usize]>) -> Vec<(f32, u32)>);

   #[inline(always)]
   fn scan_gen<K: Kernel>(
      &self,
      kern: K,
      g: &Inner,
      q: Query,
      k: usize,
      range: Range<usize>,
      ids: Option<&[usize]>,
   ) -> Vec<(f32, u32)> {
      let (lo, hi) = (range.start, range.end);
      // Max-heap capped at k: the top is the current worst.
      let mut heap: BinaryHeap<(Dist, u32)> = BinaryHeap::with_capacity(k + 1);
      let push = |heap: &mut BinaryHeap<(Dist, u32)>, id: u32| {
         if g.flag(id) & F_DELETED != 0 {
            return;
         }
         let d = Dist(self.dist(kern, g, q, id));
         if heap.len() < k {
            heap.push((d, id));
         } else if heap.peek().is_some_and(|top| d < top.0) {
            heap.pop();
            heap.push((d, id));
         }
      };
      match ids {
         None => {
            for id in lo..hi {
               if id + 4 < hi {
                  g.prefetch((id + 4) as u32);
               }
               push(&mut heap, id as u32);
            }
         }
         Some(ids) => {
            for (i, &id) in ids[lo..hi].iter().enumerate() {
               if let Some(&next) = ids.get(lo + i + 4)
                  && next < g.len
               {
                  g.prefetch(next as u32);
               }
               if id < g.len {
                  push(&mut heap, id as u32);
               }
            }
         }
      }
      heap
         .into_vec()
         .into_iter()
         .map(|(Dist(d), id)| (d, id))
         .collect()
   }

   /// Returns sketch queries when valid queries keep `k * 8 <= n`; `None` skips pruning.
   fn sketch_queries(
      &self,
      g: &Inner,
      queries: &[(Query, usize)],
      valid: &[bool],
      n: usize,
   ) -> Option<Vec<Option<sketch::SketchQuery>>> {
      if g.sketch_words == 0 || self.quant != Quant::None {
         return None;
      }
      queries
         .iter()
         .zip(valid)
         .map(|((q, k), &ok)| {
            if !ok {
               return Some(None);
            }
            if *k == 0 || k.saturating_mul(8) > n {
               return None;
            }
            sketch::SketchQuery::new(self.metric, q.v, q.norm).map(Some)
         })
         .collect()
   }

   /// Exact top-`k` via pruned scan over sketch bounds then exact refine.
   fn exact_sketched(
      &self,
      g: &Inner,
      query: Query,
      sq: &sketch::SketchQuery,
      k: usize,
      ids: Option<&[usize]>,
      threads: usize,
   ) -> Vec<(f32, usize)> {
      let n = ids.map_or(g.len, <[usize]>::len);
      let parts: Vec<sketch::Partial> = if threads <= 1 {
         vec![self.prune(g, sq, k, 0..n, ids)]
      } else {
         let per = n.div_ceil(threads);
         let parts: Vec<Mutex<sketch::Partial>> = (0..threads)
            .map(|_| Mutex::new(Default::default()))
            .collect();
         pool::global().parallel(threads, |t| {
            let lo = (t * per).min(n);
            let hi = ((t + 1) * per).min(n);
            *parts[t].lock() = self.prune(g, sq, k, lo..hi, ids);
         });
         parts
            .into_iter()
            .map(parking_lot::lock_api::Mutex::into_inner)
            .collect()
      };
      let survivors = sketch::survivors(parts, k);
      let mut out = self.refine_all(g, query, &survivors, threads);
      out.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
      out.truncate(k);
      out.into_iter()
         .map(|(d, id)| (self.report(d), id as usize))
         .collect()
   }

   /// `exact_batch` by pruned scan: one pass over the sketch serves every
   /// query in the batch.
   fn exact_batch_sketched(
      &self,
      g: &Inner,
      queries: &[(Query, usize)],
      sketches: &[Option<sketch::SketchQuery>],
      n: usize,
      threads: usize,
   ) -> Vec<Vec<(f32, usize)>> {
      let ks: Vec<usize> = queries.iter().map(|(_, k)| *k).collect();
      let threads = threads.max(1);
      let per = n.div_ceil(threads);
      let parts: Vec<Mutex<Vec<sketch::Partial>>> =
         (0..threads).map(|_| Mutex::new(Vec::new())).collect();
      pool::global().parallel(threads, |t| {
         let lo = (t * per).min(n);
         let hi = ((t + 1) * per).min(n);
         *parts[t].lock() = self.prune_batch(g, sketches, &ks, lo, hi);
      });
      let mut per_query: Vec<Vec<sketch::Partial>> =
         (0..queries.len()).map(|_| Vec::new()).collect();
      for part in parts {
         for (i, p) in part.into_inner().into_iter().enumerate() {
            per_query[i].push(p);
         }
      }
      per_query
         .into_iter()
         .zip(queries)
         .zip(sketches)
         .map(|((parts, (query, k)), sq)| {
            if sq.is_none() {
               return Vec::new();
            }
            let survivors = sketch::survivors(parts, *k);
            let mut out = self.refine_all(g, *query, &survivors, threads);
            out.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
            out.truncate(*k);
            out.into_iter()
               .map(|(d, id)| (self.report(d), id as usize))
               .collect()
         })
         .collect()
   }

   /// Exact distances of `ids`, split across the pool when there are many.
   fn refine_all(&self, g: &Inner, query: Query, ids: &[u32], threads: usize) -> Vec<(f32, u32)> {
      const PARALLEL_REFINE_MIN: usize = 4096;
      if threads <= 1 || ids.len() < PARALLEL_REFINE_MIN {
         return self.refine(g, query, ids);
      }
      let per = ids.len().div_ceil(threads);
      let parts: Vec<Mutex<Vec<(f32, u32)>>> =
         (0..threads).map(|_| Mutex::new(Vec::new())).collect();
      pool::global().parallel(threads, |t| {
         let lo = (t * per).min(ids.len());
         let hi = ((t + 1) * per).min(ids.len());
         *parts[t].lock() = self.refine(g, query, &ids[lo..hi]);
      });
      parts
         .into_iter()
         .flat_map(parking_lot::lock_api::Mutex::into_inner)
         .collect()
   }

   isa_dispatch!(fn refine => refine_gen(g: &Inner, q: Query, ids: &[u32]) -> Vec<(f32, u32)>);

   #[inline(always)]
   fn refine_gen<K: Kernel>(&self, kern: K, g: &Inner, q: Query, ids: &[u32]) -> Vec<(f32, u32)> {
      ids.iter()
         .enumerate()
         .map(|(i, &id)| {
            if let Some(&next) = ids.get(i + 2) {
               g.prefetch(next);
            }
            (self.dist(kern, g, q, id), id)
         })
         .collect()
   }

   isa_dispatch!(fn prune => prune_gen(g: &Inner, sq: &sketch::SketchQuery, k: usize, range: Range<usize>, ids: Option<&[usize]>) -> sketch::Partial);

   #[inline(always)]
   fn prune_gen<K: Kernel>(
      &self,
      kern: K,
      g: &Inner,
      sq: &sketch::SketchQuery,
      k: usize,
      range: Range<usize>,
      ids: Option<&[usize]>,
   ) -> sketch::Partial {
      let (lo, hi) = (range.start, range.end);
      let mut pruner = sketch::Pruner::new(k);
      let mut offer = |id: u32| {
         if g.flag(id) & F_DELETED == 0 {
            pruner.offer(
               id,
               sketch::bounds(kern, self.metric, sq, g.sketch_of(id), g.dims),
            );
         }
      };
      match ids {
         None => (lo..hi).for_each(|id| offer(id as u32)),
         Some(ids) => {
            for (i, &id) in ids[lo..hi].iter().enumerate() {
               if let Some(&next) = ids.get(lo + i + 4)
                  && next < g.len
               {
                  g.prefetch_sketch(next as u32);
               }
               if id < g.len {
                  offer(id as u32);
               }
            }
         }
      }
      pruner.finish()
   }

   isa_dispatch!(fn prune_batch => prune_batch_gen(g: &Inner, sketches: &[Option<sketch::SketchQuery>], ks: &[usize], lo: usize, hi: usize) -> Vec<sketch::Partial>);

   #[inline(always)]
   fn prune_batch_gen<K: Kernel>(
      &self,
      kern: K,
      g: &Inner,
      sketches: &[Option<sketch::SketchQuery>],
      ks: &[usize],
      lo: usize,
      hi: usize,
   ) -> Vec<sketch::Partial> {
      let mut pruners: Vec<sketch::Pruner> = ks.iter().map(|&k| sketch::Pruner::new(k)).collect();
      for id in lo..hi {
         let id = id as u32;
         if g.flag(id) & F_DELETED != 0 {
            continue;
         }
         // The row stays in L1 while every query in the batch scores it.
         let row = g.sketch_of(id);
         for (pruner, sq) in pruners.iter_mut().zip(sketches) {
            if let Some(sq) = sq {
               pruner.offer(id, sketch::bounds(kern, self.metric, sq, row, g.dims));
            }
         }
      }
      pruners.into_iter().map(sketch::Pruner::finish).collect()
   }
}
