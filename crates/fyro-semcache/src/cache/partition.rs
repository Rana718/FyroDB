//! One `(tenant, scope)` partition: exact prompt index, flat/HNSW vectors,
//! second-chance eviction queue, and invalidated negative cache.

use crate::openai::{hash_bytes, prompt_norm_eq, prompt_norm_hash};
use fyro_vector::DistanceMetric;
use fyro_vector::hnsw::HnswGraph;
use fyro_vector::kernels::dot_f32;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

const GRAPH_M: usize = 16;
const GRAPH_EF_CONSTRUCTION: usize = 100;
const SEARCH_EF: usize = 64;
const CANDIDATES: usize = 4;
const FLAT_THRESHOLD: usize = 64;
/// Blocked prompt vectors kept per partition (brute-force checked).
const MAX_NEGATIVES: usize = 4096;
/// Bookkeeping charged per entry next to its prompt, response and vector.
const ENTRY_OVERHEAD: usize = 256;

pub(crate) struct Entry {
   pub id: u64,
   pub prompt_hash: u64,
   pub prompt: String,
   pub response: Arc<[u8]>,
   pub response_hash: u64,
   pub created_ms: u64,
   pub expires_ms: u64,
   hits: AtomicU64,
   /// Hit since the eviction hand last passed.
   referenced: AtomicBool,
   /// Close to a blocked prompt: only the vector path may answer for it.
   blocked: bool,
}

impl Entry {
   pub fn new(
      id: u64,
      prompt: String,
      response: Arc<[u8]>,
      created_ms: u64,
      expires_ms: u64,
      hits: u64,
   ) -> Self {
      Self {
         id,
         prompt_hash: prompt_norm_hash(&prompt),
         response_hash: hash_bytes(&response),
         prompt,
         response,
         created_ms,
         expires_ms,
         hits: AtomicU64::new(hits),
         referenced: AtomicBool::new(false),
         blocked: false,
      }
   }

   pub fn touch(&self) -> u64 {
      self.referenced.store(true, Ordering::Relaxed);
      self.hits.fetch_add(1, Ordering::Relaxed).saturating_add(1)
   }

   pub fn hit_count(&self) -> u64 {
      self.hits.load(Ordering::Relaxed)
   }

   fn bytes(&self, dims: usize) -> usize {
      ENTRY_OVERHEAD + self.prompt.len() + self.response.len() + dims * 4
   }
}

pub(crate) enum Probe<'a> {
   Hit {
      entry: &'a Entry,
      similarity: f32,
      exact: bool,
   },
   /// Close to a prompt an operator invalidated: never serve, never store.
   Blocked,
   Miss,
}

// Start flat so small partitions avoid upfront HNSW chunk and link overhead.
enum VectorIndex {
   Flat(Vec<Option<Box<[f32]>>>),
   Hnsw(Box<HnswGraph>),
}

impl VectorIndex {
   /// Nearest first, as `(similarity, slot)`; every stored vector is unit length.
   fn search(&self, v: &[f32], k: usize, ef: usize) -> Vec<(f32, usize)> {
      match self {
         Self::Flat(vecs) => {
            let mut scored: Vec<(f32, usize)> = vecs
               .iter()
               .enumerate()
               .filter_map(|(i, slot)| slot.as_deref().map(|u| (dot_f32(u, v), i)))
               .collect();
            scored.sort_unstable_by(|a, b| b.0.total_cmp(&a.0));
            scored.truncate(k);
            scored
         }
         Self::Hnsw(g) => {
            let mut hits = g.search(v, k, ef);
            for hit in &mut hits {
               hit.0 = 1.0 - hit.0;
            }
            hits
         }
      }
   }

   fn vector(&self, slot: usize) -> Option<Vec<f32>> {
      match self {
         Self::Flat(vecs) => vecs
            .get(slot)
            .and_then(Option::as_deref)
            .map(<[f32]>::to_vec),
         Self::Hnsw(g) => g.vector(slot),
      }
   }

   fn mark_deleted(&mut self, slot: usize) {
      match self {
         Self::Flat(vecs) => {
            if let Some(s) = vecs.get_mut(slot) {
               *s = None;
            }
         }
         Self::Hnsw(g) => g.mark_deleted(slot),
      }
   }
}

pub(crate) struct Partition {
   dims: usize,
   index: VectorIndex,
   slots: Vec<Option<Entry>>,
   free_flat: Vec<u32>,
   exact: HashMap<u64, u32>,
   by_id: HashMap<u64, u32>,
   order: VecDeque<(u32, u64)>,
   live: usize,
   bytes: usize,
   next_expiry: u64,
   /// Unlinked from the cache: late writers must not add to it.
   closed: bool,
   /// Unit vectors of blocked prompts, `dims` floats each, oldest overwritten.
   negatives: Vec<f32>,
   negative_at: usize,
   blocked_responses: HashSet<u64>,
   blocked_order: VecDeque<u64>,
}

impl Partition {
   pub fn new(dims: usize) -> Self {
      Self {
         dims,
         index: VectorIndex::Flat(Vec::new()),
         slots: Vec::new(),
         free_flat: Vec::new(),
         exact: HashMap::new(),
         by_id: HashMap::new(),
         order: VecDeque::new(),
         live: 0,
         bytes: 0,
         next_expiry: u64::MAX,
         closed: false,
         negatives: Vec::new(),
         negative_at: 0,
         blocked_responses: HashSet::new(),
         blocked_order: VecDeque::new(),
      }
   }

   pub fn len(&self) -> usize {
      self.live
   }

   pub fn bytes(&self) -> usize {
      self.bytes
   }

   pub fn close(&mut self) {
      *self = Self::new(self.dims);
      self.closed = true;
   }

   pub fn is_reapable(&self) -> bool {
      self.live == 0 && self.negatives.is_empty() && self.blocked_responses.is_empty()
   }

   fn entry(&self, slot: u32) -> Option<&Entry> {
      self.slots.get(slot as usize).and_then(Option::as_ref)
   }

   pub fn probe_exact(&self, prompt_hash: u64, prompt: &str, now: u64) -> Option<&Entry> {
      let &slot = self.exact.get(&prompt_hash)?;
      self
         .entry(slot)
         .filter(|e| !e.blocked && e.expires_ms > now && prompt_norm_eq(&e.prompt, prompt))
   }

   pub(super) fn has_negatives(&self) -> bool {
      !self.negatives.is_empty()
   }

   fn is_blocked(&self, v: &[f32], threshold: f32) -> bool {
      self
         .negatives
         .chunks_exact(self.dims.max(1))
         .any(|n| dot_f32(n, v) >= threshold)
   }

   pub fn probe(
      &self,
      prompt_hash: u64,
      prompt: &str,
      v: &[f32],
      threshold: f32,
      now: u64,
   ) -> Probe<'_> {
      if v.len() != self.dims {
         return Probe::Miss;
      }
      if self.is_blocked(v, threshold) {
         return Probe::Blocked;
      }
      if let Some(entry) = self.probe_exact(prompt_hash, prompt, now) {
         return Probe::Hit {
            entry,
            similarity: 1.0,
            exact: true,
         };
      }
      if self.live == 0 {
         return Probe::Miss;
      }
      // Oversample HNSW candidates so lazy-expired slots do not hide live matches.
      for (similarity, id) in self.index.search(v, CANDIDATES * 4, SEARCH_EF) {
         if similarity < threshold {
            break;
         }
         if let Some(entry) = self.entry(id as u32).filter(|e| e.expires_ms > now) {
            return Probe::Hit {
               entry,
               similarity,
               exact: false,
            };
         }
      }
      Probe::Miss
   }

   fn remove_slot(&mut self, slot: u32) -> Option<Entry> {
      let entry = self.slots.get_mut(slot as usize)?.take()?;
      if self.exact.get(&entry.prompt_hash) == Some(&slot) {
         self.exact.remove(&entry.prompt_hash);
      }
      self.by_id.remove(&entry.id);
      self.index.mark_deleted(slot as usize);
      if matches!(self.index, VectorIndex::Flat(_)) {
         self.free_flat.push(slot);
      }
      self.live -= 1;
      self.bytes -= entry.bytes(self.dims);
      Some(entry)
   }

   fn promote_to_hnsw(&mut self) {
      let VectorIndex::Flat(mut vecs) =
         std::mem::replace(&mut self.index, VectorIndex::Flat(Vec::new()))
      else {
         return;
      };
      let graph = HnswGraph::new(
         DistanceMetric::Cosine,
         self.dims,
         GRAPH_M,
         GRAPH_EF_CONSTRUCTION,
      );
      let mut slots = Vec::with_capacity(self.live);
      let mut kept: Vec<Box<[f32]>> = Vec::with_capacity(self.live);
      let mut remap: HashMap<u32, u32> = HashMap::with_capacity(self.live);
      self.exact.clear();
      self.by_id.clear();
      for (old, slot) in self.slots.iter_mut().enumerate() {
         let Some(entry) = slot.take() else { continue };
         let Some(vector) = vecs.get_mut(old).and_then(Option::take) else {
            continue;
         };
         let new = slots.len() as u32;
         self.exact.insert(entry.prompt_hash, new);
         self.by_id.insert(entry.id, new);
         remap.insert(old as u32, new);
         slots.push(Some(entry));
         kept.push(vector);
      }
      let items: Vec<(usize, &[f32])> = kept.iter().enumerate().map(|(i, v)| (i, &**v)).collect();
      let ids: Vec<usize> = (0..kept.len()).collect();
      graph.prepare_batch(&items);
      graph.build_links(&ids, 1, &mut |_| {});
      self.slots = slots;
      self.free_flat.clear();
      self.order = self
         .order
         .drain(..)
         .filter_map(|(old, id)| remap.get(&old).map(|&s| (s, id)))
         .collect();
      self.index = VectorIndex::Hnsw(Box::new(graph));
   }

   /// Inserts an answer; returns how many entries it displaced, or `None` when blocked.
   pub fn insert(
      &mut self,
      entry: Entry,
      v: &[f32],
      threshold: f32,
      max_entries: usize,
   ) -> Option<usize> {
      if self.closed
         || v.len() != self.dims
         || self.blocked_responses.contains(&entry.response_hash)
         || self.is_blocked(v, threshold)
      {
         return None;
      }
      let mut removed = 0;
      if let Some(&old) = self.exact.get(&entry.prompt_hash)
         && self
            .entry(old)
            .is_some_and(|e| prompt_norm_eq(&e.prompt, &entry.prompt))
         && let Some(prev) = self.remove_slot(old)
      {
         entry.hits.store(prev.hit_count(), Ordering::Relaxed);
         removed += 1;
      }
      if matches!(self.index, VectorIndex::Flat(_)) && self.live >= FLAT_THRESHOLD {
         self.promote_to_hnsw();
      }
      let slot = match &mut self.index {
         VectorIndex::Flat(vecs) => match self.free_flat.pop() {
            Some(s) => {
               vecs[s as usize] = Some(v.into());
               s as usize
            }
            None => {
               vecs.push(Some(v.into()));
               vecs.len() - 1
            }
         },
         VectorIndex::Hnsw(g) => {
            // The sweep compacts; this only bounds churn between two sweeps.
            if g.deleted_len() > g.node_count() / 2 {
               g.compact();
            }
            let s = g.alloc_ids(1)[0];
            g.insert(s, v);
            s
         }
      };
      if self.slots.len() <= slot {
         self.slots.resize_with(slot + 1, || None);
      }
      self.exact.insert(entry.prompt_hash, slot as u32);
      self.by_id.insert(entry.id, slot as u32);
      self.order.push_back((slot as u32, entry.id));
      self.next_expiry = self.next_expiry.min(entry.expires_ms);
      self.bytes += entry.bytes(self.dims);
      self.slots[slot] = Some(entry);
      self.live += 1;
      while self.live > max_entries.max(1) && self.evict_one() {
         removed += 1;
      }
      if self.order.len() > 2 * self.live + 64 {
         self.drop_stale_order();
      }
      Some(removed)
   }

   fn is_current(&self, slot: u32, id: u64) -> bool {
      self.entry(slot).is_some_and(|e| e.id == id)
   }

   fn drop_stale_order(&mut self) {
      let order = std::mem::take(&mut self.order);
      self.order = order
         .into_iter()
         .filter(|&(s, id)| self.is_current(s, id))
         .collect();
   }

   /// Second chance: an entry hit since the hand last passed goes to the back.
   pub fn evict_one(&mut self) -> bool {
      // Each live entry can be spared once per call.
      for _ in 0..2 * self.order.len() {
         let Some((slot, id)) = self.order.pop_front() else {
            return false;
         };
         if !self.is_current(slot, id) {
            continue;
         }
         let spared = self
            .entry(slot)
            .is_some_and(|e| e.referenced.swap(false, Ordering::Relaxed));
         if spared {
            self.order.push_back((slot, id));
         } else {
            return self.remove_slot(slot).is_some();
         }
      }
      false
   }

   fn block_response_hash(&mut self, hash: u64) {
      if !self.blocked_responses.insert(hash) {
         return;
      }
      if self.blocked_order.len() >= MAX_NEGATIVES
         && let Some(oldest) = self.blocked_order.pop_front()
      {
         self.blocked_responses.remove(&oldest);
      }
      self.blocked_order.push_back(hash);
   }

   /// Removes `id` and blocks both its prompt neighbourhood and its exact
   /// answer from this partition for good.
   pub fn invalidate(&mut self, id: u64, threshold: f32) -> bool {
      let Some(&slot) = self.by_id.get(&id) else {
         return false;
      };
      let vector = self.index.vector(slot as usize);
      let Some(entry) = self.remove_slot(slot) else {
         return false;
      };
      self.block_response_hash(entry.response_hash);
      if let Some(v) = vector {
         self.block_vector(&v, threshold);
      }
      true
   }

   pub fn block_vector(&mut self, v: &[f32], threshold: f32) {
      if self.closed || v.len() != self.dims || v.is_empty() {
         return;
      }
      if self.negatives.len() < MAX_NEGATIVES * self.dims {
         self.negatives.extend_from_slice(v);
      } else {
         let at = self.negative_at * self.dims;
         self.negatives[at..at + self.dims].copy_from_slice(v);
         self.negative_at = (self.negative_at + 1) % MAX_NEGATIVES;
      }
      for (slot, entry) in self.slots.iter_mut().enumerate() {
         if let Some(e) = entry
            && !e.blocked
            && let Some(u) = self.index.vector(slot)
         {
            e.blocked = dot_f32(&u, v) >= threshold;
         }
      }
   }

   /// Drops entries semantically matching a blocked prompt; returns how many.
   pub fn purge_similar(&mut self, v: &[f32], threshold: f32) -> usize {
      if v.len() != self.dims || self.live == 0 {
         return 0;
      }
      let doomed: Vec<u32> = self
         .index
         .search(v, 64.max(self.live.min(256)), SEARCH_EF)
         .into_iter()
         .filter(|(similarity, _)| *similarity >= threshold)
         .map(|(_, id)| id as u32)
         .collect();
      let mut purged = 0;
      for slot in doomed {
         if let Some(e) = self.remove_slot(slot) {
            self.block_response_hash(e.response_hash);
            purged += 1;
         }
      }
      purged
   }

   /// Whether `sweep` has anything to do: expiries, or a graph worth compacting.
   pub fn sweep_due(&self, now: u64) -> bool {
      self.next_expiry <= now
         || matches!(&self.index, VectorIndex::Hnsw(g) if g.deleted_len() * 10 > g.node_count())
   }

   pub fn sweep(&mut self, now: u64) -> usize {
      let mut removed = 0;
      if self.next_expiry <= now {
         let dead: Vec<u32> = self
            .slots
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.as_ref().filter(|e| e.expires_ms <= now).map(|_| i as u32))
            .collect();
         for slot in dead {
            removed += usize::from(self.remove_slot(slot).is_some());
         }
         self.next_expiry = self
            .slots
            .iter()
            .flatten()
            .map(|e| e.expires_ms)
            .min()
            .unwrap_or(u64::MAX);
         self.drop_stale_order();
      }
      if let VectorIndex::Hnsw(g) = &self.index {
         g.compact_if_needed();
      }
      removed
   }

   pub fn for_each_live(&self, now: u64, mut f: impl FnMut(&Entry, Vec<f32>)) {
      for (slot, entry) in self.slots.iter().enumerate() {
         if let Some(e) = entry.as_ref().filter(|e| e.expires_ms > now)
            && let Some(v) = self.index.vector(slot)
         {
            f(e, v);
         }
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   fn entry(id: u64, prompt: &str, response: &str) -> Entry {
      Entry::new(
         id,
         prompt.into(),
         Arc::from(response.as_bytes()),
         0,
         u64::MAX,
         0,
      )
   }

   fn probe<'a>(p: &'a Partition, prompt: &str, v: &[f32]) -> Probe<'a> {
      p.probe(prompt_norm_hash(prompt), prompt, v, 0.9, 1)
   }

   #[test]
   fn probe_insert_evict_and_block() {
      let mut p = Partition::new(2);
      p.insert(entry(1, "p1", "r1"), &[1.0, 0.0], 0.9, 2).unwrap();
      p.insert(entry(2, "p2", "r2"), &[0.0, 1.0], 0.9, 2).unwrap();
      assert!(matches!(
         probe(&p, "p1", &[1.0, 0.0]),
         Probe::Hit { exact: true, .. }
      ));
      assert!(matches!(
         probe(&p, "other", &[0.998, 0.05]),
         Probe::Hit { exact: false, .. }
      ));
      assert!(matches!(probe(&p, "other", &[-1.0, 0.0]), Probe::Miss));
      assert_eq!(
         p.insert(entry(3, "p3", "r3"), &[0.707, 0.707], 0.9, 2),
         Some(1)
      );
      assert_eq!(p.len(), 2);
      assert!(p.invalidate(2, 0.9));
      assert!(!p.invalidate(2, 0.9));
      assert!(matches!(probe(&p, "other", &[0.0, 1.0]), Probe::Blocked));
      assert_eq!(p.insert(entry(4, "p4", "r2"), &[0.6, 0.8], 0.99, 5), None);
      assert_eq!(p.sweep(u64::MAX), 1);
      assert_eq!((p.len(), p.bytes()), (0, 0));
   }

   #[test]
   fn recently_hit_entries_get_a_second_chance() {
      let mut p = Partition::new(2);
      for id in 1..=3 {
         let angle = id as f32;
         p.insert(
            entry(id, &format!("p{id}"), &format!("r{id}")),
            &[angle.cos(), angle.sin()],
            0.9999,
            3,
         )
         .unwrap();
      }
      p.probe_exact(prompt_norm_hash("p1"), "p1", 1)
         .unwrap()
         .touch();
      p.insert(entry(4, "p4", "r4"), &[-1.0, 0.0], 0.9999, 3)
         .unwrap();
      assert!(
         p.probe_exact(prompt_norm_hash("p1"), "p1", 1).is_some(),
         "hit entry stays"
      );
      assert!(
         p.probe_exact(prompt_norm_hash("p2"), "p2", 1).is_none(),
         "oldest unhit entry goes"
      );
   }

   #[test]
   fn restoring_the_same_prompt_does_not_grow_the_queue() {
      let mut p = Partition::new(2);
      for id in 0..5_000 {
         p.insert(entry(id, "same", "r"), &[1.0, 0.0], 0.9, 100)
            .unwrap();
      }
      assert_eq!(p.len(), 1);
      assert!(p.order.len() <= 66, "{}", p.order.len());
   }

   #[test]
   fn bytes_and_ids_stay_consistent_across_promotion_and_churn() {
      let mut p = Partition::new(4);
      for id in 0..500u64 {
         let a = id as f32 * 0.37;
         let v = [a.cos(), a.sin(), 0.0, 0.0];
         p.insert(
            entry(id, &format!("p{id}"), &format!("r{id}")),
            &v,
            2.0,
            200,
         )
         .unwrap();
      }
      assert_eq!(p.len(), 200);
      let expected: usize = p.slots.iter().flatten().map(|e| e.bytes(4)).sum();
      assert_eq!(p.bytes(), expected);
      assert_eq!(p.by_id.len(), 200);
      for id in 300..500 {
         assert!(p.by_id.contains_key(&id));
      }
   }
}
