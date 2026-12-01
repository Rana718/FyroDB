use super::FieldType;
use super::FxHashMap;
use super::IndexDef;
use super::SearchState;
use super::StorageKind;
use super::hooks::Drained;
use crate::search::query::Cond;
use crate::storage::store::Store;
use std::sync::Arc;

type VidMaps = parking_lot::Mutex<FxHashMap<String, (u64, Arc<Vec<u32>>)>>;

pub struct FilterIndex {
   ids: Vec<Option<Box<str>>>,
   by_key: FxHashMap<Box<str>, u32>,
   dead: usize,
   tags: FxHashMap<usize, FxHashMap<Box<str>, Vec<u32>>>,
   nums: FxHashMap<usize, Vec<(f64, u32)>>,
   texts: FxHashMap<usize, FxHashMap<Box<str>, Posting>>,
   doc_len: FxHashMap<usize, Vec<u32>>,
   len_sum: FxHashMap<usize, u64>,
   // NaN in numeric fields can't be sorted; those fields fall back to scan
   nan_fields: Vec<usize>,
   tag_fields: Vec<(usize, char)>,
   num_fields: Vec<usize>,
   text_fields: Vec<usize>,
   vid_maps: VidMaps,
   /// Indexed docs carrying a key TTL (`id -> expires_ms`).
   expiring: FxHashMap<u32, u64>,
   earliest_expiry_ms: u64,
}

#[derive(Default)]
pub struct Posting {
   docs: Vec<u32>,
   tf: Vec<u16>,
}

const BM25_K1: f32 = 1.2;
const BM25_B: f32 = 0.75;

/// Tombstones past this share of doc ids trigger a full rebuild.
const DEAD_REBUILD_RATIO: f64 = 0.25;

/// Result of resolving a condition against postings.
pub enum Resolved {
   /// Every indexed doc (bare `*`).
   All,
   /// Ascending, deduplicated doc ids.
   Ids(Vec<u32>),
}

impl FilterIndex {
   pub fn key(&self, id: u32) -> Option<&str> {
      self.ids.get(id as usize).and_then(|s| s.as_deref())
   }

   /// Live (non-tombstoned) documents.
   pub fn doc_count(&self) -> usize {
      self.ids.len() - self.dead
   }

   /// Ids of live documents, oldest first.
   pub fn live_ids(&self) -> impl Iterator<Item = u32> + '_ {
      (0..self.ids.len() as u32).filter(|&id| self.alive(id))
   }

   /// `ids` in order of a numeric field, cut to the first `keep`. Documents
   /// without the field count as -inf. `None` if the index lacks the field.
   pub fn sort_by_number(
      &self,
      def: &IndexDef,
      field: &str,
      desc: bool,
      ids: Vec<u32>,
      keep: usize,
   ) -> Option<Vec<u32>> {
      let fi = self
         .num_fields
         .iter()
         .find(|&&fi| def.fields[fi].name == field)?;
      if self.nan_fields.contains(fi) {
         return None;
      }
      let mut column = vec![f64::NEG_INFINITY; self.ids.len()];
      for &(value, id) in self.nums.get(fi).into_iter().flatten() {
         column[id as usize] = value;
      }
      let mut keyed: Vec<(f64, u32)> = ids
         .into_iter()
         .map(|id| (column[id as usize], id))
         .collect();
      let cmp = |a: &(f64, u32), b: &(f64, u32)| {
         let by_value = match desc {
            true => b.0.total_cmp(&a.0),
            false => a.0.total_cmp(&b.0),
         };
         by_value.then(a.1.cmp(&b.1))
      };
      if keep < keyed.len() {
         keyed.select_nth_unstable_by(keep, cmp);
         keyed.truncate(keep);
      }
      keyed.sort_unstable_by(cmp);
      Some(keyed.into_iter().map(|(_, id)| id).collect())
   }

   #[inline]
   fn alive(&self, id: u32) -> bool {
      self.ids.get(id as usize).is_some_and(|k| k.is_some())
   }

   /// Doc-id set for `cond` over live docs (see `resolve_raw`).
   pub fn resolve(&self, def: &IndexDef, cond: &Cond) -> Option<Resolved> {
      self.resolve_live(def, cond, true)
   }

   /// As `resolve`, but a top-level numeric range skips sorting its ids:
   /// for callers that only need membership (filtered KNN builds a bitset).
   pub fn resolve_unordered(&self, def: &IndexDef, cond: &Cond) -> Option<Resolved> {
      self.resolve_live(def, cond, false)
   }

   fn resolve_live(&self, def: &IndexDef, cond: &Cond, ordered: bool) -> Option<Resolved> {
      let r = match (cond, ordered) {
         (Cond::Numeric { .. }, false) => self.resolve_numeric(def, cond, false)?,
         _ => self.resolve_raw(def, cond)?,
      };
      if self.dead == 0 {
         return Some(r);
      }
      Some(Resolved::Ids(match r {
         Resolved::All => (0..self.ids.len() as u32)
            .filter(|&i| self.alive(i))
            .collect(),
         Resolved::Ids(mut ids) => {
            ids.retain(|&i| self.alive(i));
            ids
         }
      }))
   }

   /// Doc id → vector id table for `field`, rebuilt only when this index
   /// or the graph entry's key map changed since it was derived.
   pub fn vids_for(&self, field: &str, entry: &crate::search::GraphEntry) -> Arc<Vec<u32>> {
      let epoch = entry.epoch();
      if let Some((e, m)) = self.vid_maps.lock().get(field)
         && *e == epoch
      {
         return Arc::clone(m);
      }
      let map = Arc::new(entry.ids_for_keys(self.ids.iter().map(|k| k.as_deref())));
      self
         .vid_maps
         .lock()
         .insert(field.to_string(), (epoch, Arc::clone(&map)));
      map
   }

   fn needs_rebuild(&self) -> bool {
      self.dead > 1024 && self.dead as f64 > DEAD_REBUILD_RATIO * self.ids.len() as f64
   }

   fn tombstone_id(&mut self, id: u32) {
      self.ids[id as usize] = None;
      self.dead += 1;
      self.expiring.remove(&id);
      for (fi, lens) in &self.doc_len {
         if let Some(&l) = lens.get(id as usize)
            && let Some(sum) = self.len_sum.get_mut(fi)
         {
            *sum = sum.saturating_sub(l as u64);
         }
      }
   }

   /// Index document with ascending id; numeric entries append to new_nums
   /// for sorted merge per delta.
   fn add_doc(
      &mut self,
      def: &IndexDef,
      key: &str,
      h: &crate::storage::value::HashInner,
      expires_ms: u64,
      new_nums: &mut FxHashMap<usize, Vec<(f64, u32)>>,
   ) {
      let id = self.ids.len() as u32;
      self.ids.push(Some(key.into()));
      self.by_key.insert(key.into(), id);
      if expires_ms != 0 {
         self.expiring.insert(id, expires_ms);
         self.earliest_expiry_ms = self.earliest_expiry_ms.min(expires_ms);
      }
      for &(fi, sep) in &self.tag_fields {
         let Some(raw) = h.get(&def.fields[fi].name) else {
            continue;
         };
         let Ok(raw) = raw.try_as_str() else {
            continue;
         };
         let mut toks: Vec<&str> = raw.split(sep).collect();
         toks.sort_unstable();
         toks.dedup();
         for t in &toks {
            self
               .tags
               .entry(fi)
               .or_default()
               .entry(Box::<str>::from(*t))
               .or_default()
               .push(id);
         }
      }
      for &fi in &self.num_fields {
         if let Some(raw) = h.get(&def.fields[fi].name)
            && let Ok(raw) = raw.try_as_str()
            && let Ok(v) = raw.parse::<f64>()
         {
            if v.is_nan() && !self.nan_fields.contains(&fi) {
               self.nan_fields.push(fi);
            }
            new_nums.entry(fi).or_default().push((v, id));
         }
      }
      for &fi in &self.text_fields {
         let mut counts: FxHashMap<Box<str>, u16> = FxHashMap::default();
         let mut len = 0u32;
         if let Some(raw) = h.get(&def.fields[fi].name)
            && let Ok(raw) = raw.try_as_str()
         {
            for t in super::tokens(raw) {
               len += 1;
               let c = counts.entry(t.into()).or_insert(0);
               *c = c.saturating_add(1);
            }
         }
         let lens = self.doc_len.entry(fi).or_default();
         lens.resize(id as usize, 0);
         lens.push(len);
         *self.len_sum.entry(fi).or_default() += len as u64;
         let postings = self.texts.entry(fi).or_default();
         for (t, c) in counts {
            let p = postings.entry(t).or_default();
            p.docs.push(id);
            p.tf.push(c);
         }
      }
   }

   fn merge_nums(&mut self, mut new_nums: FxHashMap<usize, Vec<(f64, u32)>>) {
      let cmp = |a: &(f64, u32), b: &(f64, u32)| a.0.total_cmp(&b.0);
      for (fi, mut add) in new_nums.drain() {
         add.sort_unstable_by(cmp);
         let old = self.nums.remove(&fi).unwrap_or_default();
         let mut merged = Vec::with_capacity(old.len() + add.len());
         let (mut i, mut j) = (0, 0);
         while i < old.len() && j < add.len() {
            if cmp(&old[i], &add[j]) != std::cmp::Ordering::Greater {
               merged.push(old[i]);
               i += 1;
            } else {
               merged.push(add[j]);
               j += 1;
            }
         }
         merged.extend_from_slice(&old[i..]);
         merged.extend_from_slice(&add[j..]);
         self.nums.insert(fi, merged);
      }
   }

   /// Re-index `keys` after writes: tombstone each key's old doc, index
   /// its current value (if it still belongs to the index).
   fn apply(&mut self, store: &Store, def: &IndexDef, keys: &[Arc<str>]) {
      self.vid_maps.get_mut().clear();
      let mut new_nums: FxHashMap<usize, Vec<(f64, u32)>> = FxHashMap::default();
      for key in keys {
         if let Some(old) = self.by_key.remove(&**key) {
            self.tombstone_id(old);
         }
         if !def.matches_key(key) {
            continue;
         }
         let this = &mut *self;
         store.data.read_consistent(key, |val| {
            if val.is_expired() {
               return;
            }
            if let Some(h) = crate::storage::value::FyroDB::as_hash(&val.value) {
               this.add_doc(def, key, h, val.expires_ms, &mut new_nums);
            }
         });
      }
      self.merge_nums(new_nums);
   }

   #[inline]
   fn has_due_expiries(&self, now: u64) -> bool {
      self.earliest_expiry_ms <= now
   }

   fn prune_expired(&mut self, store: &Store, now: u64) {
      if self.earliest_expiry_ms > now {
         return;
      }
      let due: Vec<(u32, u64)> = self
         .expiring
         .iter()
         .filter(|(_, deadline)| **deadline <= now)
         .map(|(&id, &deadline)| (id, deadline))
         .collect();
      let mut pruned = false;
      for (id, _) in due {
         let Some(key) = self.ids.get(id as usize).and_then(|k| k.clone()) else {
            self.expiring.remove(&id);
            continue;
         };
         let mut updated_deadline = None;
         let alive = store
            .data
            .read_consistent(&key, |val| {
               if val.is_expired_at(now) {
                  false
               } else {
                  updated_deadline = Some(val.expires_ms);
                  true
               }
            })
            .unwrap_or(false);
         if !alive {
            self.by_key.remove(&key);
            self.tombstone_id(id);
            pruned = true;
         } else {
            match updated_deadline {
               Some(0) | None => {
                  self.expiring.remove(&id);
               }
               Some(new_dl) => {
                  self.expiring.insert(id, new_dl);
               }
            }
         }
      }
      if pruned {
         self.vid_maps.get_mut().clear();
      }
      self.earliest_expiry_ms = self.expiring.values().copied().min().unwrap_or(u64::MAX);
   }

   fn text_scope<'a>(&'a self, def: &IndexDef, field: Option<&str>) -> Option<&'a [usize]> {
      match field {
         Some(name) => {
            let fi = self.field_idx(def, name, FieldType::Text)?;
            self
               .text_fields
               .iter()
               .find(|&&x| x == fi)
               .map(std::slice::from_ref)
         }
         None if !self.text_fields.is_empty() => Some(&self.text_fields),
         None => None,
      }
   }

   fn term_docs(&self, scope: &[usize], term: &str) -> Vec<u32> {
      let mut lists: [&[u32]; 8] = [&[]; 8];
      let mut count = 0usize;
      let mut extra: Option<Vec<&[u32]>> = None;
      for fi in scope {
         if let Some(p) = self.texts.get(fi).and_then(|m| m.get(term))
            && !p.docs.is_empty()
         {
            if let Some(v) = &mut extra {
               v.push(&p.docs);
            } else if count < lists.len() {
               lists[count] = &p.docs;
               count += 1;
            } else {
               let mut v = Vec::with_capacity(lists.len() + 1);
               v.extend_from_slice(&lists);
               v.push(&p.docs);
               extra = Some(v);
            }
         }
      }
      if let Some(v) = extra {
         return union_many(&v);
      }
      union_many(&lists[..count])
   }

   /// Docs matching non-stopword terms; Some(None) if all terms are stopwords,
   /// None if postings cannot answer.
   fn text_docs(
      &self,
      def: &IndexDef,
      field: Option<&str>,
      terms: &[String],
   ) -> Option<Option<Vec<u32>>> {
      if terms.is_empty() || terms.iter().any(|t| t.contains('*')) {
         return None;
      }
      let scope = self.text_scope(def, field)?;
      let mut postings: Vec<Vec<u32>> = Vec::with_capacity(terms.len());
      for t in terms.iter().filter_map(|t| super::query_term(t)) {
         let docs = self.term_docs(scope, &t);
         if docs.is_empty() {
            return Some(Some(Vec::new()));
         }
         postings.push(docs);
      }
      if postings.is_empty() {
         return Some(Some((0..self.ids.len() as u32).collect()));
      }
      postings.sort_unstable_by_key(Vec::len);
      let mut it = postings.into_iter();
      let mut acc = it.next().unwrap();
      for docs in it {
         acc = intersect_ids(&acc, &docs);
         if acc.is_empty() {
            break;
         }
      }
      Some(Some(acc))
   }

   /// Positive text terms of `cond` with their field scope.
   fn scoring_terms<'a>(
      &'a self,
      def: &IndexDef,
      cond: &Cond,
      out: &mut Vec<(&'a [usize], String)>,
   ) {
      match cond {
         Cond::Text { field, terms } => {
            if let Some(scope) = self.text_scope(def, field.as_deref()) {
               for t in terms
                  .iter()
                  .filter(|t| !t.contains('*'))
                  .filter_map(|t| super::query_term(t))
               {
                  out.push((scope, t));
               }
            }
         }
         Cond::And(a, b) | Cond::Or(a, b) => {
            self.scoring_terms(def, a, out);
            self.scoring_terms(def, b, out);
         }
         _ => {}
      }
   }

   /// BM25 score of each doc for positive terms in `cond`, or None when
   /// no text terms exist to rank by.
   pub fn bm25(&self, def: &IndexDef, cond: &Cond, docs: &[u32]) -> Option<Vec<f32>> {
      let mut terms = Vec::new();
      self.scoring_terms(def, cond, &mut terms);
      if terms.is_empty() {
         return None;
      }
      let n = self.doc_count().max(1) as f32;
      let mut scores = vec![0f32; docs.len()];
      for (scope, term) in &terms {
         for &fi in *scope {
            let Some(p) = self.texts.get(&fi).and_then(|m| m.get(term.as_str())) else {
               continue;
            };
            let live_df = if self.dead == 0 {
               p.docs.len()
            } else {
               p.docs.iter().filter(|&&d| self.alive(d)).count()
            };
            let df = live_df.max(1) as f32;
            let idf = (1.0 + (n - df + 0.5) / (df + 0.5)).ln();
            let avgdl = (self.len_sum.get(&fi).copied().unwrap_or(0) as f32 / n).max(1.0);
            let lens = self.doc_len.get(&fi);
            let p_docs = &p.docs;
            let p_tf = &p.tf;
            let mut p_idx = 0usize;
            for (idx, (s, &d)) in scores.iter_mut().zip(docs).enumerate() {
               let rem_p = p_docs.len().saturating_sub(p_idx);
               let rem_d = docs.len() - idx;
               if rem_p == 0 {
                  break;
               }
               if rem_p > rem_d * 8 {
                  p_idx += gallop_ge(&p_docs[p_idx..], d);
               } else {
                  while p_idx < p_docs.len() && p_docs[p_idx] < d {
                     p_idx += 1;
                  }
               }
               if p_idx < p_docs.len() && p_docs[p_idx] == d {
                  let tf = p_tf[p_idx] as f32;
                  let dl = lens.and_then(|l| l.get(d as usize)).copied().unwrap_or(0) as f32;
                  *s += idf * tf * (BM25_K1 + 1.0)
                     / (tf + BM25_K1 * (1.0 - BM25_B + BM25_B * dl / avgdl));
               }
            }
         }
      }
      Some(scores)
   }

   fn field_idx(&self, def: &IndexDef, name: &str, want: FieldType) -> Option<usize> {
      def.fields.iter().position(|f| {
         (f.name == name || f.alias.as_deref() == Some(name)) && f.field_type == want && !f.no_index
      })
   }

   fn resolve_numeric(&self, def: &IndexDef, cond: &Cond, ordered: bool) -> Option<Resolved> {
      let Cond::Numeric { field, range } = cond else {
         return None;
      };
      let fi = self.field_idx(def, field, FieldType::Numeric)?;
      if self.nan_fields.contains(&fi) {
         return None;
      }
      let sorted = self.nums.get(&fi)?;
      // partition_point wants true-then-false. `lo`: skip values
      // below the min. `hi`: keep values at/under the max.
      let lo = sorted.partition_point(|(v, _)| {
         if range.has_min {
            if range.min_excl {
               *v <= range.min
            } else {
               *v < range.min
            }
         } else {
            false
         }
      });
      let hi = sorted.partition_point(|(v, _)| {
         if range.has_max {
            if range.max_excl {
               *v < range.max
            } else {
               *v <= range.max
            }
         } else {
            true
         }
      });
      // An inverted range (min > max) counts lo past hi; the
      // scan answers "no docs" and so must the postings path.
      let hi = hi.max(lo);
      let mut ids: Vec<u32> = sorted[lo..hi].iter().map(|&(_, id)| id).collect();
      if ordered {
         ids.sort_unstable();
      }
      Some(Resolved::Ids(ids))
   }

   // Returns None for globs, uncovered fields, or NaN numerics — those fall through to scan.
   fn resolve_raw(&self, def: &IndexDef, cond: &Cond) -> Option<Resolved> {
      match cond {
         Cond::MatchAll => Some(Resolved::All),
         Cond::MatchNone => Some(Resolved::Ids(Vec::new())),
         Cond::Tag { field, any } => {
            let fi = self.field_idx(def, field, FieldType::Tag)?;
            let mut acc: Vec<u32> = Vec::new();
            for t in any {
               if t.contains('*') {
                  return None;
               }
               // Absent tag = no docs, not "can't answer".
               if let Some(list) = self.tags.get(&fi).and_then(|m| m.get(t.as_str())) {
                  acc = union_ids(&acc, list);
               }
            }
            Some(Resolved::Ids(acc))
         }
         Cond::Numeric { .. } => self.resolve_numeric(def, cond, true),
         Cond::Text { field, terms } => self
            .text_docs(def, field.as_deref(), terms)
            .map(|d| Resolved::Ids(d.unwrap_or_default())),
         Cond::TextNeg { field, terms } => {
            let matched = self.text_docs(def, field.as_deref(), terms)?;
            Some(Resolved::Ids(complement_ids(
               &matched.unwrap_or_default(),
               self.ids.len(),
            )))
         }
         Cond::TagNeg { field, any } => {
            let fi = self.field_idx(def, field, FieldType::Tag)?;
            let tags = self.tags.get(&fi)?;
            if any.iter().any(|t| t.contains('*')) {
               return None;
            }
            // Exclude docs whose tags intersect `any`; keep field-less docs.
            let mut matched: Vec<u32> = Vec::new();
            for t in any {
               if let Some(list) = tags.get(t.as_str()) {
                  matched = union_ids(&matched, list);
               }
            }
            Some(Resolved::Ids(complement_ids(&matched, self.ids.len())))
         }
         Cond::And(a, b) => {
            let x = self.resolve_raw(def, a)?;
            let y = self.resolve_raw(def, b)?;
            match (x, y) {
               (Resolved::All, r) | (r, Resolved::All) => Some(r),
               (Resolved::Ids(x), Resolved::Ids(y)) => Some(Resolved::Ids(intersect_ids(&x, &y))),
            }
         }
         Cond::Or(a, b) => {
            let x = self.resolve_raw(def, a)?;
            let y = self.resolve_raw(def, b)?;
            match (x, y) {
               (Resolved::All, _) | (_, Resolved::All) => Some(Resolved::All),
               (Resolved::Ids(x), Resolved::Ids(y)) => Some(Resolved::Ids(union_ids(&x, &y))),
            }
         }
      }
   }
}

#[inline]
fn gallop_ge(slice: &[u32], target: u32) -> usize {
   if slice.is_empty() || slice[0] >= target {
      return 0;
   }
   let mut lo = 0usize;
   let mut step = 1usize;
   while lo + step < slice.len() && slice[lo + step] < target {
      lo += step;
      step <<= 1;
   }
   let hi = (lo + step).min(slice.len());
   lo + slice[lo..hi].partition_point(|&v| v < target)
}

fn intersect_ids(a: &[u32], b: &[u32]) -> Vec<u32> {
   let (small, large) = if a.len() <= b.len() { (a, b) } else { (b, a) };
   let mut out = Vec::with_capacity(small.len());
   if small.is_empty() || large.is_empty() {
      return out;
   }
   if small.len() * 8 < large.len() {
      let mut j = 0usize;
      for &x in small {
         j += gallop_ge(&large[j..], x);
         if j >= large.len() {
            break;
         }
         if large[j] == x {
            out.push(x);
            j += 1;
         }
      }
      return out;
   }
   let (mut i, mut j) = (0usize, 0usize);
   while i < small.len() && j < large.len() {
      match small[i].cmp(&large[j]) {
         std::cmp::Ordering::Less => i += 1,
         std::cmp::Ordering::Greater => j += 1,
         std::cmp::Ordering::Equal => {
            out.push(small[i]);
            i += 1;
            j += 1;
         }
      }
   }
   out
}

fn union_many(lists: &[&[u32]]) -> Vec<u32> {
   match lists {
      [] => Vec::new(),
      [one] => one.to_vec(),
      [a, b] => union_ids(a, b),
      _ => {
         let mut out = lists.concat();
         // Stable sort merges the already-sorted runs.
         out.sort();
         out.dedup();
         out
      }
   }
}

fn union_ids(a: &[u32], b: &[u32]) -> Vec<u32> {
   let mut out = Vec::with_capacity(a.len() + b.len());
   let (mut i, mut j) = (0usize, 0usize);
   while i < a.len() && j < b.len() {
      match a[i].cmp(&b[j]) {
         std::cmp::Ordering::Less => {
            out.push(a[i]);
            i += 1;
         }
         std::cmp::Ordering::Greater => {
            out.push(b[j]);
            j += 1;
         }
         std::cmp::Ordering::Equal => {
            out.push(a[i]);
            i += 1;
            j += 1;
         }
      }
   }
   out.extend_from_slice(&a[i..]);
   out.extend_from_slice(&b[j..]);
   out
}

/// Indexed docs not in `matched` (ascending, like every resolved set).
fn complement_ids(matched: &[u32], total: usize) -> Vec<u32> {
   if matched.is_empty() {
      return (0..total as u32).collect();
   }
   let mut out = Vec::with_capacity(total.saturating_sub(matched.len()));
   let mut mi = 0usize;
   for i in 0..total as u32 {
      if mi < matched.len() && matched[mi] == i {
         mi += 1;
      } else {
         out.push(i);
      }
   }
   out
}

fn build_filter_index(store: &Store, def: &IndexDef) -> Option<FilterIndex> {
   if def.storage != StorageKind::Hash {
      return None;
   }
   let fields_of = |t: FieldType| -> Vec<usize> {
      def.fields
         .iter()
         .enumerate()
         .filter(|(_, f)| f.field_type == t && !f.no_index)
         .map(|(i, _)| i)
         .collect()
   };
   let mut fi = FilterIndex {
      ids: Vec::new(),
      by_key: FxHashMap::default(),
      dead: 0,
      tags: FxHashMap::default(),
      nums: FxHashMap::default(),
      texts: FxHashMap::default(),
      doc_len: FxHashMap::default(),
      len_sum: FxHashMap::default(),
      nan_fields: Vec::new(),
      tag_fields: fields_of(FieldType::Tag)
         .into_iter()
         .map(|i| (i, def.fields[i].separator))
         .collect(),
      num_fields: fields_of(FieldType::Numeric),
      text_fields: fields_of(FieldType::Text),
      vid_maps: Default::default(),
      expiring: FxHashMap::default(),
      earliest_expiry_ms: u64::MAX,
   };
   let mut new_nums: FxHashMap<usize, Vec<(f64, u32)>> = FxHashMap::default();
   store.data.for_each(|k, val| {
      if val.is_expired() || !def.matches_key(k) {
         return;
      }
      if let Some(h) = crate::storage::value::FyroDB::as_hash(&val.value) {
         fi.add_doc(def, k, h, val.expires_ms, &mut new_nums);
      }
   });
   fi.merge_nums(new_nums);
   Some(fi)
}

pub type FilterRead = parking_lot::ArcRwLockReadGuard<parking_lot::RawRwLock, FilterIndex>;

impl SearchState {
   /// Current postings with pending writes applied; None signals caller to
   /// fall back to exact keyspace scan.
   pub fn filter_index(&self, store: &Store, def: &Arc<IndexDef>) -> Option<FilterRead> {
      let dirty = self.hooks.get(&def.name)?;
      let now = crate::storage::value::approx_now_ms();
      let existing = self.filters.lock().get(def.name.as_str()).cloned();
      if let Some(fi) = &existing
         && dirty.filter.is_clean()
      {
         let guard = fi.read_arc();
         if !guard.has_due_expiries(now) {
            return Some(guard);
         }
      }
      let _b = self.filter_build.lock();
      let existing = self.filters.lock().get(def.name.as_str()).cloned();
      let rebuild = match (&existing, dirty.filter.drain()) {
         (Some(fi), Drained::Keys(keys)) => {
            let mut w = fi.write();
            if !keys.is_empty() {
               w.apply(store, def, &keys);
            }
            if w.has_due_expiries(now) {
               w.prune_expired(store, now);
            }
            w.needs_rebuild()
         }
         _ => true,
      };
      if !rebuild {
         return existing.map(|fi| fi.read_arc());
      }
      // The drain above reset the set: writes landing during this scan
      // are marked again and applied by the next query.
      let fi = Arc::new(parking_lot::RwLock::new(build_filter_index(store, def)?));
      self
         .filters
         .lock()
         .insert(def.name.clone(), Arc::clone(&fi));
      Some(fi.read_arc())
   }
}
