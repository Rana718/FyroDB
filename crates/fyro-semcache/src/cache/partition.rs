//! One `(tenant, scope)` partition holding exact L1 prompt index, flat/HNSW vectors,
//! FIFO eviction queue, and invalidated negative cache.

use crate::embed::cosine;
use crate::openai::prompt_norm_eq;
use fyro_vector::DistanceMetric;
use fyro_vector::hnsw::HnswGraph;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

const GRAPH_M: usize = 16;
const GRAPH_EF_CONSTRUCTION: usize = 100;
const SEARCH_EF: usize = 64;
const CANDIDATES: usize = 4;
const FLAT_THRESHOLD: usize = 64;
/// Blocked prompt vectors kept per partition (brute-force checked).
const MAX_NEGATIVES: usize = 4096;

pub(crate) struct Entry {
   pub id: u64,
   pub prompt_hash: u64,
   pub prompt: String,
   pub response: Arc<[u8]>,
   pub response_hash: u64,
   pub created_ms: u64,
   pub expires_ms: u64,
   pub hits: u64,
}

pub(crate) enum Probe {
   Hit { slot: u32, similarity: f32, exact: bool },
   /// Close to a prompt an operator invalidated: never serve, never store.
   Blocked,
   Miss,
}

// Start flat so small partitions avoid upfront HNSW chunk and link overhead.
enum VectorIndex {
   Flat(Vec<Option<Vec<f32>>>),
   Hnsw(Box<HnswGraph>),
}

impl VectorIndex {
   fn search(&self, v: &[f32], k: usize, ef: usize) -> Vec<(f32, usize)> {
      match self {
         Self::Flat(vecs) => {
            let mut scored: Vec<(f32, usize)> = vecs
               .iter()
               .enumerate()
               .filter_map(|(i, slot)| slot.as_deref().map(|u| (1.0 - cosine(u, v), i)))
               .collect();
            scored.sort_by(|a, b| a.0.total_cmp(&b.0));
            scored.truncate(k);
            scored
         }
         Self::Hnsw(g) => g.search(v, k, ef),
      }
   }

   fn vector(&self, slot: usize) -> Option<Vec<f32>> {
      match self {
         Self::Flat(vecs) => vecs.get(slot).and_then(Option::as_deref).map(|v| v.to_vec()),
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
         Self::Hnsw(g) => {
            g.mark_deleted(slot);
         }
      }
   }

   fn compact_if_needed(&mut self) {
      if let Self::Hnsw(g) = self {
         g.compact_if_needed();
      }
   }
}

pub(crate) struct Partition {
   dims: usize,
   index: VectorIndex,
   slots: Vec<Option<Entry>>,
   free_flat: Vec<u32>,
   exact: HashMap<u64, u32>,
   order: VecDeque<(u32, u64)>,
   live: usize,
   negatives: VecDeque<Vec<f32>>,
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
         order: VecDeque::new(),
         live: 0,
         negatives: VecDeque::new(),
         blocked_responses: HashSet::new(),
         blocked_order: VecDeque::new(),
      }
   }

   pub fn len(&self) -> usize {
      self.live
   }

   pub fn is_reapable(&self) -> bool {
      self.live == 0 && self.negatives.is_empty() && self.blocked_responses.is_empty()
   }

   pub fn has_negatives(&self) -> bool {
      !self.negatives.is_empty()
   }

   pub fn entry(&self, slot: u32) -> Option<&Entry> {
      self.slots.get(slot as usize).and_then(Option::as_ref)
   }

   pub fn entry_mut(&mut self, slot: u32) -> Option<&mut Entry> {
      self.slots.get_mut(slot as usize).and_then(Option::as_mut)
   }

   pub fn probe_exact_only(&self, prompt_hash: u64, prompt: &str, now: u64) -> Option<u32> {
      let &slot = self.exact.get(&prompt_hash)?;
      self.entry(slot)
         .filter(|e| e.expires_ms > now && prompt_norm_eq(&e.prompt, prompt))
         .map(|_| slot)
   }

   fn is_blocked(&self, v: &[f32], threshold: f32) -> bool {
      self.negatives.iter().any(|n| cosine(n, v) >= threshold)
   }

   pub fn probe(&self, prompt_hash: u64, prompt: &str, v: &[f32], threshold: f32, now: u64) -> Probe {
      if self.is_blocked(v, threshold) {
         return Probe::Blocked;
      }
      if let Some(slot) = self.probe_exact_only(prompt_hash, prompt, now) {
         return Probe::Hit {
            slot,
            similarity: 1.0,
            exact: true,
         };
      }
      if self.live == 0 || v.len() != self.dims {
         return Probe::Miss;
      }
      // Oversample HNSW candidates so lazy-expired slots do not hide live matches.
      for (distance, id) in self.index.search(v, CANDIDATES * 4, SEARCH_EF) {
         let similarity = 1.0 - distance;
         if similarity < threshold {
            break;
         }
         if self.entry(id as u32).is_some_and(|e| e.expires_ms > now) {
            return Probe::Hit {
               slot: id as u32,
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
      self.index.mark_deleted(slot as usize);
      if matches!(self.index, VectorIndex::Flat(_)) {
         self.free_flat.push(slot);
      }
      self.live -= 1;
      Some(entry)
   }

   fn promote_to_hnsw(&mut self) {
      let VectorIndex::Flat(mut vecs) = std::mem::replace(&mut self.index, VectorIndex::Flat(Vec::new())) else {
         return;
      };
      let graph = HnswGraph::new(DistanceMetric::Cosine, self.dims, GRAPH_M, GRAPH_EF_CONSTRUCTION);
      let mut new_slots = Vec::with_capacity(self.live);
      let mut new_exact = HashMap::with_capacity(self.live);
      let mut remap: HashMap<u32, u32> = HashMap::with_capacity(self.live);
      let mut kept_vecs: Vec<Vec<f32>> = Vec::with_capacity(self.live);
      for (old_idx, slot_entry) in self.slots.iter_mut().enumerate() {
         let Some(entry) = slot_entry.take() else { continue };
         let Some(vec) = vecs.get_mut(old_idx).and_then(Option::take) else { continue };
         let new_slot = kept_vecs.len();
         new_exact.insert(entry.prompt_hash, new_slot as u32);
         remap.insert(old_idx as u32, new_slot as u32);
         new_slots.push(Some(entry));
         kept_vecs.push(vec);
      }
      let items: Vec<(usize, &[f32])> = kept_vecs
         .iter()
         .enumerate()
         .map(|(i, v)| (i, v.as_slice()))
         .collect();
      let ids: Vec<usize> = (0..kept_vecs.len()).collect();
      graph.prepare_batch(&items);
      graph.build_links(&ids, 1, &mut |_| {});
      self.slots = new_slots;
      self.exact = new_exact;
      self.free_flat.clear();
      self.order = self
         .order
         .drain(..)
         .filter_map(|(old_slot, id)| remap.get(&old_slot).map(|&s| (s, id)))
         .collect();
      self.index = VectorIndex::Hnsw(Box::new(graph));
   }

   /// Inserts an answer; returns evicted entry IDs, or `None` when blocked.
   pub fn insert(&mut self, mut entry: Entry, v: &[f32], threshold: f32, max_entries: usize) -> Option<Vec<u64>> {
      if v.len() != self.dims
         || self.blocked_responses.contains(&entry.response_hash)
         || self.is_blocked(v, threshold)
      {
         return None;
      }
      let mut removed = Vec::new();
      if let Some(&old) = self.exact.get(&entry.prompt_hash)
         && self.entry(old).is_some_and(|e| prompt_norm_eq(&e.prompt, &entry.prompt))
         && let Some(prev) = self.remove_slot(old)
      {
         entry.hits = prev.hits;
         removed.push(prev.id);
      }
      if matches!(self.index, VectorIndex::Flat(_)) && self.live >= FLAT_THRESHOLD {
         self.promote_to_hnsw();
      }
      let slot = match &mut self.index {
         VectorIndex::Flat(vecs) => {
            if let Some(s) = self.free_flat.pop() {
               vecs[s as usize] = Some(v.to_vec());
               s as usize
            } else {
               vecs.push(Some(v.to_vec()));
               vecs.len() - 1
            }
         }
         VectorIndex::Hnsw(g) => {
            g.compact_if_needed();
            let s = g.alloc_ids(1)[0];
            g.insert(s, v);
            s
         }
      };
      if self.slots.len() <= slot {
         self.slots.resize_with(slot + 1, || None);
      }
      self.exact.insert(entry.prompt_hash, slot as u32);
      self.order.push_back((slot as u32, entry.id));
      self.slots[slot] = Some(entry);
      self.live += 1;
      while self.live > max_entries {
         let Some((old, id)) = self.order.pop_front() else {
            break;
         };
         if self.entry(old).is_some_and(|e| e.id == id)
            && let Some(prev) = self.remove_slot(old)
         {
            removed.push(prev.id);
         }
      }
      Some(removed)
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
   pub fn invalidate(&mut self, id: u64) -> bool {
      let Some(slot) = self
         .slots
         .iter()
         .position(|s| s.as_ref().is_some_and(|e| e.id == id))
      else {
         return false;
      };
      let vector = self.index.vector(slot);
      let Some(entry) = self.remove_slot(slot as u32) else {
         return false;
      };
      self.block_response_hash(entry.response_hash);
      if let Some(v) = vector {
         self.block_vector(v);
      }
      true
   }

   pub fn block_vector(&mut self, v: Vec<f32>) {
      if v.len() != self.dims {
         return;
      }
      if self.negatives.len() >= MAX_NEGATIVES {
         self.negatives.pop_front();
      }
      self.negatives.push_back(v);
   }

   /// Drops entries semantically matching a blocked prompt; returns removed IDs.
   pub fn purge_similar(&mut self, v: &[f32], threshold: f32) -> Vec<u64> {
      if v.len() != self.dims || self.live == 0 {
         return Vec::new();
      }
      let doomed: Vec<u32> = self
         .index
         .search(v, 64.max(self.live.min(256)), SEARCH_EF.max(64))
         .into_iter()
         .filter(|(d, _)| 1.0 - d >= threshold)
         .map(|(_, id)| id as u32)
         .collect();
      let mut purged = Vec::with_capacity(doomed.len());
      for slot in doomed {
         if let Some(e) = self.remove_slot(slot) {
            self.block_response_hash(e.response_hash);
            purged.push(e.id);
         }
      }
      purged
   }

   pub fn sweep(&mut self, now: u64) -> Vec<u64> {
      let dead: Vec<u32> = self
         .slots
         .iter()
         .enumerate()
         .filter_map(|(i, s)| s.as_ref().filter(|e| e.expires_ms <= now).map(|_| i as u32))
         .collect();
      let mut removed = Vec::with_capacity(dead.len());
      for &slot in &dead {
         if let Some(e) = self.remove_slot(slot) {
            removed.push(e.id);
         }
      }
      let slots = &self.slots;
      self.order.retain(|(slot, id)| {
         slots
            .get(*slot as usize)
            .and_then(Option::as_ref)
            .is_some_and(|e| e.id == *id)
      });
      if !dead.is_empty() {
         self.index.compact_if_needed();
      }
      removed
   }

   pub fn ids(&self) -> impl Iterator<Item = u64> + '_ {
      self.slots.iter().flatten().map(|e| e.id)
   }

   pub fn live_vectors(&self, now: u64) -> Vec<(&Entry, Vec<f32>)> {
      self
         .slots
         .iter()
         .enumerate()
         .filter_map(|(idx, opt)| {
            let e = opt.as_ref().filter(|e| e.expires_ms > now)?;
            let v = self.index.vector(idx)?;
            Some((e, v))
         })
         .collect()
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   fn entry(id: u64, prompt_hash: u64, response_hash: u64) -> Entry {
      Entry {
         id,
         prompt_hash,
         prompt: format!("p{id}"),
         response: Arc::from(&b"{}"[..]),
         response_hash,
         created_ms: 0,
         expires_ms: u64::MAX,
         hits: 0,
      }
   }

   #[test]
   fn probe_insert_evict_and_block() {
      let mut p = Partition::new(2);
      p.insert(entry(1, 11, 100), &[1.0, 0.0], 0.9, 2).unwrap();
      p.insert(entry(2, 22, 200), &[0.0, 1.0], 0.9, 2).unwrap();
      assert!(matches!(p.probe(11, "p1", &[1.0, 0.0], 0.9, 1), Probe::Hit { exact: true, .. }));
      assert!(matches!(p.probe(99, "other", &[0.99, 0.05], 0.9, 1), Probe::Hit { exact: false, .. }));
      assert!(matches!(p.probe(99, "other", &[-1.0, 0.0], 0.9, 1), Probe::Miss));
      assert_eq!(p.insert(entry(3, 33, 300), &[0.7, 0.7], 0.9, 2).unwrap().len(), 1);
      assert_eq!(p.len(), 2);
      assert!(p.invalidate(2));
      assert!(matches!(p.probe(99, "other", &[0.0, 1.0], 0.9, 1), Probe::Blocked));
      assert_eq!(p.insert(entry(4, 44, 200), &[0.6, 0.8], 0.99, 5), None);
      assert_eq!(p.sweep(u64::MAX).len(), 1);
   }
}
