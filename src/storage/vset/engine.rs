//! The vector-set payload: an HNSW graph plus the element names and JSON
//! attributes hung off its node ids.

use super::filter::Filter;
use fyro_vector::DistanceMetric;
use fyro_vector::hnsw::{HnswGraph, IdSet, Quant};
use serde_json::Value;
use std::collections::HashMap;

pub const DEFAULT_M: usize = 16;
pub const DEFAULT_EF_CONSTRUCTION: usize = 200;
pub const DEFAULT_EF_SEARCH: usize = 100;
/// Below this many elements every query is answered exactly.
const EXACT_BELOW: usize = 1024;

/// Creation-time parameters; ignored when the set already exists.
#[derive(Clone, Copy, Debug)]
pub struct VsetParams {
   pub metric: DistanceMetric,
   pub quant: Quant,
   pub m: usize,
   pub ef_construction: usize,
}

impl Default for VsetParams {
   fn default() -> Self {
      Self {
         metric: DistanceMetric::Cosine,
         quant: Quant::None,
         m: DEFAULT_M,
         ef_construction: DEFAULT_EF_CONSTRUCTION,
      }
   }
}

pub(super) struct Slot {
   pub(super) name: Box<str>,
   pub(super) attrs: Option<Box<Value>>,
   /// Exact vector kept only for binary RaBitQ where codes cannot reconstruct floats.
   pub(super) raw: Option<Box<[f32]>>,
}

pub struct VsetCore {
   pub(super) dims: usize,
   pub(super) params: VsetParams,
   pub(super) graph: HnswGraph,
   pub(super) by_name: HashMap<Box<str>, u32, foldhash::fast::RandomState>,
   pub(super) slots: Vec<Option<Slot>>,
}

/// How a query constrains its result set.
pub enum QueryShape {
   /// Top-`k` nearest neighbours.
   Knn { k: usize },
   /// Every element within `radius` (graph distance), at most `limit`.
   Range { radius: f32, limit: usize },
}

impl VsetCore {
   pub fn new(dims: usize, params: VsetParams) -> Self {
      let graph = HnswGraph::new_flat_unsketched(params.metric, dims, params.quant);
      Self {
         dims,
         params,
         graph,
         by_name: HashMap::default(),
         slots: Vec::new(),
      }
   }

   fn promote_to_hnsw(&mut self) {
      let mut kept: Vec<(Slot, Vec<f32>)> = Vec::with_capacity(self.by_name.len());
      let old_slots = std::mem::take(&mut self.slots);
      for (id, slot_opt) in old_slots.into_iter().enumerate() {
         let Some(slot) = slot_opt else { continue };
         let vec = match slot.raw.as_deref() {
            Some(r) => r.to_vec(),
            None => match self.graph.vector_approx(id) {
               Some(v) => v,
               None => continue,
            },
         };
         kept.push((slot, vec));
      }
      let next = HnswGraph::with_quant(
         self.params.metric,
         self.dims,
         self.params.m,
         self.params.ef_construction,
         self.params.quant,
      );
      if self.params.quant == Quant::RaBitQ {
         let c = self.graph.centroids();
         if !c.is_empty() {
            next.set_centroids(c);
         }
      }
      let items: Vec<(usize, &[f32])> = kept
         .iter()
         .enumerate()
         .map(|(i, (_, v))| (i, v.as_slice()))
         .collect();
      let ids: Vec<usize> = (0..kept.len()).collect();
      next.prepare_batch(&items);
      let threads = fyro_vector::pool::global().threads().clamp(1, 4);
      next.build_links(&ids, threads, &mut |_| {});
      self.by_name.clear();
      self.slots.reserve(kept.len());
      for (i, (slot, _)) in kept.into_iter().enumerate() {
         self.by_name.insert(slot.name.clone(), i as u32);
         self.slots.push(Some(slot));
      }
      self.graph = next;
   }

   pub fn dims(&self) -> usize {
      self.dims
   }

   pub fn params(&self) -> VsetParams {
      self.params
   }

   pub fn len(&self) -> usize {
      self.by_name.len()
   }

   pub fn is_empty(&self) -> bool {
      self.by_name.is_empty()
   }

   pub fn contains(&self, name: &str) -> bool {
      self.by_name.contains_key(name)
   }

   pub fn memory_bytes(&self) -> usize {
      self.graph.memory_bytes()
         + self
            .slots
            .iter()
            .flatten()
            .map(|s| s.name.len() + 48 + s.raw.as_ref().map_or(0, |r| r.len() * 4))
            .sum::<usize>()
   }

   pub fn compact(&mut self) {
      self.graph.compact_if_needed();
      self.slots.shrink_to_fit();
      self.by_name.shrink_to_fit();
   }

   fn slot(&self, id: usize) -> Option<&Slot> {
      self.slots.get(id).and_then(Option::as_ref)
   }

   /// Inserts or replaces `name`; `Some(None)` clears attributes and `None` keeps them.
   pub fn add(
      &mut self,
      name: &str,
      vector: &[f32],
      attrs: Option<Option<Value>>,
   ) -> Result<bool, &'static str> {
      if vector.len() != self.dims {
         return Err("ERR vector dimension mismatch for this vector set");
      }
      if vector.iter().any(|f| !f.is_finite()) {
         return Err("ERR vector contains NaN or infinite components");
      }
      let mut kept_attrs = None;
      let existed = if let Some(old) = self.by_name.remove(name) {
         if let Some(slot) = self.slots.get_mut(old as usize).and_then(Option::take) {
            kept_attrs = slot.attrs;
         }
         self.graph.mark_deleted(old as usize);
         true
      } else {
         false
      };
      let attrs = match attrs {
         Some(new) => new.map(Box::new),
         None => kept_attrs,
      };
      self.graph.compact_if_needed();
      let id = self.graph.alloc_ids(1)[0];
      self.graph.insert(id, vector);
      if self.slots.len() <= id {
         self.slots.resize_with(id + 1, || None);
      }
      self.slots[id] = Some(Slot {
         name: name.into(),
         attrs,
         raw: (self.params.quant == Quant::RaBitQ).then(|| vector.into()),
      });
      self.by_name.insert(name.into(), id as u32);
      if self.by_name.len() >= EXACT_BELOW && self.graph.is_flat() {
         self.promote_to_hnsw();
      }
      Ok(!existed)
   }

   pub fn remove(&mut self, name: &str) -> bool {
      let Some(id) = self.by_name.remove(name) else {
         return false;
      };
      if let Some(slot) = self.slots.get_mut(id as usize) {
         *slot = None;
      }
      self.graph.mark_deleted(id as usize);
      self.graph.compact_if_needed();
      true
   }

   pub fn vector(&self, name: &str) -> Option<Vec<f32>> {
      let id = *self.by_name.get(name)? as usize;
      self.vector_by_id(id)
   }

   fn vector_by_id(&self, id: usize) -> Option<Vec<f32>> {
      match self.slot(id)?.raw.as_ref() {
         Some(raw) => Some(raw.to_vec()),
         None => self.graph.vector_approx(id),
      }
   }

   pub fn attrs(&self, name: &str) -> Option<&Value> {
      let id = *self.by_name.get(name)? as usize;
      self.slot(id)?.attrs.as_deref()
   }

   /// Replaces attributes; false when the element does not exist.
   pub fn set_attrs(&mut self, name: &str, attrs: Option<Value>) -> bool {
      let Some(&id) = self.by_name.get(name) else {
         return false;
      };
      match self.slots.get_mut(id as usize).and_then(Option::as_mut) {
         Some(slot) => {
            slot.attrs = attrs.map(Box::new);
            true
         }
         None => false,
      }
   }

   pub fn names(&self) -> impl Iterator<Item = &str> {
      self.by_name.keys().map(|k| k.as_ref())
   }

   /// Up to `count` distinct random names.
   pub fn random_names(&self, count: usize) -> Vec<String> {
      use crate::storage::value::table::{random_below, shuffle_front};
      let live = self.len();
      if count.saturating_mul(3) > live || live * 4 < self.slots.len() {
         let mut names: Vec<&str> = self.names().collect();
         shuffle_front(&mut names, count);
         return names.into_iter().map(str::to_string).collect();
      }
      let mut picked = Vec::with_capacity(count);
      let mut seen = foldhash::HashSet::default();
      while picked.len() < count {
         let id = random_below(self.slots.len());
         if let Some(slot) = &self.slots[id]
            && seen.insert(id)
         {
            picked.push(slot.name.to_string());
         }
      }
      picked
   }

   /// Element names, attributes and exact vectors, for persistence.
   pub fn elements(&self) -> impl Iterator<Item = (&str, Option<&Value>, Vec<f32>)> + '_ {
      self.slots.iter().enumerate().filter_map(|(id, slot)| {
         let slot = slot.as_ref()?;
         Some((&*slot.name, slot.attrs.as_deref(), self.vector_by_id(id)?))
      })
   }

   /// A fresh, independent copy: the graph is rebuilt from exact vectors.
   pub fn deep_clone(&self) -> Self {
      let mut copy = Self::new(self.dims, self.params);
      for (name, attrs, vector) in self.elements() {
         let _ = copy.add(name, &vector, Some(attrs.cloned()));
      }
      copy
   }

   fn exact_distance(&self, a: &[f32], b: &[f32]) -> f32 {
      fyro_vector::distance::distance(self.params.metric, a, b)
   }

   /// Exact top-`k`, over `ids` or every element.
   fn nearest(&self, q: &[f32], k: usize, ids: Option<&[usize]>) -> Vec<(f32, usize)> {
      if self.params.quant == Quant::None {
         return match ids {
            Some(ids) => self.graph.brute_search_ids(q, k, ids),
            None => self.graph.exact_search(q, k),
         };
      }
      let score = |id: usize| Some((self.exact_distance(q, &self.vector_by_id(id)?), id));
      let mut out: Vec<(f32, usize)> = match ids {
         Some(ids) => ids.iter().copied().filter_map(score).collect(),
         None => (0..self.slots.len()).filter_map(score).collect(),
      };
      out.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
      out.truncate(k);
      out
   }

   fn allowed_ids(&self, filter: &Filter) -> Vec<usize> {
      self
         .slots
         .iter()
         .enumerate()
         .filter_map(|(id, slot)| {
            let attrs = slot.as_ref()?.attrs.as_deref()?;
            filter.matches(attrs).then_some(id)
         })
         .collect()
   }

   /// Re-scores approximate candidates when exact raw vectors are retained.
   fn rescore(&self, q: &[f32], mut cands: Vec<(f32, usize)>) -> Vec<(f32, usize)> {
      if self.params.quant == Quant::RaBitQ {
         for c in cands.iter_mut() {
            if let Some(v) = self.vector_by_id(c.1) {
               c.0 = self.exact_distance(q, &v);
            }
         }
      }
      cands.sort_by(|a, b| a.0.total_cmp(&b.0));
      cands
   }

   /// Best hits first, as `(distance, element id)`; see `element`.
   pub fn query(
      &self,
      q: &[f32],
      shape: &QueryShape,
      ef: usize,
      filter: Option<&Filter>,
   ) -> Result<Vec<(f32, usize)>, &'static str> {
      if q.len() != self.dims {
         return Err("ERR query vector dimension mismatch for this vector set");
      }
      if self.is_empty() {
         return Ok(Vec::new());
      }
      let ef = ef.max(1);
      let allowed = filter.map(|f| self.allowed_ids(f));
      let exact = self.len() < EXACT_BELOW;
      Ok(match shape {
         QueryShape::Knn { k } => {
            let few = allowed.as_ref().is_some_and(|ids| ids.len() < EXACT_BELOW);
            let mut hits = if exact || few {
               self.nearest(q, *k, allowed.as_deref())
            } else {
               let depth = self.graph.rerank_depth(*k, ef);
               let width = ef.max(depth);
               self.rescore(
                  q,
                  match &allowed {
                     Some(ids) => {
                        self
                           .graph
                           .search_in_set(q, depth, width, &IdSet::from_ids(ids), true)
                     }
                     None => self.graph.search(q, depth, width),
                  },
               )
            };
            hits.truncate(*k);
            hits
         }
         QueryShape::Range { radius, limit } => {
            let mut hits = if exact {
               self.nearest(q, self.len(), allowed.as_deref())
            } else {
               let set = allowed.as_deref().map(IdSet::from_ids);
               self.rescore(q, self.graph.range(q, *radius, ef, set.as_ref(), true))
            };
            hits.retain(|h| h.0 <= *radius);
            hits.truncate(*limit);
            hits
         }
      })
   }

   /// Name and attributes of a query hit.
   pub fn element(&self, id: usize) -> Option<(&str, Option<&Value>)> {
      let slot = self.slot(id)?;
      Some((&slot.name, slot.attrs.as_deref()))
   }

   /// Maps a graph distance to a similarity where larger is closer:
   /// cosine → `1 - d/2` in [0, 1]; L2 → `1 / (1 + d)`; IP → `-d`.
   pub fn similarity(&self, distance: f32) -> f64 {
      let d = distance as f64;
      match self.params.metric {
         DistanceMetric::Cosine => (1.0 - d / 2.0).clamp(0.0, 1.0),
         DistanceMetric::L2 => 1.0 / (1.0 + d),
         DistanceMetric::Ip => -d,
      }
   }

   pub fn quant_name(&self) -> &'static str {
      match self.params.quant {
         Quant::None => "f32",
         Quant::Int8 => "int8",
         Quant::RaBitQ => "rabitq",
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   fn core() -> VsetCore {
      let mut c = VsetCore::new(3, VsetParams::default());
      c.add(
         "x",
         &[1.0, 0.0, 0.0],
         Some(Some(serde_json::json!({"t": "a"}))),
      )
      .unwrap();
      c.add(
         "y",
         &[0.0, 1.0, 0.0],
         Some(Some(serde_json::json!({"t": "b"}))),
      )
      .unwrap();
      c.add("z", &[0.9, 0.1, 0.0], None).unwrap();
      c
   }

   #[test]
   fn knn_range_and_filters() {
      let c = core();
      let names = |shape: QueryShape, filter: Option<&Filter>| -> Vec<String> {
         let hits = c.query(&[1.0, 0.0, 0.0], &shape, 50, filter).unwrap();
         hits
            .iter()
            .map(|&(_, id)| c.element(id).unwrap().0.to_string())
            .collect()
      };
      assert_eq!(names(QueryShape::Knn { k: 2 }, None), ["x", "z"]);
      let f = Filter::parse(".t == 'b'").unwrap();
      assert_eq!(names(QueryShape::Knn { k: 3 }, Some(&f)), ["y"]);
      let near = QueryShape::Range {
         radius: 0.1,
         limit: 10,
      };
      assert_eq!(names(near, None).len(), 2);
   }

   #[test]
   fn exact_search_matches_a_plain_scan_for_every_metric_and_quantization() {
      let mut seed = 7u64;
      let mut next = || {
         seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
         (seed >> 40) as f32 / (1u32 << 23) as f32 - 1.0
      };
      for metric in [
         DistanceMetric::Cosine,
         DistanceMetric::L2,
         DistanceMetric::Ip,
      ] {
         for quant in [Quant::None, Quant::Int8, Quant::RaBitQ] {
            let params = VsetParams {
               metric,
               quant,
               ..Default::default()
            };
            let mut c = VsetCore::new(32, params);
            for i in 0..300 {
               let v: Vec<f32> = (0..32).map(|_| next()).collect();
               let attrs = serde_json::json!({"n": i % 3});
               c.add(&format!("e{i}"), &v, Some(Some(attrs))).unwrap();
            }
            for i in (0..300).step_by(7) {
               c.remove(&format!("e{i}"));
            }
            let q: Vec<f32> = (0..32).map(|_| next()).collect();
            let f = Filter::parse(".n == 1").unwrap();
            for filter in [None, Some(&f)] {
               let mut expected: Vec<(f32, usize)> = (0..c.slots.len())
                  .filter(|&id| {
                     let attrs = c.slot(id).and_then(|s| s.attrs.as_deref());
                     c.slot(id).is_some()
                        && filter.is_none_or(|f| attrs.is_some_and(|a| f.matches(a)))
                  })
                  .map(|id| (c.exact_distance(&q, &c.vector_by_id(id).unwrap()), id))
                  .collect();
               expected.sort_by(|a, b| a.0.total_cmp(&b.0));
               let hits = c
                  .query(&q, &QueryShape::Knn { k: 10 }, 100, filter)
                  .unwrap();
               assert_eq!(hits.len(), 10);
               for (hit, want) in hits.iter().zip(&expected) {
                  assert!(
                     (hit.0 - want.0).abs() < 1e-4,
                     "{metric:?} {quant:?}: {hit:?} vs {want:?}"
                  );
               }
            }
         }
      }
   }

   #[test]
   fn replace_keeps_attributes_and_remove_forgets() {
      let mut c = core();
      assert!(!c.add("x", &[0.0, 0.0, 1.0], None).unwrap());
      assert_eq!(c.attrs("x").unwrap()["t"], "a");
      assert!(c.remove("x"));
      assert!(!c.contains("x"));
      assert_eq!(c.len(), 2);
      let copy = c.deep_clone();
      assert_eq!(copy.len(), 2);
      assert!(c.add("bad", &[1.0], None).is_err());
   }
}
