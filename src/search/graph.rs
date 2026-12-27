use super::FxHashMap;
use super::IndexDef;
use super::SearchState;
use super::VectorAttrs;
use super::hooks::{DirtySet, Drained};
use crate::storage::store::Store;
use fyro_vector::hnsw::{GraphDump, HnswGraph};
use parking_lot::{Mutex, RwLock};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

type GraphSnapshot = Vec<(String, String, Vec<(usize, Arc<str>)>, Option<GraphDump>)>;

#[derive(Default)]
struct KeyMap {
   by_key: FxHashMap<Arc<str>, u32>,
   by_id: Vec<Option<Arc<str>>>,
   len: usize,
}

impl KeyMap {
   fn insert(&mut self, key: Arc<str>, id: u32) {
      let i = id as usize;
      if self.by_id.len() <= i {
         self.by_id.resize(i + 1, None);
      }
      if self.by_id[i].replace(Arc::clone(&key)).is_none() {
         self.len += 1;
      }
      self.by_key.insert(key, id);
   }

   fn remove(&mut self, key: &str) -> Option<u32> {
      let id = self.by_key.remove(key)?;
      if let Some(slot) = self.by_id.get_mut(id as usize)
         && slot.take().is_some()
      {
         self.len -= 1;
      }
      Some(id)
   }
}

static EPOCHS: AtomicU64 = AtomicU64::new(1);

fn next_epoch() -> u64 {
   EPOCHS.fetch_add(1, Ordering::Relaxed)
}

pub struct GraphEntry {
   pub graph: Arc<HnswGraph>,
   keys: RwLock<KeyMap>,
   apply: Mutex<()>,
   /// Changes whenever the key map does: caches derived from it (the
   /// filter index's doc→vector-id table) compare against this.
   epoch: AtomicU64,
   /// HNSW edges are built (search via traversal); false for FLAT, whose
   /// contiguous vectors are queried by exact scan.
   linked: bool,
   /// A build is still linking: the vectors are all there, but a traversal
   /// would miss some.
   linking: AtomicBool,
}

impl GraphEntry {
   fn new(graph: Arc<HnswGraph>, linked: bool) -> Self {
      Self {
         graph,
         keys: RwLock::new(KeyMap::default()),
         apply: Mutex::new(()),
         epoch: next_epoch().into(),
         linked,
         linking: false.into(),
      }
   }

   pub fn epoch(&self) -> u64 {
      self.epoch.load(Ordering::Acquire)
   }

   fn bump(&self) {
      self.epoch.store(next_epoch(), Ordering::Release);
   }

   /// Vector ids for a sequence of keys under one lock (`u32::MAX` = the
   /// key has no vector in this index).
   pub fn ids_for_keys<'a>(&self, keys: impl Iterator<Item = Option<&'a str>>) -> Vec<u32> {
      let km = self.keys.read();
      keys
         .map(|k| {
            k.and_then(|k| km.by_key.get(k).copied())
               .unwrap_or(u32::MAX)
         })
         .collect()
   }

   pub fn key_for_id(&self, id: usize) -> Option<Arc<str>> {
      self.keys.read().by_id.get(id).and_then(|k| k.clone())
   }

   pub fn id_for_key(&self, key: &str) -> Option<usize> {
      self.keys.read().by_key.get(key).map(|&i| i as usize)
   }

   pub fn len(&self) -> usize {
      self.keys.read().len
   }

   pub fn is_empty(&self) -> bool {
      self.len() == 0
   }

   /// Whether to search by traversal, and not by exact scan.
   pub fn is_linked(&self) -> bool {
      self.linked && !self.linking.load(Ordering::Acquire)
   }

   /// The nearest candidates: by traversal, or by exact scan until it is linked.
   pub fn nearest(&self, q: &[f32], depth: usize, ef: usize) -> Vec<(f32, usize)> {
      if self.is_linked() {
         self.graph.search(q, depth, ef.max(depth))
      } else {
         self.graph.brute_search(q, depth)
      }
   }

   /// (id, key) of every indexed document, for persistence.
   pub fn keys_by_id(&self) -> Vec<(usize, Arc<str>)> {
      let km = self.keys.read();
      km.by_id
         .iter()
         .enumerate()
         .filter_map(|(i, k)| k.clone().map(|k| (i, k)))
         .collect()
   }
}

/// The indexable vector of `key`, if it currently has one.
pub fn doc_vector(
   store: &Store,
   def: &IndexDef,
   field: &str,
   attrs: &VectorAttrs,
   key: &str,
) -> Option<Vec<f32>> {
   with_doc_vector(store, def, field, attrs, key, <[f32]>::to_vec)
}

pub(crate) fn with_doc_vector<R>(
   store: &Store,
   def: &IndexDef,
   field: &str,
   attrs: &VectorAttrs,
   key: &str,
   visit: impl FnOnce(&[f32]) -> R,
) -> Option<R> {
   if !def.matches_key(key) {
      return None;
   }
   store.data.read_consistent(key, |val| {
      if val.is_expired() {
         return None;
      }
      let h = crate::storage::value::FyroDB::as_hash(&val.value)?;
      attrs.with_f32_slice(h.get(field)?.as_bytes(), visit)
   })?
}

fn new_graph(attrs: &VectorAttrs) -> Arc<HnswGraph> {
   if attrs.algorithm == "FLAT" {
      return Arc::new(HnswGraph::new_flat(attrs.metric, attrs.dims));
   }
   let quant = if attrs.algorithm == "HNSW" {
      attrs.quant
   } else {
      fyro_vector::Quant::None
   };
   Arc::new(HnswGraph::with_quant(
      attrs.metric,
      attrs.dims,
      attrs.m,
      attrs.ef_construction,
      quant,
   ))
}

/// RaBitQ codebook training sample size (every n-th vector of the scan).
const TRAIN_SAMPLE: usize = 16_384;
const PREPARE_BYTES: usize = 2 * 1024 * 1024;

fn prepare_vectors(graph: &HnswGraph, vectors: &mut Vec<(usize, Vec<f32>)>) {
   let items: Vec<_> = vectors.iter().map(|(id, v)| (*id, v.as_slice())).collect();
   graph.prepare_batch(&items);
   vectors.clear();
}

/// Full build: scan keyspace preparing vectors, then parallel link on the pool,
/// publishing the entry in between, for exact scans meanwhile.
fn build_graph_entry(
   ss: &SearchState,
   store: &Store,
   def: &IndexDef,
   field: &str,
   attrs: &VectorAttrs,
   publish: &dyn Fn(&Arc<GraphEntry>),
) -> Arc<GraphEntry> {
   let linked = attrs.algorithm == "HNSW";
   let graph = new_graph(attrs);
   let entry = Arc::new(GraphEntry::new(Arc::clone(&graph), linked));
   // Before scanning: a write landing mid-scan is marked again and applied after publish.
   // A build outlived by its index must not reset its successor's marks.
   if let Some(d) = ss.vector_dirty(&def.name, field)
      && std::ptr::eq(&*d.def, def)
   {
      d.vectors[field].reset();
   }
   let indexable = |k: &str, val: &crate::storage::value::StoreValue| -> Option<Vec<f32>> {
      if val.is_expired() || !def.matches_key(k) {
         return None;
      }
      let h = crate::storage::value::FyroDB::as_hash(&val.value)?;
      attrs.decode(h.get(field)?.as_bytes())
   };
   // Count first so the arena is sized exactly, then prepare vectors in the
   // second scan without buffering everything.
   let mut expected = 0usize;
   store.data.for_each(|k, val| {
      if !val.is_expired()
         && def.matches_key(k)
         && crate::storage::value::FyroDB::as_hash(&val.value)
            .and_then(|h| h.get(field))
            .is_some_and(|b| b.as_bytes().len() == attrs.blob_len())
      {
         expected += 1;
      }
   });
   graph.reserve(expected);
   if graph.quant() == fyro_vector::Quant::RaBitQ {
      let stride = expected.div_ceil(TRAIN_SAMPLE).max(1);
      let mut sample = Vec::with_capacity(expected.min(TRAIN_SAMPLE));
      let mut seen = 0usize;
      store.data.for_each(|k, val| {
         if let Some(v) = indexable(k, val) {
            if seen.is_multiple_of(stride) {
               sample.push(v);
            }
            seen += 1;
         }
      });
      graph.train(&sample);
   }
   {
      let mut km = entry.keys.write();
      let batch = (PREPARE_BYTES / (attrs.dims * size_of::<f32>())).clamp(1, 4096);
      let mut vecs: Vec<(usize, Vec<f32>)> = Vec::with_capacity(expected.min(batch));
      let mut next = 0usize;
      store.data.for_each(|k, val| {
         if let Some(v) = indexable(k, val) {
            km.insert(k.into(), next as u32);
            vecs.push((next, v));
            next += 1;
            if vecs.len() == batch {
               prepare_vectors(&graph, &mut vecs);
            }
         }
      });
      prepare_vectors(&graph, &mut vecs);
   }
   if !linked {
      rust_zmalloc::purge();
      return entry;
   }
   let ids: Vec<usize> = (0..graph.node_count()).collect();
   entry.linking.store(true, Ordering::Release);
   publish(&entry);
   graph.build_links(&ids, fyro_vector::pool::global().threads(), &mut |_| {});
   entry.linking.store(false, Ordering::Release);
   if ids.len() < REORDER_MIN {
      rust_zmalloc::purge();
      return entry;
   }
   let (reordered, map) = graph.reordered();
   let out = Arc::new(GraphEntry::new(Arc::new(reordered), linked));
   {
      let old = entry.keys.read();
      let mut km = out.keys.write();
      for (id, key) in old.by_id.iter().enumerate() {
         if let Some(k) = key
            && let Some(&new) = map.get(id).filter(|&&n| n != u32::MAX)
         {
            km.insert(Arc::clone(k), new);
         }
      }
   }
   drop(entry);
   drop(graph);
   rust_zmalloc::purge();
   out
}

const REORDER_MIN: usize = 10_000;

impl SearchState {
   pub(super) fn vector_dirty(
      &self,
      index: &str,
      field: &str,
   ) -> Option<Arc<super::hooks::IndexDirty>> {
      self
         .hooks
         .get(index)
         .filter(|d| d.vectors.contains_key(field))
   }

   /// Current vector index for (index, field), applying pending writes.
   /// Returns None if no index is usable yet (caller scans keyspace directly).
   pub fn vector_index_entry(
      &self,
      store: &Arc<Store>,
      def: &Arc<IndexDef>,
      field: &str,
   ) -> Option<Arc<GraphEntry>> {
      let attrs = def.field(field).and_then(|f| f.vector.as_ref())?.clone();
      let key = (def.name.clone(), field.to_string());
      let dirty = self.vector_dirty(&def.name, field)?;
      let dirty_set: &DirtySet = &dirty.vectors[field];
      loop {
         // Read before the entry: whoever emptied the set either applied the
         // keys to this entry or has registered a build by now.
         let clean = dirty_set.is_clean();
         let (existing, building) = {
            let graphs = self.graphs.read();
            let building = self.building.lock().contains_key(&key);
            (graphs.get(&key).cloned(), building)
         };
         if building {
            // Writes since the build began are in neither graph.
            return existing.filter(|_| clean);
         }
         let Some(entry) = existing else {
            self.spawn_build(store, def, field, &attrs);
            return None;
         };
         // Fast path: no pending writes — skip the apply lock entirely.
         if clean && !entry.apply.is_locked() {
            return Some(entry);
         }
         let _apply = entry.apply.lock();
         match self.drain_for(&key, &entry, dirty_set) {
            None => continue,
            Some(Drained::Rebuild) => {
               drop(_apply);
               self.spawn_build(store, def, field, &attrs);
               return None;
            }
            Some(Drained::Keys(keys)) => {
               if !keys.is_empty() {
                  apply_keys(store, def, field, &attrs, &entry, keys);
               }
               drop(_apply);
               return Some(entry);
            }
         }
      }
   }

   /// Takes the pending writes to apply them to `entry`. None when a build has replaced
   /// it or is about to: keys drained into the old graph would be missing in the new one.
   fn drain_for(
      &self,
      key: &(String, String),
      entry: &Arc<GraphEntry>,
      dirty: &DirtySet,
   ) -> Option<Drained> {
      let graphs = self.graphs.read();
      let building = self.building.lock();
      let current = graphs.get(key).is_some_and(|e| Arc::ptr_eq(e, entry));
      (current && !building.contains_key(key)).then(|| dirty.drain())
   }

   /// Kick one background full build per (index, field) if none is
   /// running. Low priority on the vector pool: queries go first.
   pub fn spawn_build(
      &self,
      store: &Arc<Store>,
      def: &Arc<IndexDef>,
      field: &str,
      attrs: &VectorAttrs,
   ) {
      let key = (def.name.clone(), field.to_string());
      {
         let mut graphs = self.graphs.write();
         let mut building = self.building.lock();
         if building.contains_key(&key) {
            return;
         }
         building.insert(key.clone(), Arc::clone(def));
         // A stale graph must not answer while its rebuild runs; queries use
         // the exact scan until the builder has all vectors.
         graphs.remove(&key);
      }
      let store = Arc::clone(store);
      let def = Arc::clone(def);
      let field_o = field.to_string();
      let attrs = attrs.clone();
      fyro_vector::pool::global().spawn_low(move || {
         let ss = store.search_state();
         // Publish only if the index still exists with the same definition
         // to avoid resurrecting a stale graph after DROPINDEX / re-CREATE.
         let publish = |e: &Arc<GraphEntry>, last: bool| {
            let current = ss.def_arc(&key.0).is_some_and(|d| Arc::ptr_eq(&d, &def));
            let mut graphs = ss.graphs.write();
            let mut building = ss.building.lock();
            if !building.get(&key).is_some_and(|d| Arc::ptr_eq(d, &def)) {
               return;
            }
            if current {
               graphs.insert(key.clone(), Arc::clone(e));
            }
            if last {
               building.remove(&key);
            }
         };
         let partial = |e: &Arc<GraphEntry>| publish(e, false);
         let entry = build_graph_entry(ss, &store, &def, &field_o, &attrs, &partial);
         publish(&entry, true);
      });
   }

   pub fn prefetch_build(&self, store: &Arc<Store>, def: &Arc<IndexDef>) {
      self.start_background_apply(store);
      for f in &def.fields {
         if let Some(v) = &f.vector {
            self.spawn_build(store, def, &f.name, v);
         }
      }
   }

   /// After a snapshot load: build every vector field that was not
   /// restored from its persisted graph.
   pub fn rebuild_missing(&self, store: &Arc<Store>) {
      self.start_background_apply(store);
      for name in self.list_names() {
         let Some(def) = self.def_arc(&name) else {
            continue;
         };
         for f in &def.fields {
            let Some(v) = &f.vector else { continue };
            let key = (def.name.clone(), f.name.clone());
            if !self.graphs.read().contains_key(&key) {
               self.spawn_build(store, &def, &f.name, v);
            }
         }
      }
   }

   pub fn restore_graph(
      &self,
      store: &Store,
      index: &str,
      field: &str,
      mut nodes: Vec<(String, u32, u8, Vec<Vec<u32>>)>,
      entry_id: Option<u32>,
      centroids: Vec<Vec<f32>>,
   ) -> bool {
      let Some(def) = self.def_arc(index) else {
         return false;
      };
      let Some(attrs) = def.field(field).and_then(|f| f.vector.clone()) else {
         return false;
      };
      let max_id = nodes.iter().map(|n| n.1 as usize + 1).max().unwrap_or(0);
      // Ids size the arena: too sparse (or damaged), or with no document of this
      // dimension, the graph is built anew instead.
      let sparse = max_id > nodes.len().saturating_mul(8).saturating_add(1024);
      let known = |(key, ..): &(String, u32, u8, Vec<Vec<u32>>)| {
         doc_vector(store, &def, field, &attrs, key).is_some()
      };
      if sparse || !nodes.is_empty() && !nodes.iter().any(known) {
         return false;
      }
      let graph = new_graph(&attrs);
      let linked = attrs.algorithm == "HNSW";
      let e = Arc::new(GraphEntry::new(Arc::clone(&graph), linked));
      graph.reserve(max_id);
      graph.set_centroids(centroids);
      graph.grow_to(max_id);
      {
         let mut km = e.keys.write();
         for (key, id, level, links) in &mut nodes {
            let Some(v) = doc_vector(store, &def, field, &attrs, key) else {
               continue;
            };
            if km.by_key.contains_key(key.as_str()) {
               continue;
            }
            if linked {
               for list in links.iter_mut() {
                  list.retain(|&e| (e as usize) < max_id);
               }
               graph.restore_node(*id as usize, &v, *level as usize, links);
            } else {
               graph.prepare(*id as usize, &v);
            }
            km.insert(key.as_str().into(), *id);
         }
      }
      if linked {
         graph.restore_entry(entry_id.map(|i| i as usize));
         let keys = std::cell::OnceCell::<FxHashMap<u32, &str>>::new();
         let vector = |id| {
            let keys = keys.get_or_init(|| nodes.iter().map(|n| (n.1, n.0.as_str())).collect());
            doc_vector(store, &def, field, &attrs, keys.get(&id)?)
         };
         let relinked = graph.relink_unreachable(vector);
         if relinked != 0 {
            eprintln!(
               "[search] {index}.{field}: {relinked} documents could not be found, and can be now"
            );
         }
      }
      if let Some(d) = self.vector_dirty(index, field) {
         d.vectors[field].reset();
      }
      self
         .graphs
         .write()
         .insert((index.to_string(), field.to_string()), e);
      true
   }

   /// Persistable view of settled vector indexes: (index, field, id->key, dump).
   /// Entries still building are skipped and rebuilt on load.
   pub fn graphs_for_snapshot(&self) -> GraphSnapshot {
      let graphs: Vec<((String, String), Arc<GraphEntry>)> = self
         .graphs
         .read()
         .iter()
         .map(|(k, v)| (k.clone(), Arc::clone(v)))
         .collect();
      let building = self.building.lock().clone();
      graphs
         .into_iter()
         .filter(|(k, _)| !building.contains_key(k))
         .map(|((index, field), e)| {
            let dump = e.is_linked().then(|| e.graph.dump());
            (index, field, e.keys_by_id(), dump)
         })
         .collect()
   }

   pub(super) fn drop_graphs(&self, index: &str) {
      {
         let mut graphs = self.graphs.write();
         graphs.retain(|(name, _), _| name != index);
         self.building.lock().retain(|(name, _), _| name != index);
      }
      self.filters.lock().remove(index);
   }

   pub fn hnsw_entry(&self, index: &str, field: &str) -> Option<Arc<GraphEntry>> {
      self
         .graphs
         .read()
         .iter()
         .find(|((k_idx, k_fld), _)| k_idx.as_str() == index && k_fld.as_str() == field)
         .map(|(_, v)| Arc::clone(v))
   }

   /// RediSearch `indexing` / `percent_indexed`: true while any vector field
   /// has pending work, reporting the minimum indexed document ratio.
   pub fn index_progress(&self, def: &IndexDef, num_docs: u64) -> (bool, f64) {
      let mut indexing = false;
      let mut percent: f64 = 1.0;
      for f in def.fields.iter().filter(|f| f.vector.is_some()) {
         let key = (def.name.clone(), f.name.clone());
         let entry = self.graphs.read().get(&key).cloned();
         let dirty = self.vector_dirty(&def.name, &f.name);
         let pending = dirty.is_some_and(|d| !d.vectors[&f.name].is_clean());
         let applying = entry.as_ref().is_some_and(|e| {
            e.apply.is_locked() || (e.linked && e.graph.linked_len() < e.graph.len())
         });
         if !self.building.lock().contains_key(&key) && !pending && !applying {
            continue;
         }
         indexing = true;
         let done = entry.map_or(0, |e| {
            if e.linked {
               e.graph.linked_len()
            } else {
               e.graph.len()
            }
         });
         let p = if num_docs == 0 {
            0.0
         } else {
            done as f64 / num_docs as f64
         };
         percent = percent.min(p.min(1.0));
      }
      (indexing, if indexing { percent } else { 1.0 })
   }

   /// True when `index` has at least one settled HNSW graph with no
   /// pending dirty keys — safe and cheap to query inline on the worker.
   pub fn hnsw_graph_is_clean(&self, index: &str) -> bool {
      let Some(def) = self.def_arc(index) else {
         return false;
      };
      let graphs = self.graphs.read();
      let building = self.building.lock();
      for f in def
         .fields
         .iter()
         .filter(|f| f.vector.as_ref().is_some_and(|v| v.algorithm == "HNSW"))
      {
         let key = (def.name.clone(), f.name.clone());
         if building.contains_key(&key) {
            return false;
         }
         let Some(entry) = graphs.get(&key) else {
            return false;
         };
         if !entry.is_linked() || entry.apply.is_locked() {
            return false;
         }
         if let Some(dirty) = self.vector_dirty(&def.name, &f.name)
            && !dirty.vectors[&f.name].is_clean()
         {
            return false;
         }
      }
      true
   }

   /// Periodic background task draining dirty keys for all vector indexes
   /// every 50ms, offloading write applications from the query path.
   pub fn start_background_apply(&self, store: &Arc<Store>) {
      if self.bg_apply_running.swap(true, Ordering::AcqRel) {
         return;
      }
      let store = Arc::clone(store);
      std::thread::Builder::new()
         .name("bg-apply".into())
         .spawn(move || {
            loop {
               std::thread::sleep(std::time::Duration::from_millis(50));
               let ss = store.search_state();
               ss.apply_pending_dirty(&store);
            }
         })
         .ok();
   }

   fn apply_pending_dirty(&self, store: &Arc<Store>) {
      let entries: Vec<((String, String), Arc<GraphEntry>)> = self
         .graphs
         .read()
         .iter()
         .map(|(k, v)| (k.clone(), Arc::clone(v)))
         .collect();
      for ((index, field), entry) in entries {
         let Some(dirty) = self.vector_dirty(&index, &field) else {
            continue;
         };
         let dirty_set = &dirty.vectors[&field];
         if dirty_set.is_clean() {
            continue;
         }
         let Some(_apply) = entry.apply.try_lock() else {
            continue;
         };
         let Some(def) = self.def_arc(&index) else {
            continue;
         };
         let Some(attrs) = def.field(&field).and_then(|f| f.vector.clone()) else {
            continue;
         };
         match self.drain_for(&(index, field.clone()), &entry, dirty_set) {
            None => {}
            Some(Drained::Rebuild) => {
               drop(_apply);
               self.spawn_build(store, &def, &field, &attrs);
            }
            Some(Drained::Keys(keys)) => {
               apply_keys(store, &def, &field, &attrs, &entry, keys);
            }
         }
      }
   }

   pub fn invalidate_graphs(&self) {
      self.graphs.write().clear();
      self.filters.lock().clear();
   }
}

/// Updates `entry` for written `keys`: unchanged vectors are skipped, modified
/// or removed nodes are tombstoned, and new nodes link in parallel.
fn apply_keys(
   store: &Store,
   def: &IndexDef,
   field: &str,
   attrs: &VectorAttrs,
   entry: &GraphEntry,
   keys: Vec<Arc<str>>,
) {
   let graph = &entry.graph;
   let mut adds: Vec<(Arc<str>, Vec<f32>)> = Vec::new();
   {
      let mut km = entry.keys.write();
      for key in keys {
         let current = doc_vector(store, def, field, attrs, &key);
         let old = km.by_key.get(&*key).copied();
         match (old, current) {
            (Some(id), Some(v)) if graph.vector_matches(id as usize, &v) => {}
            (old, current) => {
               if let Some(id) = old {
                  graph.mark_deleted(id as usize);
                  km.remove(&key);
                  entry.bump();
               }
               if let Some(v) = current {
                  adds.push((key, v));
               }
            }
         }
      }
   }
   if entry.linked {
      // Unlink tombstones before handing their ids out again.
      graph.compact_if_needed();
   }
   if adds.is_empty() {
      return;
   }
   let ids = graph.alloc_ids(adds.len());
   let items: Vec<(usize, &[f32])> = adds
      .iter()
      .zip(&ids)
      .map(|((_, v), &id)| (id, v.as_slice()))
      .collect();
   graph.prepare_batch(&items);
   if entry.linked {
      graph.build_links(&ids, fyro_vector::pool::global().threads(), &mut |_| {});
   }
   let mut km = entry.keys.write();
   for ((k, _), &id) in adds.into_iter().zip(&ids) {
      km.insert(k, id as u32);
   }
   drop(km);
   entry.bump();
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::search::{StorageKind, parse_field_defs};
   use std::sync::mpsc;
   use std::time::Duration;

   fn create_ready(store: &Store, fields: Vec<crate::search::FieldDef>) {
      store
         .search
         .create(IndexDef {
            name: "ready".into(),
            prefixes: vec![],
            storage: StorageKind::Hash,
            fields,
            created_at_ms: 0,
            num_docs: 0.into(),
         })
         .unwrap();
   }

   fn fixture(algorithm: &'static str) -> (Arc<Store>, Arc<IndexDef>, Arc<GraphEntry>) {
      let store = Arc::new(Store::new());
      create_ready(
         &store,
         parse_field_defs(&[
            "vec",
            "VECTOR",
            algorithm,
            "6",
            "TYPE",
            "FLOAT32",
            "DIM",
            "2",
            "DISTANCE_METRIC",
            "L2",
         ])
         .unwrap(),
      );
      let def = store.search.def_arc("ready").unwrap();
      let attrs = def.field("vec").unwrap().vector.as_ref().unwrap();
      let entry = Arc::new(GraphEntry::new(new_graph(attrs), algorithm == "HNSW"));
      store
         .search
         .graphs
         .write()
         .insert(("ready".into(), "vec".into()), Arc::clone(&entry));
      (store, def, entry)
   }

   #[test]
   fn bounded_vector_build_keeps_every_document_and_borrows_stored_floats() {
      let (store, def, _) = fixture("FLAT");
      let attrs = def.field("vec").unwrap().vector.as_ref().unwrap();
      for i in 0..5000 {
         let blob = [i as f32, 1.0].map(f32::to_le_bytes).concat();
         store
            .hset_bytes(&format!("doc:{i}"), &[("vec", &blob)])
            .unwrap();
      }
      let entry = build_graph_entry(&store.search, &store, &def, "vec", attrs, &|_| {});
      assert_eq!(entry.len(), 5000);
      for i in [0, 4095, 4096, 4999] {
         let key = format!("doc:{i}");
         let id = entry.id_for_key(&key).unwrap();
         assert!(entry.graph.vector_matches(id, &[i as f32, 1.0]));
         let stored = store.data.get_ref(&key).unwrap();
         let bytes = stored
            .value
            .as_hash()
            .unwrap()
            .get("vec")
            .unwrap()
            .as_bytes();
         assert_eq!(
            with_doc_vector(&store, &def, "vec", attrs, &key, |v| v.as_ptr() as usize),
            Some(bytes.as_ptr() as usize)
         );
      }
   }

   #[test]
   fn progress_includes_dirty_and_drained_work() {
      let (store, def, entry) = fixture("HNSW");
      let dirty = store.search.vector_dirty("ready", "vec").unwrap();
      assert_eq!(store.search.index_progress(&def, 1), (false, 1.0));
      dirty.vectors["vec"].mark("doc");
      assert!(store.search.index_progress(&def, 1).0);
      let apply = entry.apply.lock();
      dirty.vectors["vec"].drain();
      assert!(dirty.vectors["vec"].is_clean());
      assert!(store.search.index_progress(&def, 1).0);
      assert!(!store.search.hnsw_graph_is_clean("ready"));
      drop(apply);
      assert_eq!(store.search.index_progress(&def, 1), (false, 1.0));
   }

   #[test]
   fn clean_query_waits_for_drained_apply() {
      let (store, def, entry) = fixture("HNSW");
      let apply = entry.apply.lock();
      let (started_tx, started_rx) = mpsc::channel();
      let (done_tx, done_rx) = mpsc::channel();
      let worker = std::thread::spawn(move || {
         started_tx.send(()).unwrap();
         let found = store.search.vector_index_entry(&store, &def, "vec");
         done_tx.send(found.is_some()).unwrap();
      });
      started_rx.recv_timeout(Duration::from_secs(2)).unwrap();
      assert!(matches!(
         done_rx.recv_timeout(Duration::from_millis(50)),
         Err(mpsc::RecvTimeoutError::Timeout)
      ));
      drop(apply);
      assert!(done_rx.recv_timeout(Duration::from_secs(2)).unwrap());
      worker.join().unwrap();
   }

   #[test]
   fn a_write_is_not_applied_to_a_graph_that_was_replaced_meanwhile() {
      let (store, def, old) = fixture("HNSW");
      let attrs = def.field("vec").unwrap().vector.as_ref().unwrap();
      let blob = [1.0f32, 2.0].map(f32::to_le_bytes).concat();
      store.hset_bytes("doc", &[("vec", &blob)]).unwrap();
      let apply = old.apply.lock();
      let query = {
         let (store, def) = (Arc::clone(&store), Arc::clone(&def));
         std::thread::spawn(move || store.search.vector_index_entry(&store, &def, "vec"))
      };
      std::thread::sleep(Duration::from_millis(50));
      // A build finishes while the query waits to apply the write.
      let new = Arc::new(GraphEntry::new(new_graph(attrs), true));
      store
         .search
         .graphs
         .write()
         .insert(("ready".into(), "vec".into()), Arc::clone(&new));
      drop(apply);
      let found = query.join().unwrap().unwrap();
      assert!(Arc::ptr_eq(&found, &new));
      assert!(new.id_for_key("doc").is_some());
   }

   #[test]
   fn a_build_of_a_dropped_index_leaves_its_successor_alone() {
      let (store, old, _) = fixture("HNSW");
      store.search.drop_index("ready").unwrap();
      create_ready(&store, old.fields.clone());
      let dirty = store.search.vector_dirty("ready", "vec").unwrap();
      dirty.vectors["vec"].mark("doc");
      let attrs = old.field("vec").unwrap().vector.as_ref().unwrap();
      build_graph_entry(&store.search, &store, &old, "vec", attrs, &|_| {});
      assert!(!dirty.vectors["vec"].is_clean());
   }

   #[test]
   fn progress_distinguishes_pending_hnsw_from_flat_vectors() {
      for algorithm in ["HNSW", "FLAT"] {
         let (store, def, entry) = fixture(algorithm);
         entry.graph.prepare_batch(&[(0, &[1.0, 2.0])]);
         assert_eq!(store.search.index_progress(&def, 1).0, algorithm == "HNSW");
      }
   }
}
