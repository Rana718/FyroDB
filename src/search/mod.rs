mod filter;
pub mod graph;
pub mod hooks;
pub mod query;
mod schema;

pub use filter::{FilterIndex, FilterRead, Resolved};
pub use fyro_vector::distance::{
   QueryDist, cosine_bytes, cosine_f32, distance, distance_bytes, ip_f32, l2_bytes, l2_f32,
};
pub use graph::GraphEntry;
pub use schema::{
   DistanceMetric, FieldDef, FieldType, IndexDef, MAX_DIMS, StorageKind, VectorAttrs,
   canonical_dtype, parse_field_defs,
};

use crate::storage::store::Store;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

pub const SEARCH_MODULE_VERSION: i64 = 20811;

/// RediSearch's default English stopwords: never indexed, dropped from queries.
pub const STOPWORDS: &[&str] = &[
   "a", "is", "the", "an", "and", "are", "as", "at", "be", "but", "by", "for", "if", "in", "into",
   "it", "no", "not", "of", "on", "or", "such", "that", "their", "then", "there", "these", "they",
   "this", "to", "was", "will", "with",
];

pub fn is_stopword(t: &str) -> bool {
   STOPWORDS.contains(&t)
}

/// Normalized query term (lowercase), or None for a stopword.
pub fn query_term(t: &str) -> Option<String> {
   let t = t.to_lowercase();
   (!is_stopword(&t)).then_some(t)
}

pub fn tokens(text: &str) -> impl Iterator<Item = String> + '_ {
   text
      .split(|c: char| !c.is_alphanumeric())
      .filter(|t| !t.is_empty())
      .map(|t| t.to_lowercase())
      .filter(|t| !is_stopword(t))
}

// Configures vector search pool threads and core pinning respecting worker/CPU limits.
pub fn configure_pool(workers: Option<usize>, cores: Option<Vec<usize>>) {
   let env_threads = std::env::var("FYRODB_SEARCH_THREADS")
      .or_else(|_| std::env::var("FYRODB_WORKERS"))
      .ok()
      .and_then(|v| v.parse::<usize>().ok())
      .filter(|&t| t > 0)
      .or(workers);

   let cores = cores.or_else(|| {
      std::env::var("FYRODB_SEARCH_CORES")
         .or_else(|_| std::env::var("FYRODB_WORKER_CORES"))
         .ok()
         .map(|v| crate::utils::affinity::parse_cpu_list(&v))
         .filter(|v| !v.is_empty())
   });

   let threads = env_threads
      .or_else(|| cores.as_ref().map(Vec::len))
      .unwrap_or_else(|| fyro_vector::pool::allowed_cores().len().max(1));
   fyro_vector::pool::configure(threads, cores);
}

#[derive(Default)]
struct IndexRegistry {
   by_name: FxHashMap<String, usize>,
   by_alias: FxHashMap<String, usize>,
   defs: Vec<Option<Arc<IndexDef>>>,
}

impl IndexRegistry {
   fn resolve(&self, name: &str) -> Option<usize> {
      let idx = self
         .by_name
         .get(name)
         .copied()
         .or_else(|| self.by_alias.get(name).copied())?;
      self.defs[idx].as_ref().map(|_| idx)
   }
}

type FxHashMap<K, V> = std::collections::HashMap<K, V, foldhash::fast::RandomState>;
type CursorRows = Vec<Vec<(String, Vec<u8>)>>;

pub struct SearchState {
   registry: Mutex<IndexRegistry>,
   version: AtomicU64,
   cursors: Mutex<CursorTable>,
   count_cache: parking_lot::RwLock<FxHashMap<String, (usize, u64)>>,
   graphs: parking_lot::RwLock<FxHashMap<(String, String), Arc<GraphEntry>>>,
   /// Per-index attribute postings, keyed by index name.
   filters: Mutex<FxHashMap<String, Arc<parking_lot::RwLock<FilterIndex>>>>,
   /// Serializes filter-index rebuilds (one scan per generation change).
   filter_build: Mutex<()>,
   /// (index, field) keys with a background builder in flight.
   building: Mutex<FxHashMap<(String, String), ()>>,
   /// Serializes delta applies across concurrent queries on stale entries.
   pub cursor_seq: AtomicU64,
   /// Dirty-key tracking fed by the keyspace write observer.
   pub(crate) hooks: Arc<hooks::SearchHooks>,
   /// Whether the background dirty-key applicator has been launched.
   bg_apply_running: AtomicBool,
}

/// Most live cursors one server keeps; a full table refuses new ones.
const MAX_CURSORS: usize = 1024;
/// Idle lifetime of a cursor that does not pass MAXIDLE (ms).
pub const DEFAULT_CURSOR_IDLE_MS: u64 = 300_000;

struct Cursor {
   /// Unread rows; a page pops the front, so paging never moves the tail.
   rows: std::collections::VecDeque<Vec<(String, Vec<u8>)>>,
   last_access: std::time::Instant,
   max_idle: std::time::Duration,
}

impl Cursor {
   fn expired(&self, now: std::time::Instant) -> bool {
      now.saturating_duration_since(self.last_access) >= self.max_idle
   }
}

#[derive(Default)]
struct CursorTable {
   cursors: FxHashMap<u64, Cursor>,
   /// Slots promised to queries that are still building their rows.
   reserved: usize,
}

impl CursorTable {
   fn full(&self) -> bool {
      self.cursors.len().saturating_add(self.reserved) >= MAX_CURSORS
   }

   /// Promises one slot to the caller; false when live cursors plus promises fill the table.
   fn reserve(&mut self) -> bool {
      if self.full() {
         self.evict_idle();
         if self.full() {
            return false;
         }
      }
      self.reserved += 1;
      true
   }

   fn put(&mut self, id: u64, rows: CursorRows, max_idle: std::time::Duration) -> bool {
      if self.full() && !self.cursors.contains_key(&id) {
         self.evict_idle();
         if self.full() {
            return false;
         }
      }
      self.insert(id, rows, max_idle);
      true
   }

   fn insert(&mut self, id: u64, rows: CursorRows, max_idle: std::time::Duration) {
      let last_access = std::time::Instant::now();
      self.cursors.insert(
         id,
         Cursor {
            rows: rows.into(),
            last_access,
            max_idle,
         },
      );
   }

   /// Up to `count` rows and the cursor to continue with (0 when drained).
   fn read(&mut self, id: u64, count: usize) -> Option<(CursorRows, u64)> {
      let cursor = self.cursors.get_mut(&id)?;
      let now = std::time::Instant::now();
      if cursor.expired(now) {
         self.cursors.remove(&id);
         return None;
      }
      let page: CursorRows = cursor.rows.drain(..count.min(cursor.rows.len())).collect();
      if cursor.rows.is_empty() {
         self.cursors.remove(&id);
         return Some((page, 0));
      }
      cursor.last_access = now;
      Some((page, id))
   }

   fn remove(&mut self, id: u64) -> bool {
      self
         .cursors
         .remove(&id)
         .is_some_and(|c| !c.expired(std::time::Instant::now()))
   }

   fn evict_idle(&mut self) {
      let now = std::time::Instant::now();
      self.cursors.retain(|_, c| !c.expired(now));
   }
}

/// A cursor slot promised to one query; dropping it gives the slot back.
pub struct CursorReservation<'a> {
   state: &'a SearchState,
}

impl CursorReservation<'_> {
   /// Spends the reservation on a cursor holding `rows`.
   pub fn put(self, id: u64, rows: CursorRows, max_idle_ms: u64) {
      let max_idle = std::time::Duration::from_millis(max_idle_ms);
      let mut table = self.state.cursors.lock();
      // The slot is converted in one critical section, so it is never visible as both.
      table.reserved = table.reserved.saturating_sub(1);
      table.insert(id, rows, max_idle);
      std::mem::forget(self);
   }
}

impl Drop for CursorReservation<'_> {
   fn drop(&mut self) {
      let mut table = self.state.cursors.lock();
      table.reserved = table.reserved.saturating_sub(1);
   }
}

impl Default for SearchState {
   fn default() -> Self {
      Self::new()
   }
}
impl SearchState {
   pub fn new() -> Self {
      Self {
         registry: Mutex::new(IndexRegistry::default()),
         version: AtomicU64::new(0),
         cursors: Mutex::new(CursorTable::default()),
         count_cache: parking_lot::RwLock::default(),
         graphs: parking_lot::RwLock::default(),
         filters: Mutex::default(),
         filter_build: Mutex::default(),
         building: Mutex::default(),
         cursor_seq: AtomicU64::new(1),
         hooks: Arc::default(),
         bg_apply_running: AtomicBool::new(false),
      }
   }

   pub fn version(&self) -> u64 {
      self.version.load(Ordering::Acquire)
   }

   pub fn create(&self, def: IndexDef) -> Result<(), &'static str> {
      let mut reg = self.registry.lock();
      if reg.by_name.contains_key(&def.name) {
         return Err("ERR Index with same name already exists");
      }
      let idx = reg.defs.len();
      let name = def.name.clone();
      let def = Arc::new(def);
      self.hooks.register(&def);
      reg.defs.push(Some(def));
      reg.by_name.insert(name, idx);
      self.version.fetch_add(1, Ordering::Release);
      Ok(())
   }

   pub fn cached_doc_count(
      &self,
      name: &str,
      map_len: usize,
      recompute: impl FnOnce() -> u64,
   ) -> u64 {
      if let Some(&(len, count)) = self.count_cache.read().get(name)
         && len == map_len
      {
         return count;
      }
      let count = recompute();
      self
         .count_cache
         .write()
         .insert(name.to_string(), (map_len, count));
      count
   }

   pub fn alter(&self, name: &str, fields: Vec<FieldDef>) -> Result<(), &'static str> {
      let mut reg = self.registry.lock();
      let idx = reg.resolve(name).ok_or("ERR Unknown index name")?;
      let old = reg.defs[idx].as_ref().unwrap();
      let mut def = IndexDef {
         name: old.name.clone(),
         prefixes: old.prefixes.clone(),
         storage: old.storage,
         fields: old.fields.clone(),
         created_at_ms: old.created_at_ms,
         num_docs: AtomicU64::new(0),
      };
      for f in fields {
         def.fields.retain(|e| e.name != f.name);
         def.fields.push(f);
      }
      let def = Arc::new(def);
      self.hooks.register(&def);
      reg.defs[idx] = Some(def);
      // Field changes can invalidate vector dims/metrics against built graphs.
      self.drop_graphs(name);
      self.version.fetch_add(1, Ordering::Release);
      Ok(())
   }

   pub fn alias_add(&self, alias: &str, target: &str, update: bool) -> Result<(), &'static str> {
      let mut reg = self.registry.lock();
      let idx = reg
         .resolve(target)
         .ok_or("ERR Unknown index name for alias")?;
      if reg.by_name.contains_key(alias) {
         return Err("ERR Alias is already an index name");
      }
      if !update && reg.by_alias.contains_key(alias) {
         return Err("ERR Alias already exists");
      }
      reg.by_alias.insert(alias.to_string(), idx);
      self.version.fetch_add(1, Ordering::Release);
      Ok(())
   }

   pub fn alias_del(&self, alias: &str) -> Result<(), &'static str> {
      let mut reg = self.registry.lock();
      if reg.by_alias.remove(alias).is_none() {
         return Err("ERR Unknown alias");
      }
      self.version.fetch_add(1, Ordering::Release);
      Ok(())
   }

   pub fn drop_index(&self, name: &str) -> Result<(), &'static str> {
      let mut reg = self.registry.lock();
      let idx = reg.resolve(name).ok_or("ERR Unknown index name")?;
      let def = reg.defs[idx].take().unwrap();
      reg.by_name.remove(&def.name);
      reg.by_alias.retain(|_, v| *v != idx);
      drop(reg);
      self.hooks.unregister(&def.name);
      self.count_cache.write().remove(name);
      self.drop_graphs(name);
      self.version.fetch_add(1, Ordering::Release);
      Ok(())
   }

   pub fn with_def<R>(&self, name: &str, f: impl FnOnce(&IndexDef) -> R) -> Option<R> {
      let reg = self.registry.lock();
      reg.resolve(name)
         .and_then(|i| reg.defs[i].as_ref().map(|d| f(d)))
   }

   pub fn exists(&self, name: &str) -> bool {
      let reg = self.registry.lock();
      reg.resolve(name).is_some()
   }

   pub fn list_names(&self) -> Vec<String> {
      let reg = self.registry.lock();
      reg.defs.iter().flatten().map(|d| d.name.clone()).collect()
   }

   pub fn alias_list(&self) -> Vec<String> {
      let reg = self.registry.lock();
      reg.by_alias.keys().cloned().collect()
   }

   pub fn cursor_create(&self) -> u64 {
      self.cursor_seq.fetch_add(1, Ordering::Relaxed)
   }

   /// False when the table is full of live cursors and `rows` was not kept.
   pub fn cursor_put(&self, id: u64, rows: CursorRows, max_idle_ms: u64) -> bool {
      if id == 0 {
         return true;
      }
      let max_idle = std::time::Duration::from_millis(max_idle_ms);
      self.cursors.lock().put(id, rows, max_idle)
   }

   /// Reserves one cursor slot before a query builds its rows, sweeping idle cursors when
   /// full. Live cursors plus outstanding reservations never exceed the cap, so concurrent
   /// queries cannot all be admitted into the last slot. `None` means the table is full and
   /// the query must not collect anything. The slot is released when the reservation is
   /// dropped or turned into a cursor with `CursorReservation::put`.
   pub fn cursor_reserve(&self) -> Option<CursorReservation<'_>> {
      // Built only after the table lock is released and only when a slot was granted:
      // dropping a reservation takes that lock and returns a slot.
      let granted = self.cursors.lock().reserve();
      if granted {
         Some(CursorReservation { state: self })
      } else {
         None
      }
   }

   /// Frees cursors whose idle time ran out, so an abandoned one does not wait for the next `put`.
   pub fn sweep_cursors(&self) {
      let mut cursors = self.cursors.lock();
      if !cursors.cursors.is_empty() {
         cursors.evict_idle();
      }
   }

   pub fn def_arc(&self, name: &str) -> Option<Arc<IndexDef>> {
      let reg = self.registry.lock();
      reg.resolve(name).and_then(|i| reg.defs[i].clone())
   }

   pub fn cursor_read(&self, id: u64, count: usize) -> Option<(CursorRows, u64)> {
      self.cursors.lock().read(id, count)
   }

   #[cfg(test)]
   fn cursor_count(&self) -> usize {
      self.cursors.lock().cursors.len()
   }

   pub fn cursor_del(&self, id: u64) -> bool {
      self.cursors.lock().remove(id)
   }
}

impl Store {
   pub fn search_state(&self) -> &SearchState {
      &self.search
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   fn one_row() -> CursorRows {
      vec![vec![(String::new(), vec![0u8; 64])]; 2]
   }

   #[test]
   fn full_table_refuses_new_cursors_and_idle_ones_are_swept() {
      let state = SearchState::new();
      for _ in 0..MAX_CURSORS {
         let id = state.cursor_create();
         assert!(state.cursor_put(id, one_row(), 1));
      }
      let live = state.cursor_create();
      std::thread::sleep(std::time::Duration::from_millis(5));
      assert!(
         state.cursor_put(live, one_row(), 60_000),
         "idle cursors make room"
      );
      assert_eq!(state.cursor_count(), 1);
      for _ in 1..MAX_CURSORS {
         assert!(state.cursor_put(state.cursor_create(), one_row(), 60_000));
      }
      assert!(!state.cursor_put(state.cursor_create(), one_row(), 60_000));
      let stale = state.cursor_create();
      state.cursors.lock().cursors.clear();
      assert!(state.cursor_put(stale, one_row(), 1));
      std::thread::sleep(std::time::Duration::from_millis(5));
      state.sweep_cursors();
      assert_eq!(state.cursor_count(), 0, "sweep frees without a later put");
      assert!(state.cursor_read(stale, 1).is_none());
   }

   #[test]
   fn reservations_never_exceed_the_cap_and_are_released() {
      let state = SearchState::new();
      for _ in 0..MAX_CURSORS - 2 {
         assert!(state.cursor_put(state.cursor_create(), one_row(), 60_000));
      }
      let barrier = std::sync::Barrier::new(8);
      let held: Vec<_> = std::thread::scope(|scope| {
         let handles: Vec<_> = (0..8)
            .map(|_| {
               scope.spawn(|| {
                  barrier.wait();
                  state.cursor_reserve()
               })
            })
            .collect();
         handles.into_iter().map(|h| h.join().unwrap()).collect()
      });
      assert_eq!(held.iter().flatten().count(), 2, "exactly the free slots");
      assert!(state.cursor_reserve().is_none());
      assert!(!state.cursor_put(state.cursor_create(), one_row(), 60_000));
      let mut held = held.into_iter().flatten();
      let (a, b) = (held.next().unwrap(), held.next().unwrap());
      drop(a);
      let again = state
         .cursor_reserve()
         .expect("a dropped reservation frees its slot");
      assert!(state.cursor_reserve().is_none());
      again.put(state.cursor_create(), one_row(), 60_000);
      assert!(
         state.cursor_reserve().is_none(),
         "a stored cursor keeps its slot"
      );
      b.put(state.cursor_create(), one_row(), 60_000);
      assert_eq!(state.cursor_count(), MAX_CURSORS);
      assert_eq!(state.cursors.lock().reserved, 0);
   }

   fn numbered(n: usize) -> CursorRows {
      (0..n)
         .map(|i| vec![(String::new(), i.to_le_bytes().to_vec())])
         .collect()
   }

   #[test]
   fn paging_returns_every_row_once_in_order() {
      let state = SearchState::new();
      let id = state.cursor_create();
      assert!(state.cursor_put(id, numbered(25), DEFAULT_CURSOR_IDLE_MS));
      let mut seen = Vec::new();
      let mut next = id;
      let mut pages = 0;
      while next != 0 {
         let (page, after) = state.cursor_read(next, 10).unwrap();
         assert!(page.len() <= 10);
         seen.extend(
            page
               .into_iter()
               .map(|r| usize::from_le_bytes(r[0].1[..].try_into().unwrap())),
         );
         next = after;
         pages += 1;
      }
      assert_eq!((pages, seen), (3, (0..25).collect::<Vec<_>>()));
      assert!(
         state.cursor_read(id, 10).is_none(),
         "an exhausted cursor is gone"
      );
   }

   /// `cargo test --release --lib paging_cost -- --ignored --nocapture`
   #[test]
   #[ignore]
   fn paging_cost() {
      let state = SearchState::new();
      let id = state.cursor_create();
      assert!(state.cursor_put(id, numbered(200_000), DEFAULT_CURSOR_IDLE_MS));
      let start = std::time::Instant::now();
      let mut next = id;
      let mut pages = 0;
      while next != 0 {
         next = state.cursor_read(next, 10).unwrap().1;
         pages += 1;
      }
      println!("{pages} pages of 10: {:?}", start.elapsed());
   }

   #[test]
   fn cursor_table_is_capped() {
      let state = SearchState::new();
      for _ in 0..5_000 {
         let id = state.cursor_create();
         let _ = state.cursor_put(id, one_row(), DEFAULT_CURSOR_IDLE_MS);
      }
      assert!(
         state.cursor_count() <= 1024,
         "cursor table holds {} cursors",
         state.cursor_count()
      );
   }

   #[test]
   fn parse_flat_vector_schema() {
      let schema = vec![
         "title",
         "TEXT",
         "embedding",
         "VECTOR",
         "FLAT",
         "6",
         "TYPE",
         "FLOAT32",
         "DIM",
         "4",
         "DISTANCE_METRIC",
         "COSINE",
      ];
      let fields = parse_field_defs(&schema).unwrap();
      assert_eq!(fields.len(), 2);
      assert_eq!(fields[1].field_type, FieldType::Vector);
      let v = fields[1].vector.as_ref().unwrap();
      assert_eq!(v.dims, 4);
      assert_eq!(v.metric, DistanceMetric::Cosine);
   }
}
