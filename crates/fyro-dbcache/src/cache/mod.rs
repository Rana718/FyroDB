mod catalog;
mod encoded;
mod inflight;
mod metrics;
#[cfg(test)]
mod publication_tests;
mod storage;
mod tracker;
pub(crate) mod util;

pub use catalog::CatalogSnapshot;
pub use encoded::EncodedResult;
pub use inflight::FillGuard;
pub use metrics::{CacheLimits, DbCacheMetrics};
pub use storage::{DbCacheStorage, MemoryStorage};
pub use tracker::TableCounters;
pub use util::{coarse_now_ms, mix64, now_ms};

use crate::query::{
   ParsedQuery, ParsedQueryCache, compute_fingerprint_with_params_base,
   compute_fingerprint_with_params_slice, make_cache_key, make_cache_key_inline,
};
use catalog::CatalogState;
use foldhash::fast::FixedState;
use inflight::{FILL_WAIT_MS, FillWait, INFLIGHT_SHARDS, InflightShard, inflight_shard_idx};
use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tracker::{
   ExternalSync, TableNames, TableTracker, canonical_table, index_key, index_prefix,
   table_from_marker,
};

const ENCODED_SHARDS: usize = 64;
const CATALOG_REFRESH_MIN_MS: u64 = 1_000;
const CATALOG_REFRESH_RETRY_MS: u64 = 5_000;
const PRUNE_INTERVAL_MS: u64 = 60_000;

type EncodedShard = RwLock<HashMap<String, Arc<EncodedResult>, FixedState>>;

#[derive(Clone)]
struct L1Entry {
   manager_id: usize,
   epoch: u64,
   fp: u64,
   entry: Arc<EncodedResult>,
}

struct L1Storage(std::cell::UnsafeCell<[Option<L1Entry>; 256]>);
unsafe impl Sync for L1Storage {}

thread_local! {
   static L1_CACHE: L1Storage = const { L1Storage(std::cell::UnsafeCell::new([const { None }; 256])) };
   static HIT_BATCH: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}

#[inline(always)]
fn record_hit(metrics: &DbCacheMetrics) {
   HIT_BATCH.with(|b| {
      let val = b.get() + 1;
      if val >= 64 {
         b.set(0);
         metrics.hits.fetch_add(64, Ordering::Relaxed);
      } else {
         b.set(val);
      }
   });
}

pub fn flush_hit_batches(metrics: &DbCacheMetrics) {
   HIT_BATCH.with(|b| {
      let val = b.replace(0);
      if val > 0 {
         metrics.hits.fetch_add(val as u64, Ordering::Relaxed);
      }
   });
}

pub struct DbCacheManager {
   storage: Arc<dyn DbCacheStorage>,
   tracker: RwLock<TableTracker>,
   encoded: Box<[EncodedShard]>,
   parsed: ParsedQueryCache,
   catalog: CatalogState,
   metrics: DbCacheMetrics,
   limits: CacheLimits,
   sync: ExternalSync,
   last_prune_ms: AtomicU64,
   inflight: Arc<Box<[InflightShard]>>,
   generation: AtomicU64,
   context_epoch: AtomicU64,
   #[cfg(test)]
   published: parking_lot::Mutex<Option<Box<dyn Fn() + Send>>>,
}

impl DbCacheManager {
   pub fn new(storage: Arc<dyn DbCacheStorage>) -> Self {
      Self::with_limits(storage, CacheLimits::default())
   }

   pub fn with_limits(storage: Arc<dyn DbCacheStorage>, limits: CacheLimits) -> Self {
      let mut encoded = Vec::with_capacity(ENCODED_SHARDS);
      for _ in 0..ENCODED_SHARDS {
         encoded.push(RwLock::new(HashMap::with_hasher(FixedState::with_seed(
            crate::keyed::table_seed(),
         ))));
      }
      let mut inflight_shards: Vec<InflightShard> = Vec::with_capacity(INFLIGHT_SHARDS);
      for _ in 0..INFLIGHT_SHARDS {
         inflight_shards.push(parking_lot::Mutex::new(HashMap::with_hasher(
            FixedState::with_seed(crate::keyed::table_seed()),
         )));
      }
      Self {
         storage,
         tracker: RwLock::new(TableTracker::default()),
         encoded: encoded.into_boxed_slice(),
         parsed: ParsedQueryCache::default(),
         catalog: CatalogState::new(),
         metrics: DbCacheMetrics::default(),
         limits,
         sync: ExternalSync::default(),
         last_prune_ms: AtomicU64::new(now_ms()),
         inflight: Arc::new(inflight_shards.into_boxed_slice()),
         generation: AtomicU64::new(1),
         context_epoch: AtomicU64::new(0),
         #[cfg(test)]
         published: parking_lot::Mutex::new(None),
      }
   }

   /// Runs `hook` inside the next reloads, once the new snapshot is visible.
   #[cfg(test)]
   fn on_catalog_published(&self, hook: impl Fn() + Send + 'static) {
      *self.published.lock() = Some(Box::new(hook));
   }

   pub fn limits(&self) -> CacheLimits {
      self.limits
   }

   pub fn metrics(&self) -> &DbCacheMetrics {
      &self.metrics
   }

   // Parses a statement at most once per process, regardless of client count.
   pub fn analyze(&self, sql: &str) -> Arc<ParsedQuery> {
      self.parsed.get_or_parse(sql)
   }

   // Prepared-statement fingerprint combining SQL text and bound values.
   pub fn analyze_bound(
      &self,
      sql: &str,
      params: &[Option<Vec<u8>>],
      param_formats: &[i16],
   ) -> (Arc<ParsedQuery>, u64) {
      let parsed = self.analyze(sql);
      if params.is_empty() {
         return (Arc::clone(&parsed), parsed.fingerprint);
      }
      let fingerprint =
         compute_fingerprint_with_params_base(parsed.fingerprint, params, param_formats);
      (parsed, fingerprint)
   }

   pub fn analyze_bound_slice(
      &self,
      sql: &str,
      params: &[Option<&[u8]>],
      param_formats: &[i16],
   ) -> (Arc<ParsedQuery>, u64) {
      let parsed = self.analyze(sql);
      if params.is_empty() {
         return (Arc::clone(&parsed), parsed.fingerprint);
      }
      let fingerprint =
         compute_fingerprint_with_params_slice(parsed.fingerprint, params, param_formats);
      (parsed, fingerprint)
   }

   pub fn parsed_cache_len(&self) -> usize {
      self.parsed.len()
   }

   pub fn catalog_generation(&self) -> u64 {
      self.catalog.generation.load(Ordering::Acquire)
   }

   /// Every change to what a fill is judged by (this, and installing a reload)
   /// happens under the tracker lock, which planning and accepting a fill take.
   pub fn mark_catalog_stale(&self) {
      let mut tracker = self.tracker.write();
      self.catalog.marks.fetch_add(1, Ordering::SeqCst);
      self.catalog.stale.store(true, Ordering::SeqCst);
      // Rejects every fill planned before this.
      tracker.raise_floor();
   }

   /// Which roles and settings sessions may have been probed under. A session
   /// or pooled connection from an earlier epoch is not who it was.
   pub fn context_epoch(&self) -> u64 {
      self.context_epoch.load(Ordering::Acquire)
   }

   /// A loaded catalog that no longer matches the database: view dependencies
   /// may be wrong, so nothing new is cached until it is reloaded.
   fn catalog_outdated(&self) -> bool {
      self.catalog.stale.load(Ordering::SeqCst)
         && self.catalog.generation.load(Ordering::Acquire) > 0
   }

   /// The list may have been expanded under a catalog that has since been
   /// replaced, with its versions captured after the replacement.
   fn catalog_covers(&self, tables: &[String]) -> bool {
      self
         .catalog
         .snapshot
         .read()
         .as_ref()
         .is_none_or(|snapshot| snapshot.covers(tables))
   }

   pub fn catalog_ready(&self) -> bool {
      self.catalog.snapshot.read().is_some()
   }

   pub fn catalog_refresh_due(&self) -> bool {
      let snapshot = self.catalog.snapshot.read();
      if snapshot.is_some() && !self.catalog.stale.load(Ordering::Acquire) {
         return false;
      }
      let min_interval = if snapshot.is_some() {
         CATALOG_REFRESH_MIN_MS
      } else {
         CATALOG_REFRESH_RETRY_MS
      };
      let elapsed = now_ms().saturating_sub(self.catalog.last_attempt_ms.load(Ordering::Relaxed));
      elapsed >= min_interval
   }

   pub fn try_begin_catalog_refresh(&self) -> bool {
      if !self.catalog_refresh_due() {
         return false;
      }
      if self
         .catalog
         .refreshing
         .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
         .is_err()
      {
         return false;
      }
      self
         .catalog
         .last_attempt_ms
         .store(now_ms(), Ordering::Relaxed);
      let marks = self.catalog.marks.load(Ordering::SeqCst);
      self.catalog.marks_at_refresh.store(marks, Ordering::SeqCst);
      true
   }

   pub fn install_catalog(&self, snapshot: CatalogSnapshot) {
      // Update the cheap atomic flag before installing the snapshot so any
      // concurrent is_cacheable() fast-path sees the correct value.
      if snapshot.has_volatile_views() {
         self
            .catalog
            .has_volatile_views
            .store(true, Ordering::Release);
      }
      let snapshot = Arc::new(snapshot);
      // Compared before the lock is taken: fills would wait on it.
      let compared = self.catalog.snapshot.read().clone();
      let unchanged = snapshot.same_dependencies(compared.as_deref());
      let dropped = {
         let mut tracker = self.tracker.write();
         let previous = self.catalog.snapshot.write().replace(Arc::clone(&snapshot));
         // A change seen after this reload began may not be in it, so it is
         // then never shown as current.
         let overtaken = self.catalog.refreshing.swap(false, Ordering::SeqCst)
            && self.catalog.marks.load(Ordering::SeqCst)
               != self.catalog.marks_at_refresh.load(Ordering::SeqCst);
         self.catalog.stale.store(overtaken, Ordering::SeqCst);
         self.catalog.generation.fetch_add(1, Ordering::AcqRel);
         #[cfg(test)]
         if let Some(hook) = self.published.lock().as_ref() {
            hook();
         }
         // Fills planned under the previous snapshot are rejected; entries
         // registered under definitions that changed are dropped as well.
         let replaced_the_compared =
            previous.as_ref().map(Arc::as_ptr) == compared.as_ref().map(Arc::as_ptr);
         if unchanged && replaced_the_compared {
            tracker.raise_floor();
            None
         } else {
            self.generation.fetch_add(1, Ordering::Release);
            Some(tracker.drain())
         }
      };
      if let Some(entries) = dropped {
         self.delete_entries(entries);
      }
      self
         .catalog
         .last_refresh_ms
         .store(now_ms(), Ordering::Relaxed);
   }

   pub fn catalog_refresh_failed(&self) {
      self.catalog.refreshing.store(false, Ordering::Release);
      self
         .catalog
         .last_attempt_ms
         .store(now_ms(), Ordering::Relaxed);
   }

   pub fn is_cacheable(&self, parsed: &ParsedQuery) -> bool {
      if !parsed.is_cacheable {
         return false;
      }
      // Fast path: catalog has no volatile views or user functions.
      if parsed.catalog_independent && !self.catalog.has_volatile_views.load(Ordering::Relaxed) {
         return true;
      }
      let snapshot = self.catalog.snapshot.read();
      match snapshot.as_ref() {
         Some(snapshot) if !self.catalog.stale.load(Ordering::Acquire) => {
            !parsed
               .functions
               .iter()
               .any(|name| snapshot.is_volatile(name))
               && !snapshot.references_volatile_view(&parsed.tables)
         }
         Some(_) => parsed.functions.is_empty(),
         None => true,
      }
   }

   /// What a result of `parsed` would be registered under: the tables it reads,
   /// expanded through views, and their versions. `None` if it must not be
   /// cached, or the session's identity is from an earlier `context_epoch`. All
   /// of it is read in one step: the catalog cannot be retired or replaced and
   /// the epoch cannot move meanwhile, and doing so afterwards moves the
   /// versions.
   pub fn plan_fill(
      &self,
      parsed: &ParsedQuery,
      context_epoch: u64,
   ) -> Option<(Vec<String>, Vec<u64>)> {
      let tracker = self.tracker.read();
      if context_epoch != self.context_epoch()
         || self.catalog_outdated()
         || !self.is_cacheable(parsed)
      {
         return None;
      }
      let tables = self.expanded_tables(parsed);
      if tables.is_empty() {
         return None;
      }
      let versions = tables.iter().map(|table| tracker.epoch(table)).collect();
      Some((tables, versions))
   }

   pub fn expanded_tables(&self, parsed: &ParsedQuery) -> Vec<String> {
      let snapshot = self.catalog.snapshot.read();
      match snapshot.as_ref() {
         Some(snapshot) => snapshot.expand(&parsed.tables),
         None => parsed.tables.clone(),
      }
   }

   #[inline(always)]
   fn encoded_shard_from_fp(&self, fingerprint: u64) -> &EncodedShard {
      &self.encoded[(fingerprint as usize) & (ENCODED_SHARDS - 1)]
   }

   fn encoded_shard(&self, key: &str) -> &EncodedShard {
      if key.len() >= 16
         && let Ok(fp) = u64::from_str_radix(&key[key.len() - 16..], 16)
      {
         return self.encoded_shard_from_fp(fp);
      }
      use std::hash::{BuildHasher, Hasher};
      let mut hasher = FixedState::with_seed(crate::keyed::table_seed()).build_hasher();
      hasher.write(key.as_bytes());
      &self.encoded[(hasher.finish() as usize) & (ENCODED_SHARDS - 1)]
   }

   pub fn cache_key(&self, prefix: &str, table: &str, fingerprint: u64) -> String {
      make_cache_key(prefix, table, fingerprint)
   }

   pub fn get_encoded(
      &self,
      prefix: &str,
      table: &str,
      fingerprint: u64,
   ) -> Option<Arc<EncodedResult>> {
      let mgr_id = self as *const _ as usize;
      let epoch = self.generation.load(Ordering::Relaxed);
      let idx = (fingerprint as usize) & 255;
      let is_local = self.storage.is_local();
      if is_local
         && let Some(cached) = L1_CACHE.with(|c| {
            let slot = unsafe { &*c.0.get() };
            if let Some(slot) = &slot[idx]
               && slot.manager_id == mgr_id
               && slot.epoch == epoch
               && slot.fp == fingerprint
            {
               let now = coarse_now_ms();
               if slot.entry.expires_at_ms == 0 || slot.entry.expires_at_ms >= now {
                  return Some(Arc::clone(&slot.entry));
               }
            }
            None
         })
      {
         record_hit(&self.metrics);
         return Some(cached);
      }

      // Stack-build the key — no heap allocation on the hot hit path.
      let mut buf = [0u8; 512];
      let inline_key = make_cache_key_inline(prefix, table, fingerprint, &mut buf);
      // Fall back to heap for unusually long prefix+table names (rare).
      let heap_key;
      let key: &str = if inline_key.is_empty() {
         heap_key = make_cache_key(prefix, table, fingerprint);
         &heap_key
      } else {
         inline_key
      };

      let shard = self.encoded_shard_from_fp(fingerprint);
      let entry = { shard.read().get(key).cloned() }?;
      let now = coarse_now_ms();
      if entry.expires_at_ms != 0 && entry.expires_at_ms < now {
         shard.write().remove(key);
         self.generation.fetch_add(1, Ordering::Release);
         return None;
      }
      if !self.storage.is_local() && !self.storage.exists(key) {
         shard.write().remove(key);
         self.generation.fetch_add(1, Ordering::Release);
         return None;
      }
      record_hit(&self.metrics);
      L1_CACHE.with(|c| unsafe {
         (*c.0.get())[idx] = Some(L1Entry {
            manager_id: mgr_id,
            epoch,
            fp: fingerprint,
            entry: Arc::clone(&entry),
         });
      });
      Some(entry)
   }

   pub fn get_cached_query(
      &self,
      prefix: &str,
      table: &str,
      fingerprint: u64,
   ) -> Option<Arc<crate::row::DbResultSet>> {
      if let Some(encoded) = self.get_encoded(prefix, table, fingerprint) {
         return Some(Arc::clone(&encoded.result));
      }
      let key = make_cache_key(prefix, table, fingerprint);
      let raw = self.storage.get(&key)?;
      let rs = crate::row::DbResultSet::from_json(&raw)?;
      Some(Arc::new(rs))
   }

   pub fn store_cached_query(
      &self,
      prefix: &str,
      tables: &[String],
      fingerprint: u64,
      result: &crate::row::DbResultSet,
      ttl_ms: u64,
   ) {
      self.store_cached_query_versioned(prefix, tables, fingerprint, result, ttl_ms, &[]);
   }

   pub fn table_versions(&self, tables: &[String]) -> Vec<u64> {
      let tracker = self.tracker.read();
      tables.iter().map(|table| tracker.epoch(table)).collect()
   }

   pub fn store_cached_query_versioned(
      &self,
      prefix: &str,
      tables: &[String],
      fingerprint: u64,
      result: &crate::row::DbResultSet,
      ttl_ms: u64,
      versions: &[u64],
   ) -> bool {
      self.store_cached_query_jittered(prefix, tables, fingerprint, result, ttl_ms, 0, versions)
   }

   #[allow(clippy::too_many_arguments)]
   pub fn store_cached_query_jittered(
      &self,
      prefix: &str,
      tables: &[String],
      fingerprint: u64,
      result: &crate::row::DbResultSet,
      ttl_ms: u64,
      jitter_pct: u64,
      versions: &[u64],
   ) -> bool {
      let primary_table = tables.first().map(|s| s.as_str()).unwrap_or("default");
      let key = make_cache_key(prefix, primary_table, fingerprint);
      let ttl_ms = util::jittered_ttl(ttl_ms, jitter_pct, fingerprint);
      if !versions.is_empty() {
         if self.catalog_outdated() {
            self.metrics.fill_races.fetch_add(1, Ordering::Relaxed);
            return false;
         }
         let tracker = self.tracker.read();
         for (table, version) in tables.iter().zip(versions) {
            if tracker.epoch(table) != *version {
               self.metrics.fill_races.fetch_add(1, Ordering::Relaxed);
               return false;
            }
         }
      }
      let json = result.to_json();
      let encoded = Arc::new(EncodedResult::from_result_set(result, ttl_ms));

      // Worked out before the lock. A replacement from here on moves the
      // versions, which are compared under it.
      let covered = versions.is_empty() || self.catalog_covers(tables);
      let mut tracker = self.tracker.write();
      if !versions.is_empty() {
         if self.catalog_outdated() || !covered {
            self.metrics.fill_races.fetch_add(1, Ordering::Relaxed);
            return false;
         }
         for (table, version) in tables.iter().zip(versions) {
            if tracker.epoch(table) != *version {
               self.metrics.fill_races.fetch_add(1, Ordering::Relaxed);
               return false;
            }
         }
      }

      self.storage.set(&key, &json, ttl_ms);
      let replaced = self
         .encoded_shard(&key)
         .write()
         .insert(key.clone(), encoded)
         .is_some();

      for table in tables {
         let marker = index_key(prefix, table, fingerprint);
         tracker.register(table, key.clone(), marker.clone());
         self.storage.set(&marker, &key, ttl_ms);
      }
      drop(tracker);

      self.metrics.fills.fetch_add(1, Ordering::Relaxed);
      if replaced {
         self.generation.fetch_add(1, Ordering::Release);
      }
      self.enforce_capacity(prefix);
      true
   }

   /// Promotes a persisted result to encoded cache, re-checking table versions
   /// and tracker under lock so concurrent invalidation cannot resurrect stale data.
   pub fn load_stored(
      &self,
      prefix: &str,
      tables: &[String],
      dependencies: &[String],
      fingerprint: u64,
   ) -> Option<Arc<crate::row::DbResultSet>> {
      let versions = self.table_versions(dependencies);
      for table in tables {
         let key = make_cache_key(prefix, table, fingerprint);
         let Some((raw, expires_at)) = self.storage.get_with_expiry(&key) else {
            continue;
         };
         let Some(result) = crate::row::DbResultSet::from_json(&raw) else {
            continue;
         };
         if expires_at != 0 && expires_at <= util::now_ms() {
            continue;
         }
         let result = Arc::new(result);
         let encoded = Arc::new(EncodedResult::from_shared(Arc::clone(&result), expires_at));
         let tracker = self.tracker.read();
         let current = tracker.contains_key(&key)
            && dependencies
               .iter()
               .zip(&versions)
               .all(|(table, version)| tracker.epoch(table) == *version);
         if !current {
            // Invalidated (or never tracked) since the read: what we read
            // may be stale, so report a miss and let the caller go upstream.
            drop(tracker);
            self.metrics.fill_races.fetch_add(1, Ordering::Relaxed);
            return None;
         }
         let replaced = self
            .encoded_shard(&key)
            .write()
            .insert(key, encoded)
            .is_some();
         drop(tracker);
         if replaced {
            self.generation.fetch_add(1, Ordering::Release);
         }
         return Some(result);
      }
      None
   }

   /// Bumped on every cache change; connection-local copies are valid only while
   /// `generation` matches what they were looked up under.
   #[inline]
   pub fn generation(&self) -> u64 {
      self.generation.load(Ordering::Acquire)
   }

   pub fn invalidate_key(&self, key: &str) {
      self.encoded_shard(key).write().remove(key);
      self.generation.fetch_add(1, Ordering::Release);
   }

   pub fn invalidate_tables(&self, tables: &[String]) -> usize {
      // Built outside the lock, which is then held for one pass over the
      // tracked tables however many names there are.
      let mut names = TableNames::with_capacity_and_hasher(
         tables.len(),
         FixedState::with_seed(crate::keyed::table_seed()),
      );
      names.extend(tables.iter().map(|table| canonical_table(table)));
      let mut to_delete = Vec::new();
      let mut markers = Vec::new();
      {
         let mut tracker = self.tracker.write();
         tracker.bump(&names);
         // Retire connection-local copies (hot slots, portals) before the deletes, or they serve invalidated rows.
         self.generation.fetch_add(1, Ordering::Release);
         for name in tracker.matching_tables(&names) {
            to_delete.extend(tracker.remove_table(&name));
         }
         for key in &to_delete {
            markers.extend(tracker.remove_markers(key));
         }
      }

      let mut count = 0;
      for key in to_delete {
         if self.storage.del(&key) {
            count += 1;
         }
         self.encoded_shard(&key).write().remove(&key);
      }
      for marker in markers {
         self.storage.del(&marker);
      }
      self
         .metrics
         .invalidated_entries
         .fetch_add(count as u64, Ordering::Relaxed);
      self.generation.fetch_add(1, Ordering::Release);
      count
   }

   /// Drops every tracked result, rejects every fill in flight and makes every
   /// session and pooled connection prove who it is again: for changes that are
   /// not about one table, roles and settings among them.
   pub fn invalidate_all(&self) -> usize {
      let entries = {
         let mut tracker = self.tracker.write();
         self.context_epoch.fetch_add(1, Ordering::Release);
         let entries = tracker.drain();
         self.generation.fetch_add(1, Ordering::Release);
         entries
      };
      self.delete_entries(entries)
   }

   /// Deletes what the tracker has already let go of.
   fn delete_entries(&self, entries: impl Iterator<Item = (String, Vec<String>)>) -> usize {
      let mut count = 0;
      for (key, markers) in entries {
         if self.storage.del(&key) {
            count += 1;
         }
         self.encoded_shard(&key).write().remove(&key);
         for marker in markers {
            self.storage.del(&marker);
         }
      }
      self
         .metrics
         .invalidated_entries
         .fetch_add(count as u64, Ordering::Relaxed);
      self.generation.fetch_add(1, Ordering::Release);
      count
   }

   pub fn flush_all(&self, prefix: &str) -> usize {
      let mut removed = 0;
      for (key, _) in self.storage.scan_prefix(prefix) {
         if key.starts_with(prefix) && self.storage.del(&key) {
            removed += 1;
         }
      }
      self.tracker.write().clear();
      for shard in &self.encoded {
         shard.write().clear();
      }
      self.generation.fetch_add(1, Ordering::Release);
      removed
   }

   pub fn rebuild_tracker(&self, prefix: &str) -> usize {
      let marker_prefix = index_prefix(prefix);
      let mut tracker = self.tracker.write();
      let mut count = 0;
      for (marker, value) in self.storage.scan_prefix(&marker_prefix) {
         let Some(cache_key) = value else {
            continue;
         };
         let Some(table) = table_from_marker(prefix, &marker).map(str::to_string) else {
            continue;
         };
         if self.storage.exists(&cache_key) {
            tracker.register(&table, cache_key, marker);
            count += 1;
         }
      }
      count
   }

   pub fn tracked_key_count(&self) -> usize {
      self.tracker.read().key_count()
   }

   pub fn tracked_table_names(&self) -> Vec<String> {
      self.tracker.read().tracked_table_names()
   }

   pub fn storage(&self) -> &Arc<dyn DbCacheStorage> {
      &self.storage
   }

   fn enforce_capacity(&self, prefix: &str) -> usize {
      let max = self.limits.max_keys;
      if max == 0 {
         return 0;
      }
      let evicted: Vec<(String, Vec<String>)> = {
         let mut tracker = self.tracker.write();
         let total = tracker.key_count();
         if total <= max {
            return 0;
         }
         let excess = total - max;
         let mut keys = Vec::with_capacity(excess);
         // Detach as we go: the next oldest is then the next live key.
         while keys.len() < excess {
            let Some(key) = tracker.oldest_key() else {
               break;
            };
            let markers = tracker.detach_key(prefix, &key);
            keys.push((key, markers));
         }
         keys
      };

      for (key, markers) in &evicted {
         self.storage.del(key);
         self.encoded_shard(key).write().remove(key);
         for marker in markers {
            self.storage.del(marker);
         }
      }
      self
         .metrics
         .capacity_evictions
         .fetch_add(evicted.len() as u64, Ordering::Relaxed);
      evicted.len()
   }

   pub fn prune_due(&self) -> bool {
      now_ms().saturating_sub(self.last_prune_ms.load(Ordering::Relaxed)) >= PRUNE_INTERVAL_MS
   }

   pub fn prune_expired(&self, prefix: &str) -> usize {
      if !self.prune_due() {
         return 0;
      }
      self.last_prune_ms.store(now_ms(), Ordering::Relaxed);
      let now = now_ms();
      let expired: Vec<String> = {
         let tracker = self.tracker.read();
         tracker
            .markers_keys()
            .filter(|key: &&String| {
               let shard = self.encoded_shard(key);
               shard
                  .read()
                  .get(*key)
                  .is_some_and(|entry| entry.expires_at_ms != 0 && entry.expires_at_ms < now)
            })
            .cloned()
            .collect()
      };
      if expired.is_empty() {
         return 0;
      }

      let mut removed = Vec::with_capacity(expired.len());
      {
         let mut tracker = self.tracker.write();
         for key in expired {
            let markers = tracker.detach_key(prefix, &key);
            removed.push((key, markers));
         }
      }
      for (key, markers) in &removed {
         self.encoded_shard(key).write().remove(key);
         for marker in markers {
            self.storage.del(marker);
         }
      }
      self
         .metrics
         .expired_pruned
         .fetch_add(removed.len() as u64, Ordering::Relaxed);
      removed.len()
   }

   pub fn external_sync_due(&self) -> bool {
      let interval = self.limits.sync_interval_ms;
      if interval == 0 || self.tracked_key_count() == 0 {
         return false;
      }
      let now = now_ms();
      // A wall clock stepped backwards must not stop the polling.
      let last = self.sync.last_poll_ms.load(Ordering::Relaxed);
      if now >= last && now - last < interval {
         return false;
      }
      if self.sync.in_progress.swap(true, Ordering::AcqRel) {
         let started = self.sync.poll_started_ms.load(Ordering::Relaxed);
         if now.saturating_sub(started) < 30_000 {
            return false;
         }
      }
      self.sync.poll_started_ms.store(now, Ordering::Relaxed);
      self.sync.last_poll_ms.store(now, Ordering::Relaxed);
      true
   }

   pub fn abort_external_sync(&self) {
      self.sync.in_progress.store(false, Ordering::Release);
   }

   pub fn external_baseline_ready(&self) -> bool {
      self.sync.snapshot.lock().is_some()
   }

   /// Compares a complete set of table counters with the previous poll and
   /// invalidates the tables that changed, appeared or disappeared. The first
   /// call only records the baseline.
   ///
   /// A row with an empty name identifies the statistics themselves. When it
   /// changes they were reset or lost, equal counts prove nothing, and every
   /// result is dropped.
   pub fn apply_external_counters(&self, rows: Vec<(String, TableCounters)>) -> Vec<String> {
      self.apply_external_poll(rows).0
   }

   /// `apply_external_counters`, saying too whether a definition changed, which
   /// retires the view catalog.
   pub(crate) fn apply_external_poll(
      &self,
      rows: Vec<(String, TableCounters)>,
   ) -> (Vec<String>, bool) {
      let mut next = HashMap::with_capacity_and_hasher(
         rows.len(),
         FixedState::with_seed(crate::keyed::table_seed()),
      );
      next.extend(rows);
      let mut changed = Vec::new();
      let mut schema_changed = false;
      {
         let mut snapshot = self.sync.snapshot.lock();
         if let Some(previous) = snapshot.as_ref() {
            for (table, counters) in &next {
               let old = previous.get(table);
               if old != Some(counters) {
                  schema_changed |= old.is_none_or(|old| old.schema != counters.schema);
                  changed.push(table.clone());
               }
            }
            for table in previous.keys() {
               if !next.contains_key(table) {
                  schema_changed = true;
                  changed.push(table.clone());
               }
            }
         }
         *snapshot = Some(next);
      }
      self.sync.in_progress.store(false, Ordering::Release);
      if changed.is_empty() {
         return (changed, false);
      }
      // View dependencies may have moved with the definitions.
      if schema_changed {
         self.mark_catalog_stale();
      }
      if changed.iter().any(String::is_empty) {
         self.invalidate_all();
      }
      self
         .metrics
         .external_invalidations
         .fetch_add(changed.len() as u64, Ordering::Relaxed);
      self.invalidate_tables(&changed);
      (changed, schema_changed)
   }

   pub fn begin_fill(&self, key: &str) -> Option<FillGuard> {
      let idx = inflight_shard_idx(key);
      let mut shard = self.inflight[idx].lock();
      if shard.contains_key(key) {
         return None;
      }
      let slot = Arc::new(FillWait::default());
      shard.insert(key.to_string(), Arc::clone(&slot));
      Some(FillGuard {
         key: key.to_string(),
         slot,
         inflight: Arc::clone(&self.inflight),
      })
   }

   pub fn wait_for_fill(&self, key: &str) -> bool {
      let idx = inflight_shard_idx(key);
      let slot = self.inflight[idx].lock().get(key).cloned();
      let Some(slot) = slot else {
         return false;
      };
      if slot.done.load(Ordering::Acquire) {
         return true;
      }
      self.metrics.coalesced_waits.fetch_add(1, Ordering::Relaxed);
      let mut lock = slot.lock.lock();
      while !slot.done.load(Ordering::Acquire) {
         if slot
            .cond
            .wait_for(&mut lock, Duration::from_millis(FILL_WAIT_MS))
            .timed_out()
         {
            break;
         }
      }
      slot.done.load(Ordering::Acquire)
   }

   pub fn stats(&self) -> Vec<(&'static str, u64)> {
      flush_hit_batches(&self.metrics);
      let encoded_entries: usize = self.encoded.iter().map(|shard| shard.read().len()).sum();
      let last_refresh = self.catalog.last_refresh_ms.load(Ordering::Relaxed);
      let catalog_age = if last_refresh == 0 {
         0
      } else {
         now_ms().saturating_sub(last_refresh)
      };
      vec![
         ("hits", self.metrics.hits.load(Ordering::Relaxed)),
         ("misses", self.metrics.misses.load(Ordering::Relaxed)),
         ("fills", self.metrics.fills.load(Ordering::Relaxed)),
         (
            "fill_races",
            self.metrics.fill_races.load(Ordering::Relaxed),
         ),
         (
            "invalidated_entries",
            self.metrics.invalidated_entries.load(Ordering::Relaxed),
         ),
         (
            "capacity_evictions",
            self.metrics.capacity_evictions.load(Ordering::Relaxed),
         ),
         (
            "expired_pruned",
            self.metrics.expired_pruned.load(Ordering::Relaxed),
         ),
         (
            "external_invalidations",
            self.metrics.external_invalidations.load(Ordering::Relaxed),
         ),
         (
            "coalesced_waits",
            self.metrics.coalesced_waits.load(Ordering::Relaxed),
         ),
         ("tracked_keys", self.tracked_key_count() as u64),
         ("encoded_entries", encoded_entries as u64),
         ("parsed_entries", self.parsed.len() as u64),
         ("catalog_generation", self.catalog_generation()),
         ("catalog_age_ms", catalog_age),
         ("max_keys", self.limits.max_keys as u64),
         ("ttl_jitter_pct", self.limits.ttl_jitter_pct),
         ("sync_interval_ms", self.limits.sync_interval_ms),
         (
            "bus_messages_sent",
            self.metrics.bus_messages_sent.load(Ordering::Relaxed),
         ),
         (
            "bus_messages_received",
            self.metrics.bus_messages_received.load(Ordering::Relaxed),
         ),
         (
            "bus_connected",
            u64::from(self.metrics.bus_connected.load(Ordering::Relaxed)),
         ),
         ("pool_idle", self.metrics.pool_idle.load(Ordering::Relaxed)),
      ]
   }
}
