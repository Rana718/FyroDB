use super::value::StoreValue;
use arc_swap::ArcSwapOption;
use crossbeam_utils::CachePadded;
use customhash::CustomMap;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

mod cluster;
mod collection_edit;
mod dbcache;
mod eviction;
mod fence;
pub mod isolation;
mod memory;
mod roles;
mod ttl;
mod watch;

use cluster::ClusterMetrics;
pub use eviction::Policy;
use fence::WriteFence;
pub use fence::{WriteFenceGuard, WriteTicket};
pub use isolation::CommandGuard;
pub(crate) use isolation::MultiKeyGuard;
pub use memory::*;
use ttl::TtlCounters;
pub use watch::WatchedKey;

/// Store id, script epoch, normalized sha1 and text of the last script.
type LastScript = Option<(u64, u64, String, Arc<str>)>;

// Re-entrant callers (nested EVAL) fall back to the shared map.
thread_local! {
   static SCRIPT_TL: std::cell::RefCell<LastScript> =
      const { std::cell::RefCell::new(None) };
}

/// Scripts cached by EVAL (not SCRIPT LOAD) before the least recently used are dropped.
const MAX_EVAL_SCRIPTS: usize = 4096;

/// A script source; `pinned` ones came from SCRIPT LOAD and are never evicted.
pub(crate) struct CachedScript {
   src: Arc<str>,
   /// Shared with each worker's compiled-function cache so a hit can refresh it lock-free.
   used: Arc<AtomicU64>,
   pinned: std::sync::atomic::AtomicBool,
}

static NEXT_STORE_ID: AtomicU64 = AtomicU64::new(1);

pub struct Store {
   /// First AOF sequence not covered by the snapshot loaded on startup.
   pub(crate) snapshot_aof_floor: AtomicU64,
   pub(crate) data: CustomMap<StoreValue>,
   /// Set once this node has a replica to feed; see `replication_log`.
   pub(crate) replication: OnceLock<crate::cluster::ReplicationCoordinator>,

   pub(crate) connected_clients: AtomicUsize,
   pub(crate) seats: crate::handler::net::Seats,
   ttl: TtlCounters,
   replica_applied_offset: AtomicU64,
   replica_installing: std::sync::atomic::AtomicBool,
   /// Snapshots from a primary whose installation began.
   replica_installs: AtomicU64,
   /// Whether a primary has brought this replica up to date since it began
   /// following it.
   replica_in_sync: std::sync::atomic::AtomicBool,
   /// When its primary last sent this replica something, by the health clock.
   replica_fed_at_ms: AtomicU64,
   /// Until when this node may accept writes as a primary, on `mono_ms`.
   write_lease_until: AtomicU64,
   /// Until when enough replicas are known to follow, on the same clock.
   replicas_until: AtomicU64,
   /// The keyspace is this node's own, not a copy of a primary's: it must be
   /// saved aside before a primary may replace it.
   own_data: std::sync::atomic::AtomicBool,
   /// Keys on their way to the node that takes over their slot.
   moving: roles::MovingKeys,
   pub(crate) search: crate::search::SearchState,
   /// Connections parked on blocking commands, by key.
   pub blocking: crate::storage::blocking::BlockRegistry,

   pub cluster: Box<crate::cluster::ClusterConfig>,
   pub(crate) cluster_state: crate::cluster::ClusterState,
   cluster_write_fence: WriteFence,
   replica_meta_path: ArcSwapOption<String>,
   replica_identity: ArcSwapOption<[u8; 16]>,
   cluster_meta_path: ArcSwapOption<String>,
   metrics: Box<ClusterMetrics>,
   peer_manager: OnceLock<Arc<crate::cluster::PeerManager>>,
   dbcache_manager: OnceLock<std::sync::Arc<fyro_dbcache::DbCacheManager>>,
   pub(crate) store_id: u64,
   eviction: eviction::Eviction,
   pub(crate) script_cache: parking_lot::RwLock<foldhash::HashMap<Arc<str>, CachedScript>>,
   script_clock: AtomicU64,
   /// Test hook run by SCRIPT LOAD between its read miss and its write-lock acquisition.
   #[cfg(test)]
   script_miss_hook: parking_lot::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
   eval_scripts: AtomicUsize,
   pub(crate) script_epoch: std::sync::atomic::AtomicU64,
   isolation: isolation::Isolation,
   watches: Arc<watch::WatchRegistry>,
   /// Hashes holding per-field deadlines, for active field expiry.
   pub(crate) hash_field_ttl: crate::storage::hash_ttl::FieldExpiryIndex,
   /// AI agent infrastructure: throttles, schemas, semantic cache handle.
   pub(crate) ai: crate::ai::AiState,
}

impl Default for Store {
   fn default() -> Self {
      Self::new()
   }
}

impl Store {
   pub fn new() -> Self {
      Self::with_config(1, 1_000)
   }

   pub fn with_config(shards: usize, max_keys: usize) -> Self {
      Self::with_config_workers(shards, max_keys, num_cpus::get())
   }

   /// `workers` sizes the per-worker write-fence counters, so it must be at
   /// least the number of workers that will call `begin_write`.
   pub fn with_config_workers(shards: usize, max_keys: usize, workers: usize) -> Self {
      Self::with_shard_capacity(shards, max_keys, workers, None, 0)
   }

   /// `shard_capacity`: slots of a shard's first table, `None` for the default, or with
   /// `maxmemory` (bytes, 0 for none) as many as take 1/64 of it in all shards together.
   pub fn with_shard_capacity(
      shards: usize,
      max_keys: usize,
      workers: usize,
      shard_capacity: Option<usize>,
      maxmemory: usize,
   ) -> Self {
      rust_zmalloc::configure_allocator();
      let (cluster, persisted) = crate::cluster::ClusterConfig::from_env_with_state()
         .unwrap_or_else(|error| {
            eprintln!("fyrodb: invalid cluster configuration: {error}");
            std::process::exit(1);
         });
      // An all-primary topology has no replication destination. Avoid
      // allocating and maintaining a mutation log that no peer can consume.
      let replication_enabled = cluster.local_node().is_some_and(|local| {
         local.role == crate::cluster::NodeRole::Primary
            && cluster.topology.nodes.iter().any(|node| {
               node.role == crate::cluster::NodeRole::Replica
                  && node.replica_of.as_deref() == Some(local.id.as_str())
            })
      });
      let replication_log_capacity = cluster.replication_log_capacity;
      let initial_topology = cluster.topology.clone();
      let failure_quorum = cluster.failure_quorum;
      let cluster_state = crate::cluster::ClusterState::with_topology(
         failure_quorum,
         crate::cluster::lease::report_lasts(cluster.heartbeat_interval, cluster.suspect_timeout),
         initial_topology,
      )
      .with_meet_timeout(cluster.pending_meet_timeout)
      .with_tombstone_limits(cluster.tombstone_window_limit, cluster.tombstone_window);
      // The state was read with the topology in `from_env_with_state`, from the
      // same bytes, so the file is not opened a second time here.
      if let Some(loaded) = &persisted {
         cluster_state.restore_persisted_state_with_pins(
            &loaded.pending_meets,
            &loaded.pending_pin_remaining_ms,
            &loaded.forgotten_tombstones,
         );
         cluster_state.restore_admission_window_events(&loaded.tombstone_window_event_age_ms);
      }
      let fitting = maxmemory / 64 / size_of::<usize>() / shards.max(1);
      let small = maxmemory != 0 && shard_capacity.is_none() && fitting < 8192;
      let shard_capacity = small.then_some(fitting).or(shard_capacity).or_else(|| {
         if !cluster.enabled || max_keys != usize::MAX {
            return None;
         }
         let primaries = cluster
            .topology
            .nodes
            .iter()
            .filter(|node| node.role == crate::cluster::NodeRole::Primary && !node.slots.is_empty())
            .count();
         (primaries > 1).then(|| 8192_usize.div_ceil(primaries).max(1024))
      });
      let mut data = CustomMap::with_initial_capacity(shards, max_keys, shard_capacity);
      if small {
         data.grow_gradually();
      }
      let search = crate::search::SearchState::new();
      // Enable the existing write hook only for active indexes or watches.
      let watches = Arc::new(watch::WatchRegistry::new(data.observing_handle()));
      data.set_observer(Box::new(watch::StoreObserver {
         search: crate::search::hooks::HookObserver(Arc::clone(&search.hooks)),
         watches: Arc::clone(&watches),
      }));
      search.hooks.attach(data.observing_handle());
      Self {
         data,
         snapshot_aof_floor: AtomicU64::new(0),
         cluster: Box::new(cluster),
         replication: if replication_enabled {
            crate::cluster::ReplicationCoordinator::new(replication_log_capacity).into()
         } else {
            OnceLock::new()
         },
         connected_clients: AtomicUsize::new(0),
         seats: Default::default(),
         ttl: TtlCounters::new(),
         replica_applied_offset: AtomicU64::new(0),
         replica_meta_path: ArcSwapOption::const_empty(),
         replica_identity: ArcSwapOption::const_empty(),
         cluster_meta_path: ArcSwapOption::const_empty(),
         cluster_state,
         replica_installing: std::sync::atomic::AtomicBool::new(false),
         replica_installs: AtomicU64::new(0),
         replica_in_sync: std::sync::atomic::AtomicBool::new(false),
         replica_fed_at_ms: AtomicU64::new(0),
         write_lease_until: AtomicU64::new(0),
         replicas_until: AtomicU64::new(0),
         own_data: std::sync::atomic::AtomicBool::new(false),
         moving: Default::default(),
         search,
         cluster_write_fence: WriteFence::new(workers),
         metrics: Box::new(ClusterMetrics::new()),
         blocking: Default::default(),
         peer_manager: OnceLock::new(),
         dbcache_manager: OnceLock::new(),
         store_id: NEXT_STORE_ID.fetch_add(1, Ordering::Relaxed),
         eviction: Default::default(),
         script_cache: Default::default(),
         script_clock: AtomicU64::new(0),
         #[cfg(test)]
         script_miss_hook: parking_lot::Mutex::new(None),
         eval_scripts: AtomicUsize::new(0),
         script_epoch: std::sync::atomic::AtomicU64::new(0),
         isolation: isolation::Isolation::new(workers),
         watches,
         hash_field_ttl: Default::default(),
         ai: Default::default(),
      }
   }

   #[inline]
   pub(crate) fn hash_field_index(&self) -> &crate::storage::hash_ttl::FieldExpiryIndex {
      &self.hash_field_ttl
   }

   #[inline]
   pub fn ai(&self) -> &crate::ai::AiState {
      &self.ai
   }

   pub fn load_script(&self, script: &str) -> String {
      let sha1 = crate::scripting::compute_sha1_hex(script.as_bytes());
      self.cache_script(&sha1, script, true);
      sha1
   }

   /// Caches a script compiled by EVAL; the least recently used are dropped past the cap.
   pub fn ensure_script_cached(&self, sha1: &str, script: &str) {
      self.cache_script(sha1, script, false);
   }

   fn cache_script(&self, sha1: &str, script: &str, pin: bool) {
      use std::sync::atomic::Ordering::Relaxed;
      let stamp = self.script_clock.fetch_add(1, Relaxed);
      {
         let read = self.script_cache.read();
         if let Some(entry) = read.get(sha1) {
            entry.used.store(stamp, Relaxed);
            if pin && !entry.pinned.swap(true, Relaxed) {
               let _ = self
                  .eval_scripts
                  .try_update(Relaxed, Relaxed, |n| Some(n.saturating_sub(1)));
            }
            return;
         }
      }
      #[cfg(test)]
      if pin {
         let hook = self.script_miss_hook.lock().clone();
         if let Some(hook) = hook {
            hook();
         }
      }
      let mut write = self.script_cache.write();
      // An EVAL on another worker may have inserted this SHA after our read missed:
      // reconcile the entry here so SCRIPT LOAD still pins it.
      if let Some(entry) = write.get(sha1) {
         entry.used.store(stamp, Relaxed);
         if pin && !entry.pinned.swap(true, Relaxed) {
            let _ = self
               .eval_scripts
               .try_update(Relaxed, Relaxed, |n| Some(n.saturating_sub(1)));
         }
         return;
      }
      write.insert(
         Arc::from(sha1),
         CachedScript {
            src: Arc::from(script),
            used: Arc::new(AtomicU64::new(stamp)),
            pinned: std::sync::atomic::AtomicBool::new(pin),
         },
      );
      if !pin && self.eval_scripts.fetch_add(1, Relaxed) + 1 > MAX_EVAL_SCRIPTS {
         let mut loose: Vec<(u64, Arc<str>)> = write
            .iter()
            .filter(|(_, e)| !e.pinned.load(Relaxed))
            .map(|(k, e)| (e.used.load(Relaxed), Arc::clone(k)))
            .collect();
         let keep = MAX_EVAL_SCRIPTS / 4 * 3;
         if let Some(drop_n) = loose.len().checked_sub(keep).filter(|n| *n > 0) {
            loose.select_nth_unstable(drop_n - 1);
            for (_, key) in &loose[..drop_n] {
               write.remove(key);
            }
            // Every worker keeps compiled copies and a source snapshot; a new epoch makes
            // them drop those, so an evicted script is gone for all workers alike.
            self
               .script_epoch
               .fetch_add(1, std::sync::atomic::Ordering::Release);
         }
         self.eval_scripts.store(loose.len().min(keep), Relaxed);
      }
   }

   /// Recency handle of a cached script, kept by a worker beside its compiled copy.
   pub fn script_recency(&self, sha1: &str) -> Option<Arc<AtomicU64>> {
      let mut buf = [0u8; 40];
      let norm = crate::scripting::normalize_sha1(sha1, &mut buf);
      self
         .script_cache
         .read()
         .get(norm)
         .map(|e| Arc::clone(&e.used))
   }

   /// Marks a script as just executed: one relaxed load of the clock and, only when the
   /// stamp is stale, one store to the script's own counter. No lock, no clock bump.
   pub fn touch_script(&self, used: &AtomicU64) {
      use std::sync::atomic::Ordering::Relaxed;
      let now = self.script_clock.load(Relaxed);
      if used.load(Relaxed) != now {
         used.store(now, Relaxed);
      }
   }

   pub fn with_script<R>(&self, sha1: &str, f: impl FnOnce(&str) -> R) -> Option<R> {
      let mut buf = [0u8; 40];
      let norm = crate::scripting::normalize_sha1(sha1, &mut buf);
      // Per-thread snapshot to avoid RwLock contention in steady-state EVALSHA.
      let mut f = Some(f);
      let fast = SCRIPT_TL.try_with(|cell| {
         let mut slot = cell.try_borrow_mut().ok()?;
         let epoch = self.script_epoch.load(std::sync::atomic::Ordering::Acquire);
         if let Some((cached_store, cached_epoch, key, script)) = slot.as_ref()
            && *cached_store == self.store_id
            && *cached_epoch == epoch
            && key.as_str() == norm
         {
            let script = Arc::clone(script);
            return Some((f.take().unwrap())(script.as_ref()));
         }
         let script = {
            let read = self.script_cache.read();
            let entry = read.get(norm)?;
            let stamp = self
               .script_clock
               .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            entry
               .used
               .store(stamp, std::sync::atomic::Ordering::Relaxed);
            Arc::clone(&entry.src)
         };
         *slot = Some((self.store_id, epoch, norm.to_owned(), Arc::clone(&script)));
         Some((f.take().unwrap())(script.as_ref()))
      });
      if let Ok(Some(result)) = fast {
         return Some(result);
      }
      // Re-entrant (nested EVAL) or miss inside the snapshot path: the
      // shared map. `f` is only consumed when a script was actually found.
      let read = self.script_cache.read();
      read.get(norm).map(|e| f.take().unwrap()(e.src.as_ref()))
   }

   pub fn get_script(&self, sha1: &str) -> Option<String> {
      self.with_script(sha1, |s| s.to_string())
   }

   pub fn script_exists(&self, sha1: &str) -> bool {
      let mut buf = [0u8; 40];
      let norm = crate::scripting::normalize_sha1(sha1, &mut buf);
      SCRIPT_TL.with(|cell| {
         let mut slot = cell.borrow_mut();
         let epoch = self.script_epoch.load(std::sync::atomic::Ordering::Acquire);
         if let Some((cached_store, cached_epoch, key, _)) = slot.as_ref()
            && *cached_store == self.store_id
            && *cached_epoch == epoch
            && key.as_str() == norm
         {
            return true;
         }
         let read = self.script_cache.read();
         let hit = read.contains_key(norm);
         if hit && let Some(script) = read.get(norm).map(|e| Arc::clone(&e.src)) {
            *slot = Some((self.store_id, epoch, norm.to_owned(), script));
         }
         hit
      })
   }

   pub fn flush_scripts(&self) {
      self.script_cache.write().clear();
      self
         .eval_scripts
         .store(0, std::sync::atomic::Ordering::Relaxed);
      self
         .script_epoch
         .fetch_add(1, std::sync::atomic::Ordering::Release);
   }

   // Exposes the PostgreSQL proxy's cache manager to the RESP port so stats
   // can be inspected without a separate admin channel.
   pub fn install_dbcache_manager(&self, manager: std::sync::Arc<fyro_dbcache::DbCacheManager>) {
      let _ = self.dbcache_manager.set(manager);
   }

   pub fn dbcache_manager(&self) -> Option<&std::sync::Arc<fyro_dbcache::DbCacheManager>> {
      self.dbcache_manager.get()
   }

   pub fn client_connected(&self) {
      self.connected_clients.fetch_add(1, Ordering::Relaxed);
   }

   pub fn client_disconnected(&self) {
      self.connected_clients.fetch_sub(1, Ordering::Relaxed);
   }

   pub fn connected_clients(&self) -> usize {
      self.connected_clients.load(Ordering::Relaxed)
   }

   pub fn map_shard_count(&self) -> usize {
      self.data.shard_count()
   }

   #[inline(always)]
   pub fn prefetch_batch<K: AsRef<[u8]>>(&self, keys: &[K], hashes: &mut [u64]) {
      self.data.prefetch_batch(keys, hashes);
   }

   #[inline(always)]
   pub fn prefetch_batch_entries<K: AsRef<[u8]>>(
      &self,
      keys: &[K],
      hashes: &mut [u64],
      entries: &mut [*const ()],
   ) {
      self.data.prefetch_batch_entries(keys, hashes, entries);
   }

   #[inline(always)]
   pub fn prefetch_slots<K: AsRef<[u8]>>(
      &self,
      keys: &[K],
      hashes: &mut [u64],
      tables: &mut [*const ()],
   ) {
      self.data.prefetch_slots(keys, hashes, tables);
   }

   #[inline(always)]
   pub fn prefetch_slots_write<K: AsRef<[u8]>>(
      &self,
      keys: &[K],
      hashes: &mut [u64],
      tables: &mut [*const ()],
   ) {
      self.data.prefetch_slots_write(keys, hashes, tables);
   }

   #[inline(always)]
   pub fn probe_and_prefetch_entries(
      &self,
      tables: &[*const ()],
      hashes: &[u64],
      entries: &mut [*const ()],
   ) {
      self
         .data
         .probe_and_prefetch_entries(tables, hashes, entries);
   }

   #[inline(always)]
   pub fn probe_and_prefetch_entries_write(
      &self,
      tables: &[*const ()],
      hashes: &[u64],
      entries: &mut [*const ()],
   ) {
      self
         .data
         .probe_and_prefetch_entries_write(tables, hashes, entries);
   }

   /// Whether some writes are refused: too many keys, too much memory even after
   /// evicting, or an append-only file that cannot take more.
   #[inline(always)]
   pub fn at_key_capacity(&self) -> bool {
      self.data.is_full()
         || crate::storage::persistence::aof::is_full()
         || (self.limits_memory() && !self.has_room())
   }

   /// The answer to `cmd` when it cannot run now. A transaction was checked as
   /// a whole when it `began`, for a full disk and for memory.
   #[inline(always)]
   pub(crate) fn refusal(&self, cmd: &[u8], began: bool) -> Option<&'static [u8]> {
      let aof_full = crate::storage::persistence::aof::is_full();
      if !self.data.is_full() && !aof_full && !self.limits_memory() {
         return None;
      }
      self.refusal_of(cmd, began)
   }

   #[cold]
   fn refusal_of(&self, cmd: &[u8], began: bool) -> Option<&'static [u8]> {
      use crate::storage::{capacity, persistence::aof};
      if !began && aof::is_full() && crate::cluster::is_write_command(cmd) {
         return Some(aof::full_reply());
      }
      let no_room = || self.limits_memory() && !self.has_room() && !began;
      (capacity::is_denyoom_command(cmd) && (self.data.is_full() || no_room()))
         .then_some(capacity::OOM_REPLY)
   }

   pub fn map_shard_slot_count(&self, shard: usize) -> usize {
      self.data.shard_slot_count(shard)
   }

   pub fn compact_shard(&self, shard: usize) {
      self.data.compact_shard(shard);
   }

   /// Reclaims oversized shard tables after workload shrinkage. The map's
   /// compaction gate serializes each shard and readers remain EBR-safe.
   pub fn compact_underutilized(&self) {
      for shard in 0..self.map_shard_count() {
         self.data.compact_shard(shard);
      }
      customhash::force_collect_quiescent();
   }

   /// Returns `(next_slot, capacity, rebuilt)`; `next_slot == capacity`
   /// means the shard is done.
   pub fn defragment_shard_range(
      &self,
      shard: usize,
      start_slot: usize,
      budget: usize,
   ) -> (usize, usize, usize) {
      self
         .data
         .defragment_shard_range(shard, start_slot, budget, |value| {
            value.compact_allocations()
         })
         .unwrap_or_default()
   }
}

#[cfg(test)]
mod tests {
   use super::Store;
   use crate::storage::value::StoreValue;
   use std::sync::atomic::Ordering;
   use std::time::{Duration, Instant};

   #[test]
   fn eval_script_sources_are_capped() {
      let store = Store::with_config(2, usize::MAX);
      for n in 0..20_000 {
         let body = format!("return {n}");
         store.ensure_script_cached(&crate::scripting::compute_sha1_hex(body.as_bytes()), &body);
      }
      let held = store.script_cache.read().len();
      assert!(held <= 4_097, "script cache holds {held} sources");
   }

   #[test]
   fn eval_cache_evicts_least_recent_keeps_loaded_and_flush_clears() {
      let store = Store::with_config(2, usize::MAX);
      let loaded = store.load_script("return 'kept'");
      let hot = "return 'hot'";
      let hot_sha = crate::scripting::compute_sha1_hex(hot.as_bytes());
      for n in 0..10_000 {
         let body = format!("return {n}");
         store.ensure_script_cached(&crate::scripting::compute_sha1_hex(body.as_bytes()), &body);
         store.ensure_script_cached(&hot_sha, hot);
      }
      assert!(
         store.script_exists(&loaded),
         "SCRIPT LOAD entry was evicted"
      );
      assert!(
         store.script_exists(&hot_sha),
         "recently used entry was evicted"
      );
      assert!(store.script_cache.read().len() <= 4_097);
      assert!(store.get_script(&loaded).is_some());
      store.flush_scripts();
      assert_eq!(store.script_cache.read().len(), 0);
      assert!(!store.script_exists(&loaded));
   }

   #[test]
   fn script_run_through_the_compiled_cache_survives_eviction_of_colder_ones() {
      use std::sync::Arc;
      let store = Arc::new(Store::with_config(2, usize::MAX));
      let hot = "return 'hot'";
      let hot_sha = crate::scripting::compute_sha1_hex(hot.as_bytes());
      let mut out = Vec::new();
      // The first EVAL compiles and caches the source; every later run is a compiled hit
      // that never reaches the source cache, yet must count as use.
      crate::scripting::eval_script(hot, &[], &[], &store, &mut out);
      for n in 0..10_000 {
         let body = format!("return {n}");
         store.ensure_script_cached(&crate::scripting::compute_sha1_hex(body.as_bytes()), &body);
         out.clear();
         assert!(crate::scripting::eval_sha(
            &hot_sha,
            &[],
            &[],
            &store,
            &mut out
         ));
         assert_eq!(out, b"$3\r\nhot\r\n");
      }
      assert!(store.script_exists(&hot_sha), "a hot script was evicted");
      assert!(store.script_cache.read().len() <= 4_097);
   }

   #[test]
   fn script_load_pins_even_when_eval_inserts_the_same_sha_first() {
      use std::sync::Arc;
      let store = Arc::new(Store::with_config(2, usize::MAX));
      let body = "return 'race'";
      let sha = crate::scripting::compute_sha1_hex(body.as_bytes());
      // SCRIPT LOAD misses the read lookup and holds no lock; an EVAL then inserts the
      // same SHA unpinned before LOAD takes the write lock. No other order reaches the bug.
      let hook: Arc<dyn Fn() + Send + Sync> = {
         let (store, sha) = (Arc::clone(&store), sha.clone());
         Arc::new(move || store.ensure_script_cached(&sha, body))
      };
      *store.script_miss_hook.lock() = Some(hook);
      assert_eq!(store.load_script(body), sha);
      *store.script_miss_hook.lock() = None;
      let pinned = store
         .script_cache
         .read()
         .get(sha.as_str())
         .map(|e| e.pinned.load(Ordering::Relaxed));
      assert_eq!(pinned, Some(true), "SCRIPT LOAD left the script unpinned");
      assert_eq!(store.eval_scripts.load(Ordering::Relaxed), 0);
      for n in 0..10_000 {
         let other = format!("return {n}");
         store.ensure_script_cached(
            &crate::scripting::compute_sha1_hex(other.as_bytes()),
            &other,
         );
      }
      assert!(store.script_exists(&sha), "the loaded script was evicted");
   }

   #[test]
   fn embedded_get_pipeline_preserves_replies_with_and_without_a_read_epoch() {
      let store = Store::with_config(2, usize::MAX);
      let keys: [&[u8]; 5] = [b"key", b"absent", b"expired", b"list", b"\xff"];
      store.set_string("key", "v", 0);
      store.set_string("expired", "old", 1);
      store.set("list", StoreValue::list(Default::default()));
      store.set_string_auto_bytes(b"\xff", None, std::ptr::null(), b"\x00\xff", 0);
      let keys = keys.repeat(15);
      for writer_active in [false, true] {
         let _writer = writer_active.then(|| store.data.write_epoch());
         let mut out = b"+OK\r\n".to_vec();
         store.write_get_pipeline(&keys[..0], &mut out);
         store.write_get_pipeline(&keys, &mut out);
         let mut expected = b"+OK\r\n".to_vec();
         let mut round = b"$1\r\nv\r\n$-1\r\n$-1\r\n".to_vec();
         crate::utils::resp::write_wrong_type(&mut round);
         round.extend(b"$2\r\n\x00\xff\r\n");
         expected.extend(round.repeat(15));
         assert_eq!(out, expected);
      }
   }

   #[test]
   fn embedded_repeated_get_replies_track_overwrites_and_expiry() {
      let store = Store::with_config(2, usize::MAX);
      let key = b"\xffkey".as_slice();
      let batch = [key; 65];
      for (bytes, expiry, expected) in [
         (&b"\x00v"[..], 0, &b"$2\r\n\x00v\r\n"[..]),
         (b"later", u64::MAX, b"$5\r\nlater\r\n"),
         (b"gone", 1, b"$-1\r\n"),
      ] {
         store.set_string_auto_bytes(key, None, std::ptr::null(), bytes, expiry);
         let mut out = b"+OK\r\n".to_vec();
         store.write_get_pipeline(&batch, &mut out);
         assert_eq!(out, [b"+OK\r\n".as_slice(), &expected.repeat(65)].concat());
      }
      store.set("list", StoreValue::list(Default::default()));
      let mut wrong_type = Vec::new();
      crate::utils::resp::write_wrong_type(&mut wrong_type);
      for (key, reply) in [("absent", b"$-1\r\n".to_vec()), ("list", wrong_type)] {
         let mut out = Vec::new();
         store.write_get_pipeline(&[key; 64], &mut out);
         assert_eq!(out, reply.repeat(64));
      }
   }

   fn binary_set_protocol(logging: bool) {
      use crate::handler::{Conn, net::Stream};
      use crate::pubsub::{PubSub, WorkerNotifier};
      use std::sync::Arc;
      let mut base = Store::with_config(2, usize::MAX);
      if logging {
         base.replication = crate::cluster::ReplicationCoordinator::new(128).into();
      }
      let store = Arc::new(base);
      let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
      let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
      let (_peer, _) = listener.accept().unwrap();
      client.set_nonblocking(true).unwrap();
      let poll = mio::Poll::new().unwrap();
      let notifier = WorkerNotifier::new(
         Arc::new(mio::Waker::new(poll.registry(), mio::Token(1)).unwrap()),
         0,
      );
      let bus = PubSub::new();
      let mut conn = Conn::new(
         Stream::Tcp(mio::net::TcpStream::from_std(client)),
         &store,
         &bus,
         1,
         &notifier,
         None,
         0,
      );
      fn frame(key: &str, value: &[u8]) -> Vec<u8> {
         let mut out = format!(
            "*3\r\n$3\r\nSET\r\n${}\r\n{key}\r\n${}\r\n",
            key.len(),
            value.len()
         )
         .into_bytes();
         out.extend_from_slice(value);
         out.extend_from_slice(b"\r\n");
         out
      }
      for size in [5, 23, 24, 64, 1024, 10240] {
         let mut value = vec![b'a'; size];
         value[..4].copy_from_slice(&[255, 0, 13, 10]);
         let one = frame("binary:one", &value);
         for (wire, count) in [
            (one, 1),
            (
               [
                  frame("binary:one", &value),
                  frame(&format!("binary:new:{size}"), &value),
               ]
               .concat(),
               2,
            ),
         ] {
            conn.parser.rbuf = wire;
            conn.parser.filled = conn.parser.rbuf.len();
            conn.parser.pos = 0;
            conn.parser.wbuf.clear();
            assert!(conn.process_buffered());
            assert_eq!(conn.parser.wbuf, b"+OK\r\n".repeat(count));
            assert_eq!(
               store
                  .data
                  .get_ref("binary:one")
                  .unwrap()
                  .value
                  .as_string()
                  .unwrap()
                  .as_bytes(),
               value
            );
         }
      }
      if let Some(log) = store.replication.get() {
         let records = log.replay_from(0).unwrap();
         assert_eq!(records.len(), 18);
         let replica = Store::with_config(2, usize::MAX);
         for record in records {
            let value = crate::storage::rdb::decode_single_value(&record.value).unwrap();
            assert_eq!(
               &value.value.as_string().unwrap().as_bytes()[..4],
               &[255, 0, 13, 10]
            );
            replica.apply_replica_mutation(&record).unwrap();
         }
         assert_eq!(
            replica
               .data
               .get_ref("binary:one")
               .unwrap()
               .value
               .as_string()
               .unwrap()
               .as_bytes(),
            store
               .data
               .get_ref("binary:one")
               .unwrap()
               .value
               .as_string()
               .unwrap()
               .as_bytes()
         );
      }
   }

   #[test]
   fn binary_set_scalar_and_pipeline_preserve_every_byte() {
      binary_set_protocol(false);
   }

   #[test]
   fn binary_set_logged_scalar_and_pipeline_replay_without_loss() {
      binary_set_protocol(true);
   }

   #[test]
   fn replica_mutations_validate_slot_and_apply_without_logging() {
      let store = Store::with_config(1, 16);
      let mut record = crate::cluster::MutationRecord {
         offset: 1,
         slot: crate::cluster::hash_slot(b"key"),
         kind: crate::cluster::MutationKind::Set,
         key: b"key".to_vec(),
         value: b"value".to_vec(),
         expire_at_ms: None,
      };
      store.apply_replica_mutation(&record).unwrap();
      assert_eq!(store.get("key").as_deref(), Some("value"));
      assert!(store.replication.get().is_none_or(|log| log.is_empty()));

      record.slot = crate::cluster::Slot(0);
      if record.slot == crate::cluster::hash_slot(b"key") {
         record.slot = crate::cluster::Slot(1);
      }
      assert_eq!(
         store.apply_replica_mutation(&record),
         Err(crate::cluster::ApplyError::WrongSlot)
      );
   }

   #[test]
   fn replica_replace_and_delete_keep_ttl_accounting_exact() {
      let store = Store::with_config(1, 16);
      let key = b"ttl-key";
      let slot = crate::cluster::hash_slot(key);
      let expiring = StoreValue {
         value: crate::storage::value::FyroDB::String(crate::storage::value::SmallStr::new("one")),
         expires_ms: u64::MAX,
      };
      let persistent = StoreValue::string("two".to_owned());

      let replace = |offset, value: &StoreValue| crate::cluster::MutationRecord {
         offset,
         slot,
         kind: crate::cluster::MutationKind::Replace,
         key: key.to_vec(),
         value: crate::storage::rdb::encode_single_value(value).unwrap(),
         expire_at_ms: None,
      };

      store
         .apply_replica_mutation(&replace(1, &expiring))
         .unwrap();
      assert_eq!(store.ttl_live(), 1);
      store
         .apply_replica_mutation(&replace(2, &expiring))
         .unwrap();
      assert_eq!(store.ttl_live(), 1);
      store
         .apply_replica_mutation(&replace(3, &persistent))
         .unwrap();
      assert_eq!(store.ttl_live(), 0);

      store
         .apply_replica_mutation(&replace(4, &expiring))
         .unwrap();
      let delete = crate::cluster::MutationRecord {
         offset: 5,
         slot,
         kind: crate::cluster::MutationKind::Delete,
         key: key.to_vec(),
         value: Vec::new(),
         expire_at_ms: None,
      };
      store.apply_replica_mutation(&delete).unwrap();
      assert_eq!(store.ttl_live(), 0);
   }

   #[test]
   fn ttl_scan_repairs_overcount_after_overwrite_and_delete() {
      let store = Store::with_config(1, 16);
      let expires_at = Some(Instant::now() + Duration::from_secs(60));

      store.set(
         "key",
         StoreValue::string_with_expiry("one".to_owned(), expires_at),
      );
      store.set(
         "key",
         StoreValue::string_with_expiry("two".to_owned(), expires_at),
      );
      assert_eq!(store.ttl_live(), 2);

      store.cleanup_expired();
      assert_eq!(store.ttl_live(), 1);

      assert!(store.del("key"));
      store.cleanup_expired();
      assert!(!store.has_ttl_keys());
   }

   #[test]
   fn stale_scan_cannot_hide_a_new_ttl() {
      let store = Store::with_config(1, 16);
      let generation = store.ttl_generation();

      store.add_ttl();
      store.finish_ttl_scan(generation, 0);

      assert!(store.has_ttl_keys());
   }

   #[test]
   fn ttl_decrement_saturates_at_zero() {
      let store = Store::with_config(1, 16);
      store.sub_ttl();
      assert!(!store.has_ttl_keys());
   }

   #[test]
   fn getex_updates_ttl_accounting() {
      let store = Store::with_config(1, 16);
      store.set("key", StoreValue::string_str("value"));

      assert_eq!(store.getex_ms("key", u64::MAX).as_deref(), Some("value"));
      assert!(store.has_ttl_keys());

      assert_eq!(store.getex_ms("key", 0).as_deref(), Some("value"));
      assert!(!store.has_ttl_keys());
   }

   /// Concurrent per-key writers log out of lock order; log must converge on
   /// each key's live state.
   #[test]
   fn concurrent_same_key_writes_replicate_to_the_live_value() {
      use std::sync::Arc;
      const KEYS: usize = 32;
      let mut base = Store::with_config(2, usize::MAX);
      base.replication = crate::cluster::ReplicationCoordinator::new(1 << 20).into();
      let store = Arc::new(base);
      std::thread::scope(|scope| {
         for thread in 0..4 {
            let store = &store;
            scope.spawn(move || {
               for i in 0..400 {
                  let key = format!("k{}", i % KEYS);
                  if (i + thread) % 9 == 0 {
                     store.del(&key);
                  } else {
                     store.set_string(&key, &format!("{thread}-{i}"), 0);
                     store.record_current_value(&key);
                  }
               }
            });
         }
      });
      let replica = Store::with_config(2, usize::MAX);
      for record in store.replication.get().unwrap().replay_from(0).unwrap() {
         replica.apply_replica_mutation(&record).unwrap();
      }
      for i in 0..KEYS {
         let key = format!("k{i}");
         assert_eq!(
            replica.get(&key),
            store.get(&key),
            "replica diverged on {key}"
         );
      }
   }

   /// Replaced a process-wide mutex while keeping what migration and
   /// bootstrap need: no write sections while the guard is held.
   #[test]
   fn write_fence_excludes_in_flight_writes() {
      use std::sync::Arc;
      use std::sync::atomic::{AtomicBool, AtomicU64};

      const WORKERS: usize = 4;
      let store = Arc::new(Store::with_config_workers(1, usize::MAX, WORKERS));
      let writes = Arc::new(AtomicU64::new(0));
      let stop = Arc::new(AtomicBool::new(false));

      let mut handles = Vec::new();
      for worker in 0..WORKERS {
         let store = Arc::clone(&store);
         let writes = Arc::clone(&writes);
         let stop = Arc::clone(&stop);
         handles.push(std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
               let _ticket = store.begin_write(worker);
               writes.fetch_add(1, Ordering::Relaxed);
            }
         }));
      }

      for _ in 0..50 {
         let guard = store.cluster_write_guard();
         let before = writes.load(Ordering::Relaxed);
         std::thread::sleep(std::time::Duration::from_millis(1));
         let after = writes.load(Ordering::Relaxed);
         drop(guard);
         assert_eq!(
            before, after,
            "a write section ran while the fence was engaged"
         );
         std::thread::yield_now();
      }

      stop.store(true, Ordering::Relaxed);
      for handle in handles {
         handle.join().unwrap();
      }
      assert!(
         writes.load(Ordering::Relaxed) > 0,
         "writers never made progress, so the fence proved nothing"
      );
   }

   /// An out-of-range worker index must fall back to the barrier rather than
   /// silently executing outside the fence.
   #[test]
   fn unknown_worker_index_still_gets_fenced() {
      let store = Store::with_config_workers(1, usize::MAX, 2);
      let ticket = store.begin_write(99);
      // The fence holder must not be able to proceed while this is alive.
      let fenced = std::thread::scope(|scope| {
         let handle = scope.spawn(|| {
            let _guard = store.cluster_write_guard();
         });
         std::thread::sleep(std::time::Duration::from_millis(20));
         let still_blocked = !handle.is_finished();
         drop(ticket);
         handle.join().unwrap();
         still_blocked
      });
      assert!(fenced, "fence holder ran while an unfenced write was open");
   }
}
