use super::Store;
use crate::search::hooks::HookObserver;
use crate::storage::value::now_ms;
use customhash::WriteObserver;
use foldhash::HashMap;
use parking_lot::{Mutex, RwLock};
use std::hash::BuildHasher;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

const SHARDS: usize = 16;

type Versions = RwLock<HashMap<Box<str>, Arc<AtomicU64>>>;

pub(super) struct WatchRegistry {
   shards: [Versions; SHARDS],
   /// Watched keys; the observer flag changes only under this lock.
   watched: Mutex<usize>,
   observing: Arc<customhash::Flag>,
}

pub struct WatchedKey {
   key: String,
   registry: Arc<WatchRegistry>,
   version: Arc<AtomicU64>,
   initial: u64,
   expires_ms: u64,
}

impl WatchedKey {
   pub fn changed(&self) -> bool {
      self.version.load(Ordering::Acquire) != self.initial
         || (self.expires_ms != 0 && now_ms() >= self.expires_ms)
   }
}

impl Drop for WatchedKey {
   fn drop(&mut self) {
      let mut keys = self.registry.shard(&self.key).write();
      // The registry and this watcher: nobody else watches the key.
      if Arc::strong_count(&self.version) == 2 {
         keys.remove(&*self.key);
         self.registry.adjust_watched(|n| n - 1);
      }
   }
}

impl WatchRegistry {
   pub(super) fn new(observing: Arc<customhash::Flag>) -> Self {
      Self {
         shards: Default::default(),
         watched: Mutex::new(0),
         observing,
      }
   }

   fn shard(&self, key: &str) -> &Versions {
      let hash = foldhash::fast::FixedState::default().hash_one(key);
      &self.shards[hash as usize % SHARDS]
   }

   fn adjust_watched(&self, change: impl FnOnce(usize) -> usize) {
      let mut watched = self.watched.lock();
      let before = *watched;
      *watched = change(before);
      if (before == 0) != (*watched == 0) {
         self.observing.set_watching(*watched != 0);
      }
   }

   fn version(&self, key: &str) -> Arc<AtomicU64> {
      let mut keys = self.shard(key).write();
      if let Some(version) = keys.get(key) {
         return Arc::clone(version);
      }
      let version = Arc::<AtomicU64>::default();
      keys.insert(key.into(), Arc::clone(&version));
      self.adjust_watched(|n| n + 1);
      version
   }
}

pub(super) struct StoreObserver {
   pub(super) search: HookObserver,
   pub(super) watches: Arc<WatchRegistry>,
}

impl WriteObserver for StoreObserver {
   fn on_write(&self, key: &str) {
      if self.watches.observing.is_watching()
         && let Some(version) = self.watches.shard(key).read().get(key)
      {
         version.fetch_add(1, Ordering::Release);
      }
      if self.search.0.is_active() {
         self.search.on_write(key);
      }
   }

   fn on_clear(&self) {
      for shard in &self.watches.shards {
         for version in shard.read().values() {
            version.fetch_add(1, Ordering::Release);
         }
      }
      self.search.on_clear();
   }
}

impl Store {
   pub fn watch_key(&self, key: &str) -> WatchedKey {
      let _guard = self.atomic_command_guard();
      let expires_ms = self.data.get_ref(key).map_or(0, |v| v.expires_ms);
      let expires_ms = if expires_ms != 0 && now_ms() >= expires_ms {
         self.del(key);
         0
      } else {
         expires_ms
      };
      let version = self.watches.version(key);
      let initial = version.load(Ordering::Acquire);
      WatchedKey {
         key: key.to_owned(),
         registry: Arc::clone(&self.watches),
         version,
         initial,
         expires_ms,
      }
   }
}
