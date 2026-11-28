//! AI agent infrastructure: throttle, idempotency, schema guardrails,
//! episodic memory, blackboard tasks, and shared semantic LLM cache.

pub mod blackboard;
pub mod idempotency;
pub mod memory;
pub mod schema;
pub mod throttle;

use fyro_semcache::{SemCacheConfig, SemanticCache};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

/// Idle throttle buckets older than this are forgotten.
const THROTTLE_IDLE: Duration = Duration::from_secs(600);

#[derive(Default)]
pub struct AiState {
   pub throttle: throttle::ThrottleRegistry,
   pub schemas: schema::SchemaRegistry,
   semcache: OnceLock<Arc<SemanticCache>>,
}

impl AiState {
   /// Installs the cache the HTTP proxy uses, so `AI.CACHE.*` and the
   /// proxy share one set of entries. First install wins.
   pub fn install_semcache(&self, cache: Arc<SemanticCache>) {
      let _ = self.semcache.set(cache);
   }

   /// The shared semantic cache; created from the environment on first
   /// use when no proxy installed one (RESP-only deployments).
   pub fn semcache(&self) -> &Arc<SemanticCache> {
      self
         .semcache
         .get_or_init(|| Arc::new(SemanticCache::new(SemCacheConfig::from_env())))
   }

   pub fn clear(&self) {
      self.throttle.clear();
      self.schemas.clear();
      if let Some(cache) = self.semcache.get() {
         cache.flush(None);
      }
   }

   /// True once semcache has been initialized by proxy or RESP command.
   #[inline]
   pub fn has_semcache(&self) -> bool {
      self.semcache.get().is_some()
   }

   /// Sweeps expired semcache entries if initialized.
   pub fn sweep_semcache(&self) {
      if let Some(cache) = self.semcache.get() {
         cache.sweep();
      }
   }

   /// Periodic housekeeping from the expiry thread.
   pub fn maintenance(&self) {
      self.throttle.sweep_idle(THROTTLE_IDLE);
      self.sweep_semcache();
   }

   pub fn snapshot_semcache(&self) -> Vec<fyro_semcache::CachedEntrySnapshot> {
      self.semcache.get().map_or_else(Vec::new, |c| c.export_entries())
   }

   pub fn restore_semcache(&self, entries: Vec<fyro_semcache::CachedEntrySnapshot>) {
      if entries.is_empty() {
         return;
      }
      let cache = self.semcache();
      for entry in entries {
         cache.import_entry(entry);
      }
   }
}
