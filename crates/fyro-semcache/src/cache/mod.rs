//! Tenant- and scope-partitioned semantic cache shared by HTTP proxy and `AI.CACHE.*`.

mod partition;

use crate::config::{EmbedderKind, SemCacheConfig};
use crate::embed::{Embedder, HashEmbedder, UpstreamEmbedder};
use crate::openai::prompt_norm_hash;
use crate::stats::{Stats, StatsSnapshot};
use parking_lot::{Mutex, RwLock};
use partition::{Entry, Partition, Probe};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn now_ms() -> u64 {
   SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default()
      .as_millis() as u64
}

const MAX_PARTITIONS: usize = 8192;

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
struct PartKey {
   tenant: Arc<str>,
   scope: u64,
}

#[derive(Clone, Debug)]
pub struct CachedEntrySnapshot {
   pub tenant: String,
   pub scope: u64,
   pub prompt: String,
   pub response: Vec<u8>,
   pub vector: Vec<f32>,
   pub created_ms: u64,
   pub expires_ms: u64,
   pub hits: u64,
}

#[derive(Clone, Debug)]
pub struct CacheHit {
   pub id: u64,
   pub similarity: f32,
   pub exact: bool,
   pub prompt: String,
   pub response: Arc<[u8]>,
   pub age_ms: u64,
   pub hits: u64,
}

#[derive(Clone, Debug)]
pub enum Lookup {
   Hit(CacheHit),
   Miss,
   /// Matched the negative cache: go upstream and do not store the answer.
   Blocked,
}

pub struct SemanticCache {
   config: SemCacheConfig,
   embedder: Box<dyn Embedder>,
   partitions: RwLock<HashMap<PartKey, Arc<Mutex<Partition>>>>,
   /// Entry id → partition, for invalidation by id.
   owners: Mutex<HashMap<u64, PartKey>>,
   next_id: AtomicU64,
   pub stats: Stats,
}

impl SemanticCache {
   pub fn new(config: SemCacheConfig) -> Self {
      let embedder: Box<dyn Embedder> = match config.embedder {
         EmbedderKind::Local => Box::new(HashEmbedder::new(config.embed_dims)),
         EmbedderKind::Upstream => Box::new(UpstreamEmbedder::new(
            config.upstream.clone(),
            config.embed_model.clone(),
            config.upstream_api_key.clone(),
            config.upstream_timeout,
         )),
      };
      Self::with_embedder(config, embedder)
   }

   pub fn with_embedder(config: SemCacheConfig, embedder: Box<dyn Embedder>) -> Self {
      Self {
         config,
         embedder,
         partitions: RwLock::new(HashMap::new()),
         owners: Mutex::new(HashMap::new()),
         next_id: AtomicU64::new(1),
         stats: Stats::default(),
      }
   }

   pub fn config(&self) -> &SemCacheConfig {
      &self.config
   }

   pub fn embedder_name(&self) -> &str {
      self.embedder.name()
   }

   pub fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
      self.embedder.embed(text).inspect_err(|_| Stats::bump(&self.stats.embed_errors))
   }

   fn partition(&self, key: &PartKey) -> Option<Arc<Mutex<Partition>>> {
      self.partitions.read().get(key).cloned()
   }

   fn partition_or_create(&self, key: &PartKey, dims: usize) -> Arc<Mutex<Partition>> {
      if let Some(p) = self.partition(key) {
         return p;
      }
      let mut map = self.partitions.write();
      if !map.contains_key(key) && map.len() >= MAX_PARTITIONS {
         map.retain(|_, p| !p.lock().is_reapable());
         if map.len() >= MAX_PARTITIONS
            && let Some(victim) = map.keys().next().cloned()
            && let Some(removed) = map.remove(&victim)
         {
            let p = removed.lock();
            let mut owners = self.owners.lock();
            for id in p.ids() {
               owners.remove(&id);
            }
         }
      }
      Arc::clone(
         map.entry(key.clone())
            .or_insert_with(|| Arc::new(Mutex::new(Partition::new(dims)))),
      )
   }

   fn key(tenant: &str, scope: u64) -> PartKey {
      PartKey {
         tenant: Arc::from(tenant),
         scope,
      }
   }

   /// Checks for a normalized exact prompt match without computing an embedding when no negative blocks exist.
   pub fn lookup_exact(&self, tenant: &str, scope: u64, prompt: &str) -> Option<Lookup> {
      let key = Self::key(tenant, scope);
      let part = self.partition(&key)?;
      let now = now_ms();
      let ph = prompt_norm_hash(prompt);
      let mut p = part.lock();
      if p.has_negatives() {
         return None;
      }
      let slot = p.probe_exact_only(ph, prompt, now)?;
      let e = p.entry_mut(slot)?;
      e.hits += 1;
      Stats::bump(&self.stats.exact_hits);
      Some(Lookup::Hit(CacheHit {
         id: e.id,
         similarity: 1.0,
         exact: true,
         prompt: e.prompt.clone(),
         response: Arc::clone(&e.response),
         age_ms: now.saturating_sub(e.created_ms),
         hits: e.hits,
      }))
   }

   /// Lookup with a precomputed embedding; proxy embeds once and reuses it on miss.
   pub fn lookup_vector(&self, tenant: &str, scope: u64, prompt: &str, v: &[f32], threshold: Option<f32>) -> Lookup {
      let key = Self::key(tenant, scope);
      let Some(part) = self.partition(&key) else {
         Stats::bump(&self.stats.misses);
         return Lookup::Miss;
      };
      let threshold = threshold.unwrap_or(self.config.threshold);
      let now = now_ms();
      let mut p = part.lock();
      match p.probe(prompt_norm_hash(prompt), prompt, v, threshold, now) {
         Probe::Hit {
            slot,
            similarity,
            exact,
         } => {
            let Some(e) = p.entry_mut(slot) else {
               return Lookup::Miss;
            };
            e.hits += 1;
            Stats::bump(if exact {
               &self.stats.exact_hits
            } else {
               &self.stats.semantic_hits
            });
            Lookup::Hit(CacheHit {
               id: e.id,
               similarity,
               exact,
               prompt: e.prompt.clone(),
               response: Arc::clone(&e.response),
               age_ms: now.saturating_sub(e.created_ms),
               hits: e.hits,
            })
         }
         Probe::Blocked => {
            Stats::bump(&self.stats.negative_blocks);
            Lookup::Blocked
         }
         Probe::Miss => {
            Stats::bump(&self.stats.misses);
            Lookup::Miss
         }
      }
   }

   pub fn lookup(&self, tenant: &str, scope: u64, prompt: &str, threshold: Option<f32>) -> Result<Lookup, String> {
      if let Some(hit) = self.lookup_exact(tenant, scope, prompt) {
         return Ok(hit);
      }
      let v = self.embed(prompt)?;
      Ok(self.lookup_vector(tenant, scope, prompt, &v, threshold))
   }

   /// Stores an answer; `None` when the negative cache refused it.
   pub fn store_vector(
      &self,
      tenant: &str,
      scope: u64,
      prompt: &str,
      v: &[f32],
      response: impl Into<Arc<[u8]>>,
      ttl: Option<Duration>,
   ) -> Option<u64> {
      let key = Self::key(tenant, scope);
      let part = self.partition_or_create(&key, v.len());
      let id = self.next_id.fetch_add(1, Ordering::Relaxed);
      let now = now_ms();
      let ttl = ttl.unwrap_or(self.config.ttl);
      let response: Arc<[u8]> = response.into();
      let entry = Entry {
         id,
         prompt_hash: prompt_norm_hash(prompt),
         prompt: prompt.to_string(),
         response_hash: crate::openai::hash_bytes(&response),
         response,
         created_ms: now,
         expires_ms: now.saturating_add(ttl.as_millis() as u64),
         hits: 0,
      };
      let mut p = part.lock();
      let evicted_ids = p.insert(entry, v, self.config.threshold, self.config.max_entries)?;
      drop(p);
      let evicted_count = evicted_ids.len();
      {
         let mut owners = self.owners.lock();
         for evicted_id in evicted_ids {
            owners.remove(&evicted_id);
         }
         owners.insert(id, key);
      }
      Stats::bump(&self.stats.stored);
      self.stats.evicted.fetch_add(evicted_count as u64, Ordering::Relaxed);
      Some(id)
   }

   pub fn store(
      &self,
      tenant: &str,
      scope: u64,
      prompt: &str,
      response: Vec<u8>,
      ttl: Option<Duration>,
   ) -> Result<Option<u64>, String> {
      let v = self.embed(prompt)?;
      Ok(self.store_vector(tenant, scope, prompt, &v, response, ttl))
   }

   /// Negative-caches one entry: it is removed, its prompt neighbourhood is
   /// blocked and its exact answer can never be cached again.
   pub fn invalidate(&self, id: u64) -> bool {
      let Some(key) = self.owners.lock().remove(&id) else {
         return false;
      };
      let Some(part) = self.partition(&key) else {
         return false;
      };
      let done = part.lock().invalidate(id);
      if done {
         Stats::bump(&self.stats.invalidated);
      }
      done
   }

   /// Blocks a prompt (and drops every cached answer similar to it).
   pub fn invalidate_prompt(&self, tenant: &str, scope: u64, prompt: &str) -> Result<usize, String> {
      let v = self.embed(prompt)?;
      let key = Self::key(tenant, scope);
      let part = self.partition_or_create(&key, v.len());
      let purged_ids = {
         let mut p = part.lock();
         let ids = p.purge_similar(&v, self.config.threshold);
         p.block_vector(v);
         ids
      };
      let n = purged_ids.len();
      if n > 0 {
         let mut owners = self.owners.lock();
         for id in purged_ids {
            owners.remove(&id);
         }
      }
      self.stats.invalidated.fetch_add(n as u64, Ordering::Relaxed);
      Ok(n)
   }

   /// Drops every partition of `tenant` (or everything); returns entries removed.
   pub fn flush(&self, tenant: Option<&str>) -> usize {
      let mut map = self.partitions.write();
      let doomed: Vec<PartKey> = map
         .keys()
         .filter(|k| tenant.is_none_or(|t| &*k.tenant == t))
         .cloned()
         .collect();
      let mut removed = 0;
      let mut owners = self.owners.lock();
      for k in doomed {
         if let Some(part) = map.remove(&k) {
            let p = part.lock();
            removed += p.len();
            for id in p.ids() {
               owners.remove(&id);
            }
         }
      }
      removed
   }

   /// Removes expired entries everywhere and reaps empty partitions.
   pub fn sweep(&self) -> usize {
      let snapshot: Vec<(PartKey, Arc<Mutex<Partition>>)> = self
         .partitions
         .read()
         .iter()
         .map(|(k, p)| (k.clone(), Arc::clone(p)))
         .collect();
      let now = now_ms();
      let mut expired_total = 0usize;
      let mut dead_ids = Vec::new();
      let mut reap_keys = Vec::new();
      for (k, part) in snapshot {
         let mut p = part.lock();
         let dead = p.sweep(now);
         if !dead.is_empty() {
            expired_total += dead.len();
            dead_ids.extend(dead);
         }
         if p.is_reapable() {
            reap_keys.push(k);
         }
      }
      if !dead_ids.is_empty() {
         let mut owners = self.owners.lock();
         for id in dead_ids {
            owners.remove(&id);
         }
         self.stats.expired.fetch_add(expired_total as u64, Ordering::Relaxed);
      }
      if !reap_keys.is_empty() {
         let mut map = self.partitions.write();
         for k in reap_keys {
            if let Some(part) = map.get(&k)
               && part.lock().is_reapable()
            {
               map.remove(&k);
            }
         }
      }
      expired_total
   }

   pub fn stats(&self) -> StatsSnapshot {
      let map = self.partitions.read();
      let entries: usize = map.values().map(|p| p.lock().len()).sum();
      self.stats.snapshot(entries as u64, map.len() as u64)
   }

   pub fn export_entries(&self) -> Vec<CachedEntrySnapshot> {
      let snapshot: Vec<(PartKey, Arc<Mutex<Partition>>)> = self
         .partitions
         .read()
         .iter()
         .map(|(k, p)| (k.clone(), Arc::clone(p)))
         .collect();
      let now = now_ms();
      let mut out = Vec::new();
      for (key, part) in snapshot {
         let p = part.lock();
         for (e, v) in p.live_vectors(now) {
            out.push(CachedEntrySnapshot {
               tenant: key.tenant.to_string(),
               scope: key.scope,
               prompt: e.prompt.clone(),
               response: e.response.to_vec(),
               vector: v,
               created_ms: e.created_ms,
               expires_ms: e.expires_ms,
               hits: e.hits,
            });
         }
      }
      out
   }

   pub fn import_entry(&self, snap: CachedEntrySnapshot) {
      let now = now_ms();
      if snap.expires_ms <= now || snap.vector.is_empty() {
         return;
      }
      let key = Self::key(&snap.tenant, snap.scope);
      let part = self.partition_or_create(&key, snap.vector.len());
      let id = self.next_id.fetch_add(1, Ordering::Relaxed);
      let response: Arc<[u8]> = Arc::from(snap.response);
      let entry = Entry {
         id,
         prompt_hash: prompt_norm_hash(&snap.prompt),
         prompt: snap.prompt,
         response_hash: crate::openai::hash_bytes(&response),
         response,
         created_ms: snap.created_ms,
         expires_ms: snap.expires_ms,
         hits: snap.hits,
      };
      let mut p = part.lock();
      if let Some(evicted_ids) = p.insert(entry, &snap.vector, self.config.threshold, self.config.max_entries) {
         drop(p);
         let mut owners = self.owners.lock();
         for old_id in evicted_ids {
            owners.remove(&old_id);
         }
         owners.insert(id, key);
      }
   }
}

/// Background expiry, once a second.
pub fn spawn_sweeper(cache: Arc<SemanticCache>) {
   let _ = std::thread::Builder::new()
      .name("fyrodb-semcache-sweep".into())
      .stack_size(256 * 1024)
      .spawn(move || {
         loop {
            std::thread::sleep(Duration::from_secs(1));
            cache.sweep();
         }
      });
}

#[cfg(test)]
mod tests {
   use super::*;

   fn cache() -> SemanticCache {
      SemanticCache::new(SemCacheConfig {
         threshold: 0.8,
         ..Default::default()
      })
   }

   #[test]
   fn semantic_hits_are_tenant_and_scope_isolated() {
      let c = cache();
      let id = c
         .store("acme", 1, "How do I reset my password?", b"{\"a\":1}".to_vec(), None)
         .unwrap()
         .unwrap();
      match c.lookup("acme", 1, "how to reset password", None).unwrap() {
         Lookup::Hit(h) => {
            assert_eq!(h.id, id);
            assert!(!h.exact);
            assert_eq!(&*h.response, b"{\"a\":1}");
         }
         other => panic!("expected hit, got {other:?}"),
      }
      assert!(matches!(c.lookup("globex", 1, "how to reset password", None).unwrap(), Lookup::Miss));
      assert!(matches!(c.lookup("acme", 2, "how to reset password", None).unwrap(), Lookup::Miss));
      assert!(matches!(
         c.lookup("acme", 1, "How do I reset my password?", None).unwrap(),
         Lookup::Hit(CacheHit { exact: true, .. })
      ));
   }

   #[test]
   fn invalidation_blocks_neighbourhood_and_answer() {
      let c = cache();
      let id = c
         .store("t", 0, "reset my password", b"bad answer".to_vec(), None)
         .unwrap()
         .unwrap();
      assert!(c.invalidate(id));
      assert!(matches!(c.lookup("t", 0, "reset my password", None).unwrap(), Lookup::Blocked));
      assert_eq!(c.store("t", 0, "totally different topic", b"bad answer".to_vec(), None).unwrap(), None);
      assert_eq!(c.flush(Some("t")), 0);
      assert_eq!(c.stats().partitions, 0);
   }
}
