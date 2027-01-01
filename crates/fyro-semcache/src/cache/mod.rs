//! Tenant- and scope-partitioned semantic cache shared by HTTP proxy and `AI.CACHE.*`.

mod partition;

use crate::config::{EmbedderKind, SemCacheConfig};
use crate::embed::{Embedder, HashEmbedder, UpstreamEmbedder, unit};
use crate::openai::prompt_norm_hash;
use crate::stats::{Stats, StatsSnapshot};
use parking_lot::RwLock;
use partition::{Entry, Partition, Probe};
use std::collections::HashMap;
use std::hash::BuildHasher;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn now_ms() -> u64 {
   SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default()
      .as_millis() as u64
}

const SHARDS: usize = 16;
const MAX_PARTITIONS: usize = 8192;
/// One tenant can't push every other tenant's partitions out.
const MAX_SCOPES_PER_TENANT: usize = 1024;
/// Entry ids are `partition << SEQ_BITS | sequence`.
const SEQ_BITS: u32 = 40;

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

struct Slot {
   number: u64,
   tenant: Arc<str>,
   scope: u64,
   used_ms: AtomicU64,
   next_seq: AtomicU64,
   part: RwLock<Partition>,
}

type Scopes = HashMap<u64, Arc<Slot>>;
type Shard = RwLock<HashMap<Arc<str>, Scopes>>;

pub struct SemanticCache {
   config: SemCacheConfig,
   embedder: Box<dyn Embedder>,
   shards: [Shard; SHARDS],
   hasher: std::collections::hash_map::RandomState,
   /// Partition number → slot, for invalidation by entry id.
   numbers: RwLock<HashMap<u64, Arc<Slot>>>,
   next_number: AtomicU64,
   bytes: AtomicUsize,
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
         shards: std::array::from_fn(|_| Shard::default()),
         hasher: Default::default(),
         numbers: RwLock::default(),
         next_number: AtomicU64::new(1),
         bytes: AtomicUsize::new(0),
         stats: Stats::default(),
      }
   }

   pub fn config(&self) -> &SemCacheConfig {
      &self.config
   }

   pub fn embedder_name(&self) -> &str {
      self.embedder.name()
   }

   /// Whether computing an embedding blocks on the network.
   pub fn embeds_remotely(&self) -> bool {
      self.config.embedder == EmbedderKind::Upstream
   }

   /// Approximate bytes held by cached entries.
   pub fn bytes(&self) -> usize {
      self.bytes.load(Ordering::Relaxed)
   }

   pub fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
      self
         .embedder
         .embed(text)
         .inspect_err(|_| Stats::bump(&self.stats.embed_errors))
   }

   fn shard(&self, tenant: &str) -> &Shard {
      &self.shards[self.hasher.hash_one(tenant) as usize % SHARDS]
   }

   fn slot(&self, tenant: &str, scope: u64) -> Option<Arc<Slot>> {
      let shard = self.shard(tenant).read();
      shard.get(tenant)?.get(&scope).cloned()
   }

   fn slot_or_create(&self, tenant: &str, scope: u64, dims: usize) -> Arc<Slot> {
      if let Some(slot) = self.slot(tenant, scope) {
         return slot;
      }
      if self.numbers.read().len() >= MAX_PARTITIONS {
         self.drop_coldest(|_| true);
      }
      let scopes = self
         .shard(tenant)
         .read()
         .get(tenant)
         .map_or(0, HashMap::len);
      if scopes >= MAX_SCOPES_PER_TENANT {
         self.drop_coldest(|s| &*s.tenant == tenant);
      }
      let mut shard = self.shard(tenant).write();
      let name = match shard.get_key_value(tenant) {
         Some((name, _)) => Arc::clone(name),
         None => Arc::from(tenant),
      };
      let slot = shard
         .entry(Arc::clone(&name))
         .or_default()
         .entry(scope)
         .or_insert_with(|| {
            let slot = Arc::new(Slot {
               number: self.next_number.fetch_add(1, Ordering::Relaxed),
               tenant: name,
               scope,
               used_ms: AtomicU64::new(now_ms()),
               next_seq: AtomicU64::new(1),
               part: RwLock::new(Partition::new(dims)),
            });
            self.numbers.write().insert(slot.number, Arc::clone(&slot));
            slot
         });
      Arc::clone(slot)
   }

   /// Drops the least recently used matching partition, empty ones first.
   fn drop_coldest(&self, matches: impl Fn(&Slot) -> bool) {
      let victim = self
         .numbers
         .read()
         .values()
         .filter(|s| matches(s))
         .min_by_key(|s| {
            (
               !s.part.read().is_reapable(),
               s.used_ms.load(Ordering::Relaxed),
            )
         })
         .cloned();
      if let Some(slot) = victim {
         self.remove_slot(&slot);
      }
   }

   /// Unlinks a partition; returns how many entries it held.
   fn remove_slot(&self, slot: &Arc<Slot>) -> usize {
      self.unlink(slot, |_| true)
   }

   /// Unlinks a partition that `wanted` still accepts under every lock.
   fn unlink(&self, slot: &Arc<Slot>, wanted: impl FnOnce(&Partition) -> bool) -> usize {
      // Lock order everywhere: shard, numbers, partition.
      let mut shard = self.shard(&slot.tenant).write();
      let mut numbers = self.numbers.write();
      let mut part = slot.part.write();
      if !wanted(&part) || numbers.remove(&slot.number).is_none() {
         return 0;
      }
      if let Some(scopes) = shard.get_mut(&*slot.tenant) {
         scopes.remove(&slot.scope);
         if scopes.is_empty() {
            shard.remove(&*slot.tenant);
         }
      }
      let (entries, bytes) = (part.len(), part.bytes());
      part.close();
      self.bytes.fetch_sub(bytes, Ordering::Relaxed);
      entries
   }

   fn hit(&self, e: &Entry, similarity: f32, exact: bool, now: u64) -> Lookup {
      Stats::bump(if exact {
         &self.stats.exact_hits
      } else {
         &self.stats.semantic_hits
      });
      Lookup::Hit(CacheHit {
         id: e.id,
         similarity,
         exact,
         response: Arc::clone(&e.response),
         age_ms: now.saturating_sub(e.created_ms),
         hits: e.touch(),
      })
   }

   fn exact_in(&self, slot: &Slot, hash: u64, prompt: &str, limit: f32) -> Option<Lookup> {
      let part = slot.part.read();
      // Invalidation marks entries at the configured threshold. At a lower
      // threshold a negative may apply even if the entry wasn't marked.
      if limit < self.config.threshold && part.has_negatives() {
         return None;
      }
      let now = now_ms();
      let entry = part.probe_exact(hash, prompt, now)?;
      slot.used_ms.store(now, Ordering::Relaxed);
      Some(self.hit(entry, 1.0, true, now))
   }

   fn vector_in(
      &self,
      slot: &Slot,
      hash: u64,
      prompt: &str,
      v: &[f32],
      threshold: f32,
      now: u64,
   ) -> Lookup {
      let part = slot.part.read();
      slot.used_ms.store(now, Ordering::Relaxed);
      match part.probe(hash, prompt, &unit(v), threshold, now) {
         Probe::Hit {
            entry,
            similarity,
            exact,
         } => self.hit(entry, similarity, exact, now),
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

   /// A normalized exact prompt match, found without computing an embedding.
   pub fn lookup_exact(&self, tenant: &str, scope: u64, prompt: &str) -> Option<Lookup> {
      let slot = self.slot(tenant, scope)?;
      self.exact_in(
         &slot,
         prompt_norm_hash(prompt),
         prompt,
         self.config.threshold,
      )
   }

   /// Lookup with a precomputed embedding; proxy embeds once and reuses it on miss.
   pub fn lookup_vector(
      &self,
      tenant: &str,
      scope: u64,
      prompt: &str,
      v: &[f32],
      threshold: Option<f32>,
   ) -> Lookup {
      let Some(slot) = self.slot(tenant, scope) else {
         Stats::bump(&self.stats.misses);
         return Lookup::Miss;
      };
      let threshold = threshold.unwrap_or(self.config.threshold);
      self.vector_in(
         &slot,
         prompt_norm_hash(prompt),
         prompt,
         v,
         threshold,
         now_ms(),
      )
   }

   pub fn lookup(
      &self,
      tenant: &str,
      scope: u64,
      prompt: &str,
      threshold: Option<f32>,
   ) -> Result<Lookup, String> {
      let Some(slot) = self.slot(tenant, scope) else {
         Stats::bump(&self.stats.misses);
         return Ok(Lookup::Miss);
      };
      let hash = prompt_norm_hash(prompt);
      let limit = threshold.unwrap_or(self.config.threshold);
      if let Some(hit) = self.exact_in(&slot, hash, prompt, limit) {
         return Ok(hit);
      }
      let v = self.embed(prompt)?;
      Ok(self.vector_in(&slot, hash, prompt, &v, limit, now_ms()))
   }

   fn insert(&self, slot: &Slot, entry: Entry, v: &[f32]) -> Option<usize> {
      let mut part = slot.part.write();
      let before = part.bytes();
      let evicted = part.insert(
         entry,
         &unit(v),
         self.config.threshold,
         self.config.max_entries,
      )?;
      let after = part.bytes();
      drop(part);
      self.bytes.fetch_add(after, Ordering::Relaxed);
      self.bytes.fetch_sub(before, Ordering::Relaxed);
      Some(evicted + self.enforce_budget(slot))
   }

   /// Evicts until the byte budget holds: the writing partition pays first.
   fn enforce_budget(&self, writer: &Slot) -> usize {
      let max = self.config.max_bytes;
      let mut evicted = self.evict_from(writer, 1);
      while max != 0 && self.bytes() > max {
         let coldest = self
            .numbers
            .read()
            .values()
            .filter(|s| s.number != writer.number && s.part.read().len() > 0)
            .min_by_key(|s| s.used_ms.load(Ordering::Relaxed))
            .cloned();
         let Some(slot) = coldest else { break };
         evicted += self.evict_from(&slot, 0);
      }
      evicted
   }

   fn evict_from(&self, slot: &Slot, keep: usize) -> usize {
      let max = self.config.max_bytes;
      let mut evicted = 0;
      if max == 0 || self.bytes() <= max {
         return 0;
      }
      let mut part = slot.part.write();
      while self.bytes() > max && part.len() > keep {
         let before = part.bytes();
         if !part.evict_one() {
            break;
         }
         self
            .bytes
            .fetch_sub(before - part.bytes(), Ordering::Relaxed);
         evicted += 1;
      }
      evicted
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
      let slot = self.slot_or_create(tenant, scope, v.len());
      let now = now_ms();
      let ttl = ttl
         .unwrap_or(self.config.ttl)
         .as_millis()
         .min(u64::MAX as u128) as u64;
      slot.used_ms.store(now, Ordering::Relaxed);
      let response: Arc<[u8]> = response.into();
      let id = self.new_id(&slot);
      let entry = Entry::new(
         id,
         prompt.to_string(),
         response,
         now,
         now.saturating_add(ttl),
         0,
      );
      let evicted = self.insert(&slot, entry, v)?;
      Stats::bump(&self.stats.stored);
      self
         .stats
         .evicted
         .fetch_add(evicted as u64, Ordering::Relaxed);
      Some(id)
   }

   fn new_id(&self, slot: &Slot) -> u64 {
      let seq = slot.next_seq.fetch_add(1, Ordering::Relaxed) & ((1 << SEQ_BITS) - 1);
      ((slot.number << SEQ_BITS) | seq) & (u64::MAX >> 1)
   }

   pub fn store(
      &self,
      tenant: &str,
      scope: u64,
      prompt: &str,
      response: impl Into<Arc<[u8]>>,
      ttl: Option<Duration>,
   ) -> Result<Option<u64>, String> {
      let v = self.embed(prompt)?;
      Ok(self.store_vector(tenant, scope, prompt, &v, response, ttl))
   }

   /// Runs `f` on a partition and settles its byte count.
   fn mutate<R>(&self, slot: &Slot, f: impl FnOnce(&mut Partition) -> R) -> R {
      let mut part = slot.part.write();
      let before = part.bytes();
      let r = f(&mut part);
      let after = part.bytes();
      drop(part);
      self.bytes.fetch_add(after, Ordering::Relaxed);
      self.bytes.fetch_sub(before, Ordering::Relaxed);
      r
   }

   /// Negative-caches one entry: it is removed, its prompt neighbourhood is
   /// blocked and its exact answer can never be cached again.
   pub fn invalidate(&self, id: u64) -> bool {
      let Some(slot) = self.numbers.read().get(&(id >> SEQ_BITS)).cloned() else {
         return false;
      };
      let threshold = self.config.threshold;
      let done = self.mutate(&slot, |p| p.invalidate(id, threshold));
      if done {
         Stats::bump(&self.stats.invalidated);
      }
      done
   }

   /// Blocks a prompt (and drops every cached answer similar to it).
   pub fn invalidate_prompt(
      &self,
      tenant: &str,
      scope: u64,
      prompt: &str,
   ) -> Result<usize, String> {
      let embedded = self.embed(prompt)?;
      let v = unit(&embedded);
      let slot = self.slot_or_create(tenant, scope, v.len());
      let threshold = self.config.threshold;
      let n = self.mutate(&slot, |p| {
         let purged = p.purge_similar(&v, threshold);
         p.block_vector(&v, threshold);
         purged
      });
      self
         .stats
         .invalidated
         .fetch_add(n as u64, Ordering::Relaxed);
      Ok(n)
   }

   fn all_slots(&self) -> Vec<Arc<Slot>> {
      self.numbers.read().values().cloned().collect()
   }

   /// Drops every partition of `tenant` (or everything); returns entries removed.
   pub fn flush(&self, tenant: Option<&str>) -> usize {
      self
         .all_slots()
         .iter()
         .filter(|s| tenant.is_none_or(|t| &*s.tenant == t))
         .map(|s| self.remove_slot(s))
         .sum()
   }

   pub fn sweep(&self) -> usize {
      let now = now_ms();
      let mut expired = 0;
      for slot in self.all_slots() {
         if slot.part.read().sweep_due(now) {
            expired += self.mutate(&slot, |p| p.sweep(now));
         }
         if slot.part.read().is_reapable() {
            self.unlink(&slot, Partition::is_reapable);
         }
      }
      self
         .stats
         .expired
         .fetch_add(expired as u64, Ordering::Relaxed);
      expired
   }

   pub fn stats(&self) -> StatsSnapshot {
      let slots = self.all_slots();
      let entries: usize = slots.iter().map(|s| s.part.read().len()).sum();
      self.stats.snapshot(entries as u64, slots.len() as u64)
   }

   pub fn export_entries(&self) -> Vec<CachedEntrySnapshot> {
      let now = now_ms();
      let mut out = Vec::new();
      for slot in self.all_slots() {
         let part = slot.part.read();
         part.for_each_live(now, |e, vector| {
            out.push(CachedEntrySnapshot {
               tenant: slot.tenant.to_string(),
               scope: slot.scope,
               prompt: e.prompt.clone(),
               response: e.response.to_vec(),
               vector,
               created_ms: e.created_ms,
               expires_ms: e.expires_ms,
               hits: e.hit_count(),
            });
         });
      }
      out
   }

   pub fn import_entry(&self, snap: CachedEntrySnapshot) {
      if snap.expires_ms <= now_ms() || snap.vector.is_empty() {
         return;
      }
      let slot = self.slot_or_create(&snap.tenant, snap.scope, snap.vector.len());
      let id = self.new_id(&slot);
      let response: Arc<[u8]> = Arc::from(snap.response);
      let entry = Entry::new(
         id,
         snap.prompt,
         response,
         snap.created_ms,
         snap.expires_ms,
         snap.hits,
      );
      self.insert(&slot, entry, &snap.vector);
   }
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
         .store(
            "acme",
            1,
            "How do I reset my password?",
            b"{\"a\":1}".to_vec(),
            None,
         )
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
      assert!(matches!(
         c.lookup("globex", 1, "how to reset password", None)
            .unwrap(),
         Lookup::Miss
      ));
      assert!(matches!(
         c.lookup("acme", 2, "how to reset password", None).unwrap(),
         Lookup::Miss
      ));
      assert!(matches!(
         c.lookup("acme", 1, "How do I reset my password?", None)
            .unwrap(),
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
      assert!(matches!(
         c.lookup("t", 0, "reset my password", None).unwrap(),
         Lookup::Blocked
      ));
      assert_eq!(
         c.store(
            "t",
            0,
            "totally different topic",
            b"bad answer".to_vec(),
            None
         )
         .unwrap(),
         None
      );
      assert_eq!(c.flush(Some("t")), 0);
      assert_eq!(c.stats().partitions, 0);
   }

   #[test]
   fn relaxed_exact_hits_only_embed_when_a_negative_may_apply() {
      struct Counting(Arc<AtomicUsize>);
      impl Embedder for Counting {
         fn name(&self) -> &str {
            "counting"
         }
         fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(if text == "blocked" {
               vec![0.8, 0.6]
            } else {
               vec![1.0, 0.0]
            })
         }
      }
      let calls = Arc::new(AtomicUsize::new(0));
      let c =
         SemanticCache::with_embedder(SemCacheConfig::default(), Box::new(Counting(calls.clone())));
      c.store_vector("t", 1, "prompt", &[1.0, 0.0], &b"answer"[..], None)
         .unwrap();
      assert!(matches!(
         c.lookup("t", 1, "Prompt", Some(0.7)).unwrap(),
         Lookup::Hit(CacheHit { exact: true, .. })
      ));
      assert_eq!(calls.load(Ordering::Relaxed), 0);
      // The negative is below the configured similarity, but above 0.7.
      assert_eq!(c.invalidate_prompt("t", 1, "blocked").unwrap(), 0);
      assert!(matches!(
         c.lookup("t", 1, "prompt", Some(0.7)).unwrap(),
         Lookup::Blocked
      ));
      assert_eq!(calls.load(Ordering::Relaxed), 2);
      assert!(matches!(
         c.lookup("t", 1, "prompt", None).unwrap(),
         Lookup::Hit(_)
      ));
      assert_eq!(calls.load(Ordering::Relaxed), 2);
   }

   #[test]
   fn exact_hits_survive_unrelated_negatives_but_not_matching_ones() {
      struct Counting(HashEmbedder, Arc<AtomicUsize>);
      impl Embedder for Counting {
         fn name(&self) -> &str {
            "counting"
         }
         fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
            self.1.fetch_add(1, Ordering::Relaxed);
            self.0.embed(text)
         }
      }
      let calls = Arc::new(AtomicUsize::new(0));
      let config = SemCacheConfig {
         threshold: 0.8,
         ..Default::default()
      };
      let c = SemanticCache::with_embedder(
         config,
         Box::new(Counting(HashEmbedder::new(384), calls.clone())),
      );
      c.store("t", 0, "reset my password", &b"a"[..], None)
         .unwrap()
         .unwrap();
      c.store("t", 0, "weather in tokyo", &b"b"[..], None)
         .unwrap()
         .unwrap();
      c.invalidate_prompt("t", 0, "reset my password").unwrap();
      let before = calls.load(Ordering::Relaxed);
      assert!(matches!(
         c.lookup("t", 0, "Weather in  Tokyo", None).unwrap(),
         Lookup::Hit(CacheHit { exact: true, .. })
      ));
      assert_eq!(
         calls.load(Ordering::Relaxed),
         before,
         "an exact hit needs no embedding"
      );
      assert!(matches!(
         c.lookup("t", 0, "reset my password", None).unwrap(),
         Lookup::Blocked
      ));
   }

   #[test]
   fn the_byte_budget_holds_and_is_returned_when_entries_go() {
      let c = SemanticCache::new(SemCacheConfig {
         max_bytes: 256 * 1024,
         ..Default::default()
      });
      for i in 0..400 {
         let prompt = format!("question number {i} about topic {}", i * 7919);
         c.store(&format!("t{}", i % 5), 0, &prompt, vec![b'x'; 2048], None)
            .unwrap();
         assert!(c.bytes() <= 256 * 1024, "over budget at {i}: {}", c.bytes());
      }
      assert!(c.stats().entries > 0);
      c.flush(None);
      assert_eq!(c.bytes(), 0);
   }

   #[test]
   fn creating_partitions_evicts_the_coldest_of_the_same_tenant_only() {
      let c = cache();
      c.store("quiet", 1, "keep this answer", &b"kept"[..], None)
         .unwrap()
         .unwrap();
      for scope in 0..(MAX_SCOPES_PER_TENANT as u64 + 200) {
         c.invalidate_prompt("noisy", scope, "block me").unwrap();
      }
      assert!(c.stats().partitions <= MAX_SCOPES_PER_TENANT as u64 + 1);
      assert!(matches!(
         c.lookup("quiet", 1, "keep this answer", None).unwrap(),
         Lookup::Hit(_)
      ));
   }

   #[test]
   fn concurrent_lookups_stores_and_sweeps_keep_counts_consistent() {
      let c = Arc::new(SemanticCache::new(SemCacheConfig {
         max_entries: 200,
         max_bytes: 512 * 1024,
         ttl: Duration::from_millis(5),
         ..Default::default()
      }));
      std::thread::scope(|scope| {
         for t in 0..4 {
            let c = Arc::clone(&c);
            scope.spawn(move || {
               for i in 0..400 {
                  let tenant = format!("t{}", i % 3);
                  let prompt = format!("prompt {t} {i}");
                  let id = c.store(&tenant, 0, &prompt, &b"answer"[..], None).unwrap();
                  let _ = c.lookup(&tenant, 0, &prompt, None);
                  if i % 50 == 0
                     && let Some(id) = id
                  {
                     c.invalidate(id);
                  }
                  if i % 97 == 0 {
                     c.flush(Some(&tenant));
                  }
                  c.sweep();
               }
            });
         }
      });
      std::thread::sleep(Duration::from_millis(10));
      c.sweep();
      assert_eq!(c.stats().entries, 0);
      c.flush(None);
      assert_eq!(c.bytes(), 0);
   }
}
