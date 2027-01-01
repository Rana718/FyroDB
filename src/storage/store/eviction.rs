//! `maxmemory`: evicts keys on the write path, before a write is refused.

use super::*;
use std::sync::atomic::{AtomicU8, AtomicU32};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub enum Policy {
   NoEviction,
   VolatileLru,
   AllkeysLru,
   VolatileTtl,
}

impl Policy {
   const ALL: [(Self, &'static str); 4] = [
      (Self::NoEviction, "noeviction"),
      (Self::VolatileLru, "volatile-lru"),
      (Self::AllkeysLru, "allkeys-lru"),
      (Self::VolatileTtl, "volatile-ttl"),
   ];

   pub fn parse(name: &str) -> Option<Self> {
      let known = Self::ALL.iter();
      let mut known = known.filter(|(_, known)| known.eq_ignore_ascii_case(name));
      known.next().map(|&(policy, _)| policy)
   }

   pub fn name(self) -> &'static str {
      Self::ALL[self as usize].1
   }

   fn is_lru(self) -> bool {
      matches!(self, Self::VolatileLru | Self::AllkeysLru)
   }
}

pub(super) struct Eviction {
   /// Bytes, 0 for no limit.
   limit: AtomicUsize,
   policy: AtomicU8,
   samples: AtomicUsize,
   evicted: AtomicU64,
   /// When keys were last used, by the low bits of their hash. Keys that share a
   /// place keep each other young. Exists while an LRU policy has a limit.
   used_at: ArcSwapOption<Vec<AtomicU32>>,
   tracking: AtomicBool,
   /// In 1/64 s since `began`, which is enough for two years.
   clock: AtomicU32,
   began: Instant,
   walk: parking_lot::Mutex<Walk>,
   /// Keys evicted from the shard being walked: their entries go when it is compacted.
   dead: AtomicUsize,
}

impl Default for Eviction {
   fn default() -> Self {
      Self {
         limit: AtomicUsize::new(0),
         policy: AtomicU8::new(Policy::NoEviction as u8),
         samples: AtomicUsize::new(5),
         evicted: AtomicU64::new(0),
         used_at: ArcSwapOption::empty(),
         tracking: AtomicBool::new(false),
         clock: AtomicU32::new(1),
         began: Instant::now(),
         walk: Default::default(),
         dead: AtomicUsize::new(0),
      }
   }
}

/// Where the search for keys to evict is, in map order, which is random to the keys.
#[derive(Default)]
struct Walk {
   shard: usize,
   slot: usize,
   /// Best first.
   candidates: Vec<Candidate>,
   /// Shards walked since the last key that the policy may evict.
   fruitless: usize,
   /// The TTL generation in which no key had a deadline.
   barren: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Candidate {
   /// The lowest goes first: a deadline or a time of use.
   rank: u64,
   shard: usize,
   slot: usize,
}

const MAX_CANDIDATES: usize = 16;
const CHUNK_SLOTS: usize = 256;
/// With a candidate at hand, look at no more slots than this for others.
const ENOUGH_SLOTS: usize = 4_096;
/// The longest that one command makes room before it runs.
const COMMAND_BUDGET: Duration = Duration::from_micros(500);

thread_local! {
   /// Store, limit, and the thread's allocation total that ends its allowance.
   static ALLOWANCE: std::cell::Cell<(u64, usize, i64)> = const { std::cell::Cell::new((0, 0, 0)) };
}

impl Store {
   pub fn maxmemory(&self) -> usize {
      self.eviction.limit.load(Ordering::Relaxed)
   }

   pub fn maxmemory_policy(&self) -> Policy {
      Policy::ALL[self.eviction.policy.load(Ordering::Relaxed) as usize].0
   }

   pub fn maxmemory_samples(&self) -> usize {
      self.eviction.samples.load(Ordering::Relaxed)
   }

   pub fn evicted_keys(&self) -> u64 {
      self.eviction.evicted.load(Ordering::Relaxed)
   }

   /// `limit` in bytes, 0 for none.
   pub fn set_maxmemory(&self, limit: usize, policy: Policy, samples: usize) {
      let eviction = &self.eviction;
      let mut walk = eviction.walk.lock();
      *walk = Walk::default();
      eviction.dead.store(0, Ordering::Relaxed);
      eviction.policy.store(policy as u8, Ordering::Relaxed);
      eviction.samples.store(samples.max(1), Ordering::Relaxed);
      self.tick_eviction_clock();
      let places = (limit / 256).clamp(1 << 10, 1 << 26).next_power_of_two();
      let tracking = limit != 0 && policy.is_lru();
      if !tracking {
         eviction.used_at.store(None);
      } else if (eviction.used_at.load().as_ref()).is_none_or(|used| used.len() != places) {
         let used_at = (0..places).map(|_| AtomicU32::new(0)).collect();
         eviction.used_at.store(Some(Arc::new(used_at)));
      }
      eviction.tracking.store(tracking, Ordering::Release);
      eviction.limit.store(limit, Ordering::Release);
      ALLOWANCE.set((0, 0, 0));
   }

   fn tick_eviction_clock(&self) {
      let now = 1 + self.eviction.began.elapsed().as_millis() / 16;
      let now = u32::try_from(now).unwrap_or(u32::MAX);
      self.eviction.clock.store(now, Ordering::Relaxed);
   }

   /// Every 100 ms: the LRU clock, and memory that grew without a command.
   pub fn eviction_tick(&self) {
      if self.limits_memory() {
         self.tick_eviction_clock();
         let guard = self.command_guard(usize::MAX);
         self.make_room(Duration::from_millis(10));
         drop(guard);
         // On an idle server nobody else frees the tables that were replaced.
         if customhash::retired_bytes() != 0 {
            customhash::force_collect();
         }
      }
   }

   /// Whether commands have to note the keys they use.
   #[inline(always)]
   pub(crate) fn tracks_use(&self) -> bool {
      self.eviction.tracking.load(Ordering::Relaxed)
   }

   pub(crate) fn note_use(&self, key: &[u8]) {
      self.note_use_of(&[self.data.locate_bytes(key).0]);
   }

   pub(crate) fn note_use_of(&self, hashes: &[u64]) {
      let now = self.eviction.clock.load(Ordering::Relaxed);
      if let Some(used_at) = self.eviction.used_at.load().as_ref() {
         for &hash in hashes {
            let place = &used_at[hash as u32 as usize & (used_at.len() - 1)];
            // Hot keys then share their line between the workers.
            if place.load(Ordering::Relaxed) != now {
               place.store(now, Ordering::Relaxed);
            }
         }
      }
   }

   #[cfg(test)]
   pub(crate) fn last_use_of(&self, key: &str) -> u32 {
      let used_at = self.eviction.used_at.load_full().unwrap();
      let place = self.data.locate_bytes(key.as_bytes()).0 as u32 as usize;
      used_at[place & (used_at.len() - 1)].load(Ordering::Relaxed)
   }

   #[inline(always)]
   pub(crate) fn limits_memory(&self) -> bool {
      self.maxmemory() != 0
   }

   /// Whether memory is below `maxmemory`, after evicting keys if need be. Only a
   /// thread that used up its share of the room left adds up the memory in use.
   pub(super) fn has_room(&self) -> bool {
      let (store, limit, until) = ALLOWANCE.get();
      if (store, limit) == (self.store_id, self.maxmemory())
         && rust_zmalloc::thread_allocated() < until
      {
         return true;
      }
      self.make_room(COMMAND_BUDGET)
   }

   /// Memory in use, without what is freed as soon as no thread can be reading it
   /// and without the replication log, which every eviction makes longer.
   fn evictable_memory(&self) -> usize {
      let dead =
         self.eviction.dead.load(Ordering::Relaxed) * customhash::entry_size::<StoreValue>();
      let log = self.replication.get().map_or(0, |log| log.retained_bytes());
      rust_zmalloc::used_memory()
         .saturating_sub(customhash::retired_bytes())
         .saturating_sub(dead + log)
   }

   fn make_room(&self, budget: Duration) -> bool {
      let limit = self.maxmemory();
      let used = self.evictable_memory();
      if used <= limit {
         let share = (limit - used) / (2 * self.worker_capacity().max(1));
         let until = rust_zmalloc::thread_allocated() + share as i64;
         ALLOWANCE.set((self.store_id, limit, until));
         return true;
      }
      // What is freed below must not extend an allowance from before.
      ALLOWANCE.set((0, 0, 0));
      // A replica keeps what its primary keeps.
      if self.cluster.enabled && !self.is_primary() {
         return true;
      }
      let policy = self.maxmemory_policy();
      if policy == Policy::NoEviction {
         return false;
      }
      // Slots cannot change hands while this is held. Whoever has it is quick.
      let _gate = if self.cluster.enabled {
         match self.cluster_write_fence.gate.try_lock() {
            Some(gate) => Some(gate),
            None => return true,
         }
      } else {
         None
      };
      self.tick_eviction_clock();
      let mut walk = self.eviction.walk.lock();
      // A little more than needed, so that not every write has to come here.
      let target = limit - limit / 256;
      let ends = Instant::now() + budget;
      while self.evictable_memory() > target {
         match self.evict_one(&mut walk, policy, ends) {
            Some(true) => {}
            Some(false) => return true,
            None => return self.evictable_memory() <= limit,
         }
         if Instant::now() >= ends {
            return true;
         }
      }
      true
   }

   /// `None`: the policy allows no key to go. `Some(false)`: out of time.
   fn evict_one(&self, walk: &mut Walk, policy: Policy, ends: Instant) -> Option<bool> {
      let generation = self.ttl_generation();
      if policy != Policy::AllkeysLru && walk.barren == Some(generation) {
         return None;
      }
      let now = crate::storage::value::now_ms();
      let used_at = self.eviction.used_at.load();
      let rank = |hash: u32, value: &StoreValue| -> Option<u64> {
         match (policy, value.expires_ms) {
            (_, deadline) if deadline != 0 && deadline <= now => Some(0),
            (Policy::VolatileTtl, deadline) if deadline != 0 => Some(deadline),
            (Policy::AllkeysLru, _) | (Policy::VolatileLru, 1..) => {
               let used_at = used_at.as_ref()?;
               let place = &used_at[hash as usize & (used_at.len() - 1)];
               Some(place.load(Ordering::Relaxed).into())
            }
            _ => None,
         }
      };
      loop {
         if !self.find_candidates(walk, &rank, ends) {
            return Some(false);
         }
         if walk.candidates.is_empty() {
            walk.barren = Some(generation);
            return None;
         }
         let best = walk.candidates.remove(0);
         // It may be another key by now, or one that was used again.
         let evicts = |hash, value: &StoreValue| {
            (rank(hash, value)? <= best.rank).then_some(value.expires_ms != 0)
         };
         let had_ttl = (self.data).take_slot_if(best.shard, best.slot, evicts, |key| {
            self.record_removal(key.as_bytes());
         });
         if let Some(had_ttl) = had_ttl {
            if had_ttl {
               self.sub_ttl();
            }
            if best.shard == walk.shard {
               self.eviction.dead.fetch_add(1, Ordering::Relaxed);
            }
            self.eviction.evicted.fetch_add(1, Ordering::Relaxed);
            return Some(true);
         }
      }
   }

   /// Walks on until it met `maxmemory-samples` keys that may go. `false`: out of
   /// time. It comes back with no candidate only after a walk over the whole map.
   fn find_candidates(
      &self,
      walk: &mut Walk,
      rank: &impl Fn(u32, &StoreValue) -> Option<u64>,
      ends: Instant,
   ) -> bool {
      let shards = self.map_shard_count();
      let mut wanted = self.maxmemory_samples();
      let mut looked = 0;
      // A shard of many keys gives the memory of its dead entries back on the way.
      let most_dead = self.maxmemory() / 64 / customhash::entry_size::<StoreValue>();
      if self.eviction.dead.load(Ordering::Relaxed) > most_dead.max(1_024) {
         self.eviction.dead.store(0, Ordering::Relaxed);
         self.data.compact_shard_with(walk.shard, 1);
      }
      while wanted != 0 && !(looked >= ENOUGH_SLOTS && !walk.candidates.is_empty()) {
         if walk.fruitless > shards {
            walk.fruitless = 0;
            return true;
         }
         let (shard, before) = (walk.shard, wanted);
         let mut next = None;
         if self.data.shard_live(shard) != 0 {
            let found = &mut walk.candidates;
            next = (self.data).visit_slots(shard, walk.slot, CHUNK_SLOTS, |slot, hash, value| {
               if let Some(rank) = rank(hash, value) {
                  found.retain(|c| (c.shard, c.slot) != (shard, slot));
                  let candidate = Candidate { rank, shard, slot };
                  found.insert(found.partition_point(|c| *c < candidate), candidate);
                  found.truncate(MAX_CANDIDATES);
                  wanted -= 1;
               }
               wanted != 0
            });
            looked += CHUNK_SLOTS;
         }
         if wanted != before {
            walk.fruitless = 0;
         }
         if let Some(next) = next {
            walk.slot = next;
         } else {
            if self.eviction.dead.swap(0, Ordering::Relaxed) != 0 {
               let least = (self.data.shard_live(shard) / 8).max(16);
               self.data.compact_shard_with(shard, least);
            }
            walk.fruitless += 1;
            walk.shard = (shard + 1) % shards;
            walk.slot = 0;
         }
         if Instant::now() >= ends && walk.candidates.is_empty() {
            return false;
         }
      }
      true
   }
}
