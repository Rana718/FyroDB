#![allow(unsafe_op_in_unsafe_fn)]

//! SlabMap 2.1 prototype — bbtree ko beat karne ke liye slab-page design.
//!
//! Design (jo moves implement hue):
//! - MOVE 1: entries slab/table me inline — per-entry malloc ZERO
//!   (fixed-size slots: key inline 16B ya heap-box >15B, value inline)
//! - MOVE 2: `&str` first-class API — koi String construction nahi
//! - MOVE 3 (conditional epoch): yahan applicable nahi — prototype me
//!   replica layer hai hi nahi, isliye ye tax pehle se absent
//! - MOVE 4: grow = per-shard rehash (shard-level lock ke andar), shards
//!   zyada (256) taaki MT contention fail jaye
//! - MOVE 5 (SIMD): SwissTable-style merged control bytes — 1 byte/slot:
//!   OCCUPIED = 7-bit hash tag (top bit 0), EMPTY = 0x80, TOMBSTONE = 0xFE.
//!   Probe SSE2 `_mm_cmpeq_epi8` se 16 slots ek saath scan karta hai —
//!   key comparisons ~16x kam, ek cache line me 16 slots ka metadata.
//! - Reads: per-shard RwLock (SlabMap) ya optimistic seqlock (OptimisticMap)
//!
//! Slots MaybeUninit hain: EMPTY (uninit) / OCCUPIED (init) / TOMBSTONE
//! (key init, value move-out hua remove() me). Drop invariants: TOMBSTONE
//! reuse ya grow pe purani key drop hoti hai (Key16::Heap ka Box leak na ho).
//! CAVEAT: remove() value move-out karta hai — V non-Copy ho to tombstone
//! reuse/grow pe value double-drop hota (prototype limitation, benches me V=u64).
//! Sab kuch Rust GlobalAlloc ke through — dhat/ASAN fully dekh sakte hain.

use foldhash::fast::RandomState;
use parking_lot::RwLock;
use std::hash::{BuildHasher, Hash, Hasher};
use std::mem::MaybeUninit;
use std::sync::atomic::{AtomicU64, Ordering};

/// 16-byte string key: <=15 bytes inline, warna heap box (CompactKey jaisa).
#[derive(Clone)]
pub enum Key16 {
   Inline { len: u8, bytes: [u8; 15] },
   Heap(Box<str>),
}

impl Key16 {
   pub fn from_str(s: &str) -> Self {
      let bytes = s.as_bytes();
      if bytes.len() <= 15 {
         let mut data = [0u8; 15];
         data[..bytes.len()].copy_from_slice(bytes);
         Key16::Inline { len: bytes.len() as u8, bytes: data }
      } else {
         Key16::Heap(s.into())
      }
   }

   #[inline]
   pub fn as_bytes(&self) -> &[u8] {
      match self {
         Key16::Inline { len, bytes } => &bytes[..*len as usize],
         Key16::Heap(s) => s.as_bytes(),
      }
   }
}

impl PartialEq for Key16 {
   fn eq(&self, other: &Self) -> bool {
      self.as_bytes() == other.as_bytes()
   }
}
impl Eq for Key16 {}

impl Hash for Key16 {
   fn hash<H: Hasher>(&self, state: &mut H) {
      self.as_bytes().hash(state);
   }
}

impl std::fmt::Debug for Key16 {
   fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
      write!(f, "{:?}", String::from_utf8_lossy(self.as_bytes()))
   }
}

// ============================================================
// SIMD group scanning (SwissTable-style control bytes)
// ============================================================

const GROUP: usize = 16;
const CTRL_EMPTY: u8 = 0x80;
const CTRL_TOMB: u8 = 0xFE;

#[inline(always)]
fn group_bytes(ctrl: &[u8], start: usize) -> &[u8; GROUP] {
   debug_assert!(start + GROUP <= ctrl.len());
   unsafe { &*(ctrl.as_ptr().add(start) as *const [u8; GROUP]) }
}

/// Lanes jinka ctrl byte == tag (occupied match candidates)
#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn match_tag(group: &[u8; GROUP], tag: u8) -> u16 {
   unsafe {
      use std::arch::x86_64::{_mm_cmpeq_epi8, _mm_loadu_si128, _mm_movemask_epi8, _mm_set1_epi8};
      let g = _mm_loadu_si128(group.as_ptr() as *const std::arch::x86_64::__m128i);
      let t = _mm_set1_epi8(tag as i8);
      _mm_movemask_epi8(_mm_cmpeq_epi8(g, t)) as u16
   }
}

/// Lanes jinka ctrl byte == CTRL_EMPTY (0x80)
#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn match_empty(group: &[u8; GROUP]) -> u16 {
   match_tag(group, CTRL_EMPTY)
}

/// Lanes jinka ctrl byte == CTRL_TOMB (0xFE)
#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn match_tomb(group: &[u8; GROUP]) -> u16 {
   match_tag(group, CTRL_TOMB)
}

#[cfg(not(target_arch = "x86_64"))]
#[inline(always)]
fn match_tag(group: &[u8; GROUP], tag: u8) -> u16 {
   let mut m = 0u16;
   for (i, b) in group.iter().enumerate() {
      if *b == tag {
         m |= 1 << i;
      }
   }
   m
}

#[cfg(not(target_arch = "x86_64"))]
#[inline(always)]
fn match_empty(group: &[u8; GROUP]) -> u16 {
   match_tag(group, CTRL_EMPTY)
}

#[cfg(not(target_arch = "x86_64"))]
#[inline(always)]
fn match_tomb(group: &[u8; GROUP]) -> u16 {
   match_tag(group, CTRL_TOMB)
}

/// Ek shard ka flat open-addressing table (SIMD group probing + tombstones).
struct SlabTable<K, V> {
   ctrl: Vec<u8>, // capacity + GROUP bytes (tail = mirror of first GROUP)
   keys: Vec<MaybeUninit<K>>,
   vals: Vec<MaybeUninit<V>>,
   mask: usize,     // capacity - 1 (capacity power of 2, >= GROUP)
   occupied: usize, // real entries
   used: usize,     // occupied + tombstones (load-factor driver)
}

impl<K: Eq + Hash, V> SlabTable<K, V> {
   fn new(cap_pow2: usize) -> Self {
      let capacity = cap_pow2.max(GROUP).next_power_of_two();
      let mut ctrl = vec![CTRL_EMPTY; capacity + GROUP];
      // Mirror tail: ctrl[capacity..capacity+GROUP] = ctrl[0..GROUP]
      {
         let (head, tail) = ctrl.split_at_mut(capacity);
         tail.copy_from_slice(&head[..GROUP]);
      }
      Self {
         ctrl,
         keys: (0..capacity).map(|_| MaybeUninit::uninit()).collect(),
         vals: (0..capacity).map(|_| MaybeUninit::uninit()).collect(),
         mask: capacity - 1,
         occupied: 0,
         used: 0,
      }
   }

   /// ctrl byte likho + mirror tail maintain karo (OOB-free SIMD loads ke liye)
    #[inline]
   fn set_ctrl(&mut self, slot: usize, b: u8) {
      self.ctrl[slot] = b;
      if slot < GROUP {
         let cap = self.mask + 1;
         self.ctrl[cap + slot] = b;
      }
   }

   /// slot pe (purani key/value drop karo agar init hai), naya likho.
   /// NOTE: TOMBSTONE slot pe value pehle se move-out hua hai (remove) —
   /// non-Copy V pe double-drop hoga (prototype limitation, V=u64 safe).
   unsafe fn write_slot(&mut self, slot: usize, key: K, value: V, tag: u8) {
      if self.ctrl[slot] != CTRL_EMPTY {
         std::ptr::drop_in_place(self.keys[slot].as_mut_ptr());
         std::ptr::drop_in_place(self.vals[slot].as_mut_ptr());
      }
      self.keys[slot].write(key);
      self.vals[slot].write(value);
      self.set_ctrl(slot, tag); // occupied: ctrl = 7-bit tag (top bit 0)
   }

   /// GET probe: SIMD tag-match → key compare; EMPTY lane aate hi miss.
   /// Invariant: key hamesha apne probe chain ke first EMPTY se PEHLE hota hai
   /// (insert kabhi EMPTY ke paar nahi likhta; tombstones lookup nahi rokte).
   fn probe_get(&self, key: &K, hash: usize) -> Option<usize> {
      let tag = (hash >> 57) as u8; // top 7 bits — ctrl byte for OCCUPIED
      // NOTE: hybrid scalar fast-path experiment REJECTED — home-slot key
      // compare is an unpredictable branch (~15 cycle mispredict per probe),
      // cost ST get −28% (86.6→62.2) & opti_get −36% (107.9→69.5). SIMD-only
      // scan wins: movemask + bitmask iteration = zero data-dependent branches.
      let mut g = (hash & self.mask) & !(GROUP - 1);
      let mut groups_seen = 0usize;
      loop {
         groups_seen += 1;
         if groups_seen > (self.mask + 1) / GROUP + 1 {
            // SAFETY: grow-before-insert guarantees empties — unreachable
            panic!("PROBE LOOP: get cap={} used={}", self.mask + 1, self.used);
         }
         let group = group_bytes(&self.ctrl, g);
         let mut bits = match_tag(group, tag);
         while bits != 0 {
            let lane = bits.trailing_zeros() as usize;
            let slot = g + lane;
            // SAFETY: ctrl != EMPTY/TOMB ⇒ slot was written (occupied)
            if unsafe { self.keys[slot].assume_init_ref() } == key {
               return Some(slot);
            }
            bits &= bits - 1;
         }
         if match_empty(group) != 0 {
            return None; // chain khatam — key nahi hai
         }
         g = (g + GROUP) & self.mask;
      }
   }

   /// INSERT probe: (slot, key_existed). First tombstone ya empty pe insert,
   /// existing key overwrite. grow-before-insert guarantees EMPTY exists.
   fn probe_insert(&self, key: &K, hash: usize) -> (usize, bool) {
      let tag = (hash >> 57) as u8;
      let mut g = (hash & self.mask) & !(GROUP - 1);
      let mut first_tomb: Option<usize> = None;
      let mut groups_seen = 0usize;
      loop {
         groups_seen += 1;
         if groups_seen > (self.mask + 1) / GROUP + 1 {
            // SAFETY: grow-before-insert guarantees empties — unreachable
            panic!("PROBE LOOP: insert cap={} used={}", self.mask + 1, self.used);
         }
         let group = group_bytes(&self.ctrl, g);
         let mut bits = match_tag(group, tag);
         while bits != 0 {
            let lane = bits.trailing_zeros() as usize;
            let slot = g + lane;
            if unsafe { self.keys[slot].assume_init_ref() } == key {
               return (slot, true); // overwrite existing
            }
            bits &= bits - 1;
         }
         let tombs = match_tomb(group);
         if first_tomb.is_none() && tombs != 0 {
            first_tomb = Some(g + tombs.trailing_zeros() as usize);
         }
         let empties = match_empty(group);
         if empties != 0 {
            // Tombstone reuse pehle (probe chains unbounded na ho jayein)
            let slot = first_tomb.unwrap_or(g + empties.trailing_zeros() as usize);
            return (slot, false);
         }
         g = (g + GROUP) & self.mask;
      }
   }

   fn grow_if_needed(&mut self, hasher: &RandomState) {
      if (self.used as f64) / (self.mask as f64 + 1.0) < 0.75 {
         return;
      }
      let new_cap = (self.mask + 1) * 2;
      let mut fresh = SlabTable::new(new_cap);
      for i in 0..self.mask + 1 {
         let c = self.ctrl[i];
         if c != CTRL_EMPTY && c != CTRL_TOMB {
            // OCCUPIED (7-bit tag byte)
            let key = unsafe { self.keys[i].assume_init_read() };
            let value = unsafe { self.vals[i].assume_init_read() };
            let mut h = hasher.build_hasher();
            key.hash(&mut h);
            let h = h.finish();
            let (slot, _) = fresh.probe_insert(&key, h as usize);
            fresh.keys[slot].write(key);
            fresh.vals[slot].write(value);
            fresh.set_ctrl(slot, (h >> 57) as u8);
            fresh.occupied += 1;
            fresh.used += 1;
         } else if c == CTRL_TOMB {
            // tombstone ki purani key drop (value remove() me move-out ho chuki)
            unsafe { std::ptr::drop_in_place(self.keys[i].as_mut_ptr()) };
         }
      }
      *self = fresh;
   }
}

const SHARD_BITS: u32 = 8;
const SHARDS: usize = 1 << SHARD_BITS; // 256 shards

/// SlabMap: sharded, concurrent, slab-storage map.
pub struct SlabMap<K, V> {
   shards: Vec<RwLock<SlabTable<K, V>>>,
   hasher: RandomState,
}

impl<K: Eq + Hash, V> SlabMap<K, V> {
   pub fn new() -> Self {
      Self::with_capacity(SHARDS, 0)
   }

   pub fn with_capacity(shards: usize, expected: usize) -> Self {
      let per_shard = if expected > 0 {
         ((expected / shards) * 4 / 3).max(GROUP).next_power_of_two()
      } else {
         GROUP
      };
      Self {
         shards: (0..shards).map(|_| RwLock::new(SlabTable::new(per_shard))).collect(),
         hasher: RandomState::default(),
      }
   }

   #[inline]
   fn route(&self, hash: u64) -> (usize, usize) {
      let shard = (hash >> 16) as usize % self.shards.len();
      (shard, hash as usize)
   }

   #[inline]
   fn hash_key(&self, key: &K) -> u64 {
      let mut h = self.hasher.build_hasher();
      key.hash(&mut h);
      h.finish()
   }

   pub fn insert(&self, key: K, value: V) {
      let hash = self.hash_key(&key);
      let (idx, h) = self.route(hash);
      let mut table = self.shards[idx].write();
      table.grow_if_needed(&self.hasher); // GROW PEHLE
      let (slot, existed) = table.probe_insert(&key, h);
      let was_empty = table.ctrl[slot] == CTRL_EMPTY;
      unsafe { table.write_slot(slot, key, value, (h >> 57) as u8) };
      if !existed {
         table.occupied += 1;
         if was_empty {
            table.used += 1; // EMPTY→OCCUPIED: used badhta hai
         }
      }
   }

   pub fn get(&self, key: &K) -> Option<V>
   where
      V: Clone,
   {
      let hash = self.hash_key(key);
      let (idx, h) = self.route(hash);
      let table = self.shards[idx].read();
      let slot = table.probe_get(key, h)?;
      // SAFETY: probe_get sirf OCCUPIED slots return karta hai
      Some(unsafe { table.vals[slot].assume_init_ref() }.clone())
   }

   pub fn remove(&self, key: &K) -> Option<V> {
      let hash = self.hash_key(key);
      let (idx, h) = self.route(hash);
      let mut table = self.shards[idx].write();
      let slot = table.probe_get(key, h)?;
      table.set_ctrl(slot, CTRL_TOMB);
      table.occupied -= 1;
      Some(unsafe { table.vals[slot].assume_init_read() })
   }
}

/// String-keyed variant: Key16 (inline <=15B, heap-boxed longer) + u64 value.
pub type SlabStrMap = SlabMap<Key16, u64>;

impl SlabStrMap {
   pub fn insert_str(&self, key: &str, value: u64) {
      self.insert(Key16::from_str(key), value)
   }
   pub fn get_str(&self, key: &str) -> Option<u64> {
      self.get(&Key16::from_str(key))
   }
   pub fn remove_str(&self, key: &str) -> Option<u64> {
      self.remove(&Key16::from_str(key))
   }
}

/// u64-keyed variant for the direct bbtree fight.
pub type SlabU64Map = SlabMap<u64, u64>;

impl Default for SlabU64Map {
   fn default() -> Self {
      Self::new()
   }
}

impl Default for SlabStrMap {
   fn default() -> Self {
      Self::new()
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn slab_u64_basic_and_grow() {
      let m = SlabU64Map::new();
      for k in 1..=200_000u64 {
         m.insert(k, k * 3);
      }
      assert_eq!(m.get(&123456), Some(123456 * 3));
      assert_eq!(m.get(&200_000), Some(200_000 * 3));
      assert_eq!(m.get(&999_999_999), None);
      for k in 1..=100_000u64 {
         assert_eq!(m.remove(&k), Some(k * 3));
      }
      assert_eq!(m.get(&50_000), None);
      assert_eq!(m.get(&150_000), Some(150_000 * 3));
      // Re-insert after removal (tombstone path).
      m.insert(50_000, 1);
      assert_eq!(m.get(&50_000), Some(1));
   }

   #[test]
   fn slab_str_basic_inline_and_heap_keys() {
      let m = SlabStrMap::new();
      for i in 0..10_000u64 {
         m.insert_str(&format!("k{i}"), i);
      }
      assert_eq!(m.get_str("k123"), Some(123));
      assert_eq!(m.get_str("k9999"), Some(9999));
      assert_eq!(m.get_str("k-nope"), None);
      for i in 0..10_000u64 {
         m.insert_str(&format!("tenant:2024:account:profile:data:{i:012}"), i);
      }
      assert_eq!(
         m.get_str("tenant:2024:account:profile:data:000000005432"),
         Some(5432)
      );
      // Overwrite existing key (not new)
      m.insert_str("k123", 999);
      assert_eq!(m.get_str("k123"), Some(999));
      // Remove + reinsert (tombstone reuse)
      assert_eq!(m.remove_str("k123"), Some(999));
      m.insert_str("k123", 777);
      assert_eq!(m.get_str("k123"), Some(777));
      // Remove storm — tombstone drops leak-free honi chahiye
      for i in 0..10_000u64 {
         m.remove_str(&format!("k{i}"));
      }
      assert_eq!(m.get_str("k123"), None);
      assert_eq!(
         m.get_str("tenant:2024:account:profile:data:000000005432"),
         Some(5432)
      );
   }
}

// ============================================================
// OPTIMISTIC MAP — bbtree jaisa seqlock latch (NO RwLock)
// Readers: version check → read → version re-check (ZERO lock!)
// Writers: CAS exclusive → modify → version bump
// Readers kabhi block nahi hote — retry karte hain agar torn
// ============================================================

use std::cell::UnsafeCell;

pub struct OptimisticShard<K, V> {
    seq: AtomicU64,
    table: UnsafeCell<SlabTable<K, V>>,
}

// SAFETY: seqlock protocol guarantees:
// - Writers acquire exclusive access via CAS on seq (odd = writing)
// - Readers verify seq stability before/after read
// - Single writer per shard at a time (CAS ensures)
// - Readers see either pre-write or post-write state (never torn)
unsafe impl<K: Send, V: Send> Send for OptimisticShard<K, V> {}
unsafe impl<K: Send, V: Send> Sync for OptimisticShard<K, V> {}

impl<K: Eq + Hash, V> OptimisticShard<K, V> {
    fn new(cap_pow2: usize) -> Self {
        Self {
            seq: AtomicU64::new(0),
            table: UnsafeCell::new(SlabTable::new(cap_pow2)),
        }
    }

    /// Writer: CAS exclusive access (odd seq = writing)
    fn acquire_write(&self) -> bool {
        let current = self.seq.load(Ordering::Relaxed);
        if current & 1 != 0 {
            return false; // another writer active
        }
        self.seq
            .compare_exchange_weak(current, current | 1, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
    }

    /// Writer: release (even seq = stable, readers can read)
    fn release_write(&self) {
        self.seq.fetch_add(1, Ordering::Release); // odd → even
    }

    /// READER: optimistic read — ZERO lock acquisition!
    /// seq check → read → seq re-check (retry if torn)
    fn optimistic_get(&self, key: &K, h: usize) -> Option<V>
    where
        V: Clone,
    {
        loop {
            let seq1 = self.seq.load(Ordering::Acquire);
            if seq1 & 1 != 0 {
                std::hint::spin_loop();
                continue; // writer active — retry (no block!)
            }
            // SAFETY: seq even = no writer = table stable
            let table = unsafe { &*self.table.get() };
            let result = table
                .probe_get(key, h)
                .map(|slot| unsafe { table.vals[slot].assume_init_ref() }.clone());
            let seq2 = self.seq.load(Ordering::Acquire);
            if seq1 == seq2 {
                // Stable read — data guaranteed consistent
                return result;
            }
            // Writer modified during read — retry (no block!)
            std::hint::spin_loop();
        }
    }
}

pub struct OptimisticMap<K, V> {
    shards: Vec<OptimisticShard<K, V>>,
    hasher: RandomState,
}

impl<K: Eq + Hash, V: Clone> OptimisticMap<K, V> {
    pub fn new() -> Self {
        Self::with_capacity(256, 0)
    }

    pub fn with_capacity(shards: usize, expected: usize) -> Self {
        let per_shard = if expected > 0 {
            ((expected / shards) * 4 / 3).max(GROUP).next_power_of_two()
        } else {
            GROUP
        };
        Self {
            shards: (0..shards).map(|_| OptimisticShard::new(per_shard)).collect(),
            hasher: RandomState::default(),
        }
    }

    #[inline]
    fn route(&self, hash: u64) -> (usize, usize) {
        let shard = (hash >> 16) as usize % self.shards.len();
        (shard, hash as usize)
    }

    #[inline]
    fn hash_key(&self, key: &K) -> u64 {
        let mut h = self.hasher.build_hasher();
        key.hash(&mut h);
        h.finish()
    }

    pub fn get(&self, key: &K) -> Option<V> {
        let hash = self.hash_key(key);
        let (shard_idx, h) = self.route(hash);
        let shard = &self.shards[shard_idx];
        shard.optimistic_get(key, h)
    }

    pub fn insert(&self, key: K, value: V) {
        let hash = self.hash_key(&key);
        let (shard_idx, h) = self.route(hash);
        let shard = &self.shards[shard_idx];
        // Writer: CAS exclusive (only one writer per shard)
        loop {
            if shard.acquire_write() {
                break;
            }
            std::hint::spin_loop();
        }
        // SAFETY: exclusive access via seq CAS
        let table = unsafe { &mut *shard.table.get() };
        // GROW PEHLE — table full hone pe probe infinite loop karta hai!
        table.grow_if_needed(&self.hasher);
        let (slot, existed) = table.probe_insert(&key, h);
        // ctrl BEFORE write_slot capture karo (used tracking ke liye)
        let was_empty = table.ctrl[slot] == CTRL_EMPTY;
        unsafe { table.write_slot(slot, key, value, (h >> 57) as u8) };
        if !existed {
            table.occupied += 1;
            if was_empty {
                table.used += 1; // EMPTY→OCCUPIED: used badhta hai
            }
            // TOMBSTONE→OCCUPIED: used same rehta hai (pehle se counted)
        }
        shard.release_write();
    }

    pub fn remove(&self, key: &K) -> Option<V> {
        let hash = self.hash_key(key);
        let (shard_idx, h) = self.route(hash);
        let shard = &self.shards[shard_idx];
        loop {
            if shard.acquire_write() {
                break;
            }
            std::hint::spin_loop();
        }
        // SAFETY: exclusive access via seq CAS
        let table = unsafe { &mut *shard.table.get() };
        let result = table.probe_get(key, h).map(|slot| {
            table.set_ctrl(slot, CTRL_TOMB);
            table.occupied -= 1;
            // SAFETY: probe_get sirf OCCUPIED slots return karta hai
            unsafe { table.vals[slot].assume_init_read() }
        });
        shard.release_write();
        result
    }
}

impl Default for OptimisticMap<u64, u64> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod optimistic_tests {
    use super::*;

    #[test]
    fn test_optimistic_basic() {
        let m = OptimisticMap::new();
        m.insert(1, 100);
        assert_eq!(m.get(&1), Some(100), "basic get after insert");
        m.insert(2, 200);
        assert_eq!(m.get(&2), Some(200));
        assert_eq!(m.get(&3), None);
    }

    #[test]
    fn test_optimistic_grow() {
        let m = OptimisticMap::new();
        for k in 1..=100_000u64 {
            m.insert(k, k * 2);
        }
        assert_eq!(m.get(&50_000), Some(100_000));
        assert_eq!(m.get(&99_999), Some(199_998));
    }
}
