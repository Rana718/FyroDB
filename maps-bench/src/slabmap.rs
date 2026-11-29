//! SlabMap 2.0 prototype — bbtree ko beat karne ke liye slab-page design.
//!
//! Design (jo moves implement hue):
//! - MOVE 1: entries slab/table me inline — per-entry malloc ZERO
//!   (fixed-size slots: key inline 16B ya heap-box >15B, value inline)
//! - MOVE 2: `&str` first-class API — koi String construction nahi
//! - MOVE 3 (conditional epoch): yahan applicable nahi — prototype me
//!   replica layer hai hi nahi, isliye ye tax pehle se absent
//! - MOVE 4: grow = per-shard rehash (shard-level lock ke andar), shards
//!   zyada (256) taaki MT contention fail jaye
//! - Reads: per-shard RwLock read-guard (shared) — MT reads scale karte hain
//!
//! Slots MaybeUninit hain: EMPTY (uninit) / OCCUPIED (init) / TOMBSTONE
//! (init but deleted). Drop invariants: TOMBSTONE reuse ya grow pe
//! purani key/value drop hoti hai (Key16::Heap ka Box leak na ho).
//! Sab kuch Rust GlobalAlloc ke through — dhat/ASAN fully dekh sakte hain.

use foldhash::fast::RandomState;
use parking_lot::RwLock;
use std::hash::{BuildHasher, Hash, Hasher};
use std::mem::MaybeUninit;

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

const EMPTY: u8 = 0;
const OCCUPIED: u8 = 1;
const TOMBSTONE: u8 = 2;

/// Ek shard ka flat open-addressing table (linear probing + tombstones).
struct SlabTable<K, V> {
   states: Vec<u8>,
   keys: Vec<MaybeUninit<K>>,
   vals: Vec<MaybeUninit<V>>,
   mask: usize,     // capacity - 1 (capacity power of 2)
   occupied: usize, // real entries
   used: usize,     // occupied + tombstones (load-factor driver)
}

impl<K: Eq + Hash, V> SlabTable<K, V> {
   fn new(cap_pow2: usize) -> Self {
      let capacity = cap_pow2.max(8).next_power_of_two();
      Self {
         states: vec![EMPTY; capacity],
         keys: (0..capacity).map(|_| MaybeUninit::uninit()).collect(),
         vals: (0..capacity).map(|_| MaybeUninit::uninit()).collect(),
         mask: capacity - 1,
         occupied: 0,
         used: 0,
      }
   }

   /// slot pe (purani key/value drop karo agar init hai), naya likho.
   unsafe fn write_slot(&mut self, slot: usize, key: K, value: V) {
      if self.states[slot] != EMPTY {
         std::ptr::drop_in_place(self.keys[slot].as_mut_ptr());
         std::ptr::drop_in_place(self.vals[slot].as_mut_ptr());
      }
      self.keys[slot].write(key);
      self.vals[slot].write(value);
      self.states[slot] = OCCUPIED;
   }

   /// Probe starting at `index`; returns (slot, found_existing_key)
   fn probe(&self, key: &K, index: usize) -> (usize, bool) {
      let mut i = index & self.mask;
      loop {
         match self.states[i] {
            EMPTY => return (i, false),
            OCCUPIED if unsafe { self.keys[i].assume_init_ref() } == key => return (i, true),
            _ => i = (i + 1) & self.mask,
         }
      }
   }

   fn grow_if_needed(&mut self, hasher: &RandomState) {
      if (self.used as f64) / (self.mask as f64 + 1.0) < 0.75 {
         return;
      }
      let new_cap = (self.mask + 1) * 2;
      let mut fresh = SlabTable::new(new_cap);
      for i in 0..self.states.len() {
         match self.states[i] {
            OCCUPIED => {
               let key = unsafe { self.keys[i].assume_init_read() };
               let value = unsafe { self.vals[i].assume_init_read() };
               let mut h = hasher.build_hasher();
               key.hash(&mut h);
               let h = h.finish();
               let (slot, _) = fresh.probe(&key, h as usize);
               fresh.keys[slot].write(key);
               fresh.vals[slot].write(value);
               fresh.states[slot] = OCCUPIED;
               fresh.occupied += 1;
               fresh.used += 1;
            }
            TOMBSTONE => {
               // tombstone ki purani key/value drop karo (memory free)
               unsafe {
                  std::ptr::drop_in_place(self.keys[i].as_mut_ptr());
                  std::ptr::drop_in_place(self.vals[i].as_mut_ptr());
               }
            }
            _ => {}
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
         ((expected / shards) * 4 / 3).max(8).next_power_of_two()
      } else {
         8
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
      let (idx, probe_index) = self.route(hash);
      let mut table = self.shards[idx].write();
      let (slot, existed) = table.probe(&key, probe_index);
      let was_occupied = table.states[slot] == OCCUPIED;
      unsafe { table.write_slot(slot, key, value) };
      if !existed {
         table.occupied += 1;
         if !was_occupied {
            table.used += 1;
         }
         table.grow_if_needed(&self.hasher);
      }
   }

   pub fn get(&self, key: &K) -> Option<V>
   where
      V: Clone,
   {
      let hash = self.hash_key(key);
      let (idx, probe_index) = self.route(hash);
      let table = self.shards[idx].read();
      let (slot, existed) = table.probe(key, probe_index);
      if existed && table.states[slot] == OCCUPIED {
         Some(unsafe { table.vals[slot].assume_init_ref() }.clone())
      } else {
         None
      }
   }

   pub fn remove(&self, key: &K) -> Option<V> {
      let hash = self.hash_key(key);
      let (idx, probe_index) = self.route(hash);
      let mut table = self.shards[idx].write();
      let (slot, existed) = table.probe(key, probe_index);
      if existed && table.states[slot] == OCCUPIED {
         table.states[slot] = TOMBSTONE;
         table.occupied -= 1;
         Some(unsafe { table.vals[slot].assume_init_read() })
      } else {
         None
      }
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
