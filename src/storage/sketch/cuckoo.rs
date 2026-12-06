//! 16-bit partial-key Cuckoo filter (Fan et al.) supporting deletions and RedisBloom expansion.

use super::hash::{Rng, hash64};
use crate::storage::codec::{ByteReader, ByteWriter};
use std::io;

pub const DEFAULT_CAPACITY: u64 = 1024;
pub const DEFAULT_BUCKET_SIZE: u8 = 2;
pub const DEFAULT_MAX_ITERATIONS: u16 = 20;
pub const DEFAULT_EXPANSION: u16 = 2;
const EMPTY: u16 = 0;
const MAX_LAYERS: usize = 32;
/// Slots in one layer (512 MiB).
const MAX_SLOTS: u64 = 1 << 28;

#[derive(Clone)]
struct Layer {
   slots: Vec<u16>,
   /// Power of two.
   buckets: u64,
}

impl Layer {
   fn new(buckets: u64, bucket_size: u8) -> Option<Self> {
      let buckets = buckets.max(1).checked_next_power_of_two()?;
      let slots = buckets.checked_mul(bucket_size as u64);
      let slots = slots.filter(|&n| n <= MAX_SLOTS)?;
      Some(Self {
         slots: vec![EMPTY; slots as usize],
         buckets,
      })
   }

   #[inline]
   fn bucket(&mut self, idx: u64, bs: usize) -> &mut [u16] {
      let start = idx as usize * bs;
      &mut self.slots[start..start + bs]
   }

   #[inline]
   fn bucket_ref(&self, idx: u64, bs: usize) -> &[u16] {
      let start = idx as usize * bs;
      &self.slots[start..start + bs]
   }
}

/// Hashed form of an item: its fingerprint and primary bucket hash.
#[derive(Clone, Copy)]
struct Key {
   fp: u16,
   h: u64,
}

impl Key {
   fn of(item: &[u8]) -> Self {
      let h = hash64(item, 0x0c0c_0c0c);
      let fp = match (h >> 48) as u16 {
         EMPTY => 1,
         f => f,
      };
      Self { fp, h }
   }
}

#[inline]
fn alt_index(idx: u64, fp: u16, buckets: u64) -> u64 {
   (idx ^ hash64(&fp.to_le_bytes(), 0x5bd1_e995)) & (buckets - 1)
}

#[derive(Clone)]
pub struct CuckooFilter {
   layers: Vec<Layer>,
   bucket_size: u8,
   max_iterations: u16,
   /// 0 means the filter refuses inserts once full.
   expansion: u16,
   capacity: u64,
   inserted: u64,
   deleted: u64,
   rng: Rng,
}

pub struct CuckooInfo {
   pub size: usize,
   pub buckets: u64,
   pub filters: usize,
   pub inserted: u64,
   pub deleted: u64,
   pub bucket_size: u8,
   pub expansion: u16,
   pub max_iterations: u16,
}

impl CuckooFilter {
   pub fn new(
      capacity: u64,
      bucket_size: u8,
      max_iterations: u16,
      expansion: u16,
   ) -> Result<Self, &'static str> {
      if capacity < 2 {
         return Err("ERR Capacity must be at least 2");
      }
      if !(1..=255).contains(&bucket_size) {
         return Err("ERR Bucket size must be between 1 and 255");
      }
      if max_iterations == 0 {
         return Err("ERR Max iterations must be at least 1");
      }
      let buckets = capacity.div_ceil(bucket_size as u64);
      Ok(Self {
         layers: vec![
            Layer::new(buckets, bucket_size).ok_or("ERR cuckoo filter dimensions too large")?,
         ],
         bucket_size,
         max_iterations,
         expansion,
         capacity,
         inserted: 0,
         deleted: 0,
         rng: Rng::new(capacity ^ 0xC0FFEE),
      })
   }

   fn bs(&self) -> usize {
      self.bucket_size as usize
   }

   pub fn count(&self, item: &[u8]) -> u64 {
      let k = Key::of(item);
      let bs = self.bs();
      self
         .layers
         .iter()
         .map(|l| {
            let i1 = k.h & (l.buckets - 1);
            let i2 = alt_index(i1, k.fp, l.buckets);
            let a = l.bucket_ref(i1, bs).iter().filter(|&&s| s == k.fp).count();
            let b = if i2 == i1 {
               0
            } else {
               l.bucket_ref(i2, bs).iter().filter(|&&s| s == k.fp).count()
            };
            (a + b) as u64
         })
         .sum()
   }

   pub fn contains(&self, item: &[u8]) -> bool {
      self.count(item) > 0
   }

   /// Kick-out insertion into one layer; undone on failure so a full
   /// layer never loses an existing fingerprint.
   fn insert_into(layer: &mut Layer, k: Key, bs: usize, max_iter: u16, rng: &mut Rng) -> bool {
      let i1 = k.h & (layer.buckets - 1);
      let i2 = alt_index(i1, k.fp, layer.buckets);
      for idx in [i1, i2] {
         if let Some(slot) = layer.bucket(idx, bs).iter_mut().find(|s| **s == EMPTY) {
            *slot = k.fp;
            return true;
         }
      }
      let mut idx = if rng.next_u64() & 1 == 0 { i1 } else { i2 };
      let mut fp = k.fp;
      let mut stack = [(0u64, 0usize, 0u16); 64];
      let mut heap = Vec::new();
      let mut len = 0usize;
      for _ in 0..max_iter {
         let victim = (rng.next_u64() % bs as u64) as usize;
         let bucket = layer.bucket(idx, bs);
         let entry = (idx, victim, bucket[victim]);
         if heap.is_empty() && len < stack.len() {
            stack[len] = entry;
            len += 1;
         } else {
            if heap.is_empty() {
               heap.extend_from_slice(&stack[..len]);
            }
            heap.push(entry);
         }
         std::mem::swap(&mut fp, &mut bucket[victim]);
         idx = alt_index(idx, fp, layer.buckets);
         if let Some(slot) = layer.bucket(idx, bs).iter_mut().find(|s| **s == EMPTY) {
            *slot = fp;
            return true;
         }
      }
      let trail: &[(u64, usize, u16)] = if heap.is_empty() {
         &stack[..len]
      } else {
         &heap
      };
      for &(idx, slot, old) in trail.iter().rev() {
         layer.bucket(idx, bs)[slot] = old;
      }
      false
   }

   pub fn add(&mut self, item: &[u8]) -> Result<(), &'static str> {
      let k = Key::of(item);
      let bs = self.bs();
      let max_iter = self.max_iterations;
      let last = self.layers.len() - 1;
      if Self::insert_into(&mut self.layers[last], k, bs, max_iter, &mut self.rng) {
         self.inserted = self.inserted.saturating_add(1);
         return Ok(());
      }
      if self.expansion == 0 || self.layers.len() >= MAX_LAYERS {
         return Err("ERR Filter is full");
      }
      let growth = (self.expansion as u64).max(1);
      let buckets = self.layers[last]
         .buckets
         .saturating_mul(growth.next_power_of_two());
      let Some(mut layer) = Layer::new(buckets, self.bucket_size) else {
         return Err("ERR Filter is full");
      };
      if !Self::insert_into(&mut layer, k, bs, max_iter, &mut self.rng) {
         return Err("ERR Filter is full");
      }
      self.layers.push(layer);
      self.inserted = self.inserted.saturating_add(1);
      Ok(())
   }

   /// Adds only when absent; false when the item (probably) exists.
   pub fn add_nx(&mut self, item: &[u8]) -> Result<bool, &'static str> {
      if self.contains(item) {
         return Ok(false);
      }
      self.add(item).map(|_| true)
   }

   /// Removes one occurrence, newest layer first.
   pub fn delete(&mut self, item: &[u8]) -> bool {
      let k = Key::of(item);
      let bs = self.bs();
      for layer in self.layers.iter_mut().rev() {
         let i1 = k.h & (layer.buckets - 1);
         let i2 = alt_index(i1, k.fp, layer.buckets);
         for idx in [i1, i2] {
            if let Some(slot) = layer.bucket(idx, bs).iter_mut().find(|s| **s == k.fp) {
               *slot = EMPTY;
               self.deleted = self.deleted.saturating_add(1);
               return true;
            }
         }
      }
      false
   }

   pub fn memory_bytes(&self) -> usize {
      self.layers.iter().map(|l| l.slots.len() * 2).sum::<usize>() + 64
   }

   pub fn shrink_to_fit(&mut self) {
      self.layers.shrink_to_fit();
   }

   pub fn info(&self) -> CuckooInfo {
      CuckooInfo {
         size: self.memory_bytes(),
         buckets: self.layers.iter().map(|l| l.buckets).sum(),
         filters: self.layers.len(),
         inserted: self.inserted.saturating_sub(self.deleted),
         deleted: self.deleted,
         bucket_size: self.bucket_size,
         expansion: self.expansion,
         max_iterations: self.max_iterations,
      }
   }

   pub(super) fn encode(&self, w: &mut ByteWriter) {
      w.u8(self.bucket_size)
         .u32(self.max_iterations as u32)
         .u32(self.expansion as u32)
         .u64(self.capacity)
         .u64(self.inserted)
         .u64(self.deleted)
         .u64(self.rng.state())
         .u32(self.layers.len() as u32);
      for l in &self.layers {
         w.u64(l.buckets).u32(l.slots.len() as u32);
         for s in &l.slots {
            w.raw(&s.to_le_bytes());
         }
      }
   }

   pub(super) fn decode(r: &mut ByteReader<'_>) -> io::Result<Self> {
      let bad = |m: &'static str| io::Error::new(io::ErrorKind::InvalidData, m);
      let bucket_size = r.u8()?;
      let max_iterations = r.u32()? as u16;
      let expansion = r.u32()? as u16;
      let capacity = r.u64()?;
      let inserted = r.u64()?;
      let deleted = r.u64()?;
      let rng = Rng::new(r.u64()?);
      let n = r.len()?;
      if bucket_size == 0 || n == 0 || n > MAX_LAYERS {
         return Err(bad("corrupt cuckoo header"));
      }
      let mut layers = Vec::with_capacity(n);
      for _ in 0..n {
         let buckets = r.u64()?;
         let len = r.len()?;
         if !buckets.is_power_of_two() || buckets.saturating_mul(bucket_size as u64) != len as u64 {
            return Err(bad("corrupt cuckoo layer"));
         }
         let raw = r.raw(len * 2)?;
         let slots = raw
            .as_chunks::<2>()
            .0
            .iter()
            .map(|&c| u16::from_le_bytes(c))
            .collect();
         layers.push(Layer { slots, buckets });
      }
      Ok(Self {
         layers,
         bucket_size,
         max_iterations,
         expansion,
         capacity,
         inserted,
         deleted,
         rng,
      })
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn insert_lookup_delete_and_expand() {
      let mut f = CuckooFilter::new(64, 2, 20, 1).unwrap();
      for i in 0..400u32 {
         f.add(&i.to_le_bytes()).unwrap();
      }
      assert!((0..400u32).all(|i| f.contains(&i.to_le_bytes())));
      assert!(f.info().filters > 1);
      assert!(f.delete(&7u32.to_le_bytes()));
      assert!(f.info().deleted == 1);
      assert!(!f.add_nx(&8u32.to_le_bytes()).unwrap());
   }

   #[test]
   fn non_expanding_filter_reports_full_without_losing_items() {
      let mut f = CuckooFilter::new(4, 1, 5, 0).unwrap();
      let mut added = Vec::new();
      for i in 0..64u32 {
         if f.add(&i.to_le_bytes()).is_ok() {
            added.push(i);
         }
      }
      assert!(added.len() < 64);
      assert!(added.iter().all(|i| f.contains(&i.to_le_bytes())));
   }
}
