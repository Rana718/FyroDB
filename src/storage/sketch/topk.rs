//! Top-K heavy hitters using HeavyKeeper exponential-decay counters and sorted leader heap.

use super::hash::{Rng, hash64};
use crate::storage::codec::{ByteReader, ByteWriter};
use std::io;

pub const DEFAULT_WIDTH: u32 = 8;
pub const DEFAULT_DEPTH: u32 = 7;
pub const DEFAULT_DECAY: f64 = 0.9;
/// Decay draws per increment are capped; beyond this a bucket simply loses.
const MAX_DECAY_STEPS: u64 = 1 << 16;

#[derive(Clone, Copy, Default)]
struct Bucket {
   fp: u32,
   count: u64,
}

const DECAY_LUT_LEN: usize = 512;

#[derive(Clone)]
pub struct TopK {
   k: u32,
   width: u32,
   depth: u32,
   decay: f64,
   ln_decay: f64,
   decay_pow: Box<[f64; DECAY_LUT_LEN]>,
   buckets: Vec<Bucket>,
   /// Current leaders, unordered; K is small so linear scans are cheapest.
   heap: Vec<(String, u64)>,
   rng: Rng,
}

impl TopK {
   pub fn new(k: u32, width: u32, depth: u32, decay: f64) -> Result<Self, &'static str> {
      if k == 0 || width == 0 || depth == 0 {
         return Err("ERR TopK: invalid k, width or depth");
      }
      if !(decay > 0.0 && decay <= 1.0) {
         return Err("ERR TopK: decay must be in (0, 1]");
      }
      if width as u64 * depth as u64 > 1 << 26 || k > 1 << 26 {
         return Err("ERR TopK: dimensions too large");
      }
      let mut decay_pow = Box::new([1.0f64; DECAY_LUT_LEN]);
      for (i, slot) in decay_pow.iter_mut().enumerate().skip(1) {
         *slot = decay.powi(i as i32);
      }
      Ok(Self {
         k,
         width,
         depth,
         decay,
         ln_decay: decay.ln(),
         decay_pow,
         buckets: vec![Bucket::default(); width as usize * depth as usize],
         heap: Vec::with_capacity(k.min(1024) as usize),
         rng: Rng::new(0x70F_C0DE ^ k as u64),
      })
   }

   fn fingerprint(item: &[u8]) -> u32 {
      (hash64(item, 0x7070) as u32).max(1)
   }

   #[inline]
   fn decay_prob(&self, count: u64) -> f64 {
      if (count as usize) < DECAY_LUT_LEN {
         self.decay_pow[count as usize]
      } else {
         let logp = (count as f64) * self.ln_decay;
         if logp <= -746.0 { 0.0 } else { logp.exp() }
      }
   }

   /// HeavyKeeper update; returns the new frequency estimate.
   fn bump(&mut self, item: &[u8], incr: u64) -> u64 {
      let fp = Self::fingerprint(item);
      let mut est = 0u64;
      for row in 0..self.depth {
         let col = hash64(item, row as u64 + 101) % self.width as u64;
         let b_idx = row as usize * self.width as usize + col as usize;
         if self.buckets[b_idx].count == 0 {
            self.buckets[b_idx] = Bucket { fp, count: incr };
            est = est.max(incr);
            continue;
         }
         if self.buckets[b_idx].fp == fp {
            self.buckets[b_idx].count = self.buckets[b_idx].count.saturating_add(incr);
            est = est.max(self.buckets[b_idx].count);
            continue;
         }
         let mut remaining = incr;
         let mut steps = 0u64;
         let mut b = self.buckets[b_idx];
         while remaining > 0 && b.count > 0 && steps < MAX_DECAY_STEPS {
            let p = self.decay_prob(b.count);
            if p <= 0.0 {
               break;
            }
            if remaining == 1 {
               if self.rng.next_f64() < p {
                  b.count -= 1;
               }
               remaining = 0;
               break;
            }
            let budget = remaining.min(MAX_DECAY_STEPS - steps);
            if p >= 1.0 {
               let drop = budget.min(b.count);
               b.count -= drop;
               remaining -= drop;
               break;
            }
            // Inverse-CDF geometric skip computes next decrement in O(1) per count drop.
            let u = (1.0 - self.rng.next_f64()).max(f64::MIN_POSITIVE);
            let fails = (u.ln() / (-p).ln_1p()).floor();
            if fails >= budget as f64 {
               break;
            }
            let advance = fails as u64 + 1;
            steps += advance;
            remaining -= advance;
            b.count -= 1;
         }
         if b.count == 0 && remaining > 0 {
            b = Bucket {
               fp,
               count: remaining,
            };
            est = est.max(remaining);
         }
         self.buckets[b_idx] = b;
      }
      est
   }

   /// Increments `item`; returns the leader it displaced, if any.
   pub fn incr_by(&mut self, item: &str, incr: u64) -> Option<String> {
      if incr == 0 {
         return None;
      }
      let est = self.bump(item.as_bytes(), incr);
      if let Some(slot) = self.heap.iter_mut().find(|(name, _)| name == item) {
         slot.1 = slot.1.max(est);
         return None;
      }
      if self.heap.len() < self.k as usize {
         self.heap.push((item.to_string(), est));
         return None;
      }
      let (min_idx, min_count) = self
         .heap
         .iter()
         .enumerate()
         .map(|(i, (_, c))| (i, *c))
         .min_by_key(|&(_, c)| c)?;
      if est > min_count {
         let old = std::mem::replace(&mut self.heap[min_idx], (item.to_string(), est));
         return Some(old.0);
      }
      None
   }

   pub fn contains(&self, item: &str) -> bool {
      self.heap.iter().any(|(name, _)| name == item)
   }

   /// Current estimate for `item` (0 when it was never seen).
   pub fn count(&self, item: &str) -> u64 {
      if let Some((_, c)) = self.heap.iter().find(|(name, _)| name == item) {
         return *c;
      }
      let fp = Self::fingerprint(item.as_bytes());
      (0..self.depth)
         .filter_map(|row| {
            let col = hash64(item.as_bytes(), row as u64 + 101) % self.width as u64;
            let b = self.buckets[row as usize * self.width as usize + col as usize];
            (b.fp == fp).then_some(b.count)
         })
         .max()
         .unwrap_or(0)
   }

   /// Leaders ordered by count, highest first.
   pub fn list(&self) -> Vec<(String, u64)> {
      let mut out = self.heap.clone();
      out.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
      out
   }

   pub fn params(&self) -> (u32, u32, u32, f64) {
      (self.k, self.width, self.depth, self.decay)
   }

   pub fn memory_bytes(&self) -> usize {
      self.buckets.len() * 16 + self.heap.iter().map(|(n, _)| n.len() + 32).sum::<usize>()
   }

   pub fn shrink_to_fit(&mut self) {
      self.heap.shrink_to_fit();
   }

   pub(super) fn encode(&self, w: &mut ByteWriter) {
      w.u32(self.k)
         .u32(self.width)
         .u32(self.depth)
         .f64(self.decay)
         .u64(self.rng.state());
      for b in &self.buckets {
         w.u32(b.fp).u64(b.count);
      }
      w.u32(self.heap.len() as u32);
      for (name, count) in &self.heap {
         w.bytes(name.as_bytes()).u64(*count);
      }
   }

   pub(super) fn decode(r: &mut ByteReader<'_>) -> io::Result<Self> {
      let k = r.u32()?;
      let width = r.u32()?;
      let depth = r.u32()?;
      let decay = r.f64()?;
      let rng = r.u64()?;
      if (width as u64 * depth as u64).saturating_mul(12) > r.remaining() as u64 {
         return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt TopK header",
         ));
      }
      let mut t = Self::new(k, width, depth, decay)
         .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "corrupt TopK header"))?;
      t.rng = Rng::new(rng);
      for b in t.buckets.iter_mut() {
         b.fp = r.u32()?;
         b.count = r.u64()?;
      }
      let n = r.len()?;
      if n > k as usize {
         return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt TopK heap",
         ));
      }
      for _ in 0..n {
         let name = crate::storage::key_str(r.bytes()?).to_owned();
         let count = r.u64()?;
         t.heap.push((name, count));
      }
      Ok(t)
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn tracks_heavy_hitters() {
      let mut t = TopK::new(3, 64, 4, 0.9).unwrap();
      for _ in 0..200 {
         t.incr_by("hot", 1);
      }
      for _ in 0..100 {
         t.incr_by("warm", 1);
      }
      for i in 0..300 {
         t.incr_by(&format!("cold{i}"), 1);
      }
      let leaders: Vec<String> = t.list().into_iter().map(|(n, _)| n).collect();
      assert_eq!(leaders[0], "hot");
      assert!(t.contains("warm"));
      assert!(t.count("hot") >= 150);
   }
}
