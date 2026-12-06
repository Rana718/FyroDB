//! Scalable Bloom filter (Almeida et al.) scaling capacity by `expansion` with halving error rate.

use super::hash::double_hash;
use crate::storage::codec::{ByteReader, ByteWriter};
use std::io;

pub const DEFAULT_ERROR: f64 = 0.01;
pub const DEFAULT_CAPACITY: u64 = 100;
pub const DEFAULT_EXPANSION: u32 = 2;
const TIGHTENING: f64 = 0.5;
const LN2_SQ: f64 = std::f64::consts::LN_2 * std::f64::consts::LN_2;
const MAX_BLOOM_BITS: u64 = 1 << 30;
const MAX_BLOOM_LAYERS: usize = 32;
const MAX_HASHES: u32 = 32;

#[derive(Clone)]
struct Layer {
   bits: Vec<u64>,
   nbits: u64,
   hashes: u32,
   capacity: u64,
   items: u64,
}

impl Layer {
   fn new(capacity: u64, error: f64) -> Result<Self, &'static str> {
      let capacity = capacity.max(1);
      let raw_bits = (-(capacity as f64) * error.max(f64::MIN_POSITIVE).ln()) / LN2_SQ;
      if !raw_bits.is_finite() || raw_bits > MAX_BLOOM_BITS as f64 {
         return Err("ERR bloom filter dimensions too large");
      }
      let nbits = (raw_bits.ceil() as u64).max(64);
      let hashes = ((nbits as f64 / capacity as f64) * std::f64::consts::LN_2)
         .round()
         .clamp(1.0, MAX_HASHES as f64) as u32;
      Ok(Self {
         bits: vec![0; nbits.div_ceil(64) as usize],
         nbits,
         hashes,
         capacity,
         items: 0,
      })
   }

   #[inline]
   fn probes(&self, h: (u64, u64)) -> impl Iterator<Item = u64> + '_ {
      (0..self.hashes as u64).map(move |i| h.0.wrapping_add(i.wrapping_mul(h.1)) % self.nbits)
   }

   fn contains(&self, h: (u64, u64)) -> bool {
      self
         .probes(h)
         .all(|bit| self.bits[(bit / 64) as usize] >> (bit % 64) & 1 == 1)
   }

   fn insert(&mut self, h: (u64, u64)) {
      for i in 0..self.hashes as u64 {
         let bit = h.0.wrapping_add(i.wrapping_mul(h.1)) % self.nbits;
         self.bits[(bit / 64) as usize] |= 1 << (bit % 64);
      }
      self.items = self.items.saturating_add(1);
   }

   fn bytes(&self) -> usize {
      self.bits.len() * 8
   }
}

#[derive(Clone)]
pub struct ScalableBloom {
   layers: Vec<Layer>,
   error: f64,
   /// 0 means non-scaling: the filter refuses inserts once full.
   expansion: u32,
}

pub struct BloomInfo {
   pub capacity: u64,
   pub size: usize,
   pub filters: usize,
   pub items: u64,
   pub expansion: Option<u32>,
}

impl ScalableBloom {
   pub fn new(error: f64, capacity: u64, expansion: u32) -> Result<Self, &'static str> {
      if !(error > 0.0 && error < 1.0) {
         return Err("ERR (0 < error rate range < 1)");
      }
      if capacity == 0 {
         return Err("ERR (capacity should be larger than 0)");
      }
      Ok(Self {
         layers: vec![Layer::new(capacity, error * TIGHTENING)?],
         error,
         expansion,
      })
   }

   pub fn contains(&self, item: &[u8]) -> bool {
      let h = double_hash(item);
      self.layers.iter().any(|l| l.contains(h))
   }

   /// True when newly added; false when it was (probably) present.
   pub fn add(&mut self, item: &[u8]) -> Result<bool, &'static str> {
      let h = double_hash(item);
      if self.layers.iter().any(|l| l.contains(h)) {
         return Ok(false);
      }
      let last = self.layers.last().expect("bloom has a layer");
      if last.items >= last.capacity {
         if self.expansion == 0 || self.layers.len() >= MAX_BLOOM_LAYERS {
            return Err("ERR non scaling filter is full");
         }
         let n = self.layers.len() as i32;
         let capacity = last.capacity.saturating_mul(self.expansion as u64);
         let error = self.error * TIGHTENING.powi(n + 1);
         self.layers.push(Layer::new(capacity, error)?);
      }
      self.layers.last_mut().expect("bloom has a layer").insert(h);
      Ok(true)
   }

   pub fn items(&self) -> u64 {
      self.layers.iter().fold(0, |n, l| n.saturating_add(l.items))
   }

   pub fn memory_bytes(&self) -> usize {
      self.layers.iter().map(Layer::bytes).sum::<usize>() + 64
   }

   pub fn shrink_to_fit(&mut self) {
      self.layers.shrink_to_fit();
   }

   pub fn info(&self) -> BloomInfo {
      BloomInfo {
         capacity: self
            .layers
            .iter()
            .fold(0, |n, l| n.saturating_add(l.capacity)),
         size: self.memory_bytes(),
         filters: self.layers.len(),
         items: self.items(),
         expansion: (self.expansion != 0).then_some(self.expansion),
      }
   }

   pub(super) fn encode(&self, w: &mut ByteWriter) {
      w.f64(self.error)
         .u32(self.expansion)
         .u32(self.layers.len() as u32);
      for l in &self.layers {
         w.u64(l.nbits).u32(l.hashes).u64(l.capacity).u64(l.items);
         w.u32(l.bits.len() as u32);
         for word in &l.bits {
            w.u64(*word);
         }
      }
   }

   pub(super) fn decode(r: &mut ByteReader<'_>) -> io::Result<Self> {
      let error = r.f64()?;
      let expansion = r.u32()?;
      let n = r.len()?;
      let mut layers = Vec::with_capacity(n.min(64));
      for _ in 0..n {
         let nbits = r.u64()?;
         let hashes = r.u32()?;
         let capacity = r.u64()?;
         let items = r.u64()?;
         let words = r.len()?;
         let known = nbits != 0 && words as u64 == nbits.div_ceil(64);
         if !known || !(1..=MAX_HASHES).contains(&hashes) || words * 8 > r.remaining() {
            return Err(io::Error::new(
               io::ErrorKind::InvalidData,
               "corrupt bloom layer",
            ));
         }
         let mut bits = Vec::with_capacity(words);
         for _ in 0..words {
            bits.push(r.u64()?);
         }
         layers.push(Layer {
            bits,
            nbits,
            hashes,
            capacity,
            items,
         });
      }
      if layers.is_empty() {
         return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bloom without layers",
         ));
      }
      Ok(Self {
         layers,
         error,
         expansion,
      })
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn no_false_negatives_and_scales() {
      let mut b = ScalableBloom::new(0.01, 50, 2).unwrap();
      for i in 0..500u32 {
         b.add(&i.to_le_bytes()).unwrap();
      }
      assert!((0..500u32).all(|i| b.contains(&i.to_le_bytes())));
      assert!(b.info().filters > 1);
      let fp = (10_000..20_000u32)
         .filter(|i| b.contains(&i.to_le_bytes()))
         .count();
      assert!(fp < 400, "false positives {fp}");
   }

   #[test]
   fn non_scaling_filter_reports_full() {
      let mut b = ScalableBloom::new(0.01, 2, 0).unwrap();
      b.add(b"a").unwrap();
      b.add(b"b").unwrap();
      assert!(b.add(b"c").is_err());
   }
}
