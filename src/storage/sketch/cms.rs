//! Count-Min Sketch (Cormode & Muthukrishnan): approximate frequencies in
//! `width × depth` counters; estimates never undercount.

use super::hash::double_hash;
use crate::storage::codec::{ByteReader, ByteWriter};
use std::io;

const MAX_CELLS: u64 = 1 << 28;

#[derive(Clone)]
pub struct CountMinSketch {
   width: u32,
   depth: u32,
   counts: Vec<u64>,
   total: u64,
}

impl CountMinSketch {
   pub fn new(width: u32, depth: u32) -> Result<Self, &'static str> {
      if width == 0 || depth == 0 {
         return Err("ERR width and depth must be positive");
      }
      if width as u64 * depth as u64 > MAX_CELLS {
         return Err("ERR CMS: sketch dimensions too large");
      }
      Ok(Self {
         width,
         depth,
         counts: vec![0; width as usize * depth as usize],
         total: 0,
      })
   }

   /// Dimensions for a target overestimate `error` (fraction of the total
   /// count) holding with probability `1 - probability`.
   pub fn by_prob(error: f64, probability: f64) -> Result<Self, &'static str> {
      if !(error > 0.0 && error < 1.0) {
         return Err("ERR CMS: invalid overestimation value");
      }
      if !(probability > 0.0 && probability < 1.0) {
         return Err("ERR CMS: invalid prob value");
      }
      let width = (std::f64::consts::E / error).ceil() as u32;
      let depth = (1.0 / probability).ln().ceil().max(1.0) as u32;
      Self::new(width, depth)
   }

   #[inline]
   fn cell_with(&self, row: u32, h1: u64, h2: u64) -> usize {
      let col = h1.wrapping_add((row as u64).wrapping_mul(h2)) % self.width as u64;
      row as usize * self.width as usize + col as usize
   }

   /// Adds `incr` and returns the new estimate.
   pub fn incr_by(&mut self, item: &[u8], incr: u64) -> u64 {
      let (h1, h2) = double_hash(item);
      let mut min = u64::MAX;
      for row in 0..self.depth {
         let c = self.cell_with(row, h1, h2);
         self.counts[c] = self.counts[c].saturating_add(incr);
         min = min.min(self.counts[c]);
      }
      self.total = self.total.saturating_add(incr);
      min
   }

   pub fn query(&self, item: &[u8]) -> u64 {
      let (h1, h2) = double_hash(item);
      (0..self.depth)
         .map(|row| self.counts[self.cell_with(row, h1, h2)])
         .min()
         .unwrap_or(0)
   }

   pub fn dims(&self) -> (u32, u32) {
      (self.width, self.depth)
   }

   pub fn total(&self) -> u64 {
      self.total
   }

   pub fn cell_count(&self) -> usize {
      self.counts.len()
   }

   pub fn merge_accumulate(
      accum: &mut [i128],
      total: &mut i128,
      src: &CountMinSketch,
      weight: i64,
   ) {
      let w = weight as i128;
      for (dst, &c) in accum.iter_mut().zip(&src.counts) {
         *dst = dst.saturating_add(c as i128 * w);
      }
      *total = total.saturating_add(src.total as i128 * w);
   }

   pub fn finish_merge(&mut self, accum: &[i128], total_acc: i128) {
      for (dst, &v) in self.counts.iter_mut().zip(accum) {
         *dst = v.clamp(0, u64::MAX as i128) as u64;
      }
      self.total = total_acc.clamp(0, u64::MAX as i128) as u64;
   }

   /// Test helper merging `sources` by weight; production uses `merge_from_many`.
   #[cfg(test)]
   pub fn merge_from(&mut self, sources: &[(&CountMinSketch, i64)]) -> Result<(), &'static str> {
      if sources.iter().any(|(s, _)| s.dims() != self.dims()) {
         return Err("ERR CMS: width/depth is not equal");
      }
      let mut accum = vec![0i128; self.counts.len()];
      let mut total = 0i128;
      for (src, weight) in sources {
         Self::merge_accumulate(&mut accum, &mut total, src, *weight);
      }
      self.finish_merge(&accum, total);
      Ok(())
   }

   pub fn shrink_to_fit(&mut self) {
      self.counts.shrink_to_fit();
   }

   pub fn memory_bytes(&self) -> usize {
      self.counts.len() * 8 + 32
   }

   pub(super) fn encode(&self, w: &mut ByteWriter) {
      w.u32(self.width).u32(self.depth).u64(self.total);
      for c in &self.counts {
         w.u64(*c);
      }
   }

   pub(super) fn decode(r: &mut ByteReader<'_>) -> io::Result<Self> {
      let width = r.u32()?;
      let depth = r.u32()?;
      let total = r.u64()?;
      if (width as u64 * depth as u64).saturating_mul(8) > r.remaining() as u64 {
         return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt CMS dims",
         ));
      }
      let mut cms = Self::new(width, depth)
         .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "corrupt CMS dims"))?;
      for c in cms.counts.iter_mut() {
         *c = r.u64()?;
      }
      cms.total = total;
      Ok(cms)
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn never_undercounts_and_merges() {
      let mut a = CountMinSketch::by_prob(0.001, 0.01).unwrap();
      for i in 0..1000u32 {
         a.incr_by(&(i % 10).to_le_bytes(), 1);
      }
      assert!(a.query(&3u32.to_le_bytes()) >= 100);
      assert_eq!(a.total(), 1000);
      let b = a.clone();
      let mut m = CountMinSketch::new(a.dims().0, a.dims().1).unwrap();
      m.merge_from(&[(&a, 1), (&b, 2)]).unwrap();
      assert!(m.query(&3u32.to_le_bytes()) >= 300);
      let other = CountMinSketch::new(5, 5).unwrap();
      assert!(m.merge_from(&[(&other, 1)]).is_err());
   }
}
