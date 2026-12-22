//! HyperLogLog over string values: sparse `(register, rho)` triplets while
//! small, then 16 KiB of dense registers.

use crate::storage::store::Store;
use crate::storage::value::{FyroDB, SmallStr, StoreValue};

const REGISTERS: usize = 16384;
const HEADER: usize = 4;
const DENSE: &[u8; HEADER] = b"HLL\x01";
const SPARSE: &[u8; HEADER] = b"HLL\x02";
const DENSE_LEN: usize = HEADER + REGISTERS;
/// `u16` register (little endian) then its rho, sorted by register.
const TRIPLET: usize = 3;
/// Past 3 KiB of triplets the dense form is faster and not much larger.
const MAX_SPARSE_LEN: usize = HEADER + 1024 * TRIPLET;
const MAX_RHO: u32 = 51;

const ERR_NOT_HLL: &str = "WRONGTYPE Key is not a valid HyperLogLog string value.";

#[derive(Clone)]
pub struct HllData {
   pub registers: Vec<u8>,
}

impl Default for HllData {
   fn default() -> Self {
      Self::new()
   }
}

impl HllData {
   pub fn new() -> Self {
      Self {
         registers: vec![0u8; REGISTERS],
      }
   }

   pub fn add(&mut self, element: &[u8]) -> bool {
      let (idx, rho) = target(element);
      raise(&mut self.registers[idx], rho)
   }

   pub fn count(&self) -> u64 {
      count_dense(&self.registers)
   }

   pub fn merge(&mut self, other: &HllData) {
      merge_dense(&mut self.registers, &other.registers);
   }
}

#[inline]
fn raise(register: &mut u8, rho: u8) -> bool {
   let higher = rho > *register;
   if higher {
      *register = rho;
   }
   higher
}

fn merge_dense(into: &mut [u8], from: &[u8]) {
   for (a, &b) in into.iter_mut().zip(from) {
      *a = (*a).max(b);
   }
}

fn hll_hash(data: &[u8]) -> u64 {
   let mut h: u64 = 0xcbf29ce484222325;
   for &b in data {
      h ^= b as u64;
      h = h.wrapping_mul(0x100000001b3);
   }
   h ^= h >> 33;
   h = h.wrapping_mul(0xff51afd7ed558ccd);
   h ^= h >> 33;
   h = h.wrapping_mul(0xc4ceb9fe1a85ec53);
   h ^= h >> 33;
   h
}

/// Register index and rho of an element.
#[inline]
fn target(element: &[u8]) -> (usize, u8) {
   let hash = hll_hash(element);
   let zeros = (hash >> 14).trailing_zeros().min(MAX_RHO - 1);
   ((hash & 0x3FFF) as usize, zeros as u8 + 1)
}

/// `(2^51 * Σ 2^-rho over nonzero registers, zero registers)`.
#[inline(always)]
fn harmonic(registers: &[u8]) -> (u128, usize) {
   let mut sum = 0u128;
   let mut zeros = 0usize;
   // 4096 terms of at most 2^50 fit a u64.
   for block in registers.chunks(4096) {
      let (mut scaled, mut empty) = (0u64, 0u64);
      for &rho in block {
         let set = u64::from(rho != 0);
         scaled += (set << MAX_RHO) >> u32::from(rho).min(63);
         empty += 1 - set;
      }
      sum += u128::from(scaled);
      zeros += empty as usize;
   }
   (sum, zeros)
}

/// `harmonic` with 32 registers at a time: a table lookup turns each rho up to 15
/// into its share of 2^15, in two bytes, and the bytes are summed. A block with a
/// larger rho, which few have, goes through `harmonic`.
#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
fn harmonic_avx2(registers: &[u8]) -> (u128, usize) {
   use std::arch::x86_64::*;
   const HIGH: [i8; 16] = [0, 64, 32, 16, 8, 4, 2, 1, 0, 0, 0, 0, 0, 0, 0, 0];
   const LOW: [i8; 16] = [0, 0, 0, 0, 0, 0, 0, 0, -128, 64, 32, 16, 8, 4, 2, 1];
   // SAFETY: both tables are 16 readable bytes.
   let table =
      |t: &[i8; 16]| _mm256_broadcastsi128_si256(unsafe { _mm_loadu_si128(t.as_ptr().cast()) });
   let (high, low) = (table(&HIGH), table(&LOW));
   let zero = _mm256_setzero_si256();
   let (mut highs, mut lows, mut set) = (zero, zero, zero);
   let (blocks, tail) = registers.as_chunks::<32>();
   let (mut sum, mut zeros) = harmonic(tail);
   for block in blocks {
      // SAFETY: a block is 32 readable bytes.
      let rho = unsafe { _mm256_loadu_si256(block.as_ptr().cast()) };
      let large = _mm256_subs_epu8(rho, _mm256_set1_epi8(15));
      if _mm256_testz_si256(large, large) == 0 {
         let (s, z) = harmonic(block);
         sum += s;
         zeros += z;
         continue;
      }
      let one = _mm256_min_epu8(rho, _mm256_set1_epi8(1));
      set = _mm256_add_epi64(set, _mm256_sad_epu8(one, zero));
      highs = _mm256_add_epi64(highs, _mm256_sad_epu8(_mm256_shuffle_epi8(high, rho), zero));
      lows = _mm256_add_epi64(lows, _mm256_sad_epu8(_mm256_shuffle_epi8(low, rho), zero));
      zeros += 32;
   }
   let total = |v: __m256i| {
      let mut lanes = [0u64; 4];
      // SAFETY: the array is 32 writable bytes.
      unsafe { _mm256_storeu_si256(lanes.as_mut_ptr().cast(), v) };
      lanes.iter().sum::<u64>()
   };
   let scaled = u128::from((total(highs) << 8) + total(lows));
   (
      sum + (scaled << (MAX_RHO - 15)),
      zeros - total(set) as usize,
   )
}

fn estimate(sum: f64, zeros: usize) -> u64 {
   let m = REGISTERS as f64;
   let alpha = 0.7213 / (1.0 + 1.079 / m);
   let raw = alpha * m * m / (sum + zeros as f64);
   let estimate = if raw <= 2.5 * m && zeros > 0 {
      m * (m / zeros as f64).ln()
   } else {
      raw
   };
   estimate.round() as u64
}

fn count_dense(registers: &[u8]) -> u64 {
   #[cfg(target_arch = "x86_64")]
   if std::is_x86_feature_detected!("avx2") {
      // SAFETY: the feature was just detected.
      let (sum, zeros) = unsafe { harmonic_avx2(registers) };
      return estimate(unscaled(sum), zeros);
   }
   let (sum, zeros) = harmonic(registers);
   estimate(unscaled(sum), zeros)
}

fn unscaled(sum: u128) -> f64 {
   sum as f64 / (1u64 << MAX_RHO) as f64
}

fn triplets(sparse: &[u8]) -> impl Iterator<Item = (usize, u8)> {
   let (triplets, _) = sparse[HEADER..].as_chunks::<TRIPLET>();
   triplets
      .iter()
      .map(|&[low, high, rank]| (u16::from_le_bytes([low, high]) as usize, rank))
}

/// A stored value's bytes, once they are known to be a well-formed HLL.
enum View<'a> {
   Dense(&'a [u8]),
   Sparse(&'a [u8]),
}

impl<'a> View<'a> {
   fn parse(bytes: &'a [u8]) -> Result<Self, &'static str> {
      if bytes.len() == DENSE_LEN && bytes.starts_with(DENSE) {
         return Ok(Self::Dense(&bytes[HEADER..]));
      }
      let sparse = bytes.starts_with(SPARSE)
         && bytes.len() <= MAX_SPARSE_LEN
         && (bytes.len() - HEADER).is_multiple_of(TRIPLET)
         && triplets(bytes).all(|(register, _)| register < REGISTERS);
      if sparse {
         Ok(Self::Sparse(bytes))
      } else {
         Err(ERR_NOT_HLL)
      }
   }

   fn count(&self) -> u64 {
      match self {
         Self::Dense(registers) => count_dense(registers),
         Self::Sparse(bytes) => {
            let mut zeros = REGISTERS;
            let mut sum = 0.0;
            for (_, rho) in triplets(bytes) {
               zeros -= 1;
               sum += 0.5f64.powi(i32::from(rho));
            }
            estimate(sum, zeros)
         }
      }
   }

   fn merge_into(&self, registers: &mut [u8]) {
      match self {
         Self::Dense(from) => merge_dense(registers, from),
         Self::Sparse(bytes) => {
            for (register, rho) in triplets(bytes) {
               raise(&mut registers[register], rho);
            }
         }
      }
   }
}

fn empty() -> SmallStr {
   SmallStr::from_slice(SPARSE)
}

fn dense(registers: &[u8]) -> SmallStr {
   let mut out = Vec::with_capacity(DENSE_LEN);
   out.extend_from_slice(DENSE);
   out.extend_from_slice(registers);
   SmallStr::from_bytes(out)
}

/// The smallest form holding `registers`.
fn encode(registers: &[u8]) -> SmallStr {
   let used = registers.iter().filter(|&&rho| rho != 0).count();
   if HEADER + used * TRIPLET > MAX_SPARSE_LEN {
      return dense(registers);
   }
   let mut out = Vec::with_capacity(HEADER + used * TRIPLET);
   out.extend_from_slice(SPARSE);
   for (register, &rho) in registers.iter().enumerate().filter(|(_, rho)| **rho != 0) {
      out.extend_from_slice(&(register as u16).to_le_bytes());
      out.push(rho);
   }
   SmallStr::from_bytes(out)
}

/// Adds one element to a stored HLL, growing it to the dense form when due.
fn add_to(value: &mut SmallStr, element: &[u8]) -> bool {
   let (register, rho) = target(element);
   if value.as_bytes().starts_with(DENSE) {
      return raise(&mut value.as_bytes_mut()[HEADER + register], rho);
   }
   let bytes = value.as_bytes();
   let (mut lo, mut hi) = (0, (bytes.len() - HEADER) / TRIPLET);
   while lo < hi {
      let mid = (lo + hi) / 2;
      let at = HEADER + mid * TRIPLET;
      if (u16::from_le_bytes([bytes[at], bytes[at + 1]]) as usize) < register {
         lo = mid + 1;
      } else {
         hi = mid;
      }
   }
   let at = HEADER + lo * TRIPLET;
   let present = bytes
      .get(at..at + 2)
      .is_some_and(|r| u16::from_le_bytes([r[0], r[1]]) as usize == register);
   if present {
      return raise(&mut value.as_bytes_mut()[at + 2], rho);
   }
   if bytes.len() + TRIPLET > MAX_SPARSE_LEN {
      let mut registers = vec![0u8; REGISTERS];
      for (register, rho) in triplets(bytes) {
         registers[register] = rho;
      }
      registers[register] = rho;
      *value = dense(&registers);
      return true;
   }
   let old_len = bytes.len();
   value.push_bytes(&[0; TRIPLET]);
   let bytes = value.as_bytes_mut();
   bytes.copy_within(at..old_len, at + TRIPLET);
   bytes[at..at + 2].copy_from_slice(&(register as u16).to_le_bytes());
   bytes[at + 2] = rho;
   true
}

/// Runs at least this long merge into a sparse value in one pass instead of one
/// sorted insert per element.
const SPARSE_RUN_MIN: usize = 8;

/// Adds a run of elements to a sparse value in one merge pass. The result is
/// byte for byte what `add_to` gives one element at a time: the same sorted
/// triplets, or the dense form once more than the sparse limit is in use.
fn add_sparse_run(value: &mut SmallStr, elements: &[&str]) -> bool {
   let mut adds: Vec<(u16, u8)> = elements
      .iter()
      .map(|element| {
         let (register, rho) = target(element.as_bytes());
         (register as u16, rho)
      })
      .collect();
   adds.sort_unstable();
   // Sorted by rho within a register, so the survivor takes the largest.
   adds.dedup_by(|later, kept| {
      let same = later.0 == kept.0;
      if same {
         kept.1 = later.1;
      }
      same
   });
   let bytes = value.as_bytes();
   let merge = |mut emit: Option<&mut Vec<u8>>| {
      let (mut used, mut changed) = (0usize, false);
      let mut old = triplets(bytes).peekable();
      let mut new = adds.iter().map(|&(r, rho)| (r as usize, rho)).peekable();
      loop {
         let next = match (old.peek().copied(), new.peek().copied()) {
            (None, None) => break,
            (Some(o), None) => {
               old.next();
               o
            }
            (None, Some(n)) => {
               new.next();
               changed = true;
               n
            }
            (Some(o), Some(n)) if o.0 < n.0 => {
               old.next();
               o
            }
            (Some(o), Some(n)) if n.0 < o.0 => {
               new.next();
               changed = true;
               n
            }
            (Some(o), Some(n)) => {
               old.next();
               new.next();
               changed |= n.1 > o.1;
               (o.0, o.1.max(n.1))
            }
         };
         used += 1;
         if let Some(out) = emit.as_deref_mut() {
            out.extend_from_slice(&(next.0 as u16).to_le_bytes());
            out.push(next.1);
         }
      }
      (used, changed)
   };
   let (used, changed) = merge(None);
   if !changed {
      return false;
   }
   if HEADER + used * TRIPLET > MAX_SPARSE_LEN {
      let mut registers = vec![0u8; REGISTERS];
      for (register, rho) in triplets(bytes) {
         registers[register] = rho;
      }
      for &(register, rho) in &adds {
         raise(&mut registers[register as usize], rho);
      }
      *value = dense(&registers);
      return true;
   }
   let mut out = Vec::with_capacity(HEADER + used * TRIPLET);
   out.extend_from_slice(SPARSE);
   merge(Some(&mut out));
   *value = SmallStr::from_bytes(out);
   true
}

/// Adds every element, reporting whether any register rose. Once the value is
/// dense the registers are borrowed once for the rest of the run.
fn add_all(value: &mut SmallStr, elements: &[&str]) -> bool {
   if elements.len() >= SPARSE_RUN_MIN && !value.as_bytes().starts_with(DENSE) {
      return add_sparse_run(value, elements);
   }
   let mut changed = false;
   let mut rest = elements;
   while let [element, tail @ ..] = rest {
      if value.as_bytes().starts_with(DENSE) {
         break;
      }
      changed |= add_to(value, element.as_bytes());
      rest = tail;
   }
   if rest.is_empty() {
      return changed;
   }
   let registers = &mut value.as_bytes_mut()[HEADER..];
   for element in rest {
      let (register, rho) = target(element.as_bytes());
      changed |= raise(&mut registers[register], rho);
   }
   changed
}

impl Store {
   /// Runs `f` on the HLL at `key`, creating an empty one when absent.
   fn hll_update<R>(
      &self,
      key: &str,
      mut f: impl FnMut(&mut SmallStr) -> R,
   ) -> Result<R, &'static str> {
      loop {
         let mut had_ttl = false;
         let result = self.data.update_with(key, |val| {
            if val.is_expired() {
               had_ttl = val.expires_ms != 0;
               *val = StoreValue::string_small(empty());
            }
            let FyroDB::String(s) = &mut val.value else {
               return Err("WRONGTYPE");
            };
            View::parse(s.as_bytes())?;
            Ok(f(s))
         });
         if had_ttl {
            self.sub_ttl();
         }
         if let Some(result) = result {
            return result;
         }
         let mut fresh = empty();
         let out = f(&mut fresh);
         if self
            .data
            .insert_if_absent_str(key, StoreValue::string_small(fresh))
         {
            return Ok(out);
         }
      }
   }

   pub fn pfadd(&self, key: &str, elements: &[&str]) -> Result<bool, &'static str> {
      let created = elements.is_empty() && !self.exists(key);
      let changed = self.hll_update(key, |hll| add_all(hll, elements))?;
      Ok(changed || created)
   }

   // A later duplicate of an element added earlier in the same run still reports 0.
   pub fn pfadd_run(&self, key: &str, elements: &[&str]) -> Result<Vec<bool>, &'static str> {
      self.hll_update(key, |hll| {
         elements.iter().map(|e| add_to(hll, e.as_bytes())).collect()
      })
   }

   fn with_hll<R>(
      &self,
      key: &str,
      f: impl FnOnce(View<'_>) -> R,
   ) -> Result<Option<R>, &'static str> {
      match self.data.get_ref(key) {
         Some(e) if !e.is_expired() => {
            let s = e.value.as_string().ok_or("WRONGTYPE")?;
            View::parse(s.as_bytes()).map(|view| Some(f(view)))
         }
         _ => Ok(None),
      }
   }

   fn merged_registers(&self, keys: &[&str]) -> Result<Vec<u8>, &'static str> {
      let mut registers = vec![0u8; REGISTERS];
      for key in keys {
         self.with_hll(key, |view| view.merge_into(&mut registers))?;
      }
      Ok(registers)
   }

   pub fn pfcount(&self, keys: &[&str]) -> Result<u64, &'static str> {
      match keys {
         [key] => Ok(self.with_hll(key, |view| view.count())?.unwrap_or(0)),
         _ => Ok(count_dense(&self.merged_registers(keys)?)),
      }
   }

   /// Merges `sources` into `dest`, which keeps what it already counted.
   pub fn pfmerge(&self, dest: &str, sources: &[&str]) -> Result<(), &'static str> {
      let merged = self.merged_registers(sources)?;
      self.hll_update(dest, |hll| {
         let mut registers = merged.clone();
         if let Ok(view) = View::parse(hll.as_bytes()) {
            view.merge_into(&mut registers);
         }
         *hll = encode(&registers);
      })
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   /// The sequential table sum the estimator used before.
   fn reference(registers: &[u8]) -> u64 {
      let zeros = registers.iter().filter(|&&r| r == 0).count();
      let sum: f64 = registers
         .iter()
         .filter(|&&r| r != 0)
         .map(|&r| 0.5f64.powi(r as i32))
         .sum();
      estimate(sum, zeros)
   }

   #[test]
   fn sparse_and_dense_agree_with_a_plain_register_array_at_every_size() {
      let mut value = empty();
      let mut plain = HllData::new();
      for i in 0..60_000u32 {
         let element = format!("e{}", i.wrapping_mul(2_654_435_761) % 40_000);
         assert_eq!(
            add_to(&mut value, element.as_bytes()),
            plain.add(element.as_bytes()),
            "{i}"
         );
         if i < 2_000 || i % 5_000 == 0 {
            let view = View::parse(value.as_bytes()).unwrap();
            assert_eq!(view.count(), plain.count(), "{i}");
            assert_eq!(plain.count(), reference(&plain.registers));
            let mut merged = vec![0; REGISTERS];
            view.merge_into(&mut merged);
            assert_eq!(merged, plain.registers);
         }
      }
      assert_eq!(value.len(), DENSE_LEN);
   }

   #[test]
   fn a_run_gives_the_same_bytes_as_adding_one_at_a_time() {
      let mut batched = empty();
      let mut single = empty();
      let mut next = 0u32;
      for run in [1usize, 7, 8, 9, 50, 300, 500, 500, 2_000, 8, 500] {
         let elements: Vec<String> = (0..run)
            .map(|i| {
               next = next.wrapping_add(1);
               // Every fifth element repeats an earlier one.
               let n = if i % 5 == 4 { next / 2 } else { next };
               format!("e{}", n.wrapping_mul(2_654_435_761))
            })
            .collect();
         let refs: Vec<&str> = elements.iter().map(String::as_str).collect();
         let one_by_one = refs.iter().fold(false, |changed, e| {
            add_to(&mut single, e.as_bytes()) | changed
         });
         assert_eq!(add_all(&mut batched, &refs), one_by_one, "run {run}");
         assert_eq!(batched.as_bytes(), single.as_bytes(), "run {run}");
         assert!(
            !add_all(&mut batched, &refs),
            "a repeated run changes nothing"
         );
      }
      assert_eq!(batched.len(), DENSE_LEN);
   }

   #[test]
   fn the_vector_sum_equals_the_plain_one() {
      let mut x = 9u32;
      for top in [1u32, 2, 8, 9, 15, 16, 17, 40, 51] {
         let registers: Vec<u8> = (0..REGISTERS)
            .map(|_| {
               x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
               (((x >> 8) % (top + 1)).min((x >> 24).trailing_ones() * top)) as u8
            })
            .collect();
         assert_eq!(count_dense(&registers), reference(&registers), "{top}");
         #[cfg(target_arch = "x86_64")]
         if std::is_x86_feature_detected!("avx2") {
            // SAFETY: the feature was just detected.
            let fast = unsafe { harmonic_avx2(&registers) };
            assert_eq!(fast, harmonic(&registers), "{top}");
         }
      }
   }

   #[test]
   fn extreme_registers_do_not_overflow_the_sum() {
      for rho in [1u8, 51, 63, 255] {
         let registers = vec![rho; REGISTERS];
         let (sum, zeros) = harmonic(&registers);
         assert_eq!(zeros, 0);
         if rho <= 51 {
            assert_eq!(unscaled(sum), REGISTERS as f64 * 0.5f64.powi(rho as i32));
         }
         count_dense(&registers);
      }
   }

   #[test]
   fn one_element_costs_bytes_not_sixteen_kilobytes() {
      let mut value = empty();
      add_to(&mut value, b"only_one");
      assert_eq!(value.len(), 7);
      assert!(value.is_inline());
   }
}
