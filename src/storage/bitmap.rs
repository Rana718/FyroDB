use crate::storage::store::Store;
use crate::storage::value::{FyroDB, SmallStr, StoreValue};
use customhash::PinnedValueRef;

#[inline]
pub fn count_ones_fast(slice: &[u8]) -> usize {
   let (prefix, words, suffix) = unsafe { slice.align_to::<u64>() };
   let mut count: usize = 0;
   for &b in prefix {
      count += b.count_ones() as usize;
   }
   // Unroll 4x independent 64-bit word popcount accumulators for instruction-level parallelism
   let mut c0: usize = 0;
   let mut c1: usize = 0;
   let mut c2: usize = 0;
   let mut c3: usize = 0;
   let (chunks, remainder) = words.as_chunks::<4>();
   for chunk in chunks {
      c0 += chunk[0].count_ones() as usize;
      c1 += chunk[1].count_ones() as usize;
      c2 += chunk[2].count_ones() as usize;
      c3 += chunk[3].count_ones() as usize;
   }
   count += (c0 + c1) + (c2 + c3);
   for &w in remainder {
      count += w.count_ones() as usize;
   }
   for &b in suffix {
      count += b.count_ones() as usize;
   }
   count
}

/// Highest bit count of a string (512 MiB).
const MAX_BITS: u64 = 1 << 32;
const ERR_OFFSET: &str = "ERR bit offset is not an integer or out of range";

#[derive(Clone, Copy)]
pub enum Overflow {
   Wrap,
   Sat,
   Fail,
}

#[derive(Clone, Copy)]
pub struct BitField {
   pub signed: bool,
   pub bits: u32,
   pub offset: u64,
}

pub enum FieldOp {
   Get,
   Set(i64, Overflow),
   IncrBy(i64, Overflow),
}

impl BitField {
   /// A field of up to 64 bits spans at most nine bytes.
   const WINDOW: usize = 9;

   fn shift(&self) -> u32 {
      8 * Self::WINDOW as u32 - (self.offset % 8) as u32 - self.bits
   }

   fn mask(&self) -> u128 {
      (1 << self.bits) - 1
   }

   fn window(&self, bytes: &[u8]) -> u128 {
      let first = (self.offset / 8) as usize;
      (first..first + Self::WINDOW).fold(0, |acc, i| acc << 8 | *bytes.get(i).unwrap_or(&0) as u128)
   }

   fn extend(&self, raw: u128) -> i128 {
      let raw = raw & self.mask();
      if self.signed && raw >> (self.bits - 1) == 1 {
         raw as i128 - (1 << self.bits)
      } else {
         raw as i128
      }
   }

   fn load(&self, bytes: &[u8]) -> i128 {
      self.extend(self.window(bytes) >> self.shift())
   }

   fn store(&self, bytes: &mut [u8], value: i128) {
      let keep = self.window(bytes) & !(self.mask() << self.shift());
      let window = keep | (value as u128 & self.mask()) << self.shift();
      let raw = window.to_be_bytes();
      let raw = &raw[raw.len() - Self::WINDOW..];
      let first = (self.offset / 8) as usize;
      let last = self.end() - 1;
      bytes[first..=last].copy_from_slice(&raw[..=last - first]);
   }

   /// Bytes the string must hold for this field.
   fn end(&self) -> usize {
      (self.offset + self.bits as u64).div_ceil(8) as usize
   }

   fn fit(&self, value: i128, overflow: Overflow) -> Option<i128> {
      let (min, max) = if self.signed {
         let half = 1i128 << (self.bits - 1);
         (-half, half - 1)
      } else {
         (0, self.mask() as i128)
      };
      if (min..=max).contains(&value) {
         return Some(value);
      }
      match overflow {
         Overflow::Wrap => Some(self.extend(value as u128)),
         Overflow::Sat => Some(value.clamp(min, max)),
         Overflow::Fail => None,
      }
   }

   fn apply(&self, op: &FieldOp, bytes: &mut [u8]) -> Option<i64> {
      let old = self.load(bytes);
      let (reply, new) = match *op {
         FieldOp::Get => return Some(old as i64),
         FieldOp::Set(value, overflow) => {
            let value = if self.signed {
               value as i128
            } else {
               value as u64 as i128
            };
            (old, self.fit(value, overflow)?)
         }
         FieldOp::IncrBy(by, overflow) => {
            let new = self.fit(old + by as i128, overflow)?;
            (new, new)
         }
      };
      self.store(bytes, new);
      Some(reply as i64)
   }
}

/// Offset of the first `bit` in `bytes`.
fn first_bit(bytes: &[u8], bit: bool) -> Option<usize> {
   let skip = if bit { 0u8 } else { 0xFF };
   let (chunks, _) = bytes.as_chunks::<64>();
   let plain = chunks
      .iter()
      .position(|c| c.iter().fold(0, |acc, &b| acc | (b ^ skip)) != 0)
      .unwrap_or(chunks.len());
   let start = plain * 64;
   let tail = &bytes[start..];
   let i = tail.iter().position(|&b| b != skip)?;
   Some((start + i) * 8 + (tail[i] ^ skip).leading_zeros() as usize)
}

impl Store {
   /// Runs every field operation in order under one key lock.
   pub fn bitfield(
      &self,
      key: &str,
      ops: &[(BitField, FieldOp)],
   ) -> Result<Vec<Option<i64>>, &'static str> {
      let fits = |f: &BitField| f.offset <= MAX_BITS - f.bits as u64;
      if !ops.iter().all(|(field, _)| fits(field)) {
         return Err(ERR_OFFSET);
      }
      let writes = ops.iter().filter(|(_, op)| !matches!(op, FieldOp::Get));
      let Some(len) = writes.map(|(field, _)| field.end()).max() else {
         let read = |bytes: &[u8]| {
            ops.iter()
               .map(|(f, _)| Some(f.load(bytes) as i64))
               .collect()
         };
         return match self.data.get_ref(key) {
            Some(e) if !e.is_expired() => match e.value.as_string() {
               Some(s) => Ok(read(s.as_bytes())),
               None => Err("WRONGTYPE"),
            },
            _ => Ok(read(&[])),
         };
      };
      let run = |s: &mut SmallStr| {
         s.ensure_len(len);
         let bytes = s.as_bytes_mut();
         ops.iter()
            .map(|(field, op)| field.apply(op, bytes))
            .collect()
      };
      loop {
         let done = self.data.update_with(key, |val| {
            if val.is_expired() {
               *val = StoreValue::string_small(SmallStr::zeroed(0));
            }
            val.value.as_string_mut().map(run).ok_or("WRONGTYPE")
         });
         if let Some(result) = done {
            return result;
         }
         let mut fresh = SmallStr::zeroed(0);
         let replies = run(&mut fresh);
         let fresh = StoreValue::string_small(fresh);
         if self
            .data
            .insert_if_absent_bytes_hinted(key.as_bytes(), None, fresh)
         {
            return Ok(replies);
         }
      }
   }

   pub fn setbit(&self, key: &str, offset: u64, value: bool) -> Result<u8, &'static str> {
      self.setbit_bytes(key.as_bytes(), offset, value)
   }

   pub fn setbit_bytes(&self, key: &[u8], offset: u64, value: bool) -> Result<u8, &'static str> {
      if offset >= MAX_BITS {
         return Err(ERR_OFFSET);
      }
      let byte_idx = (offset / 8) as usize;
      let bit_idx = 7 - (offset % 8) as u8;

      let mut apply_bit = |val: &mut StoreValue| {
         if val.is_expired() {
            let mut s = SmallStr::zeroed(byte_idx + 1);
            if value {
               s.as_bytes_mut()[byte_idx] |= 1 << bit_idx;
            }
            val.value = FyroDB::String(s);
            val.expires_ms = 0;
            return Ok(0u8);
         }
         match val.value.as_string_mut() {
            Some(s) => {
               s.ensure_len(byte_idx + 1);
               let bytes = s.as_bytes_mut();
               let old = (bytes[byte_idx] >> bit_idx) & 1;
               if value {
                  bytes[byte_idx] |= 1 << bit_idx;
               } else {
                  bytes[byte_idx] &= !(1 << bit_idx);
               }
               Ok(old)
            }
            None => Err("WRONGTYPE"),
         }
      };

      if let Some(r) = self
         .data
         .update_with_hinted_bytes(key, None, &mut apply_bit)
      {
         return r;
      }

      loop {
         let mut s = SmallStr::zeroed(byte_idx + 1);
         if value {
            s.as_bytes_mut()[byte_idx] |= 1 << bit_idx;
         }
         if self
            .data
            .insert_if_absent_bytes_hinted(key, None, StoreValue::string_small(s))
         {
            return Ok(0);
         }
         if let Some(r) = self
            .data
            .update_with_hinted_bytes(key, None, &mut apply_bit)
         {
            return r;
         }
      }
   }

   pub fn getbit(&self, key: &str, offset: u64) -> Result<u8, &'static str> {
      match self.data.get_ref(key) {
         None => Ok(0),
         Some(e) if e.is_expired() => Ok(0),
         Some(e) => match e.value.as_string() {
            Some(s) => {
               let byte_idx = (offset / 8) as usize;
               let bit_idx = 7 - (offset % 8) as u8;
               let bytes = s.as_bytes();
               Ok(bytes.get(byte_idx).map_or(0, |b| (b >> bit_idx) & 1))
            }
            None => Err("WRONGTYPE"),
         },
      }
   }

   pub fn bitcount(
      &self,
      key: &str,
      start: i64,
      end: i64,
      use_bit: bool,
   ) -> Result<usize, &'static str> {
      match self.data.get_ref(key) {
         None => Ok(0),
         Some(e) if e.is_expired() => Ok(0),
         Some(e) => match e.value.as_string() {
            Some(s) => {
               let bytes = s.as_bytes();
               if bytes.is_empty() || (start < 0 && end < 0 && start > end) {
                  return Ok(0);
               }
               if use_bit {
                  let bit_len = bytes.len() * 8;
                  let s_idx = normalize_bit_index(start, bit_len);
                  let e_idx = normalize_bit_index(end, bit_len).min(bit_len - 1);
                  if s_idx > e_idx {
                     return Ok(0);
                  }
                  let s_byte = s_idx / 8;
                  let e_byte = e_idx / 8;
                  let count = if s_byte == e_byte {
                     let mask = (0xFF_u8 >> (s_idx % 8)) & (0xFF_u8 << (7 - e_idx % 8));
                     (bytes[s_byte] & mask).count_ones() as usize
                  } else {
                     let head = (bytes[s_byte] & (0xFF_u8 >> (s_idx % 8))).count_ones() as usize;
                     let mid: usize = count_ones_fast(&bytes[s_byte + 1..e_byte]);
                     let tail =
                        (bytes[e_byte] & (0xFF_u8 << (7 - e_idx % 8))).count_ones() as usize;
                     head + mid + tail
                  };
                  Ok(count)
               } else {
                  let len = bytes.len() as i64;
                  let s_idx = if start < 0 {
                     (len + start).max(0)
                  } else {
                     start.min(len)
                  } as usize;
                  let e_idx = if end < 0 {
                     (len + end).max(0)
                  } else {
                     end.min(len - 1)
                  } as usize;
                  let count = bytes.get(s_idx..=e_idx).map_or(0, count_ones_fast);
                  Ok(count)
               }
            }
            None => Err("WRONGTYPE"),
         },
      }
   }

   pub fn bitpos(
      &self,
      key: &str,
      bit: bool,
      start: i64,
      end: i64,
      has_end: bool,
      use_bit: bool,
   ) -> Result<i64, &'static str> {
      match self.data.get_ref(key) {
         None => Ok(if bit { -1 } else { 0 }),
         Some(e) if e.is_expired() => Ok(if bit { -1 } else { 0 }),
         Some(e) => match e.value.as_string() {
            Some(s) => {
               let bytes = s.as_bytes();
               if bytes.is_empty() {
                  return Ok(-1);
               }
               if use_bit {
                  let bit_len = bytes.len() * 8;
                  let s_idx = normalize_bit_index(start, bit_len);
                  let e_idx = normalize_bit_index(end, bit_len).min(bit_len - 1);
                  if s_idx > e_idx {
                     return Ok(-1);
                  }
                  let (s_byte, e_byte) = (s_idx / 8, e_idx / 8);
                  let edge = |i: usize, mask: u8| {
                     let hit = (if bit { bytes[i] } else { !bytes[i] }) & mask;
                     (hit != 0).then(|| i * 8 + hit.leading_zeros() as usize)
                  };
                  let (from, to) = (0xFF_u8 >> (s_idx % 8), 0xFF_u8 << (7 - e_idx % 8));
                  let pos = if s_byte == e_byte {
                     edge(s_byte, from & to)
                  } else {
                     let inner = &bytes[s_byte + 1..e_byte];
                     edge(s_byte, from)
                        .or_else(|| first_bit(inner, bit).map(|p| (s_byte + 1) * 8 + p))
                        .or_else(|| edge(e_byte, to))
                  };
                  Ok(pos.map_or(-1, |p| p as i64))
               } else {
                  let len = bytes.len() as i64;
                  let s_idx = if start < 0 {
                     (len + start).max(0)
                  } else {
                     start.min(len)
                  } as usize;
                  let e_idx = if end < 0 {
                     (len + end).max(0) as usize
                  } else if has_end {
                     end.min(len - 1) as usize
                  } else {
                     bytes.len() - 1
                  };
                  if s_idx > e_idx {
                     return Ok(-1);
                  }
                  let window = bytes.get(s_idx..=e_idx.min(bytes.len() - 1));
                  if let Some(pos) = window.and_then(|w| first_bit(w, bit)) {
                     return Ok((s_idx * 8 + pos) as i64);
                  }
                  Ok(if !bit && !has_end {
                     (bytes.len() * 8) as i64
                  } else {
                     -1
                  })
               }
            }
            None => Err("WRONGTYPE"),
         },
      }
   }

   pub fn bitop(&self, op: BitOp, dest: &str, keys: &[&str]) -> Result<usize, &'static str> {
      if matches!(op, BitOp::Not) && keys.len() != 1 {
         return Err("ERR BITOP NOT must be called with a single source key.");
      }
      let result = self.bitop_result(op, keys)?;
      let len = result.len();
      if len == 0 {
         self.del(dest);
      } else {
         self
            .data
            .insert_str(dest, StoreValue::string_small(SmallStr::from_bytes(result)));
      }
      Ok(len)
   }

   fn bitop_result(&self, op: BitOp, keys: &[&str]) -> Result<Vec<u8>, &'static str> {
      if keys.is_empty() {
         return Ok(Vec::new());
      }

      let mut max_len = 0usize;
      let mut longest_index = 0usize;
      let guard = customhash::pin();
      let mut refs = Vec::with_capacity(keys.len());
      for (index, &key) in keys.iter().enumerate() {
         let entry = self.data.get_ref_pinned(key, &guard);
         if let Some(ref e) = entry {
            if e.is_expired() {
               refs.push(None);
            } else if let Some(value) = e.value.as_string() {
               let len = value.as_bytes().len();
               if len > max_len {
                  max_len = len;
                  longest_index = index;
               }
               refs.push(entry);
            } else {
               return Err("WRONGTYPE");
            }
         } else {
            refs.push(None);
         }
      }

      if max_len == 0 {
         return Ok(Vec::new());
      }

      match op {
         BitOp::And => {
            // Bytes that one of the values lacks are zero.
            let common = refs
               .iter()
               .map(|entry| bitop_source_bytes(entry).len())
               .min()
               .unwrap_or(0);
            let mut result = Vec::with_capacity(max_len);
            result.extend_from_slice(&bitop_source_bytes(&refs[0])[..common]);
            for entry in &refs[1..] {
               combine(&mut result, bitop_source_bytes(entry), |a, b| a & b);
            }
            result.resize(max_len, 0);
            Ok(result)
         }
         BitOp::Or => Ok(bitop_combine_sources::<{ BitOp::Or as u8 }>(
            Vec::with_capacity(max_len),
            &refs,
            longest_index,
         )),
         BitOp::Xor => Ok(bitop_combine_sources::<{ BitOp::Xor as u8 }>(
            Vec::with_capacity(max_len),
            &refs,
            longest_index,
         )),
         BitOp::Not => Ok(bitop_source_bytes(&refs[0])
            .iter()
            .map(|byte| !byte)
            .collect()),
      }
   }
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub enum BitOp {
   And = 0,
   Or = 1,
   Xor = 2,
   Not = 3,
}

#[inline(always)]
fn combine(into: &mut [u8], other: &[u8], op: impl Fn(u8, u8) -> u8) {
   for (a, &b) in into.iter_mut().zip(other) {
      *a = op(*a, b);
   }
}

#[inline(always)]
fn bitop_source_bytes<'a>(entry: &'a Option<PinnedValueRef<'_, StoreValue>>) -> &'a [u8] {
   entry
      .as_ref()
      .map_or(&[][..], |e| e.value.as_string().unwrap().as_bytes())
}

#[inline(always)]
fn combine_sources<const OP: u8>(mut result: Vec<u8>, bytes: &[u8]) -> Vec<u8> {
   for (dst, &src) in result.iter_mut().zip(bytes) {
      *dst = match OP {
         x if x == BitOp::Or as u8 => *dst | src,
         x if x == BitOp::Xor as u8 => *dst ^ src,
         _ => unreachable!(),
      };
   }
   result
}

#[inline(always)]
fn bitop_combine_sources<const OP: u8>(
   mut result: Vec<u8>,
   refs: &[Option<PinnedValueRef<'_, StoreValue>>],
   longest_index: usize,
) -> Vec<u8> {
   result.extend_from_slice(bitop_source_bytes(&refs[longest_index]));
   refs[..longest_index]
      .iter()
      .chain(refs[longest_index + 1..].iter())
      .fold(result, |result, entry| {
         combine_sources::<OP>(result, bitop_source_bytes(entry))
      })
}

#[inline]
fn normalize_bit_index(idx: i64, bit_len: usize) -> usize {
   if idx < 0 {
      (bit_len as i64 + idx).max(0) as usize
   } else {
      (idx as usize).min(bit_len)
   }
}
