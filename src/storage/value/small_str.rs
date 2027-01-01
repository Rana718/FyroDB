pub(crate) const SMALL_STR_CAP: usize = 23;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
// Enum niche (24..=254) keeps SmallStr = 24B, FyroDB = 24B, StoreValue = 32B.
#[allow(dead_code)]
pub(crate) enum Tag {
   L0,
   L1,
   L2,
   L3,
   L4,
   L5,
   L6,
   L7,
   L8,
   L9,
   L10,
   L11,
   L12,
   L13,
   L14,
   L15,
   L16,
   L17,
   L18,
   L19,
   L20,
   L21,
   L22,
   L23,
   Heap = 0xFF,
}

impl Tag {
   #[inline(always)]
   pub(crate) fn inline(n: usize) -> Tag {
      debug_assert!(n <= 23);
      unsafe { std::mem::transmute::<u8, Tag>(n as u8) }
   }
}

#[repr(C)]
pub struct SmallStr {
   data: [u8; SMALL_STR_CAP],
   len: Tag,
}

/// A string to compare many `SmallStr`s with. A short one takes three word
/// compares, without a call.
pub(super) struct Needle<'a> {
   bytes: &'a [u8],
   words: [u64; 3],
   mask: [u64; 3],
}

impl<'a> Needle<'a> {
   #[inline]
   pub(super) fn new(bytes: &'a [u8]) -> Self {
      let len = bytes.len().min(SMALL_STR_CAP);
      let words = SmallStr::from_slice(&bytes[..len]).words();
      let mask = std::array::from_fn(|i| {
         let used = len.saturating_sub(8 * i).min(8);
         let text = if used == 8 {
            !0
         } else {
            (1u64 << (8 * used)) - 1
         };
         // The last byte is the length.
         (text | if i == 2 { 0xFF << 56 } else { 0 }).to_le()
      });
      Self { bytes, words, mask }
   }

   #[inline(always)]
   pub(super) fn is(&self, s: &SmallStr) -> bool {
      if self.bytes.len() > SMALL_STR_CAP {
         return s.as_bytes() == self.bytes;
      }
      let words = s.words();
      let differ = |i: usize| (words[i] ^ self.words[i]) & self.mask[i];
      differ(0) | differ(1) | differ(2) == 0
   }
}

#[inline(never)]
fn copy_medium_payload(destination: &mut [u8], source: &[u8]) {
   let len = source.len();
   debug_assert!((65..=256).contains(&len));
   if len <= 128 {
      destination[..64].copy_from_slice(&source[..64]);
      destination[len - 64..len].copy_from_slice(&source[len - 64..len]);
   } else {
      destination[..128].copy_from_slice(&source[..128]);
      destination[len - 128..len].copy_from_slice(&source[len - 128..len]);
   }
}

#[inline]
fn copy_large_payload(destination: &mut [u8], source: &[u8]) {
   #[cfg(target_arch = "x86_64")]
   if source.len() >= 1024 * 1024 && std::is_x86_feature_detected!("avx2") {
      unsafe { stream_copy(destination, source) };
      return;
   }
   destination.copy_from_slice(source);
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn stream_copy(destination: &mut [u8], source: &[u8]) {
   use std::arch::x86_64::{_mm_sfence, _mm256_loadu_si256, _mm256_stream_si256};
   assert_eq!(destination.len(), source.len());
   let prefix = destination.as_ptr().align_offset(32).min(source.len());
   let (head, rest) = destination.split_at_mut(prefix);
   head.copy_from_slice(&source[..prefix]);
   let body = rest.len() / 32 * 32;
   unsafe {
      for offset in (0..body).step_by(32) {
         let v = _mm256_loadu_si256(source.as_ptr().add(prefix + offset).cast());
         _mm256_stream_si256(rest.as_mut_ptr().add(offset).cast(), v);
      }
      rest[body..].copy_from_slice(&source[prefix + body..]);
      _mm_sfence();
   }
}

const CRLF_U16: u16 = u16::from_ne_bytes(*b"\r\n");

impl SmallStr {
   /// Prepare the search key once for a series of lexicographic comparisons.
   /// Inline strings can have stale bytes beyond their length after an overwrite.
   #[inline]
   pub(super) fn compare_to(target: &[u8]) -> impl Fn(&Self) -> std::cmp::Ordering + '_ {
      let len = target.len().min(16);
      let mut prefix = [0; 16];
      prefix[..len].copy_from_slice(&target[..len]);
      let target_word = u128::from_be_bytes(prefix);
      let mask = u128::MAX.checked_shl(((16 - len) * 8) as u32).unwrap_or(0);
      move |s| {
         if target.len() <= 16 && s.len as usize == target.len() {
            let word = u128::from_be_bytes(*s.data.first_chunk().unwrap());
            (word & mask).cmp(&target_word)
         } else {
            s.as_bytes().cmp(target)
         }
      }
   }

   #[inline(always)]
   fn words(&self) -> [u64; 3] {
      const { assert!(size_of::<Self>() == size_of::<[u64; 3]>()) };
      // SAFETY: every byte of the 24 is initialized, and the read is unaligned.
      unsafe { std::ptr::from_ref(self).cast::<[u64; 3]>().read_unaligned() }
   }

   #[inline]
   fn store_heap_len(data: &mut [u8; SMALL_STR_CAP], len: usize) {
      let lb = (len as u64).to_le_bytes();
      data[8..15].copy_from_slice(&lb[..7]);
   }

   #[inline(always)]
   fn read_heap_len(data: &[u8; SMALL_STR_CAP]) -> usize {
      unsafe {
         let word = std::ptr::read_unaligned(data.as_ptr().add(8).cast::<u64>());
         (word.to_le() & 0x00FF_FFFF_FFFF_FFFF) as usize
      }
   }

   #[inline]
   fn store_heap_cap(data: &mut [u8; SMALL_STR_CAP], cap: usize) {
      let cb = (cap as u64).to_le_bytes();
      data[15..22].copy_from_slice(&cb[..7]);
   }

   #[inline(always)]
   fn read_heap_cap(data: &[u8; SMALL_STR_CAP]) -> usize {
      unsafe {
         let word = std::ptr::read_unaligned(data.as_ptr().add(15).cast::<u64>());
         (word.to_le() & 0x00FF_FFFF_FFFF_FFFF) as usize
      }
   }

   /// Formats an integer into the inline buffer. i64 never exceeds 20 ASCII
   /// digits, so this allocates only when the digits exceed SMALL_STR_CAP.
   #[inline]
   pub fn from_int(n: i64) -> Self {
      let mut data = [0u8; SMALL_STR_CAP];
      let len = crate::utils::int_format::write_i64_into(&mut data, n);
      Self {
         data,
         len: Tag::inline(len),
      }
   }

   #[inline]
   pub fn from_float(f: f64) -> Self {
      // Redis d2string semantics: integral doubles print without a decimal
      // point (9.0 -> "9"), everything else shortest-roundtrip (ryu).
      if f.is_finite() && f == f.trunc() && f.abs() < 9.007_199_254_740_992e15 {
         let mut buf = [0u8; 20];
         Self::new(crate::utils::int_format::write_i64_to(&mut buf, f as i64))
      } else {
         let mut buffer = ryu::Buffer::new();
         Self::new(buffer.format(f))
      }
   }

   #[inline]
   pub fn new(s: &str) -> Self {
      Self::from_slice(s.as_bytes())
   }

   #[inline]
   pub fn from_string(s: String) -> Self {
      if s.len() <= SMALL_STR_CAP {
         let mut data = [0u8; SMALL_STR_CAP];
         data[..s.len()].copy_from_slice(s.as_bytes());
         let len = Tag::inline(s.len());
         Self { data, len }
      } else {
         let len = s.len();
         let ptr = Box::into_raw(s.into_boxed_str());
         let mut data = [0u8; SMALL_STR_CAP];
         let bytes = (ptr as *const u8 as usize).to_ne_bytes();
         data[..8].copy_from_slice(&bytes);
         Self::store_heap_len(&mut data, len);
         Self::store_heap_cap(&mut data, len);
         Self {
            data,
            len: Tag::Heap,
         }
      }
   }

   #[inline]
   pub fn try_as_str(&self) -> Result<&str, std::str::Utf8Error> {
      std::str::from_utf8(self.as_bytes())
   }

   /// May hold any bytes, see `key_str`; code that needs text uses `try_as_str`.
   #[inline(always)]
   pub fn as_str(&self) -> &str {
      crate::storage::key_str(self.as_bytes())
   }

   #[inline]
   pub fn len(&self) -> usize {
      if self.len != Tag::Heap {
         self.len as usize
      } else {
         Self::read_heap_len(&self.data)
      }
   }

   #[inline(always)]
   pub fn is_inline(&self) -> bool {
      self.len != Tag::Heap
   }

   #[inline]
   pub fn is_empty(&self) -> bool {
      self.len() == 0
   }

   #[inline]
   pub fn into_string(self) -> String {
      // SAFETY: as `as_str`.
      unsafe { String::from_utf8_unchecked(self.into_bytes()) }
   }

   #[inline(always)]
   pub fn overwrite_bytes(&mut self, s: &[u8]) {
      let len = s.len();
      if (self.len as usize) <= SMALL_STR_CAP && len <= SMALL_STR_CAP {
         // SAFETY: both hold `len` bytes, at most `SMALL_STR_CAP`.
         unsafe { customhash::copy_short(s.as_ptr(), self.data.as_mut_ptr(), len) };
         self.len = Tag::inline(len);
         return;
      }
      if self.len == Tag::Heap && len > SMALL_STR_CAP {
         let capacity = self.heap_capacity();
         // Allow a small size fluctuation without reallocating on every
         // overwrite. Retain at most 25% slack and at most 16 extra bytes
         // above the usual 12.5% limit.
         let slack = len / 8 + (len / 8).min(16);
         if len <= capacity && capacity - len <= slack {
            Self::store_heap_len(&mut self.data, len);
            let destination = self.as_bytes_mut();
            if (65..=256).contains(&len) {
               copy_medium_payload(destination, s);
            } else {
               copy_large_payload(destination, s);
            }
            return;
         }
      }
      *self = Self::from_slice(s);
   }

   #[inline(always)]
   pub fn overwrite_bytes_streaming(&mut self, bytes: &[u8]) {
      if bytes.len() >= 8192
         && self.len == Tag::Heap
         && Self::read_heap_len(&self.data) == bytes.len()
      {
         copy_large_payload(self.as_bytes_mut(), bytes);
      } else {
         self.overwrite_bytes(bytes);
      }
   }

   #[inline(always)]
   pub fn overwrite_str(&mut self, s: &str) {
      self.overwrite_bytes(s.as_bytes());
   }

   #[inline]
   pub fn push_str(&mut self, s: &str) {
      self.push_bytes(s.as_bytes());
   }

   pub fn push_bytes(&mut self, s: &[u8]) {
      let add = s.len();
      if add == 0 {
         return;
      }
      let cur = self.len();
      let needed = cur + add;
      if self.len != Tag::Heap && needed <= SMALL_STR_CAP {
         self.data[cur..needed].copy_from_slice(s);
         self.len = Tag::inline(needed);
         return;
      }
      self.grow_to_len(needed, false);
      self.as_bytes_mut()[cur..needed].copy_from_slice(s);
   }

   #[inline]
   pub fn as_bytes_mut(&mut self) -> &mut [u8] {
      if self.len != Tag::Heap {
         &mut self.data[..self.len as usize]
      } else {
         let ptr_val = unsafe { std::ptr::read_unaligned(self.data.as_ptr().cast::<*mut u8>()) };
         let len_val = Self::read_heap_len(&self.data);
         unsafe { std::slice::from_raw_parts_mut(ptr_val, len_val) }
      }
   }

   #[inline(always)]
   pub fn as_bytes(&self) -> &[u8] {
      if self.len != Tag::Heap {
         &self.data[..self.len as usize]
      } else {
         let ptr = unsafe { std::ptr::read_unaligned(self.data.as_ptr().cast::<*const u8>()) };
         unsafe { std::slice::from_raw_parts(ptr, Self::read_heap_len(&self.data)) }
      }
   }

   #[inline(always)]
   pub(crate) fn prefetch_payload(&self) {
      let bytes = self.as_bytes();
      if !(24..=1024).contains(&bytes.len()) {
         return;
      }
      for pointer in [bytes.as_ptr(), bytes.as_ptr().wrapping_add(bytes.len() - 1)] {
         #[cfg(target_arch = "x86_64")]
         unsafe {
            std::arch::x86_64::_mm_prefetch::<{ std::arch::x86_64::_MM_HINT_T0 }>(pointer.cast());
         }
         #[cfg(target_arch = "aarch64")]
         unsafe {
            std::arch::asm!("prfm pldl1keep, [{0}]", in(reg) pointer, options(nostack, readonly, preserves_flags));
         }
         #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
         let _ = pointer;
      }
   }

   #[inline(always)]
   pub fn write_resp(&self, out: &mut Vec<u8>) {
      let len = self.len as usize;
      let old_len = out.len();
      // Short strings have their own check: `GET` spends much of its time here.
      if len < 10 {
         if old_len + 16 <= out.capacity() {
            // SAFETY: a string this short takes at most 16 bytes.
            unsafe {
               self.write_short_resp(out.as_mut_ptr().add(old_len));
               out.set_len(old_len + 6 + len);
            }
            return;
         }
      } else if len <= SMALL_STR_CAP && old_len + 7 + len <= out.capacity() {
         // SAFETY: an inline string of 10 bytes or more takes its length and 7 bytes.
         unsafe {
            self.write_resp_raw(out.as_mut_ptr().add(old_len));
            out.set_len(old_len + 7 + len);
         }
         return;
      }
      crate::utils::resp::write_bulk_bytes(out, self.as_bytes());
   }

   /// # Safety
   /// The string must be shorter than 10 bytes, and `p` have 16 writable bytes.
   #[inline(always)]
   unsafe fn write_short_resp(&self, p: *mut u8) {
      let len = self.len as usize;
      debug_assert!(len < 10);
      unsafe {
         let header = 0x0A0D_3024u32 | ((len as u32) << 8);
         p.cast::<u32>().write_unaligned(header);
         p.add(4)
            .cast::<u64>()
            .write_unaligned(self.data.as_ptr().cast::<u64>().read_unaligned());
         if len == 9 {
            *p.add(12) = *self.data.as_ptr().add(8);
         }
         p.add(4 + len).cast::<u16>().write_unaligned(CRLF_U16);
      }
   }

   /// # Safety
   /// `p` must have at least `max(64, self.len() + 32)` writable bytes for formatted RESP response.
   #[inline(always)]
   pub unsafe fn write_resp_raw(&self, p: *mut u8) -> usize {
      unsafe {
         let len = self.len as usize;
         if len < 10 {
            self.write_short_resp(p);
            6 + len
         } else if len <= SMALL_STR_CAP {
            let total = 7 + len;
            let (d1, d2) = if len >= 20 {
               (b'2', b'0' + (len - 20) as u8)
            } else {
               (b'1', b'0' + (len - 10) as u8)
            };
            let header = 0x0D00_0024u32 | ((d1 as u32) << 8) | ((d2 as u32) << 16);
            p.cast::<u32>().write_unaligned(header);
            *p.add(4) = b'\n';

            customhash::copy_short(self.data.as_ptr(), p.add(5), len);

            p.add(5 + len).cast::<u16>().write_unaligned(CRLF_U16);
            total
         } else {
            crate::utils::resp::write_bulk_raw(p, self.as_bytes())
         }
      }
   }

   #[inline]
   fn heap_capacity(&self) -> usize {
      Self::read_heap_cap(&self.data)
   }

   #[inline]
   pub fn into_bytes(self) -> Vec<u8> {
      if self.len != Tag::Heap {
         return self.as_bytes().to_vec();
      }
      let ptr = usize::from_ne_bytes(self.data[..8].try_into().unwrap()) as *mut u8;
      let len = Self::read_heap_len(&self.data);
      let bytes = unsafe { Vec::from_raw_parts(ptr, len, self.heap_capacity()) };
      std::mem::forget(self);
      bytes
   }

   #[inline(always)]
   pub fn from_slice(bytes: &[u8]) -> Self {
      let len = bytes.len();
      if len <= SMALL_STR_CAP {
         let mut data = [0u8; SMALL_STR_CAP];
         // SAFETY: both hold `len` bytes, at most `SMALL_STR_CAP`.
         unsafe { customhash::copy_short(bytes.as_ptr(), data.as_mut_ptr(), len) };
         Self {
            data,
            len: Tag::inline(len),
         }
      } else {
         let ptr = Box::into_raw(Box::<[u8]>::from(bytes)) as *mut u8;
         let mut data = [0u8; SMALL_STR_CAP];
         data[..8].copy_from_slice(&(ptr as usize).to_ne_bytes());
         Self::store_heap_len(&mut data, len);
         Self::store_heap_cap(&mut data, len);
         Self {
            data,
            len: Tag::Heap,
         }
      }
   }

   #[inline]
   pub fn zeroed(len: usize) -> Self {
      if len <= SMALL_STR_CAP {
         Self {
            data: [0u8; SMALL_STR_CAP],
            len: Tag::inline(len),
         }
      } else {
         Self::from_bytes(vec![0u8; len])
      }
   }

   #[inline]
   pub fn from_bytes(bytes: Vec<u8>) -> Self {
      if bytes.len() <= SMALL_STR_CAP {
         let mut data = [0u8; SMALL_STR_CAP];
         data[..bytes.len()].copy_from_slice(&bytes);
         return Self {
            data,
            len: Tag::inline(bytes.len()),
         };
      }
      let len = bytes.len();
      let ptr = Box::into_raw(bytes.into_boxed_slice()) as *mut u8;
      let mut data = [0u8; SMALL_STR_CAP];
      data[..8].copy_from_slice(&(ptr as usize).to_ne_bytes());
      Self::store_heap_len(&mut data, len);
      Self::store_heap_cap(&mut data, len);
      Self {
         data,
         len: Tag::Heap,
      }
   }

   #[inline]
   pub fn ensure_len(&mut self, min_len: usize) {
      self.grow_to_len(min_len, true);
   }

   #[inline]
   fn grow_to_len(&mut self, min_len: usize, zero_fill: bool) {
      if self.len() < min_len {
         if self.len != Tag::Heap && min_len <= SMALL_STR_CAP {
            let current = self.len();
            if zero_fill {
               self.data[current..min_len].fill(0);
            }
            self.len = Tag::inline(min_len);
            return;
         }
         if self.len == Tag::Heap {
            let cap = self.heap_capacity();
            if min_len <= cap {
               let current = self.len();
               if zero_fill {
                  let ptr =
                     unsafe { std::ptr::read_unaligned(self.data.as_ptr().cast::<*mut u8>()) };
                  unsafe {
                     std::ptr::write_bytes(ptr.add(current), 0, min_len - current);
                  }
               }
               Self::store_heap_len(&mut self.data, min_len);
               return;
            }
         }
         let alloc_cap = if self.len == Tag::Heap {
            self.heap_capacity().saturating_mul(2).max(min_len).max(64)
         } else if zero_fill {
            min_len.max(64)
         } else {
            min_len.saturating_mul(2).max(64)
         };
         let mut owned = Vec::with_capacity(alloc_cap);
         owned.extend_from_slice(self.as_bytes());
         owned.resize(alloc_cap, 0);
         let ptr = Box::into_raw(owned.into_boxed_slice()) as *mut u8;
         let mut data = [0u8; SMALL_STR_CAP];
         data[..8].copy_from_slice(&(ptr as usize).to_ne_bytes());
         Self::store_heap_len(&mut data, min_len);
         Self::store_heap_cap(&mut data, alloc_cap);
         if self.len == Tag::Heap {
            let old_ptr = unsafe { std::ptr::read_unaligned(self.data.as_ptr().cast::<*mut u8>()) };
            let old_cap = self.heap_capacity();
            unsafe {
               drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(
                  old_ptr, old_cap,
               )));
            }
         }
         self.data = data;
         self.len = Tag::Heap;
      }
   }
}

impl Drop for SmallStr {
   fn drop(&mut self) {
      if self.len == Tag::Heap {
         let ptr_val = unsafe { std::ptr::read_unaligned(self.data.as_ptr().cast::<*mut u8>()) };
         let len_val = self.heap_capacity();
         unsafe {
            drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(
               ptr_val, len_val,
            )));
         }
      }
   }
}

// Derived Clone would bitwise-copy the heap pointer, aliasing one allocation
// between two owners. Clone must deep-copy instead.
impl Clone for SmallStr {
   #[inline]
   fn clone(&self) -> Self {
      if self.len != Tag::Heap {
         Self {
            data: self.data,
            len: self.len,
         }
      } else {
         Self::from_slice(self.as_bytes())
      }
   }

   #[inline]
   fn clone_from(&mut self, source: &Self) {
      if source.len != Tag::Heap {
         if self.len == Tag::Heap {
            let ptr_val = unsafe { std::ptr::read_unaligned(self.data.as_ptr().cast::<*mut u8>()) };
            let len_val = self.heap_capacity();
            unsafe {
               drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(
                  ptr_val, len_val,
               )));
            }
         }
         self.data = source.data;
         self.len = source.len;
      } else if self.len == Tag::Heap && Self::read_heap_len(&self.data) == source.len() {
         self.as_bytes_mut().copy_from_slice(source.as_bytes());
      } else {
         *self = source.clone();
      }
   }
}

impl std::ops::Deref for SmallStr {
   type Target = str;
   #[inline(always)]
   fn deref(&self) -> &str {
      self.as_str()
   }
}

impl Default for SmallStr {
   fn default() -> Self {
      Self {
         data: [0u8; SMALL_STR_CAP],
         len: Tag::L0,
      }
   }
}

impl From<String> for SmallStr {
   fn from(s: String) -> Self {
      Self::from_string(s)
   }
}

impl From<&str> for SmallStr {
   fn from(s: &str) -> Self {
      Self::new(s)
   }
}

impl std::fmt::Display for SmallStr {
   fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
      f.write_str(self.as_str())
   }
}

impl std::fmt::Debug for SmallStr {
   fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
      write!(f, "{:?}", String::from_utf8_lossy(self.as_bytes()))
   }
}

impl PartialEq for SmallStr {
   fn eq(&self, other: &Self) -> bool {
      self.as_bytes() == other.as_bytes()
   }
}

impl Eq for SmallStr {}

impl PartialOrd for SmallStr {
   #[inline(always)]
   fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
      Some(self.cmp(other))
   }
}

impl Ord for SmallStr {
   #[inline(always)]
   fn cmp(&self, other: &Self) -> std::cmp::Ordering {
      self.as_bytes().cmp(other.as_bytes())
   }
}

impl std::hash::Hash for SmallStr {
   #[inline]
   fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
      self.as_str().hash(state);
   }
}

impl std::borrow::Borrow<str> for SmallStr {
   fn borrow(&self) -> &str {
      self.as_str()
   }
}

impl AsRef<str> for SmallStr {
   #[inline(always)]
   fn as_ref(&self) -> &str {
      self.as_str()
   }
}

impl PartialEq<str> for SmallStr {
   fn eq(&self, other: &str) -> bool {
      self.as_bytes() == other.as_bytes()
   }
}

impl PartialEq<&str> for SmallStr {
   fn eq(&self, other: &&str) -> bool {
      self.as_bytes() == other.as_bytes()
   }
}

impl PartialEq<String> for SmallStr {
   #[inline]
   fn eq(&self, other: &String) -> bool {
      self.as_bytes() == other.as_bytes()
   }
}

impl PartialEq<SmallStr> for String {
   #[inline]
   fn eq(&self, other: &SmallStr) -> bool {
      self.as_bytes() == other.as_bytes()
   }
}

impl PartialEq<SmallStr> for &str {
   #[inline]
   fn eq(&self, other: &SmallStr) -> bool {
      self.as_bytes() == other.as_bytes()
   }
}

#[cfg(test)]
#[path = "../../../tests/unit/storage/small_str.rs"]
mod tests;
