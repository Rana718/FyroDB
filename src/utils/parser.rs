pub type RawSlice = (*const u8, usize);

pub struct RespParser {
   pub rbuf: Vec<u8>,
   pub filled: usize,
   pub pos: usize,
   pub wbuf: Vec<u8>,
   pub parts_raw: Vec<RawSlice>,
   /// Progress through multi-read commands with offsets relative to command start,
   /// surviving buffer compaction.
   partial: Option<Box<Partial>>,
   /// Set when the last parse consumed an empty inline line (Redis skips
   /// bare CRLF lines instead of erroring).
   inline_skipped: bool,
   last_read_was_large: bool,
   /// Earliest filled byte offset required before the in-flight command can complete.
   pub min_needed: usize,
}

struct Partial {
   count: usize,
   next: usize,
   parts: Vec<(usize, usize)>,
}

unsafe impl Send for RespParser {}

pub enum ParseResult {
   Complete,
   Incomplete,
   Error,
}

/// Redis accepts multibulk headers up to INT_MAX; 16M elements covers any
/// real HSET/MSET/SADD batch while bounding a hostile header.
const MAX_ARRAY_ELEMENTS: usize = 1 << 24;
/// Redis PROTO_INLINE_MAX_SIZE: an inline request without a terminator
/// beyond this size is a protocol error.
const INLINE_MAX_BYTES: usize = 64 * 1024;
const MAX_BULK_BYTES: usize = 512 * 1024 * 1024;
/// Upfront reservation cap: the header's count is untrusted until the
/// elements actually arrive.
const MAX_PREALLOC_PARTS: usize = 1024;
/// Commands with more elements than this save progress on `Incomplete`
/// instead of re-parsing from the start on every read.
const RESUME_THRESHOLD: usize = 64;

/// Parse a 1–8 digit length at `p`, returning the value and consumed byte width.
///
/// # Safety
/// `p` must point to at least `avail` readable bytes.
#[inline(always)]
pub unsafe fn parse_len_le4(p: *const u8, avail: usize) -> Option<(usize, usize)> {
   if avail < 3 {
      return None;
   }
   let d1 = unsafe { *p };
   if !d1.is_ascii_digit() {
      return None;
   }
   let d2 = unsafe { *p.add(1) };
   if d2 == b'\r' {
      return (unsafe { *p.add(2) } == b'\n').then_some(((d1 - b'0') as usize, 3));
   }
   if !d2.is_ascii_digit() || avail < 4 {
      return None;
   }
   let d3 = unsafe { *p.add(2) };
   if d3 == b'\r' {
      return (unsafe { *p.add(3) } == b'\n')
         .then_some((((d1 - b'0') as usize) * 10 + (d2 - b'0') as usize, 4));
   }
   if !d3.is_ascii_digit() || avail < 5 {
      return None;
   }
   let d4 = unsafe { *p.add(3) };
   if d4 == b'\r' {
      return (unsafe { *p.add(4) } == b'\n').then_some((
         ((d1 - b'0') as usize) * 100 + ((d2 - b'0') as usize) * 10 + (d3 - b'0') as usize,
         5,
      ));
   }
   if !d4.is_ascii_digit() || avail < 6 {
      return None;
   }
   let d5 = unsafe { *p.add(4) };
   if d5 == b'\r' {
      return (unsafe { *p.add(5) } == b'\n').then_some((
         ((d1 - b'0') as usize) * 1000
            + ((d2 - b'0') as usize) * 100
            + ((d3 - b'0') as usize) * 10
            + (d4 - b'0') as usize,
         6,
      ));
   }
   if !d5.is_ascii_digit() || avail < 7 {
      return None;
   }
   let d6 = unsafe { *p.add(5) };
   if d6 == b'\r' {
      return (unsafe { *p.add(6) } == b'\n').then_some((
         ((d1 - b'0') as usize) * 10000
            + ((d2 - b'0') as usize) * 1000
            + ((d3 - b'0') as usize) * 100
            + ((d4 - b'0') as usize) * 10
            + (d5 - b'0') as usize,
         7,
      ));
   }
   if !d6.is_ascii_digit() || avail < 8 {
      return None;
   }
   let d7 = unsafe { *p.add(6) };
   if d7 == b'\r' {
      return (unsafe { *p.add(7) } == b'\n').then_some((
         ((d1 - b'0') as usize) * 100000
            + ((d2 - b'0') as usize) * 10000
            + ((d3 - b'0') as usize) * 1000
            + ((d4 - b'0') as usize) * 100
            + ((d5 - b'0') as usize) * 10
            + (d6 - b'0') as usize,
         8,
      ));
   }
   if !d7.is_ascii_digit() || avail < 9 {
      return None;
   }
   let d8 = unsafe { *p.add(7) };
   if d8 == b'\r' {
      return (unsafe { *p.add(8) } == b'\n').then_some((
         ((d1 - b'0') as usize) * 1000000
            + ((d2 - b'0') as usize) * 100000
            + ((d3 - b'0') as usize) * 10000
            + ((d4 - b'0') as usize) * 1000
            + ((d5 - b'0') as usize) * 100
            + ((d6 - b'0') as usize) * 10
            + (d7 - b'0') as usize,
         9,
      ));
   }
   if !d8.is_ascii_digit() || avail < 10 {
      return None;
   }
   if unsafe { *p.add(8) } == b'\r' && unsafe { *p.add(9) } == b'\n' {
      return Some((
         ((d1 - b'0') as usize) * 10000000
            + ((d2 - b'0') as usize) * 1000000
            + ((d3 - b'0') as usize) * 100000
            + ((d4 - b'0') as usize) * 10000
            + ((d5 - b'0') as usize) * 1000
            + ((d6 - b'0') as usize) * 100
            + ((d7 - b'0') as usize) * 10
            + (d8 - b'0') as usize,
         10,
      ));
   }
   None
}

impl Default for RespParser {
   fn default() -> Self {
      Self::new()
   }
}

impl RespParser {
   /// Idle size of the read buffer, and the size it is reclaimed to.
   const IDLE_READ_BUFFER: usize = 32 * 1024;
   const READ_SPARE_MIN: usize = 16 * 1024;
   const LARGE_READ: usize = 256 * 1024;
   const MAX_REUSED_READ_BUFFER: usize = 1280 * 1024;

   /// Buffers start unallocated and are created on first use.
   pub fn new() -> Self {
      Self {
         rbuf: Vec::new(),
         filled: 0,
         pos: 0,
         wbuf: Vec::new(),
         parts_raw: Vec::new(),
         partial: None,
         inline_skipped: false,
         last_read_was_large: false,
         min_needed: 0,
      }
   }

   pub fn read_buf(&mut self) -> &mut [u8] {
      self.make_room();
      if self.rbuf.len() - self.filled < Self::READ_SPARE_MIN {
         let grown = (self.rbuf.len() * 2).max(Self::IDLE_READ_BUFFER);
         self.rbuf.resize(grown, 0);
      }
      &mut self.rbuf[self.filled..]
   }

   /// Make room for another read, compacting consumed bytes first. Growth is
   /// left to `reserve` so the hot path never memsets the new region.
   #[inline]
   fn make_room(&mut self) {
      if self.pos == self.filled && self.partial.is_none() {
         self.pos = 0;
         self.filled = 0;
         self.min_needed = 0;
      } else if self.rbuf.capacity() - self.filled < Self::READ_SPARE_MIN && self.pos > 0 {
         self.rbuf.copy_within(self.pos..self.filled, 0);
         self.min_needed = self.min_needed.saturating_sub(self.pos);
         self.filled -= self.pos;
         self.pos = 0;
      }
      let frame_fits = self.min_needed > self.filled && self.min_needed <= self.rbuf.capacity();
      if self.rbuf.capacity() - self.filled < Self::READ_SPARE_MIN && !frame_fits {
         self.rbuf.truncate(self.filled);
         let target = self.min_needed.min(Self::MAX_REUSED_READ_BUFFER);
         let grow = if self.filled >= Self::IDLE_READ_BUFFER {
            target
               .saturating_sub(self.filled)
               .max(Self::IDLE_READ_BUFFER)
         } else {
            Self::IDLE_READ_BUFFER
         };
         self.rbuf.reserve(grow);
      }
   }

   /// Spare capacity for socket read, published via `did_fill`.
   #[inline]
   pub fn read_spare(&mut self) -> (*mut u8, usize) {
      self.make_room();
      let spare = self.rbuf.capacity() - self.filled;
      (unsafe { self.rbuf.as_mut_ptr().add(self.filled) }, spare)
   }

   #[inline]
   pub fn did_fill(&mut self, n: usize) {
      self.filled += n;
      if self.filled > self.rbuf.len() {
         // SAFETY: the read path writes into spare capacity before calling
         // this, so every byte below `filled` is initialised.
         unsafe { self.rbuf.set_len(self.filled) };
      }
   }

   #[inline]
   pub fn pending(&self) -> usize {
      self.filled - self.pos
   }

   #[inline]
   pub fn peek_remaining(&self, max: usize) -> &[u8] {
      let avail = self.filled - self.pos;
      let n = avail.min(max);
      &self.rbuf[self.pos..self.pos + n]
   }

   #[inline(always)]
   pub(crate) fn try_fast_get_at(&mut self, buf: *const u8, avail: usize) -> Option<ParseResult> {
      const H_GET_LOWER: u64 = u64::from_ne_bytes(*b"$3\r\nget\r");
      const LF_DOLLAR: u16 = u16::from_ne_bytes(*b"\n$");
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");

      if avail < 20 {
         return None;
      }
      let w8 = unsafe { std::ptr::read_unaligned(buf.add(4) as *const u64) };
      if (w8 | 0x0020_2020_0000_0000) != H_GET_LOWER {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(12) as *const u16) } != LF_DOLLAR {
         return None;
      }
      let (key_len, key_hdr) = unsafe { parse_len_le4(buf.add(14), avail - 14) }?;
      let key_offset = 14 + key_hdr;

      let total_len = key_offset + key_len + 2;
      if avail < total_len {
         self.min_needed = self.pos + total_len;
         return Some(ParseResult::Incomplete);
      }
      if unsafe { std::ptr::read_unaligned(buf.add(total_len - 2) as *const u16) } != CRLF {
         return None;
      }

      unsafe {
         if self.parts_raw.capacity() < 2 {
            self.parts_raw.reserve(2);
         }
         let ptr = self.parts_raw.as_mut_ptr();
         std::ptr::write(ptr, (buf.add(8), 3));
         std::ptr::write(ptr.add(1), (buf.add(key_offset), key_len));
         self.parts_raw.set_len(2);
      }
      self.pos += total_len;
      self.min_needed = 0;
      Some(ParseResult::Complete)
   }

   #[inline(always)]
   pub(crate) fn try_fast_get_key_at(&mut self, buf: *const u8, avail: usize) -> Option<RawSlice> {
      const H_GET_LOWER: u64 = u64::from_ne_bytes(*b"$3\r\nget\r");
      const LF_DOLLAR: u16 = u16::from_ne_bytes(*b"\n$");
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");

      if avail < 20 {
         return None;
      }
      let w8 = unsafe { std::ptr::read_unaligned(buf.add(4) as *const u64) };
      if (w8 | 0x0020_2020_0000_0000) != H_GET_LOWER {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(12) as *const u16) } != LF_DOLLAR {
         return None;
      }
      let (key_len, key_hdr) = unsafe { parse_len_le4(buf.add(14), avail - 14) }?;
      let key_offset = 14 + key_hdr;

      let total_len = key_offset + key_len + 2;
      if avail < total_len {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(total_len - 2) as *const u16) } != CRLF {
         return None;
      }

      self.pos += total_len;
      Some(unsafe { (buf.add(key_offset), key_len) })
   }

   #[inline(always)]
   pub(crate) fn try_fast_set_at(&mut self, buf: *const u8, avail: usize) -> Option<ParseResult> {
      const H_SET_LOWER: u64 = u64::from_ne_bytes(*b"$3\r\nset\r");
      const LF_DOLLAR: u16 = u16::from_ne_bytes(*b"\n$");
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");

      if avail < 24 {
         return None;
      }
      let w8 = unsafe { std::ptr::read_unaligned(buf.add(4) as *const u64) };
      if (w8 | 0x0020_2020_0000_0000) != H_SET_LOWER {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(12) as *const u16) } != LF_DOLLAR {
         return None;
      }
      let (key_len, key_hdr) = unsafe { parse_len_le4(buf.add(14), avail - 14) }?;
      let key_offset = 14 + key_hdr;

      let p_val_header = key_offset + key_len + 2;
      if avail < p_val_header + 4 {
         return Some(ParseResult::Incomplete);
      }
      if unsafe { std::ptr::read_unaligned(buf.add(p_val_header - 2) as *const u16) } != CRLF {
         return None;
      }
      if unsafe { *buf.add(p_val_header) } != b'$' {
         return None;
      }
      let (val_len, val_hdr) =
         match unsafe { parse_len_le4(buf.add(p_val_header + 1), avail - (p_val_header + 1)) } {
            Some(r) => r,
            None => {
               return if avail < p_val_header + 12 {
                  Some(ParseResult::Incomplete)
               } else {
                  None
               };
            }
         };
      let val_offset = p_val_header + 1 + val_hdr;

      let total_len = val_offset + val_len + 2;
      if avail < total_len {
         self.min_needed = self.pos + total_len;
         return Some(ParseResult::Incomplete);
      }
      if unsafe { std::ptr::read_unaligned(buf.add(total_len - 2) as *const u16) } != CRLF {
         return None;
      }

      unsafe {
         if self.parts_raw.capacity() < 3 {
            self.parts_raw.reserve(3);
         }
         let ptr = self.parts_raw.as_mut_ptr();
         std::ptr::write(ptr, (buf.add(8), 3));
         std::ptr::write(ptr.add(1), (buf.add(key_offset), key_len));
         std::ptr::write(ptr.add(2), (buf.add(val_offset), val_len));
         self.parts_raw.set_len(3);
      }
      self.pos += total_len;
      self.min_needed = 0;
      Some(ParseResult::Complete)
   }

   #[inline(always)]
   pub(crate) fn try_fast_set_key_val_at(
      &mut self,
      buf: *const u8,
      avail: usize,
   ) -> Option<(RawSlice, RawSlice)> {
      const H_SET_LOWER: u64 = u64::from_ne_bytes(*b"$3\r\nset\r");
      const LF_DOLLAR: u16 = u16::from_ne_bytes(*b"\n$");
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");

      if avail < 24 {
         return None;
      }
      let w8 = unsafe { std::ptr::read_unaligned(buf.add(4) as *const u64) };
      if (w8 | 0x0020_2020_0000_0000) != H_SET_LOWER {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(12) as *const u16) } != LF_DOLLAR {
         return None;
      }
      let (key_len, key_hdr) = unsafe { parse_len_le4(buf.add(14), avail - 14) }?;
      let key_offset = 14 + key_hdr;

      let p_val_header = key_offset + key_len + 2;
      if avail < p_val_header + 4 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(p_val_header - 2) as *const u16) } != CRLF {
         return None;
      }
      if unsafe { *buf.add(p_val_header) } != b'$' {
         return None;
      }
      let (val_len, val_hdr) =
         unsafe { parse_len_le4(buf.add(p_val_header + 1), avail - (p_val_header + 1)) }?;
      let val_offset = p_val_header + 1 + val_hdr;

      let total_len = val_offset + val_len + 2;
      if avail < total_len {
         self.min_needed = self.pos + total_len;
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(total_len - 2) as *const u16) } != CRLF {
         return None;
      }

      self.pos += total_len;
      self.min_needed = 0;
      Some(unsafe {
         (
            (buf.add(key_offset), key_len),
            (buf.add(val_offset), val_len),
         )
      })
   }

   #[inline(always)]
   pub(crate) fn try_fast_set_expire_pair_at(
      &mut self,
      buf: *const u8,
      avail: usize,
   ) -> Option<(RawSlice, RawSlice, u64)> {
      const H_SET_LOWER: u64 = u64::from_ne_bytes(*b"$3\r\nset\r");
      const LF_DOLLAR: u16 = u16::from_ne_bytes(*b"\n$");
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");
      const T3_DOLLAR6: u64 = u64::from_ne_bytes(*b"*3\r\n$6\r\n");
      const EXP_UPPER: u64 = u64::from_ne_bytes(*b"EXPIRE\r\n");
      const EXP_LOWER: u64 = u64::from_ne_bytes(*b"expire\r\n");

      if avail < 48 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf as *const u32) } != u32::from_ne_bytes(*b"*3\r\n") {
         return None;
      }
      let w8 = unsafe { std::ptr::read_unaligned(buf.add(4) as *const u64) };
      if (w8 | 0x0020_2020_0000_0000) != H_SET_LOWER {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(12) as *const u16) } != LF_DOLLAR {
         return None;
      }
      let (key_len, key_hdr) = unsafe { parse_len_le4(buf.add(14), avail - 14) }?;
      let key_offset = 14 + key_hdr;

      let p_val_header = key_offset + key_len + 2;
      if avail < p_val_header + 7 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(p_val_header - 2) as *const u16) } != CRLF {
         return None;
      }
      if unsafe { *buf.add(p_val_header) } != b'$' {
         return None;
      }
      let (val_len, val_hdr) =
         unsafe { parse_len_le4(buf.add(p_val_header + 1), avail - (p_val_header + 1)) }?;
      let val_offset = p_val_header + 1 + val_hdr;

      let set_len = val_offset + val_len + 2;
      if avail < set_len + 16 + 4 + key_len + 2 + 5 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(set_len - 2) as *const u16) } != CRLF {
         return None;
      }

      let exp_buf = unsafe { buf.add(set_len) };
      let w0 = unsafe { std::ptr::read_unaligned(exp_buf as *const u64) };
      if w0 != T3_DOLLAR6 {
         return None;
      }
      let w1 = unsafe { std::ptr::read_unaligned(exp_buf.add(8) as *const u64) };
      if w1 != EXP_UPPER && w1 != EXP_LOWER {
         return None;
      }
      if unsafe { *exp_buf.add(16) } != b'$' {
         return None;
      }
      let (exp_klen, exp_khdr) = unsafe { parse_len_le4(exp_buf.add(17), avail - set_len - 17) }?;
      if exp_klen != key_len {
         return None;
      }
      let exp_kstart = 17 + exp_khdr;
      let k_bytes = unsafe { std::slice::from_raw_parts(buf.add(key_offset), key_len) };
      if unsafe { std::slice::from_raw_parts(exp_buf.add(exp_kstart), key_len) } != k_bytes {
         return None;
      }
      let post_k = exp_kstart + key_len;
      if unsafe { std::ptr::read_unaligned(exp_buf.add(post_k) as *const u16) } != CRLF {
         return None;
      }
      let ttl_start = post_k + 2;
      let exp_rem = avail - set_len - ttl_start;
      if exp_rem < 4 || unsafe { *exp_buf.add(ttl_start) } != b'$' {
         return None;
      }
      let (ttl_len, ttl_hdr) = unsafe { parse_len_le4(exp_buf.add(ttl_start + 1), exp_rem - 1) }?;
      let ttl_val_offset = ttl_start + 1 + ttl_hdr;
      if exp_rem < 1 + ttl_hdr + ttl_len + 2 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(exp_buf.add(ttl_val_offset + ttl_len) as *const u16) }
         != CRLF
      {
         return None;
      }
      let ttl_bytes = unsafe { std::slice::from_raw_parts(exp_buf.add(ttl_val_offset), ttl_len) };
      let mut ttl_secs: u64 = 0;
      for &b in ttl_bytes {
         if !b.is_ascii_digit() {
            return None;
         }
         ttl_secs = ttl_secs.checked_mul(10)?.checked_add((b - b'0') as u64)?;
      }
      let exp_len = ttl_val_offset + ttl_len + 2;
      self.pos += set_len + exp_len;

      Some(unsafe {
         (
            (buf.add(key_offset), key_len),
            (buf.add(val_offset), val_len),
            ttl_secs,
         )
      })
   }

   #[inline(always)]
   pub(crate) fn try_fast_publish_at(
      &mut self,
      buf: *const u8,
      avail: usize,
      channel: &[u8],
   ) -> Option<RawSlice> {
      const T3_DOLLAR7: u64 = u64::from_ne_bytes(*b"*3\r\n$7\r\n");
      const PUB_LOWER: u64 = u64::from_ne_bytes(*b"publish\r");
      const LF_DOLLAR: u16 = u16::from_ne_bytes(*b"\n$");
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");

      if avail < 17 + 4 + channel.len() + 4 {
         return None;
      }
      let w0 = unsafe { std::ptr::read_unaligned(buf as *const u64) };
      if w0 != T3_DOLLAR7 {
         return None;
      }
      let w1 = unsafe { std::ptr::read_unaligned(buf.add(8) as *const u64) };
      if (w1 | 0x0020_2020_2020_2020) != PUB_LOWER {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(16) as *const u16) } != LF_DOLLAR {
         return None;
      }
      let (ch_len, ch_hdr) = unsafe { parse_len_le4(buf.add(18), avail - 18) }?;
      if ch_len != channel.len() {
         return None;
      }
      let ch_offset = 18 + ch_hdr;
      if avail < ch_offset + ch_len + 5 {
         return None;
      }
      let ch_in_buf = unsafe { std::slice::from_raw_parts(buf.add(ch_offset), ch_len) };
      if ch_in_buf != channel {
         return None;
      }
      let p_msg_hdr = ch_offset + ch_len;
      if unsafe { std::ptr::read_unaligned(buf.add(p_msg_hdr) as *const u16) } != CRLF {
         return None;
      }
      if unsafe { *buf.add(p_msg_hdr + 2) } != b'$' {
         return None;
      }
      let (msg_len, msg_hdr) =
         unsafe { parse_len_le4(buf.add(p_msg_hdr + 3), avail - (p_msg_hdr + 3)) }?;
      let msg_offset = p_msg_hdr + 3 + msg_hdr;
      let total_len = msg_offset + msg_len + 2;
      if avail < total_len {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(total_len - 2) as *const u16) } != CRLF {
         return None;
      }

      self.pos += total_len;
      Some(unsafe { (buf.add(msg_offset), msg_len) })
   }

   #[inline(always)]
   pub(crate) fn try_fast_json_set_key_val_at(
      &mut self,
      buf: *const u8,
      avail: usize,
   ) -> Option<(RawSlice, RawSlice)> {
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");
      const MIN_HDR: usize = 19;
      if avail < MIN_HDR + 10 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf as *const u32) } != u32::from_ne_bytes(*b"*4\r\n") {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(4) as *const u32) }
         != u32::from_ne_bytes(*b"$8\r\n")
      {
         return None;
      }
      let w0 = unsafe { std::ptr::read_unaligned(buf.add(8) as *const u64) };
      const JSON_SET_UPPER: u64 = u64::from_ne_bytes(*b"JSON.SET");
      const JSON_SET_LOWER: u64 = u64::from_ne_bytes(*b"json.set");
      if w0 != JSON_SET_UPPER && w0 != JSON_SET_LOWER {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(16) as *const u16) } != CRLF
         || unsafe { *buf.add(18) } != b'$'
      {
         return None;
      }
      let (key_len, key_hdr) = unsafe { parse_len_le4(buf.add(19), avail - 19) }?;
      let key_offset = 19 + key_hdr;

      let path_start = key_offset + key_len;
      if avail < path_start + 16 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(path_start) as *const u16) } != CRLF {
         return None;
      }
      let p_check = unsafe { std::slice::from_raw_parts(buf.add(path_start + 2), 8) };
      if p_check != b"$1\r\n.\r\n$" {
         return None;
      }
      let val_hdr = path_start + 10;
      let (val_len, val_hdr_len) = unsafe { parse_len_le4(buf.add(val_hdr), avail - val_hdr) }?;
      let val_offset = val_hdr + val_hdr_len;

      let total_len = val_offset + val_len + 2;
      if avail < total_len {
         self.min_needed = self.pos + total_len;
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(total_len - 2) as *const u16) } != CRLF {
         return None;
      }

      self.pos += total_len;
      Some(unsafe {
         (
            (buf.add(key_offset), key_len),
            (buf.add(val_offset), val_len),
         )
      })
   }

   #[inline(always)]
   pub(crate) fn try_fast_json_get_key_at(
      &mut self,
      buf: *const u8,
      avail: usize,
   ) -> Option<RawSlice> {
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");
      const MIN_HDR: usize = 19;
      if avail < MIN_HDR + 10 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf as *const u32) } != u32::from_ne_bytes(*b"*3\r\n") {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(4) as *const u32) }
         != u32::from_ne_bytes(*b"$8\r\n")
      {
         return None;
      }
      let w0 = unsafe { std::ptr::read_unaligned(buf.add(8) as *const u64) };
      const JSON_GET_UPPER: u64 = u64::from_ne_bytes(*b"JSON.GET");
      const JSON_GET_LOWER: u64 = u64::from_ne_bytes(*b"json.get");
      if w0 != JSON_GET_UPPER && w0 != JSON_GET_LOWER {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(16) as *const u16) } != CRLF
         || unsafe { *buf.add(18) } != b'$'
      {
         return None;
      }
      let (key_len, key_hdr) = unsafe { parse_len_le4(buf.add(19), avail - 19) }?;
      let key_offset = 19 + key_hdr;

      let path_start = key_offset + key_len;
      const ROOT_TAIL: &[u8; 9] = b"\r\n$1\r\n.\r\n";
      if avail < path_start + 9 {
         return None;
      }
      let tail = unsafe { std::slice::from_raw_parts(buf.add(path_start), 9) };
      if tail != ROOT_TAIL {
         return None;
      }

      let total_len = path_start + 9;
      self.pos += total_len;
      Some(unsafe { (buf.add(key_offset), key_len) })
   }

   #[inline(always)]
   fn try_fast_ping_at(&mut self, buf: *const u8, avail: usize) -> Option<ParseResult> {
      const H4: u32 = u32::from_ne_bytes(*b"$4\r\n");
      const PING_LOWER: u32 = u32::from_ne_bytes(*b"ping");
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");

      if avail < 14 {
         return Some(ParseResult::Incomplete);
      }
      if unsafe { std::ptr::read_unaligned(buf.add(4) as *const u32) } != H4 {
         return None;
      }
      let w4 = unsafe { std::ptr::read_unaligned(buf.add(8) as *const u32) };
      if (w4 | 0x2020_2020) != PING_LOWER {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(12) as *const u16) } != CRLF {
         return None;
      }

      unsafe {
         if self.parts_raw.capacity() < 1 {
            self.parts_raw.reserve(2);
         }
         let ptr = self.parts_raw.as_mut_ptr();
         std::ptr::write(ptr, (buf.add(8), 4));
         self.parts_raw.set_len(1);
      }
      self.pos += 14;
      Some(ParseResult::Complete)
   }

   #[inline(always)]
   fn try_fast_del_at(&mut self, buf: *const u8, avail: usize) -> Option<ParseResult> {
      const H2: u32 = u32::from_ne_bytes(*b"$3\r\n");
      const DEL_LOWER: u32 = u32::from_ne_bytes(*b"del\r");
      const LF_DOLLAR: u16 = u16::from_ne_bytes(*b"\n$");
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");

      if avail < 20 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(4) as *const u32) } != H2 {
         return None;
      }
      let w4 = unsafe { std::ptr::read_unaligned(buf.add(8) as *const u32) };
      if (w4 | 0x0020_2020) != DEL_LOWER {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(12) as *const u16) } != LF_DOLLAR {
         return None;
      }
      let (key_len, key_hdr) = unsafe { parse_len_le4(buf.add(14), avail - 14) }?;
      let key_offset = 14 + key_hdr;

      let total_len = key_offset + key_len + 2;
      if avail < total_len {
         self.min_needed = self.pos + total_len;
         return Some(ParseResult::Incomplete);
      }
      if unsafe { std::ptr::read_unaligned(buf.add(total_len - 2) as *const u16) } != CRLF {
         return None;
      }

      unsafe {
         if self.parts_raw.capacity() < 2 {
            self.parts_raw.reserve(2);
         }
         let ptr = self.parts_raw.as_mut_ptr();
         std::ptr::write(ptr, (buf.add(8), 3));
         std::ptr::write(ptr.add(1), (buf.add(key_offset), key_len));
         self.parts_raw.set_len(2);
      }
      self.pos += total_len;
      self.min_needed = 0;
      Some(ParseResult::Complete)
   }

   #[inline(always)]
   fn try_fast_hget_at(&mut self, buf: *const u8, avail: usize) -> Option<ParseResult> {
      const H4: u32 = u32::from_ne_bytes(*b"$4\r\n");
      const HGET_LOWER: u32 = u32::from_ne_bytes(*b"hget");
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");

      if avail < 26 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(4) as *const u32) } != H4 {
         return None;
      }
      let w4 = unsafe { std::ptr::read_unaligned(buf.add(8) as *const u32) };
      if (w4 | 0x2020_2020) != HGET_LOWER {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(12) as *const u16) } != CRLF {
         return None;
      }
      if unsafe { *buf.add(14) } != b'$' {
         return None;
      }
      let (key_len, key_hdr) = unsafe { parse_len_le4(buf.add(15), avail - 15) }?;
      let key_offset = 15 + key_hdr;

      let p_field_header = key_offset + key_len + 2;
      if avail < p_field_header + 7 {
         return if avail < p_field_header {
            Some(ParseResult::Incomplete)
         } else {
            None
         };
      }
      if unsafe { std::ptr::read_unaligned(buf.add(p_field_header - 2) as *const u16) } != CRLF {
         return None;
      }
      if unsafe { *buf.add(p_field_header) } != b'$' {
         return None;
      }
      let (field_len, field_hdr) =
         unsafe { parse_len_le4(buf.add(p_field_header + 1), avail - (p_field_header + 1)) }?;
      let field_offset = p_field_header + 1 + field_hdr;

      let total_len = field_offset + field_len + 2;
      if avail < total_len {
         return Some(ParseResult::Incomplete);
      }
      if unsafe { std::ptr::read_unaligned(buf.add(total_len - 2) as *const u16) } != CRLF {
         return None;
      }

      unsafe {
         if self.parts_raw.capacity() < 3 {
            self.parts_raw.reserve(4);
         }
         let ptr = self.parts_raw.as_mut_ptr();
         std::ptr::write(ptr, (buf.add(8), 4));
         std::ptr::write(ptr.add(1), (buf.add(key_offset), key_len));
         std::ptr::write(ptr.add(2), (buf.add(field_offset), field_len));
         self.parts_raw.set_len(3);
      }
      self.pos += total_len;
      Some(ParseResult::Complete)
   }

   #[inline(always)]
   fn try_fast_hset_at(&mut self, buf: *const u8, avail: usize) -> Option<ParseResult> {
      const H4: u32 = u32::from_ne_bytes(*b"$4\r\n");
      const HSET_LOWER: u32 = u32::from_ne_bytes(*b"hset");
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");

      if avail < 32 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(4) as *const u32) } != H4 {
         return None;
      }
      let w4 = unsafe { std::ptr::read_unaligned(buf.add(8) as *const u32) };
      if (w4 | 0x2020_2020) != HSET_LOWER {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(12) as *const u16) } != CRLF {
         return None;
      }
      if unsafe { *buf.add(14) } != b'$' {
         return None;
      }
      let (key_len, key_hdr) = unsafe { parse_len_le4(buf.add(15), avail - 15) }?;
      let key_offset = 15 + key_hdr;

      let p_field_header = key_offset + key_len + 2;
      if avail < p_field_header + 7 {
         return if avail < p_field_header {
            Some(ParseResult::Incomplete)
         } else {
            None
         };
      }
      if unsafe { std::ptr::read_unaligned(buf.add(p_field_header - 2) as *const u16) } != CRLF {
         return None;
      }
      if unsafe { *buf.add(p_field_header) } != b'$' {
         return None;
      }
      let (field_len, field_hdr) =
         unsafe { parse_len_le4(buf.add(p_field_header + 1), avail - (p_field_header + 1)) }?;
      let field_offset = p_field_header + 1 + field_hdr;

      let p_val_header = field_offset + field_len + 2;
      if avail < p_val_header + 7 {
         return if avail < p_val_header {
            Some(ParseResult::Incomplete)
         } else {
            None
         };
      }
      if unsafe { std::ptr::read_unaligned(buf.add(p_val_header - 2) as *const u16) } != CRLF {
         return None;
      }
      if unsafe { *buf.add(p_val_header) } != b'$' {
         return None;
      }
      let (val_len, val_hdr) =
         unsafe { parse_len_le4(buf.add(p_val_header + 1), avail - (p_val_header + 1)) }?;
      let val_offset = p_val_header + 1 + val_hdr;

      let total_len = val_offset + val_len + 2;
      if avail < total_len {
         return Some(ParseResult::Incomplete);
      }
      if unsafe { std::ptr::read_unaligned(buf.add(total_len - 2) as *const u16) } != CRLF {
         return None;
      }

      unsafe {
         if self.parts_raw.capacity() < 4 {
            self.parts_raw.reserve(4);
         }
         let ptr = self.parts_raw.as_mut_ptr();
         std::ptr::write(ptr, (buf.add(8), 4));
         std::ptr::write(ptr.add(1), (buf.add(key_offset), key_len));
         std::ptr::write(ptr.add(2), (buf.add(field_offset), field_len));
         std::ptr::write(ptr.add(3), (buf.add(val_offset), val_len));
         self.parts_raw.set_len(4);
      }
      self.pos += total_len;
      Some(ParseResult::Complete)
   }

   #[inline(always)]
   fn try_fast_parse_4_at(&mut self, buf: *const u8, avail: usize) -> Option<ParseResult> {
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");
      if avail < 24 {
         return None;
      }
      if unsafe { *buf.add(4) } != b'$' {
         return None;
      }
      let c1_digit = unsafe { *buf.add(5) };
      if !c1_digit.is_ascii_digit()
         || unsafe { std::ptr::read_unaligned(buf.add(6) as *const u16) } != CRLF
      {
         return None;
      }
      let c1_len = (c1_digit - b'0') as usize;
      let c1_total = 4 + 4 + c1_len + 2;
      if avail < c1_total + 4 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(c1_total - 2) as *const u16) } != CRLF {
         return None;
      }
      let cmd_ptr = unsafe { buf.add(8) };

      let p2 = unsafe { buf.add(c1_total) };
      if unsafe { *p2 } != b'$' {
         return None;
      }
      let mut idx = 1;
      let mut e2_len = 0usize;
      while idx < 6 && (c1_total + idx) < avail {
         let b = unsafe { *p2.add(idx) };
         if b == b'\r' {
            break;
         }
         if !b.is_ascii_digit() {
            return None;
         }
         e2_len = e2_len * 10 + (b - b'0') as usize;
         idx += 1;
      }
      if idx == 1
         || (c1_total + idx + 1) >= avail
         || unsafe { std::ptr::read_unaligned(p2.add(idx) as *const u16) } != CRLF
      {
         return None;
      }
      let e2_data_offset = c1_total + idx + 2;
      let e2_total = e2_data_offset + e2_len + 2;
      if avail < e2_total + 4 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(e2_total - 2) as *const u16) } != CRLF {
         return None;
      }
      let e2_ptr = unsafe { buf.add(e2_data_offset) };

      let p3 = unsafe { buf.add(e2_total) };
      if unsafe { *p3 } != b'$' {
         return None;
      }
      let mut idx3 = 1;
      let mut e3_len = 0usize;
      while idx3 < 7 && (e2_total + idx3) < avail {
         let b = unsafe { *p3.add(idx3) };
         if b == b'\r' {
            break;
         }
         if !b.is_ascii_digit() {
            return None;
         }
         e3_len = e3_len * 10 + (b - b'0') as usize;
         idx3 += 1;
      }
      if idx3 == 1
         || (e2_total + idx3 + 1) >= avail
         || unsafe { std::ptr::read_unaligned(p3.add(idx3) as *const u16) } != CRLF
      {
         return None;
      }
      let e3_data_offset = e2_total + idx3 + 2;
      let e3_total = e3_data_offset + e3_len + 2;
      if avail < e3_total + 4 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(e3_total - 2) as *const u16) } != CRLF {
         return None;
      }
      let e3_ptr = unsafe { buf.add(e3_data_offset) };

      let p4 = unsafe { buf.add(e3_total) };
      if unsafe { *p4 } != b'$' {
         return None;
      }
      let mut idx4 = 1;
      let mut e4_len = 0usize;
      while idx4 < 7 && (e3_total + idx4) < avail {
         let b = unsafe { *p4.add(idx4) };
         if b == b'\r' {
            break;
         }
         if !b.is_ascii_digit() {
            return None;
         }
         e4_len = e4_len * 10 + (b - b'0') as usize;
         idx4 += 1;
      }
      if idx4 == 1
         || (e3_total + idx4 + 1) >= avail
         || unsafe { std::ptr::read_unaligned(p4.add(idx4) as *const u16) } != CRLF
      {
         return None;
      }
      let e4_data_offset = e3_total + idx4 + 2;
      let total_cmd_len = e4_data_offset + e4_len + 2;
      if avail < total_cmd_len {
         return Some(ParseResult::Incomplete);
      }
      if unsafe { std::ptr::read_unaligned(buf.add(total_cmd_len - 2) as *const u16) } != CRLF {
         return None;
      }
      let e4_ptr = unsafe { buf.add(e4_data_offset) };

      unsafe {
         if self.parts_raw.capacity() < 4 {
            self.parts_raw.reserve(4);
         }
         let ptr = self.parts_raw.as_mut_ptr();
         std::ptr::write(ptr, (cmd_ptr, c1_len));
         std::ptr::write(ptr.add(1), (e2_ptr, e2_len));
         std::ptr::write(ptr.add(2), (e3_ptr, e3_len));
         std::ptr::write(ptr.add(3), (e4_ptr, e4_len));
         self.parts_raw.set_len(4);
      }
      self.pos += total_cmd_len;
      Some(ParseResult::Complete)
   }

   #[inline(always)]
   fn try_fast_parse_5_at(&mut self, buf: *const u8, avail: usize) -> Option<ParseResult> {
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");
      if avail < 30 {
         return None;
      }
      if unsafe { *buf.add(4) } != b'$' {
         return None;
      }
      let c1_digit = unsafe { *buf.add(5) };
      if !c1_digit.is_ascii_digit()
         || unsafe { std::ptr::read_unaligned(buf.add(6) as *const u16) } != CRLF
      {
         return None;
      }
      let c1_len = (c1_digit - b'0') as usize;
      let c1_total = 4 + 4 + c1_len + 2;
      if avail < c1_total + 4 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(c1_total - 2) as *const u16) } != CRLF {
         return None;
      }
      let cmd_ptr = unsafe { buf.add(8) };

      let p2 = unsafe { buf.add(c1_total) };
      if unsafe { *p2 } != b'$' {
         return None;
      }
      let mut idx = 1;
      let mut e2_len = 0usize;
      while idx < 6 && (c1_total + idx) < avail {
         let b = unsafe { *p2.add(idx) };
         if b == b'\r' {
            break;
         }
         if !b.is_ascii_digit() {
            return None;
         }
         e2_len = e2_len * 10 + (b - b'0') as usize;
         idx += 1;
      }
      if idx == 1
         || (c1_total + idx + 1) >= avail
         || unsafe { std::ptr::read_unaligned(p2.add(idx) as *const u16) } != CRLF
      {
         return None;
      }
      let e2_data_offset = c1_total + idx + 2;
      let e2_total = e2_data_offset + e2_len + 2;
      if avail < e2_total + 4 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(e2_total - 2) as *const u16) } != CRLF {
         return None;
      }
      let e2_ptr = unsafe { buf.add(e2_data_offset) };

      let p3 = unsafe { buf.add(e2_total) };
      if unsafe { *p3 } != b'$' {
         return None;
      }
      let mut idx3 = 1;
      let mut e3_len = 0usize;
      while idx3 < 7 && (e2_total + idx3) < avail {
         let b = unsafe { *p3.add(idx3) };
         if b == b'\r' {
            break;
         }
         if !b.is_ascii_digit() {
            return None;
         }
         e3_len = e3_len * 10 + (b - b'0') as usize;
         idx3 += 1;
      }
      if idx3 == 1
         || (e2_total + idx3 + 1) >= avail
         || unsafe { std::ptr::read_unaligned(p3.add(idx3) as *const u16) } != CRLF
      {
         return None;
      }
      let e3_data_offset = e2_total + idx3 + 2;
      let e3_total = e3_data_offset + e3_len + 2;
      if avail < e3_total + 4 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(e3_total - 2) as *const u16) } != CRLF {
         return None;
      }
      let e3_ptr = unsafe { buf.add(e3_data_offset) };

      let p4 = unsafe { buf.add(e3_total) };
      if unsafe { *p4 } != b'$' {
         return None;
      }
      let mut idx4 = 1;
      let mut e4_len = 0usize;
      while idx4 < 7 && (e3_total + idx4) < avail {
         let b = unsafe { *p4.add(idx4) };
         if b == b'\r' {
            break;
         }
         if !b.is_ascii_digit() {
            return None;
         }
         e4_len = e4_len * 10 + (b - b'0') as usize;
         idx4 += 1;
      }
      if idx4 == 1
         || (e3_total + idx4 + 1) >= avail
         || unsafe { std::ptr::read_unaligned(p4.add(idx4) as *const u16) } != CRLF
      {
         return None;
      }
      let e4_data_offset = e3_total + idx4 + 2;
      let e4_total = e4_data_offset + e4_len + 2;
      if avail < e4_total + 4 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(e4_total - 2) as *const u16) } != CRLF {
         return None;
      }
      let e4_ptr = unsafe { buf.add(e4_data_offset) };

      let p5 = unsafe { buf.add(e4_total) };
      if unsafe { *p5 } != b'$' {
         return None;
      }
      let mut idx5 = 1;
      let mut e5_len = 0usize;
      while idx5 < 7 && (e4_total + idx5) < avail {
         let b = unsafe { *p5.add(idx5) };
         if b == b'\r' {
            break;
         }
         if !b.is_ascii_digit() {
            return None;
         }
         e5_len = e5_len * 10 + (b - b'0') as usize;
         idx5 += 1;
      }
      if idx5 == 1
         || (e4_total + idx5 + 1) >= avail
         || unsafe { std::ptr::read_unaligned(p5.add(idx5) as *const u16) } != CRLF
      {
         return None;
      }
      let e5_data_offset = e4_total + idx5 + 2;
      let total_cmd_len = e5_data_offset + e5_len + 2;
      if avail < total_cmd_len {
         return Some(ParseResult::Incomplete);
      }
      if unsafe { std::ptr::read_unaligned(buf.add(total_cmd_len - 2) as *const u16) } != CRLF {
         return None;
      }
      let e5_ptr = unsafe { buf.add(e5_data_offset) };

      unsafe {
         if self.parts_raw.capacity() < 5 {
            self.parts_raw.reserve(5);
         }
         let ptr = self.parts_raw.as_mut_ptr();
         std::ptr::write(ptr, (cmd_ptr, c1_len));
         std::ptr::write(ptr.add(1), (e2_ptr, e2_len));
         std::ptr::write(ptr.add(2), (e3_ptr, e3_len));
         std::ptr::write(ptr.add(3), (e4_ptr, e4_len));
         std::ptr::write(ptr.add(4), (e5_ptr, e5_len));
         self.parts_raw.set_len(5);
      }
      self.pos += total_cmd_len;
      Some(ParseResult::Complete)
   }

   #[inline(always)]
   fn try_fast_parse_2_at(&mut self, buf: *const u8, avail: usize) -> Option<ParseResult> {
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");
      if avail < 16 {
         return None;
      }
      if unsafe { *buf.add(4) } != b'$' {
         return None;
      }
      let c1_digit = unsafe { *buf.add(5) };
      if !c1_digit.is_ascii_digit()
         || unsafe { std::ptr::read_unaligned(buf.add(6) as *const u16) } != CRLF
      {
         return None;
      }
      let c1_len = (c1_digit - b'0') as usize;
      let c1_total = 4 + 4 + c1_len + 2;
      if avail < c1_total + 4 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(c1_total - 2) as *const u16) } != CRLF {
         return None;
      }
      let cmd_ptr = unsafe { buf.add(8) };

      let p2 = unsafe { buf.add(c1_total) };
      if unsafe { *p2 } != b'$' {
         return None;
      }
      let k1 = unsafe { *p2.add(1) };
      if !k1.is_ascii_digit() {
         return None;
      }
      let (key_len, idx) = if unsafe { std::ptr::read_unaligned(p2.add(2) as *const u16) } == CRLF {
         ((k1 - b'0') as usize, 2)
      } else {
         let k2 = unsafe { *p2.add(2) };
         if k2.is_ascii_digit()
            && c1_total + 4 < avail
            && unsafe { std::ptr::read_unaligned(p2.add(3) as *const u16) } == CRLF
         {
            (((k1 - b'0') as usize) * 10 + (k2 - b'0') as usize, 3)
         } else {
            let mut i = 1;
            let mut kl = 0usize;
            while i < 6 && (c1_total + i) < avail {
               let b = unsafe { *p2.add(i) };
               if b == b'\r' {
                  break;
               }
               if !b.is_ascii_digit() {
                  return None;
               }
               kl = kl * 10 + (b - b'0') as usize;
               i += 1;
            }
            if i == 1
               || (c1_total + i + 1) >= avail
               || unsafe { *p2.add(i) } != b'\r'
               || unsafe { *p2.add(i + 1) } != b'\n'
            {
               return None;
            }
            (kl, i)
         }
      };

      let key_data_offset = c1_total + idx + 2;
      let total_cmd_len = key_data_offset + key_len + 2;
      if avail < total_cmd_len {
         return Some(ParseResult::Incomplete);
      }
      if unsafe { std::ptr::read_unaligned(buf.add(total_cmd_len - 2) as *const u16) } != CRLF {
         return None;
      }
      let key_ptr = unsafe { buf.add(key_data_offset) };

      unsafe {
         if self.parts_raw.capacity() < 2 {
            self.parts_raw.reserve(2);
         }
         let ptr = self.parts_raw.as_mut_ptr();
         std::ptr::write(ptr, (cmd_ptr, c1_len));
         std::ptr::write(ptr.add(1), (key_ptr, key_len));
         self.parts_raw.set_len(2);
      }
      self.pos += total_cmd_len;
      Some(ParseResult::Complete)
   }

   #[inline(always)]
   fn try_fast_parse_3_at(&mut self, buf: *const u8, avail: usize) -> Option<ParseResult> {
      const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");
      if avail < 20 {
         return None;
      }
      if unsafe { *buf.add(4) } != b'$' {
         return None;
      }
      let c1_digit = unsafe { *buf.add(5) };
      if !c1_digit.is_ascii_digit()
         || unsafe { std::ptr::read_unaligned(buf.add(6) as *const u16) } != CRLF
      {
         return None;
      }
      let c1_len = (c1_digit - b'0') as usize;
      let c1_total = 4 + 4 + c1_len + 2;
      if avail < c1_total + 4 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(c1_total - 2) as *const u16) } != CRLF {
         return None;
      }
      let cmd_ptr = unsafe { buf.add(8) };

      let p2 = unsafe { buf.add(c1_total) };
      if unsafe { *p2 } != b'$' {
         return None;
      }
      let mut idx = 1;
      let mut key_len = 0usize;
      while idx < 6 && (c1_total + idx) < avail {
         let b = unsafe { *p2.add(idx) };
         if b == b'\r' {
            break;
         }
         if !b.is_ascii_digit() {
            return None;
         }
         key_len = key_len * 10 + (b - b'0') as usize;
         idx += 1;
      }
      if idx == 1
         || (c1_total + idx + 1) >= avail
         || unsafe { *p2.add(idx) } != b'\r'
         || unsafe { *p2.add(idx + 1) } != b'\n'
      {
         return None;
      }
      let key_data_offset = c1_total + idx + 2;
      let e2_total = key_data_offset + key_len + 2;
      if avail < e2_total + 4 {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(e2_total - 2) as *const u16) } != CRLF {
         return None;
      }
      let key_ptr = unsafe { buf.add(key_data_offset) };

      let p3 = unsafe { buf.add(e2_total) };
      if unsafe { *p3 } != b'$' {
         return None;
      }
      let mut idx3 = 1;
      let mut val_len = 0usize;
      while idx3 < 7 && (e2_total + idx3) < avail {
         let b = unsafe { *p3.add(idx3) };
         if b == b'\r' {
            break;
         }
         if !b.is_ascii_digit() {
            return None;
         }
         val_len = val_len * 10 + (b - b'0') as usize;
         idx3 += 1;
      }
      if idx3 == 1
         || (e2_total + idx3 + 1) >= avail
         || unsafe { *p3.add(idx3) } != b'\r'
         || unsafe { *p3.add(idx3 + 1) } != b'\n'
      {
         return None;
      }
      let val_data_offset = e2_total + idx3 + 2;
      let total_cmd_len = val_data_offset + val_len + 2;
      if avail < total_cmd_len {
         return Some(ParseResult::Incomplete);
      }
      if unsafe { std::ptr::read_unaligned(buf.add(total_cmd_len - 2) as *const u16) } != CRLF {
         return None;
      }
      let val_ptr = unsafe { buf.add(val_data_offset) };

      unsafe {
         if self.parts_raw.capacity() < 3 {
            self.parts_raw.reserve(4);
         }
         let ptr = self.parts_raw.as_mut_ptr();
         std::ptr::write(ptr, (cmd_ptr, c1_len));
         std::ptr::write(ptr.add(1), (key_ptr, key_len));
         std::ptr::write(ptr.add(2), (val_ptr, val_len));
         self.parts_raw.set_len(3);
      }
      self.pos += total_cmd_len;
      Some(ParseResult::Complete)
   }

   pub fn parse_one(&mut self) -> ParseResult {
      self.parts_raw.clear();
      if self.partial.is_some() {
         let res = self.resume();
         if matches!(res, ParseResult::Complete) {
            self.min_needed = 0;
         }
         return res;
      }

      loop {
         let parsed = self.parse_one_inner();
         if matches!(parsed, ParseResult::Complete) {
            self.min_needed = 0;
         }
         // Empty commands (bare \r\n or *0) are consumed and skipped, so every
         // complete command has a name.
         if self.inline_skipped {
            self.inline_skipped = false;
            if matches!(parsed, ParseResult::Complete) {
               continue;
            }
         }
         return parsed;
      }
   }

   fn parse_one_inner(&mut self) -> ParseResult {
      self.parts_raw.clear();
      if self.partial.is_some() {
         return self.resume();
      }

      let avail = self.filled - self.pos;
      if avail >= 14 {
         let buf = unsafe { self.rbuf.as_ptr().add(self.pos) };
         let tag = unsafe { std::ptr::read_unaligned(buf as *const u32) };
         const T1: u32 = u32::from_ne_bytes(*b"*1\r\n");
         const T2: u32 = u32::from_ne_bytes(*b"*2\r\n");
         const T3: u32 = u32::from_ne_bytes(*b"*3\r\n");
         const T4: u32 = u32::from_ne_bytes(*b"*4\r\n");
         const T5: u32 = u32::from_ne_bytes(*b"*5\r\n");

         match tag {
            T2 => {
               if let Some(res) = self.try_fast_get_at(buf, avail) {
                  return res;
               }
               if let Some(res) = self.try_fast_del_at(buf, avail) {
                  return res;
               }
               if let Some(res) = self.try_fast_parse_2_at(buf, avail) {
                  return res;
               }
            }
            T3 => {
               if let Some(res) = self.try_fast_set_at(buf, avail) {
                  return res;
               }
               if let Some(res) = self.try_fast_hget_at(buf, avail) {
                  return res;
               }
               if let Some(res) = self.try_fast_parse_3_at(buf, avail) {
                  return res;
               }
            }
            T4 => {
               if let Some(res) = self.try_fast_hset_at(buf, avail) {
                  return res;
               }
               if let Some(res) = self.try_fast_parse_4_at(buf, avail) {
                  return res;
               }
            }
            T5 => {
               if let Some(res) = self.try_fast_parse_5_at(buf, avail) {
                  return res;
               }
            }
            T1 => {
               if let Some(res) = self.try_fast_ping_at(buf, avail) {
                  return res;
               }
            }
            _ => {}
         }
      }

      let start_pos = self.pos;

      let (s, e) = match self.scan_line() {
         Some(r) => r,
         None => {
            // Redis caps inline requests at 64 KiB without a terminator;
            // multibulk frames have their own bounds and keep waiting.
            if start_pos < self.filled
               && self.rbuf[start_pos] != b'*'
               && self.filled - start_pos > INLINE_MAX_BYTES
            {
               return ParseResult::Error;
            }
            self.pos = start_pos;
            return ParseResult::Incomplete;
         }
      };

      if self.rbuf.get(s) != Some(&b'*') {
         // Redis-compat inline command: split the line on spaces/tabs.
         // Empty lines are consumed and skipped.
         let mut tokens = 0usize;
         let mut i = s;
         while i < e {
            while i < e && (self.rbuf[i] == b' ' || self.rbuf[i] == b'\t') {
               i += 1;
            }
            if i >= e {
               break;
            }
            tokens += 1;
            while i < e && self.rbuf[i] != b' ' && self.rbuf[i] != b'\t' {
               i += 1;
            }
         }
         // `scan_line` has moved past the line ending, which may be a bare LF.
         if tokens == 0 {
            self.parts_raw.clear();
            self.inline_skipped = true;
            return ParseResult::Complete;
         }
         if tokens > MAX_ARRAY_ELEMENTS {
            return ParseResult::Error;
         }
         if self.parts_raw.capacity() < tokens {
            self.parts_raw.reserve(tokens.min(MAX_PREALLOC_PARTS));
         }
         let base = unsafe { self.rbuf.as_ptr().add(s) };
         i = s;
         while i < e {
            while i < e && (self.rbuf[i] == b' ' || self.rbuf[i] == b'\t') {
               i += 1;
            }
            if i >= e {
               break;
            }
            let tok_start = i;
            while i < e && self.rbuf[i] != b' ' && self.rbuf[i] != b'\t' {
               i += 1;
            }
            self
               .parts_raw
               .push((unsafe { base.add(tok_start - s) }, i - tok_start));
         }
         return ParseResult::Complete;
      }
      let count = match parse_usize(&self.rbuf[s + 1..e], MAX_ARRAY_ELEMENTS) {
         Some(c) => c,
         None => return ParseResult::Error,
      };

      if count == 0 {
         self.inline_skipped = true;
         return ParseResult::Complete;
      }
      if self.parts_raw.capacity() < count {
         self.parts_raw.reserve(count.min(MAX_PREALLOC_PARTS));
      }

      for i in 0..count {
         let elem_start = self.pos;
         match self.parse_bulk() {
            Ok(Some(part)) => self.parts_raw.push(part),
            Ok(None) => {
               if count > RESUME_THRESHOLD {
                  self.save_partial(start_pos, count, i, elem_start);
               }
               self.pos = start_pos;
               return ParseResult::Incomplete;
            }
            Err(()) => return ParseResult::Error,
         }
      }

      ParseResult::Complete
   }

   /// One `$len\r\n<bytes>\r\n` element at `self.pos`; `Ok(None)` when it
   /// has not fully arrived.
   #[inline(always)]
   fn parse_bulk(&mut self) -> Result<Option<(*const u8, usize)>, ()> {
      let Some((bs, be)) = self.scan_line() else {
         return Ok(None);
      };
      if self.rbuf.get(bs) != Some(&b'$') {
         return Err(());
      }
      let len = parse_usize(&self.rbuf[bs + 1..be], MAX_BULK_BYTES).ok_or(())?;
      if self.filled - self.pos < len + 2 {
         self.min_needed = self.pos + len + 2;
         return Ok(None);
      }
      if self.rbuf.get(self.pos + len) != Some(&b'\r')
         || self.rbuf.get(self.pos + len + 1) != Some(&b'\n')
      {
         return Err(());
      }
      let ptr = unsafe { self.rbuf.as_ptr().add(self.pos) };
      self.pos += len + 2;
      self.min_needed = 0;
      Ok(Some((ptr, len)))
   }

   fn save_partial(&mut self, start: usize, count: usize, next: usize, resume_at: usize) {
      let base = self.rbuf.as_ptr() as usize + start;
      let mut parts = Vec::with_capacity(self.parts_raw.len());
      for &(p, len) in &self.parts_raw {
         parts.push((p as usize - base, len));
      }
      parts.push((resume_at - start, usize::MAX));
      self.parts_raw.clear();
      self.partial = Some(Box::new(Partial { count, next, parts }));
   }

   /// Continue a large command from its saved element index. `self.pos`
   /// is the command start (reset on every `Incomplete`).
   fn resume(&mut self) -> ParseResult {
      let start = self.pos;
      let mut p = self.partial.take().expect("resume without partial state");
      let (resume_rel, _) = p.parts.pop().expect("partial carries a resume marker");
      self.pos = start + resume_rel;
      for i in p.next..p.count {
         let elem_start = self.pos;
         match self.parse_bulk() {
            Ok(Some((ptr, len))) => p
               .parts
               .push((ptr as usize - (self.rbuf.as_ptr() as usize + start), len)),
            Ok(None) => {
               p.next = i;
               p.parts.push((elem_start - start, usize::MAX));
               self.partial = Some(p);
               self.pos = start;
               return ParseResult::Incomplete;
            }
            Err(()) => return ParseResult::Error,
         }
      }
      let base = self.rbuf[start..].as_ptr();
      self.parts_raw.reserve(p.parts.len());
      for (off, len) in p.parts {
         // SAFETY: offsets come from live elements in rbuf[start..self.pos]
         // that remain valid until the next read_buf.
         self.parts_raw.push((unsafe { base.add(off) }, len));
      }
      ParseResult::Complete
   }

   /// Return an oversized read buffer to its idle size.
   #[inline(always)]
   pub fn in_partial(&self) -> bool {
      self.partial.is_some()
   }

   pub fn release_read_buffer(&mut self) {
      if self.pos == self.filled && self.partial.is_none() {
         self.parts_raw.clear();
         if self.parts_raw.capacity() > 256 {
            self.parts_raw.shrink_to(64);
         }
         if self.filled != 0 {
            let large = self.filled > Self::LARGE_READ;
            let retained = if large && self.last_read_was_large {
               Self::MAX_REUSED_READ_BUFFER
            } else {
               Self::IDLE_READ_BUFFER
            };
            self.last_read_was_large = large;
            let target = if self.rbuf.capacity() <= 128 * 1024 && retained < 64 * 1024 {
               64 * 1024
            } else {
               retained
            };
            if self.rbuf.capacity() > target {
               self.rbuf.clear();
               self.rbuf.shrink_to(target);
               self.rbuf.resize(Self::IDLE_READ_BUFFER.min(target), 0);
            } else {
               self.rbuf.truncate(Self::IDLE_READ_BUFFER);
            }
         }
         self.filled = 0;
         self.pos = 0;
         self.min_needed = 0;
      }
      if self.wbuf.is_empty() && self.wbuf.capacity() > 48 * 1024 {
         self.wbuf.shrink_to(18 * 1024);
      }
   }

   /// Reclaim idle buffer capacity when a connection sits quiet.
   pub fn shrink_idle(&mut self) {
      if self.pos == self.filled && self.partial.is_none() {
         self.filled = 0;
         self.pos = 0;
         self.min_needed = 0;
         self.parts_raw.clear();
         if self.parts_raw.capacity() > 64 {
            self.parts_raw.shrink_to(64);
         }
         if self.rbuf.capacity() > 8 * 1024 {
            self.rbuf.clear();
            self.rbuf.shrink_to(8 * 1024);
         }
      }
      if self.wbuf.is_empty() && self.wbuf.capacity() > 8 * 1024 {
         self.wbuf.shrink_to(8 * 1024);
      }
   }

   /// Prepare parser buffers for reuse on a new connection.
   pub fn take_reusable_buffers(&mut self) -> (Vec<u8>, Vec<u8>) {
      let mut rbuf = std::mem::take(&mut self.rbuf);
      rbuf.clear();
      if rbuf.capacity() > Self::IDLE_READ_BUFFER {
         rbuf.shrink_to(Self::IDLE_READ_BUFFER);
      }
      let mut wbuf = std::mem::take(&mut self.wbuf);
      wbuf.clear();
      if wbuf.capacity() > 18 * 1024 {
         wbuf.shrink_to(18 * 1024);
      }
      (rbuf, wbuf)
   }

   #[inline(always)]
   fn scan_line(&mut self) -> Option<(usize, usize)> {
      let start = self.pos;
      let slice = self.rbuf.get(start..self.filled)?;
      let len = slice.len();
      if len == 0 {
         return None;
      }
      // Short lines dominate: locate the first newline with one word load
      // before falling back to the vectorised scan.
      let rel = if len >= 8 {
         let word = u64::from_le(unsafe { std::ptr::read_unaligned(slice.as_ptr().cast::<u64>()) });
         let x = word ^ 0x0A0A_0A0A_0A0A_0A0A;
         let hits = x.wrapping_sub(0x0101_0101_0101_0101) & !x & 0x8080_8080_8080_8080;
         if hits != 0 {
            (hits.trailing_zeros() / 8) as usize
         } else {
            memchr::memchr(b'\n', &slice[8..])? + 8
         }
      } else {
         memchr::memchr(b'\n', slice)?
      };
      let nl = start + rel;
      self.pos = nl + 1;
      let end = if nl > start && unsafe { *self.rbuf.get_unchecked(nl - 1) } == b'\r' {
         nl - 1
      } else {
         nl
      };
      Some((start, end))
   }
}

#[inline(always)]
fn parse_usize(s: &[u8], max: usize) -> Option<usize> {
   if s.is_empty() {
      return None;
   }
   if s.len() <= 18 {
      let mut n: usize = 0;
      for &b in s {
         if !b.is_ascii_digit() {
            return None;
         }
         n = n * 10 + (b - b'0') as usize;
      }
      if n > max {
         return None;
      }
      return Some(n);
   }
   let mut n: usize = 0;
   for &b in s {
      if !b.is_ascii_digit() {
         return None;
      }
      n = n.checked_mul(10)?.checked_add((b - b'0') as usize)?;
      if n > max {
         return None;
      }
   }
   Some(n)
}

#[cfg(test)]
mod tests {
   use super::{ParseResult, RespParser, parse_len_le4};

   fn feed(parser: &mut RespParser, bytes: &[u8]) {
      let mut offset = 0;
      while offset < bytes.len() {
         let buf = parser.read_buf();
         let n = buf.len().min(bytes.len() - offset);
         buf[..n].copy_from_slice(&bytes[offset..offset + n]);
         parser.did_fill(n);
         offset += n;
      }
   }

   /// Regression: `parts_raw` pointers must remain valid after `parse_one`
   /// returns `Complete` — `rbuf` must not be reallocated until dispatch is
   #[test]
   fn large_command_parts_stay_inside_the_live_read_buffer() {
      let mut parser = RespParser::new();
      let value = "x".repeat(20_000);
      let command = format!(
         "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n{value}\r\n",
         value.len()
      );
      feed(&mut parser, command.as_bytes());

      assert!(matches!(parser.parse_one(), ParseResult::Complete));

      let base = parser.rbuf.as_ptr() as usize;
      let live = parser.rbuf.capacity();
      assert_eq!(parser.parts_raw.len(), 3);
      for &(ptr, len) in &parser.parts_raw {
         let offset = ptr as usize - base;
         assert!(
            offset + len <= live,
            "part at offset {offset} len {len} escapes the {live} byte buffer"
         );
      }
      let (ptr, len) = parser.parts_raw[2];
      let bytes = unsafe { std::slice::from_raw_parts(ptr, len) };
      assert_eq!(bytes, value.as_bytes());
   }

   #[test]
   fn releasing_the_read_buffer_reclaims_it_after_a_large_command() {
      let mut parser = RespParser::new();
      let value = "y".repeat(600_000);
      let command = format!("*2\r\n$3\r\nGET\r\n${}\r\n{value}\r\n", value.len());
      feed(&mut parser, command.as_bytes());
      assert!(matches!(parser.parse_one(), ParseResult::Complete));
      assert!(parser.rbuf.len() > 512 * 1024);

      parser.release_read_buffer();
      assert_eq!(parser.rbuf.len(), RespParser::IDLE_READ_BUFFER);
      assert_eq!(parser.rbuf.capacity(), RespParser::IDLE_READ_BUFFER);
      assert!(parser.parts_raw.is_empty());
      assert_eq!(parser.pos, 0);
      assert_eq!(parser.filled, 0);
   }

   #[test]
   fn a_fresh_parser_allocates_nothing() {
      let parser = RespParser::new();
      assert_eq!(parser.rbuf.capacity(), 0);
      assert_eq!(parser.wbuf.capacity(), 0);
      assert_eq!(parser.parts_raw.capacity(), 0);
   }

   #[test]
   fn repeated_large_reads_reuse_a_bounded_buffer_until_a_small_command() {
      let mut parser = RespParser::new();
      let value = "a".repeat(1024 * 1024);
      let command = format!(
         "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n{value}\r\n",
         value.len()
      );
      for _ in 0..2 {
         feed(&mut parser, command.as_bytes());
         assert!(matches!(parser.parse_one(), ParseResult::Complete));
         parser.release_read_buffer();
      }
      let cap = parser.rbuf.capacity();
      assert!((command.len()..=RespParser::MAX_REUSED_READ_BUFFER).contains(&cap));
      parser.release_read_buffer();
      assert_eq!(parser.rbuf.capacity(), cap);
      feed(&mut parser, b"*1\r\n$4\r\nPING\r\n");
      assert!(matches!(parser.parse_one(), ParseResult::Complete));
      parser.release_read_buffer();
      assert_eq!(parser.rbuf.capacity(), RespParser::IDLE_READ_BUFFER);
   }

   #[test]
   fn the_first_read_establishes_the_idle_buffer_size() {
      let mut parser = RespParser::new();
      let buf = parser.read_buf();
      assert!(
         buf.len() >= 1024,
         "first read_buf handed back only {} bytes",
         buf.len()
      );
      assert_eq!(parser.rbuf.capacity(), RespParser::IDLE_READ_BUFFER);
   }

   #[test]
   fn fragmented_set_after_consumed_command_grows_with_received_bytes() {
      let mut parser = RespParser::new();
      let prefix = format!("*2\r\n$3\r\nGET\r\n$20000\r\n{}\r\n", "a".repeat(20_000));
      let header = b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$524288\r\n";
      feed(&mut parser, &[prefix.as_bytes(), header].concat());
      assert!(matches!(parser.parse_one(), ParseResult::Complete));
      assert!(matches!(parser.parse_one(), ParseResult::Incomplete));

      parser.read_spare();
      assert_eq!(parser.pos, 0);
      assert_eq!(parser.min_needed, header.len() + 524_288 + 2);
      assert_eq!(parser.rbuf.capacity(), RespParser::IDLE_READ_BUFFER);

      let value = "b".repeat(524_288);
      feed(&mut parser, value.as_bytes());
      feed(&mut parser, b"\r\n");
      assert!(matches!(parser.parse_one(), ParseResult::Complete));
      assert_eq!(parts_of(&parser), ["SET", "k", value.as_str()]);
   }

   fn big_hset(fields: usize) -> (Vec<u8>, Vec<String>) {
      let mut args = vec!["HSET".to_string(), "h".to_string()];
      for i in 0..fields {
         args.push(format!("field:{i}"));
         args.push(format!("value-{i}"));
      }
      let mut wire = format!("*{}\r\n", args.len()).into_bytes();
      for a in &args {
         wire.extend_from_slice(format!("${}\r\n{a}\r\n", a.len()).as_bytes());
      }
      (wire, args)
   }

   fn parts_of(parser: &RespParser) -> Vec<String> {
      parser
         .parts_raw
         .iter()
         .map(|&(p, l)| {
            String::from_utf8(unsafe { std::slice::from_raw_parts(p, l) }.to_vec()).unwrap()
         })
         .collect()
   }

   #[test]
   fn commands_beyond_1024_elements_parse() {
      let (wire, args) = big_hset(5000);
      let mut parser = RespParser::new();
      feed(&mut parser, &wire);
      assert!(matches!(parser.parse_one(), ParseResult::Complete));
      assert_eq!(parts_of(&parser), args);
   }

   /// Resumes multi-read commands from saved element index even when
   /// read_buf compacts or reallocates.
   #[test]
   fn a_fragmented_large_command_resumes_across_reads() {
      let (mut wire, args) = big_hset(3000);
      wire.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n");
      let mut parser = RespParser::new();
      let mut offset = 0;
      let mut done = false;
      for chunk in [7usize, 1, 333, 4096, 17, 10_000].iter().cycle() {
         if offset >= wire.len() {
            break;
         }
         let buf = parser.read_buf();
         let n = (*chunk).min(buf.len()).min(wire.len() - offset);
         buf[..n].copy_from_slice(&wire[offset..offset + n]);
         parser.did_fill(n);
         offset += n;
         if !done {
            match parser.parse_one() {
               ParseResult::Complete => {
                  assert_eq!(parts_of(&parser), args);
                  done = true;
               }
               ParseResult::Incomplete => {}
               ParseResult::Error => panic!("parse error mid-stream"),
            }
         }
      }
      if !done {
         assert!(matches!(parser.parse_one(), ParseResult::Complete));
         assert_eq!(parts_of(&parser), args);
      }
      assert!(matches!(parser.parse_one(), ParseResult::Complete));
      assert_eq!(parts_of(&parser), vec!["GET", "k"]);
   }

   #[test]
   fn a_hostile_array_header_does_not_preallocate() {
      let mut parser = RespParser::new();
      feed(&mut parser, b"*16000000\r\n$3\r\nSET\r\n");
      assert!(matches!(parser.parse_one(), ParseResult::Incomplete));
      assert!(parser.parts_raw.capacity() <= 1024);
   }

   #[test]
   fn a_lazy_parser_still_parses_a_pipeline() {
      let mut parser = RespParser::new();
      let mut wire = Vec::new();
      for i in 0..64 {
         let key = format!("key{i}");
         wire.extend_from_slice(
            format!("*2\r\n$3\r\nGET\r\n${}\r\n{key}\r\n", key.len()).as_bytes(),
         );
      }
      feed(&mut parser, &wire);
      let mut parsed = 0;
      while let ParseResult::Complete = parser.parse_one() {
         assert_eq!(parser.parts_raw.len(), 2);
         parsed += 1;
      }
      assert_eq!(parsed, 64);
   }

   #[test]
   fn fast_parser_parses_5_part_command() {
      let mut parser = RespParser::new();
      feed(
         &mut parser,
         b"*5\r\n$4\r\nXADD\r\n$6\r\nstream\r\n$1\r\n*\r\n$1\r\nf\r\n$3\r\n100\r\n",
      );
      assert!(matches!(parser.parse_one(), ParseResult::Complete));
      assert_eq!(parts_of(&parser), vec!["XADD", "stream", "*", "f", "100"]);
   }

   #[test]
   fn fast_set_accepts_four_digit_key_and_value_lengths() {
      let mut parser = RespParser::new();
      let key = "k".repeat(1_234);
      let value = "v".repeat(9_876);
      let command = format!(
         "*3\r\n$3\r\nSET\r\n${}\r\n{key}\r\n${}\r\n{value}\r\n",
         key.len(),
         value.len()
      );
      feed(&mut parser, command.as_bytes());
      assert!(matches!(parser.parse_one(), ParseResult::Complete));
      assert_eq!(parts_of(&parser), vec!["SET", key.as_str(), value.as_str()]);
   }

   #[test]
   fn fast_hash_paths_accept_four_digit_lengths() {
      let mut parser = RespParser::new();
      let key = "h".repeat(1_005);
      let field = "f".repeat(1_234);
      let value = "v".repeat(1_500);
      let command = format!(
         "*4\r\n$4\r\nHSET\r\n${}\r\n{key}\r\n${}\r\n{field}\r\n${}\r\n{value}\r\n",
         key.len(),
         field.len(),
         value.len()
      );
      feed(&mut parser, command.as_bytes());
      assert!(matches!(parser.parse_one(), ParseResult::Complete));
      assert_eq!(
         parts_of(&parser),
         vec!["HSET", key.as_str(), field.as_str(), value.as_str()]
      );
   }

   #[test]
   fn bulk_element_without_trailing_crlf_is_rejected() {
      let mut parser = RespParser::new();
      feed(&mut parser, b"*2\r\n$3\r\nGET\r\n$1\r\nxZZ\r\n");
      assert!(matches!(parser.parse_one(), ParseResult::Error));
   }

   #[test]
   fn parse_len_le4_supports_large_payloads_up_to_eight_digits() {
      for (input, expected) in [
         (b"5\r\n" as &[u8], Some((5, 3))),
         (b"64\r\n", Some((64, 4))),
         (b"256\r\n", Some((256, 5))),
         (b"4096\r\n", Some((4096, 6))),
         (b"65536\r\n", Some((65536, 7))),
         (b"262144\r\n", Some((262144, 8))),
         (b"1048576\r\n", Some((1048576, 9))),
         (b"16777216\r\n", Some((16777216, 10))),
         (b"99999999\r\n", Some((99999999, 10))),
      ] {
         assert_eq!(
            unsafe { parse_len_le4(input.as_ptr(), input.len()) },
            expected
         );
      }
   }

   /// The same frame rules, written plainly: arguments and bytes used, or
   /// `None` while it is incomplete, or an error.
   type Plain = Result<Option<(Vec<Vec<u8>>, usize)>, ()>;

   fn plain(buf: &[u8]) -> Plain {
      let line = |at: usize| -> Option<(usize, usize)> {
         let nl = at + buf.get(at..)?.iter().position(|&b| b == b'\n')?;
         let end = if nl > at && buf[nl - 1] == b'\r' {
            nl - 1
         } else {
            nl
         };
         Some((end, nl + 1))
      };
      let number = |text: &[u8], max: u64| -> Result<usize, ()> {
         let text = std::str::from_utf8(text).map_err(|_| ())?;
         if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
            return Err(());
         }
         text
            .parse::<u64>()
            .ok()
            .filter(|&n| n <= max)
            .map(|n| n as usize)
            .ok_or(())
      };
      let mut at = 0;
      loop {
         let Some((end, next)) = line(at) else {
            return Ok(None);
         };
         if buf[at] != b'*' {
            let words = buf[at..end].split(|&b| b == b' ' || b == b'\t');
            let words: Vec<_> = words
               .filter(|w| !w.is_empty())
               .map(<[u8]>::to_vec)
               .collect();
            if words.is_empty() {
               at = next;
               continue;
            }
            return Ok(Some((words, next)));
         }
         let count = number(&buf[at + 1..end], 1 << 24)?;
         if count == 0 {
            at = next;
            continue;
         }
         let mut args = Vec::new();
         let mut pos = next;
         for _ in 0..count {
            let Some((end, body)) = line(pos) else {
               return Ok(None);
            };
            if buf[pos] != b'$' {
               return Err(());
            }
            let len = number(&buf[pos + 1..end], 512 << 20)?;
            if buf.len() - body < len + 2 {
               return Ok(None);
            }
            if &buf[body + len..body + len + 2] != b"\r\n" {
               return Err(());
            }
            args.push(buf[body..body + len].to_vec());
            pos = body + len + 2;
         }
         return Ok(Some((args, pos)));
      }
   }

   #[test]
   fn damaged_frames_agree_with_a_plain_parser_and_stay_in_bounds() {
      let mut seed = 0x2026_1129_u64;
      let mut next = |n: usize| {
         seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
         (seed >> 33) as usize % n
      };
      let commands: &[&[&[u8]]] = &[
         &[b"PING"],
         &[b"GET", b"k"],
         &[b"get", b"longer:key:name"],
         &[b"SET", b"k", b"v"],
         &[b"DEL", b"key12"],
         &[b"HGET", b"h", b"field"],
         &[b"HSET", b"h", b"f", b""],
         &[b"ZADD", b"z", b"1.5", b"m"],
         &[b"LPUSH", b"l", b"x"],
         &[b"SET", b"k", b"v", b"EX", b"10"],
         &[b"EXPIRE", b"k", b"100"],
         &[b"JSON.SET", b"j", b".", b"{}"],
         &[b"JSON.GET", b"j", b"."],
         &[b"PUBLISH", b"c", b"m"],
         &[b"MGET", b"a", b"b", b"c", b"d", b"e", b"f"],
         &[b""],
         &[],
      ];
      for round in 0..60_000 {
         let mut wire = Vec::new();
         for _ in 0..1 + next(3) {
            let command = commands[next(commands.len())];
            if next(8) == 0 {
               wire.extend(command.join(&b' '));
               wire.extend([&b"\r\n"[..], b"\n"][next(2)]);
               continue;
            }
            wire.extend(format!("*{}\r\n", command.len()).bytes());
            for arg in command {
               wire.extend(format!("${}\r\n", arg.len()).bytes());
               wire.extend(*arg);
               wire.extend(b"\r\n");
            }
         }
         for _ in 0..next(4) {
            let at = next(wire.len());
            match next(5) {
               0 => wire[at] = next(256) as u8,
               1 => drop(wire.drain(at..(at + 1 + next(4)).min(wire.len()))),
               2 => wire.insert(at, b"\r\n*$0159 -"[next(10)]),
               3 => wire.truncate(at.max(1)),
               _ => wire[at] = b"\r\n*$0159 -"[next(10)],
            }
            if wire.is_empty() {
               wire.push(b'\n');
            }
         }
         let mut parser = RespParser::new();
         feed(&mut parser, &wire);
         let mut at = 0;
         loop {
            let want = plain(&wire[at..]);
            let got = parser.parse_one();
            assert!(
               parser.pos <= parser.filled,
               "round {round} {:?}",
               String::from_utf8_lossy(&wire)
            );
            let live = parser.rbuf.as_ptr_range();
            let live = live.start..unsafe { live.start.add(parser.filled) };
            match (got, want) {
               (ParseResult::Complete, Ok(Some((args, used)))) => {
                  let parts: Vec<&[u8]> = parser
                     .parts_raw
                     .iter()
                     .map(|&(p, len)| {
                        assert!(p >= live.start && unsafe { p.add(len) } <= live.end);
                        unsafe { std::slice::from_raw_parts(p, len) }
                     })
                     .collect();
                  assert_eq!(
                     parts,
                     args,
                     "round {round} {:?}",
                     String::from_utf8_lossy(&wire[at..])
                  );
                  at += used;
                  assert_eq!(parser.pos, at, "round {round}");
               }
               (ParseResult::Incomplete, Ok(None)) | (ParseResult::Error, Err(())) => break,
               // A frame cut short may be known broken before its end arrives.
               (ParseResult::Incomplete, Err(())) | (ParseResult::Error, Ok(None)) => break,
               // Headers ending in a bare LF are only understood on some paths.
               (ParseResult::Incomplete | ParseResult::Error, _)
                  if wire[at..]
                     .windows(2)
                     .any(|w| w[1] == b'\n' && w[0] != b'\r') =>
               {
                  break;
               }
               (_, want) => panic!(
                  "round {round} {want:?} {:?}",
                  String::from_utf8_lossy(&wire[at..])
               ),
            }
         }
      }
   }
}
