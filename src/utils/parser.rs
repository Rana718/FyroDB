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

/// The length of up to eight digits at `p`, and the bytes it takes with its CRLF.
///
/// # Safety
/// `p` must point to at least `avail` readable bytes.
#[inline(always)]
pub unsafe fn parse_len_le4(p: *const u8, avail: usize) -> Option<(usize, usize)> {
   macro_rules! digits {
      ($len:expr, $at:literal $($rest:literal)*) => {
         if avail < $at + 2 {
            return None;
         }
         let byte = unsafe { *p.add($at) };
         if byte == b'\r' && $at != 0 {
            return (unsafe { *p.add($at + 1) } == b'\n').then_some(($len, $at + 2));
         }
         if !byte.is_ascii_digit() {
            return None;
         }
         let len = $len * 10 + (byte - b'0') as usize;
         digits!(len, $($rest)*);
      };
      ($len:expr,) => { let _ = $len; };
   }
   digits!(0, 0 1 2 3 4 5 6 7 8);
   None
}

const CRLF: u16 = u16::from_ne_bytes(*b"\r\n");
const LF_DOLLAR: u16 = u16::from_ne_bytes(*b"\n$");
/// Makes the letters of a name behind its `$n\r\n` lowercase.
const LOWER_3: u64 = u64::from_ne_bytes(*b"\0\0\0\0   \0");
const LOWER_4: u64 = u64::from_ne_bytes(*b"\0\0\0\0    ");

// SAFETY, for the helpers below: the caller has checked that `buf` has the bytes they
// read, up to and including the CRLF or `$` at the offset they are given.
#[inline(always)]
unsafe fn load<T: Copy>(buf: *const u8, at: usize) -> T {
   unsafe { buf.add(at).cast::<T>().read_unaligned() }
}

#[inline(always)]
unsafe fn ends_line(buf: *const u8, end: usize) -> bool {
   unsafe { load::<u16>(buf, end - 2) == CRLF }
}

/// The length and the offset of the argument whose `$` is at `at`.
#[inline(always)]
unsafe fn bulk_at(buf: *const u8, at: usize, avail: usize) -> Option<(usize, usize)> {
   if unsafe { *buf.add(at) } != b'$' {
      return None;
   }
   let (len, header) = unsafe { parse_len_le4(buf.add(at + 1), avail - (at + 1)) }?;
   Some((len, at + 1 + header))
}

/// The length and the offset of the key behind the three-letter command `name`.
#[inline(always)]
unsafe fn key_behind(buf: *const u8, avail: usize, name: &[u8; 8]) -> Option<(usize, usize)> {
   if unsafe { load::<u64>(buf, 4) } | LOWER_3 != u64::from_ne_bytes(*name)
      || unsafe { load::<u16>(buf, 12) } != LF_DOLLAR
   {
      return None;
   }
   unsafe { bulk_at(buf, 13, avail) }
}

/// The key of the two-part command `name` and the length of the whole command, or just
/// that length if it has not fully arrived.
#[inline(always)]
fn one_key(
   buf: *const u8,
   avail: usize,
   name: &[u8; 8],
) -> Option<Result<(RawSlice, usize), usize>> {
   if avail < 20 {
      return None;
   }
   let (key_len, key_at) = unsafe { key_behind(buf, avail, name) }?;
   let total = key_at + key_len + 2;
   if avail < total {
      return Some(Err(total));
   }
   unsafe { ends_line(buf, total) }.then(|| Ok(((unsafe { buf.add(key_at) }, key_len), total)))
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

   /// Goes back to the frame at `pos`, which was parsed in this same buffer.
   pub(crate) fn rewind(&mut self, pos: usize) {
      self.partial = None;
      self.min_needed = 0;
      self.pos = pos;
   }

   #[inline]
   pub fn peek_remaining(&self, max: usize) -> &[u8] {
      let avail = self.filled - self.pos;
      let n = avail.min(max);
      &self.rbuf[self.pos..self.pos + n]
   }

   /// Takes over the arguments of a whole command of `total` bytes.
   #[inline(always)]
   fn store<const N: usize>(&mut self, parts: [RawSlice; N], total: usize) -> Option<ParseResult> {
      if self.parts_raw.capacity() < N {
         self.parts_raw.reserve(N);
      }
      // SAFETY: there is room for `N` now, and a slice needs no drop.
      unsafe {
         self
            .parts_raw
            .as_mut_ptr()
            .cast::<[RawSlice; N]>()
            .write(parts);
         self.parts_raw.set_len(N);
      }
      self.pos += total;
      self.min_needed = 0;
      Some(ParseResult::Complete)
   }

   #[inline(always)]
   pub(crate) fn try_fast_get_at(&mut self, buf: *const u8, avail: usize) -> Option<ParseResult> {
      self.try_fast_one_key_at(buf, avail, b"$3\r\nget\r")
   }

   #[inline(always)]
   fn try_fast_one_key_at(
      &mut self,
      buf: *const u8,
      avail: usize,
      name: &[u8; 8],
   ) -> Option<ParseResult> {
      match one_key(buf, avail, name)? {
         Ok((key, total)) => self.store([(unsafe { buf.add(8) }, 3), key], total),
         Err(total) => {
            self.min_needed = self.pos + total;
            Some(ParseResult::Incomplete)
         }
      }
   }

   #[inline(always)]
   pub(crate) fn try_fast_get_key_at(&mut self, buf: *const u8, avail: usize) -> Option<RawSlice> {
      self.try_fast_key_at(buf, avail, b"$3\r\nget\r")
   }

   /// The key of a whole two-part command `name` at `buf`, which is then consumed.
   #[inline(always)]
   pub(crate) fn try_fast_key_at(
      &mut self,
      buf: *const u8,
      avail: usize,
      name: &[u8; 8],
   ) -> Option<RawSlice> {
      let (key, total) = one_key(buf, avail, name)?.ok()?;
      self.pos += total;
      Some(key)
   }

   #[inline(always)]
   pub(crate) fn try_fast_set_at(&mut self, buf: *const u8, avail: usize) -> Option<ParseResult> {
      match self.set_parts(buf, avail) {
         Ok((key, value, total)) => self.store([(unsafe { buf.add(8) }, 3), key, value], total),
         Err(result) => result,
      }
   }

   /// The key, the value and the length of a whole three-part `SET`.
   #[inline(always)]
   fn set_parts(
      &mut self,
      buf: *const u8,
      avail: usize,
   ) -> Result<(RawSlice, RawSlice, usize), Option<ParseResult>> {
      if avail < 24 {
         return Err(None);
      }
      let (key_len, key_at) = unsafe { key_behind(buf, avail, b"$3\r\nset\r") }.ok_or(None)?;
      let end = key_at + key_len + 2;
      if avail < end + 4 {
         return Err(Some(ParseResult::Incomplete));
      }
      if !unsafe { ends_line(buf, end) } || unsafe { *buf.add(end) } != b'$' {
         return Err(None);
      }
      let Some((val_len, val_at)) = (unsafe { bulk_at(buf, end, avail) }) else {
         return Err((avail < end + 12).then_some(ParseResult::Incomplete));
      };
      let total = val_at + val_len + 2;
      if avail < total {
         self.min_needed = self.pos + total;
         return Err(Some(ParseResult::Incomplete));
      }
      if !unsafe { ends_line(buf, total) } {
         return Err(None);
      }
      Ok(unsafe {
         (
            (buf.add(key_at), key_len),
            (buf.add(val_at), val_len),
            total,
         )
      })
   }

   #[inline(always)]
   pub(crate) fn try_fast_set_key_val_at(
      &mut self,
      buf: *const u8,
      avail: usize,
   ) -> Option<(RawSlice, RawSlice)> {
      let (key, value, total) = self.set_parts(buf, avail).ok()?;
      self.pos += total;
      self.min_needed = 0;
      Some((key, value))
   }

   #[inline(always)]
   pub(crate) fn try_fast_set_expire_pair_at(
      &mut self,
      buf: *const u8,
      avail: usize,
   ) -> Option<(RawSlice, RawSlice, u64)> {
      if avail < 48 || unsafe { load::<[u8; 4]>(buf, 0) } != *b"*3\r\n" {
         return None;
      }
      let (key_len, key_at) = unsafe { key_behind(buf, avail, b"$3\r\nset\r") }?;
      let end = key_at + key_len + 2;
      if avail < end + 7 || !unsafe { ends_line(buf, end) } {
         return None;
      }
      let (val_len, val_at) = unsafe { bulk_at(buf, end, avail) }?;
      let set_len = val_at + val_len + 2;
      if avail < set_len + 16 + 4 + key_len + 2 + 5 || !unsafe { ends_line(buf, set_len) } {
         return None;
      }

      if unsafe { load::<[u8; 8]>(buf, set_len) } != *b"*3\r\n$6\r\n"
         || !matches!(
            &unsafe { load::<[u8; 8]>(buf, set_len + 8) },
            b"EXPIRE\r\n" | b"expire\r\n"
         )
      {
         return None;
      }
      let (again_len, again_at) = unsafe { bulk_at(buf, set_len + 16, avail) }?;
      if again_len != key_len {
         return None;
      }
      let key = unsafe { std::slice::from_raw_parts(buf.add(key_at), key_len) };
      let end = again_at + key_len + 2;
      if unsafe { std::slice::from_raw_parts(buf.add(again_at), key_len) } != key
         || !unsafe { ends_line(buf, end) }
         || avail < end + 4
      {
         return None;
      }
      let (ttl_len, ttl_at) = unsafe { bulk_at(buf, end, avail) }?;
      let total = ttl_at + ttl_len + 2;
      if avail < total || !unsafe { ends_line(buf, total) } {
         return None;
      }
      let mut ttl_secs: u64 = 0;
      for &b in unsafe { std::slice::from_raw_parts(buf.add(ttl_at), ttl_len) } {
         if !b.is_ascii_digit() {
            return None;
         }
         ttl_secs = ttl_secs.checked_mul(10)?.checked_add((b - b'0') as u64)?;
      }
      self.pos += total;
      Some(unsafe {
         (
            (buf.add(key_at), key_len),
            (buf.add(val_at), val_len),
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
      const LOWER: u64 = u64::from_ne_bytes(*b"       \0");
      if avail < 17 + 4 + channel.len() + 4
         || unsafe { load::<[u8; 8]>(buf, 0) } != *b"*3\r\n$7\r\n"
         || unsafe { load::<u64>(buf, 8) } | LOWER != u64::from_ne_bytes(*b"publish\r")
         || unsafe { load::<u16>(buf, 16) } != LF_DOLLAR
      {
         return None;
      }
      let (channel_len, channel_at) = unsafe { bulk_at(buf, 17, avail) }?;
      let end = channel_at + channel_len + 2;
      if channel_len != channel.len()
         || avail < end + 3
         || unsafe { std::slice::from_raw_parts(buf.add(channel_at), channel_len) } != channel
         || !unsafe { ends_line(buf, end) }
      {
         return None;
      }
      let (len, at) = unsafe { bulk_at(buf, end, avail) }?;
      let total = at + len + 2;
      if avail < total || !unsafe { ends_line(buf, total) } {
         return None;
      }
      self.pos += total;
      Some(unsafe { (buf.add(at), len) })
   }

   /// The key of a `JSON.SET` or `JSON.GET` with `count` parts: its length and offset.
   #[inline(always)]
   fn json_key(
      buf: *const u8,
      avail: usize,
      count: &[u8; 4],
      names: [&[u8; 8]; 2],
   ) -> Option<(usize, usize)> {
      if avail < 29
         || unsafe { load::<[u8; 4]>(buf, 0) } != *count
         || unsafe { load::<[u8; 4]>(buf, 4) } != *b"$8\r\n"
         || !names.contains(&&unsafe { load::<[u8; 8]>(buf, 8) })
         || !unsafe { ends_line(buf, 18) }
      {
         return None;
      }
      unsafe { bulk_at(buf, 18, avail) }
   }

   #[inline(always)]
   pub(crate) fn try_fast_json_set_key_val_at(
      &mut self,
      buf: *const u8,
      avail: usize,
   ) -> Option<(RawSlice, RawSlice)> {
      let (key_len, key_at) = Self::json_key(buf, avail, b"*4\r\n", [b"JSON.SET", b"json.set"])?;
      let path = key_at + key_len;
      const ROOTS: [[u8; 9]; 2] = [*b"\r\n$1\r\n.\r\n", *b"\r\n$1\r\n$\r\n"];
      if avail < path + 16 || !ROOTS.contains(&unsafe { load(buf, path) }) {
         return None;
      }
      let (val_len, val_at) = unsafe { bulk_at(buf, path + 9, avail) }?;
      let total = val_at + val_len + 2;
      if avail < total {
         self.min_needed = self.pos + total;
         return None;
      }
      if !unsafe { ends_line(buf, total) } {
         return None;
      }
      self.pos += total;
      Some(unsafe { ((buf.add(key_at), key_len), (buf.add(val_at), val_len)) })
   }

   #[inline(always)]
   pub(crate) fn try_fast_json_get_key_at(
      &mut self,
      buf: *const u8,
      avail: usize,
   ) -> Option<RawSlice> {
      let (key_len, key_at) = Self::json_key(buf, avail, b"*3\r\n", [b"JSON.GET", b"json.get"])?;
      let path = key_at + key_len;
      if avail < path + 9 || unsafe { load::<[u8; 9]>(buf, path) } != *b"\r\n$1\r\n.\r\n" {
         return None;
      }
      self.pos += path + 9;
      Some(unsafe { (buf.add(key_at), key_len) })
   }

   #[inline(always)]
   fn try_fast_ping_at(&mut self, buf: *const u8, avail: usize) -> Option<ParseResult> {
      if avail < 14 {
         return Some(ParseResult::Incomplete);
      }
      if unsafe { load::<u64>(buf, 4) } | LOWER_4 != u64::from_ne_bytes(*b"$4\r\nping")
         || !unsafe { ends_line(buf, 14) }
      {
         return None;
      }
      self.store([(unsafe { buf.add(8) }, 4)], 14)
   }

   /// A hash command of `N` parts whose name is `name`.
   #[inline(always)]
   fn try_fast_hash_at<const N: usize>(
      &mut self,
      buf: *const u8,
      avail: usize,
      name: &[u8; 8],
   ) -> Option<ParseResult> {
      if avail < 8 + 6 * N
         || unsafe { load::<u64>(buf, 4) } | LOWER_4 != u64::from_ne_bytes(*name)
         || !unsafe { ends_line(buf, 14) }
      {
         return None;
      }
      let mut parts = [(unsafe { buf.add(8) }, 4); N];
      let mut end = 14;
      for (i, part) in parts.iter_mut().enumerate().skip(1) {
         if i > 1 {
            if avail < end + 7 {
               return (avail < end).then_some(ParseResult::Incomplete);
            }
            if !unsafe { ends_line(buf, end) } {
               return None;
            }
         }
         let (len, at) = unsafe { bulk_at(buf, end, avail) }?;
         *part = (unsafe { buf.add(at) }, len);
         end = at + len + 2;
      }
      if avail < end {
         return Some(ParseResult::Incomplete);
      }
      if !unsafe { ends_line(buf, end) } {
         return None;
      }
      self.store(parts, end)
   }

   /// Any command of `N` parts whose name has one digit of length.
   #[inline(always)]
   fn try_fast_parse_at<const N: usize>(
      &mut self,
      buf: *const u8,
      avail: usize,
   ) -> Option<ParseResult> {
      if avail < [16, 20, 24, 30, 36][N - 2] {
         return None;
      }
      let digit = unsafe { *buf.add(5) };
      if unsafe { *buf.add(4) } != b'$' || !digit.is_ascii_digit() || !unsafe { ends_line(buf, 8) }
      {
         return None;
      }
      let name_len = (digit - b'0') as usize;
      let mut parts = [(unsafe { buf.add(8) }, name_len); N];
      let mut end = 10 + name_len;
      for part in &mut parts[1..] {
         if avail < end + 4 || !unsafe { ends_line(buf, end) } {
            return None;
         }
         let (len, at) = unsafe { bulk_at(buf, end, avail) }?;
         *part = (unsafe { buf.add(at) }, len);
         end = at + len + 2;
      }
      if avail < end {
         self.min_needed = self.pos + end;
         return Some(ParseResult::Incomplete);
      }
      if !unsafe { ends_line(buf, end) } {
         return None;
      }
      self.store(parts, end)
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
         let tag = unsafe { load::<[u8; 4]>(buf, 0) };
         let fast = match &tag {
            b"*1\r\n" => self.try_fast_ping_at(buf, avail),
            b"*2\r\n" => (self.try_fast_get_at(buf, avail))
               .or_else(|| self.try_fast_one_key_at(buf, avail, b"$3\r\ndel\r"))
               .or_else(|| self.try_fast_parse_at::<2>(buf, avail)),
            b"*3\r\n" => (self.try_fast_set_at(buf, avail))
               .or_else(|| self.try_fast_hash_at::<3>(buf, avail, b"$4\r\nhget"))
               .or_else(|| self.try_fast_parse_at::<3>(buf, avail)),
            b"*4\r\n" => (self.try_fast_hash_at::<4>(buf, avail, b"$4\r\nhset"))
               .or_else(|| self.try_fast_parse_at::<4>(buf, avail)),
            b"*5\r\n" => self.try_fast_parse_at::<5>(buf, avail),
            b"*6\r\n" => self.try_fast_parse_at::<6>(buf, avail),
            _ => None,
         };
         if let Some(result) = fast {
            return result;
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

      for i in self.parse_whole_bulks(count)..count {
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

   /// Takes over the elements that are whole and sound, up to `count`, and says how many.
   #[inline]
   fn parse_whole_bulks(&mut self, count: usize) -> usize {
      let avail = self.filled - self.pos;
      let buf = unsafe { self.rbuf.as_ptr().add(self.pos) };
      let mut at = 0;
      let mut taken = 0;
      while taken < count && at + 4 <= avail {
         let Some((len, body)) = (unsafe { bulk_at(buf, at, avail) }) else {
            break;
         };
         let end = body + len + 2;
         if avail < end || !unsafe { ends_line(buf, end) } {
            break;
         }
         self.parts_raw.push((unsafe { buf.add(body) }, len));
         at = end;
         taken += 1;
      }
      self.pos += at;
      taken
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

   /// Regression: `parts_raw` pointers must outlive `parse_one` until dispatch.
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
   fn a_command_of_any_size_parses_wherever_it_is_cut() {
      for count in [1, 2, 5, 6, 7, 21, 70] {
         let args: Vec<String> = (0..count).map(|i| "x".repeat(i * 7 % 120)).collect();
         let mut wire = format!("*{count}\r\n").into_bytes();
         for arg in &args {
            wire.extend_from_slice(format!("${}\r\n{arg}\r\n", arg.len()).as_bytes());
         }
         for cut in 1..wire.len() {
            let mut parser = RespParser::new();
            feed(&mut parser, &wire[..cut]);
            assert!(matches!(parser.parse_one(), ParseResult::Incomplete));
            feed(&mut parser, &wire[cut..]);
            assert!(matches!(parser.parse_one(), ParseResult::Complete));
            assert_eq!(parts_of(&parser), args, "{count} arguments cut at {cut}");
         }
         // The last argument is a byte longer than it says.
         wire.insert(wire.len() - 2, b'x');
         let mut parser = RespParser::new();
         feed(&mut parser, &wire);
         assert!(matches!(parser.parse_one(), ParseResult::Error));
      }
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
