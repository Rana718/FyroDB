#[inline(always)]
pub fn fast_parse_f64_bytes(b: &[u8]) -> Option<f64> {
   const CLINGER_MAX_MANTISSA: u64 = 9_007_199_254_740_991; // 2^53 - 1
   const POW10: [f64; 16] = [
      1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15,
   ];

   if b.is_empty() {
      return None;
   }
   let mut i = 0;
   let neg = match b[0] {
      b'-' => {
         i = 1;
         true
      }
      b'+' => {
         i = 1;
         false
      }
      _ => false,
   };
   if i == b.len() {
      return None;
   }
   let mut int_part: u64 = 0;
   let mut has_int = false;
   let mut int_overflow = false;
   while i < b.len() && b[i].is_ascii_digit() {
      has_int = true;
      let d = (b[i] - b'0') as u64;
      if let Some(next) = int_part.checked_mul(10).and_then(|v| v.checked_add(d)) {
         int_part = next;
      } else {
         int_overflow = true;
         break;
      }
      i += 1;
   }
   if !int_overflow && i == b.len() && has_int {
      let f = int_part as f64;
      return Some(if neg { -f } else { f });
   }
   if !int_overflow && i < b.len() && b[i] == b'.' && int_part <= CLINGER_MAX_MANTISSA {
      i += 1;
      let mut mantissa = int_part;
      let mut frac_digits = 0usize;
      let mut has_frac = false;
      let mut exact = true;
      while i < b.len() && b[i].is_ascii_digit() {
         has_frac = true;
         frac_digits += 1;
         if frac_digits <= 15
            && let Some(next) = mantissa
               .checked_mul(10)
               .and_then(|v| v.checked_add((b[i] - b'0') as u64))
            && next <= CLINGER_MAX_MANTISSA
         {
            mantissa = next;
         } else {
            exact = false;
            break;
         }
         i += 1;
      }
      if exact && i == b.len() && (has_int || has_frac) {
         let f = (mantissa as f64) / POW10[frac_digits];
         return Some(if neg { -f } else { f });
      }
   }
   std::str::from_utf8(b)
      .ok()
      .and_then(|s| s.parse::<f64>().ok())
}

#[inline(always)]
pub fn fast_parse_f64(s: &str) -> Option<f64> {
   fast_parse_f64_bytes(s.as_bytes())
}

pub const OK: &[u8] = b"+OK\r\n";
pub const NIL: &[u8] = b"$-1\r\n";
pub const ZERO: &[u8] = b":0\r\n";
pub const ONE: &[u8] = b":1\r\n";
pub const PONG: &[u8] = b"+PONG\r\n";

#[inline(never)]
pub(crate) fn repeat_reply(out: &mut Vec<u8>, start: usize, copies: usize) {
   let width = out.len() - start;
   if copies <= 1 || width == 0 {
      return;
   }
   let additional = width
      .checked_mul(copies - 1)
      .expect("reply length overflow");
   if out.capacity() - out.len() < additional && !reserve_resp(out, additional) {
      return;
   }
   let mut written = 1;
   while written < copies {
      let count = written.min(copies - written);
      out.extend_from_within(start..start + count * width);
      written += count;
   }
}

static INT_CACHE: [&[u8]; 10] = [
   b":0\r\n", b":1\r\n", b":2\r\n", b":3\r\n", b":4\r\n", b":5\r\n", b":6\r\n", b":7\r\n",
   b":8\r\n", b":9\r\n",
];

const RESP_BULK_HEADERS: [u32; 10] = [
   u32::from_ne_bytes(*b"$0\r\n"),
   u32::from_ne_bytes(*b"$1\r\n"),
   u32::from_ne_bytes(*b"$2\r\n"),
   u32::from_ne_bytes(*b"$3\r\n"),
   u32::from_ne_bytes(*b"$4\r\n"),
   u32::from_ne_bytes(*b"$5\r\n"),
   u32::from_ne_bytes(*b"$6\r\n"),
   u32::from_ne_bytes(*b"$7\r\n"),
   u32::from_ne_bytes(*b"$8\r\n"),
   u32::from_ne_bytes(*b"$9\r\n"),
];
const CRLF_U16: u16 = u16::from_ne_bytes(*b"\r\n");

#[inline(always)]
pub fn format_usize_digits(mut n: usize, buf: &mut [u8]) -> &[u8] {
   if n == 0 {
      let last = buf.len() - 1;
      buf[last] = b'0';
      return &buf[last..];
   }
   let mut i = buf.len();
   while n >= 100 {
      let q = n / 100;
      let rem = (n - q * 100) * 2;
      n = q;
      i -= 2;
      buf[i..i + 2].copy_from_slice(&crate::utils::int_format::DIGITS100[rem..rem + 2]);
   }
   if n >= 10 {
      let rem = n * 2;
      i -= 2;
      buf[i..i + 2].copy_from_slice(&crate::utils::int_format::DIGITS100[rem..rem + 2]);
   } else {
      i -= 1;
      buf[i] = b'0' + n as u8;
   }
   &buf[i..]
}

#[inline(always)]
pub fn format_bulk_header(len: usize, out: &mut [u8; 24]) -> usize {
   out[0] = b'$';
   if len < 10 {
      out[1] = b'0' + len as u8;
      out[2] = b'\r';
      out[3] = b'\n';
      4
   } else if len < 100 {
      out[1] = b'0' + (len / 10) as u8;
      out[2] = b'0' + (len % 10) as u8;
      out[3] = b'\r';
      out[4] = b'\n';
      5
   } else if len < 1000 {
      out[1] = b'0' + (len / 100) as u8;
      out[2] = b'0' + ((len / 10) % 10) as u8;
      out[3] = b'0' + (len % 10) as u8;
      out[4] = b'\r';
      out[5] = b'\n';
      6
   } else {
      let mut digits = [0u8; 20];
      let number = format_usize_digits(len, &mut digits);
      out[1..1 + number.len()].copy_from_slice(number);
      out[1 + number.len()..3 + number.len()].copy_from_slice(b"\r\n");
      number.len() + 3
   }
}

/// Copies without a call for the short strings that most fields and members are.
///
/// # Safety
/// As for `copy_nonoverlapping`.
#[inline(always)]
unsafe fn copy_short(src: *const u8, dst: *mut u8, len: usize) {
   unsafe {
      if len > 16 {
         std::ptr::copy_nonoverlapping(src, dst, len);
      } else if len >= 8 {
         let (head, tail) = (src.cast::<u64>(), src.add(len - 8).cast::<u64>());
         let (head, tail) = (head.read_unaligned(), tail.read_unaligned());
         dst.cast::<u64>().write_unaligned(head);
         dst.add(len - 8).cast::<u64>().write_unaligned(tail);
      } else if len >= 4 {
         let (head, tail) = (src.cast::<u32>(), src.add(len - 4).cast::<u32>());
         let (head, tail) = (head.read_unaligned(), tail.read_unaligned());
         dst.cast::<u32>().write_unaligned(head);
         dst.add(len - 4).cast::<u32>().write_unaligned(tail);
      } else if len > 0 {
         *dst = *src;
         *dst.add(len / 2) = *src.add(len / 2);
         *dst.add(len - 1) = *src.add(len - 1);
      }
   }
}

/// # Safety
/// Caller must ensure `dst` has enough capacity for bulk header, payload, and CRLF.
#[inline(always)]
pub unsafe fn write_bulk_raw(dst: *mut u8, s: &[u8]) -> usize {
   unsafe {
      let len = s.len();
      if len < 10 {
         let total = 6 + len;
         let header = 0x0A0D_3024u32 | ((len as u32) << 8);
         dst.cast::<u32>().write_unaligned(header);
         copy_short(s.as_ptr(), dst.add(4), len);
         dst.add(4 + len).cast::<u16>().write_unaligned(CRLF_U16);
         total
      } else if len < 100 {
         let total = 7 + len;
         let d1 = b'0' + (len / 10) as u8;
         let d2 = b'0' + (len % 10) as u8;
         let header = 0x0D00_0024u32 | ((d1 as u32) << 8) | ((d2 as u32) << 16);
         dst.cast::<u32>().write_unaligned(header);
         *dst.add(4) = b'\n';
         copy_short(s.as_ptr(), dst.add(5), len);
         dst.add(5 + len).cast::<u16>().write_unaligned(CRLF_U16);
         total
      } else {
         let mut p = dst;
         *p = b'$';
         p = p.add(1);
         let mut num_buf = [0u8; 20];
         let num_str = format_usize_digits(len, &mut num_buf);
         std::ptr::copy_nonoverlapping(num_str.as_ptr(), p, num_str.len());
         p = p.add(num_str.len());
         p.cast::<u16>().write_unaligned(CRLF_U16);
         p = p.add(2);
         std::ptr::copy_nonoverlapping(s.as_ptr(), p, len);
         p = p.add(len);
         p.cast::<u16>().write_unaligned(CRLF_U16);
         p = p.add(2);
         p.offset_from(dst) as usize
      }
   }
}
#[inline]
pub fn write_ok(out: &mut Vec<u8>) {
   out.extend_from_slice(OK);
}

#[inline]
pub fn write_pong(out: &mut Vec<u8>) {
   out.extend_from_slice(PONG);
}

#[inline]
pub fn write_nil(out: &mut Vec<u8>) {
   out.extend_from_slice(NIL);
}

#[inline]
pub fn write_bulk(out: &mut Vec<u8>, s: &str) {
   write_bulk_bytes(out, s.as_bytes());
}

#[inline]
pub fn write_float(out: &mut Vec<u8>, f: f64) {
   // Redis d2string semantics: integral doubles print without a decimal
   // point (9.0 -> "9"); otherwise shortest-roundtrip (ryu).
   let whole = f as i64;
   if whole as f64 == f && f.abs() < 9.007_199_254_740_992e15 {
      let mut buf = [0u8; 20];
      write_bulk(out, crate::utils::int_format::write_i64_to(&mut buf, whole));
   } else {
      let mut buffer = ryu::Buffer::new();
      write_bulk(out, buffer.format(f));
   }
}

thread_local! {
   /// The one buffer of this thread with a size limit, and that size.
   static CAPPED: std::cell::Cell<(*const Vec<u8>, usize)> =
      const { std::cell::Cell::new((std::ptr::null(), 0)) };
   static OVERFLOWED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// While this lives, a client's reply buffer can be capped. Bulk strings that do
/// not fit are left out, so what it holds must not be sent once `overflowed`.
pub(crate) struct ReplyCap(());

impl ReplyCap {
   pub(crate) fn new() -> Self {
      OVERFLOWED.set(false);
      Self(())
   }

   /// Caps `out`, and only it: buffers for scripts, the AOF or replicas have to
   /// stay whole.
   pub(crate) fn set(out: &Vec<u8>, most: usize) {
      CAPPED.set((out, most));
   }

   pub(crate) fn is_set() -> bool {
      !CAPPED.get().0.is_null()
   }

   pub(crate) fn overflowed() -> bool {
      OVERFLOWED.get()
   }
}

impl Drop for ReplyCap {
   fn drop(&mut self) {
      CAPPED.set((std::ptr::null(), 0));
      OVERFLOWED.set(false);
   }
}

#[cold]
#[inline(never)]
fn grow(out: &mut Vec<u8>, total: usize) {
   out.reserve(total);
}

/// Room for `total` more bytes; `false` when that would pass the buffer's cap.
#[cold]
#[inline(never)]
pub(crate) fn reserve_resp(out: &mut Vec<u8>, total: usize) -> bool {
   let (capped, most) = CAPPED.get();
   if !std::ptr::eq(capped, out) {
      out.reserve(total);
      return true;
   }
   let left = most.saturating_sub(out.len());
   if total > left {
      OVERFLOWED.set(true);
      return false;
   }
   out.reserve_exact(total.max(out.len()).min(left));
   true
}

/// `write_bulk` of an integer's digits.
#[inline(always)]
pub fn write_bulk_int(out: &mut Vec<u8>, n: i64) {
   if !(1..1_000_000_000).contains(&n) {
      let mut digits = [0u8; 20];
      return write_bulk(out, crate::utils::int_format::write_i64_to(&mut digits, n));
   }
   // Straight into the reply: copying digits just written has to wait for them.
   let mut left = n as u32;
   let mut at = left.ilog10() as usize + 1;
   let total = 4 + at + 2;
   let old_len = out.len();
   if out.capacity() - old_len < total && !reserve_resp(out, total) {
      return;
   }
   // SAFETY: there is room for `total` bytes, and `at` is the number of digits, below ten.
   unsafe {
      let p = out.as_mut_ptr().add(old_len);
      p.cast::<u32>()
         .write_unaligned(*RESP_BULK_HEADERS.get_unchecked(at));
      let digits = p.add(4);
      digits.add(at).cast::<u16>().write_unaligned(CRLF_U16);
      while left >= 10 {
         let pair = (left % 100) as usize * 2;
         left /= 100;
         at -= 2;
         let pair = DIGITS100.as_ptr().add(pair).cast::<[u8; 2]>();
         digits.add(at).cast::<[u8; 2]>().write(*pair);
      }
      if at == 1 {
         *digits = b'0' + left as u8;
      }
      out.set_len(old_len + total);
   }
}

#[inline(always)]
pub fn write_bulk_bytes(out: &mut Vec<u8>, s: &[u8]) {
   let len = s.len();
   if len < 10 {
      let old_len = out.len();
      let total = 4 + len + 2;
      if out.capacity() - old_len < total && !reserve_resp(out, total) {
         return;
      }
      unsafe {
         let p = out.as_mut_ptr().add(old_len);
         p.cast::<u32>()
            .write_unaligned(*RESP_BULK_HEADERS.get_unchecked(len));
         customhash::copy_short(s.as_ptr(), p.add(4), len);
         p.add(4 + len).cast::<u16>().write_unaligned(CRLF_U16);
         out.set_len(old_len + total);
      }
      return;
   }
   if len < 100 {
      let old_len = out.len();
      let total = 5 + len + 2;
      if out.capacity() - old_len < total && !reserve_resp(out, total) {
         return;
      }
      unsafe {
         let p = out.as_mut_ptr().add(old_len);
         *p = b'$';
         let d_idx = len * 2;
         *p.add(1) = DIGITS100[d_idx];
         *p.add(2) = DIGITS100[d_idx + 1];
         p.add(3)
            .cast::<u16>()
            .write_unaligned(u16::from_ne_bytes(*b"\r\n"));
         if len <= 24 {
            customhash::copy_short(s.as_ptr(), p.add(5), len);
         } else {
            std::ptr::copy_nonoverlapping(s.as_ptr(), p.add(5), len);
         }
         p.add(5 + len)
            .cast::<u16>()
            .write_unaligned(u16::from_ne_bytes(*b"\r\n"));
         out.set_len(old_len + total);
      }
      return;
   }
   if len < 10_000 {
      write_medium_bulk(out, s);
      return;
   }
   if len < 100_000 {
      let old_len = out.len();
      let digits = 5;
      let header = digits + 3;
      let total = header + len + 2;
      if out.capacity() - old_len < total && !reserve_resp(out, total) {
         return;
      }
      unsafe {
         let p = out.as_mut_ptr().add(old_len);
         *p = b'$';
         let mut buf = [0u8; 20];
         let num = crate::utils::int_format::write_usize_to(&mut buf, len);
         std::ptr::copy_nonoverlapping(num.as_ptr(), p.add(1), digits);
         p.add(digits + 1).cast::<u16>().write_unaligned(CRLF_U16);
         std::ptr::copy_nonoverlapping(s.as_ptr(), p.add(header), len);
         p.add(header + len).cast::<u16>().write_unaligned(CRLF_U16);
         out.set_len(old_len + total);
      }
      return;
   }
   let mut digits_buf = [0u8; 20];
   let num = crate::utils::int_format::write_usize_to(&mut digits_buf, len);
   let digits = num.len();
   let header = digits + 3;
   let total = header + len + 2;
   let old_len = out.len();
   if out.capacity() - old_len < total {
      if ReplyCap::is_set() {
         if !reserve_resp(out, total) {
            return;
         }
      } else {
         out.reserve_exact(total);
      }
   }
   unsafe {
      let p = out.as_mut_ptr().add(old_len);
      *p = b'$';
      std::ptr::copy_nonoverlapping(num.as_ptr(), p.add(1), digits);
      p.add(digits + 1).cast::<u16>().write_unaligned(CRLF_U16);
      std::ptr::copy_nonoverlapping(s.as_ptr(), p.add(header), len);
      p.add(header + len).cast::<u16>().write_unaligned(CRLF_U16);
      out.set_len(old_len + total);
   }
}

#[inline(never)]
fn write_medium_bulk(out: &mut Vec<u8>, s: &[u8]) {
   let len = s.len();
   debug_assert!((100..10_000).contains(&len));
   let old_len = out.len();
   let digits = if len < 1000 { 3 } else { 4 };
   let header = digits + 3;
   let total = header + len + 2;
   if out.capacity() - old_len < total && !reserve_resp(out, total) {
      return;
   }
   unsafe {
      let p = out.as_mut_ptr().add(old_len);
      *p = b'$';
      if digits == 3 {
         *p.add(1) = b'0' + (len / 100) as u8;
      } else {
         let index = (len / 100) * 2;
         *p.add(1) = DIGITS100[index];
         *p.add(2) = DIGITS100[index + 1];
      }
      let index = (len % 100) * 2;
      *p.add(digits - 1) = DIGITS100[index];
      *p.add(digits) = DIGITS100[index + 1];
      p.add(digits + 1).cast::<u16>().write_unaligned(CRLF_U16);
      std::ptr::copy_nonoverlapping(s.as_ptr(), p.add(header), len);
      p.add(header + len).cast::<u16>().write_unaligned(CRLF_U16);
      out.set_len(old_len + total);
   }
}

#[inline(always)]
pub fn write_integer(out: &mut Vec<u8>, n: i64) {
   if (0..10).contains(&n) {
      out.extend_from_slice(INT_CACHE[n as usize]);
      return;
   }
   let mut digits = [0u8; 20];
   let digits = crate::utils::int_format::write_i64_to(&mut digits, n);
   write_header(out, b':', digits.as_bytes());
}

/// `<prefix><digits>\r\n` with one capacity check.
#[inline(always)]
fn write_header(out: &mut Vec<u8>, prefix: u8, digits: &[u8]) {
   let total = digits.len() + 3;
   let at = out.len();
   if out.capacity() - at < total {
      grow(out, total);
   }
   unsafe {
      let p = out.as_mut_ptr().add(at);
      p.write(prefix);
      customhash::copy_short(digits.as_ptr(), p.add(1), digits.len());
      p.add(1 + digits.len())
         .cast::<u16>()
         .write_unaligned(CRLF_U16);
      out.set_len(at + total);
   }
}

#[inline]
pub fn write_boolean(out: &mut Vec<u8>, b: bool) {
   out.extend_from_slice(if b { ONE } else { ZERO });
}

#[inline]
pub fn write_opt_bulk(out: &mut Vec<u8>, v: Option<String>) {
   match v {
      Some(s) => write_bulk(out, &s),
      None => write_nil(out),
   }
}

#[inline]
pub fn write_opt_bulk_ref(out: &mut Vec<u8>, v: Option<&str>) {
   match v {
      Some(s) => write_bulk(out, s),
      None => write_nil(out),
   }
}

#[inline]
pub fn write_array_header(out: &mut Vec<u8>, len: usize) {
   if len < 10 {
      out.extend_from_slice(&[b'*', b'0' + len as u8, b'\r', b'\n']);
      return;
   }
   let mut digits = [0u8; 20];
   write_header(out, b'*', format_usize_digits(len, &mut digits));
}

#[inline]
pub fn write_array<S: AsRef<str>>(out: &mut Vec<u8>, items: &[S]) {
   write_array_header(out, items.len());
   for item in items {
      write_bulk(out, item.as_ref());
   }
}

#[inline]
pub fn write_opt_array(out: &mut Vec<u8>, items: &[Option<String>]) {
   write_array_header(out, items.len());
   for item in items {
      match item {
         Some(s) => write_bulk(out, s),
         None => write_nil(out),
      }
   }
}

#[inline]
pub fn write_scan_cursor_header(out: &mut Vec<u8>, cursor: &str, count: usize) {
   out.extend_from_slice(b"*2\r\n");
   write_bulk(out, cursor);
   write_array_header(out, count);
}

pub fn insert_array_header(out: &mut Vec<u8>, at: usize, count: usize) {
   let body_end = out.len();
   write_array_header(out, count);
   let header = out.len() - body_end;
   out[at..].rotate_right(header);
}

#[inline]
pub fn write_err(out: &mut Vec<u8>, msg: &str) {
   out.extend_from_slice(b"-ERR ");
   write_line_bytes(out, msg.as_bytes());
   out.extend_from_slice(b"\r\n");
}

#[inline]
pub fn write_store_err(out: &mut Vec<u8>, err: &str) {
   if err == "WRONGTYPE" {
      write_wrong_type(out);
      return;
   }
   let code = err.split(' ').next().unwrap_or("");
   if code.len() >= 3 && err.len() > code.len() && code.bytes().all(|b| b.is_ascii_uppercase()) {
      out.push(b'-');
      write_line_bytes(out, err.as_bytes());
      out.extend_from_slice(b"\r\n");
   } else {
      write_err(out, err);
   }
}

#[inline]
pub(crate) fn write_line_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
   let at = out.len();
   out.extend_from_slice(bytes);
   for byte in &mut out[at..] {
      if matches!(*byte, b'\r' | b'\n') {
         *byte = b' ';
      }
   }
}

#[inline]
pub fn write_wrong_type(out: &mut Vec<u8>) {
   out.extend_from_slice(b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n");
}

#[inline]
pub fn write_wrong_args(out: &mut Vec<u8>, cmd: &str) {
   out.extend_from_slice(b"-ERR wrong number of arguments for '");
   out.extend_from_slice(cmd.as_bytes());
   out.extend_from_slice(b"' command\r\n");
}

#[inline]
pub fn write_simple(out: &mut Vec<u8>, s: &str) {
   out.push(b'+');
   write_line_bytes(out, s.as_bytes());
   out.extend_from_slice(b"\r\n");
}

use crate::utils::int_format::DIGITS100;

#[inline(always)]
pub fn write_usize(out: &mut Vec<u8>, n: usize) {
   if n < 100 {
      if n < 10 {
         out.push(b'0' + n as u8);
      } else {
         let rem = n * 2;
         out.extend_from_slice(&DIGITS100[rem..rem + 2]);
      }
      return;
   }
   let mut digits = [0u8; 20];
   let s = crate::utils::int_format::write_usize_to(&mut digits, n);
   let d_len = s.len();
   let old_len = out.len();
   if out.capacity() - old_len < d_len {
      grow(out, d_len);
   }
   unsafe {
      std::ptr::copy_nonoverlapping(s.as_ptr(), out.as_mut_ptr().add(old_len), d_len);
      out.set_len(old_len + d_len);
   }
}

#[inline(always)]
pub fn write_i64(out: &mut Vec<u8>, n: i64) {
   if n >= 0 {
      write_usize(out, n as usize);
      return;
   }

   let mut digits = [0u8; 20];
   let s = crate::utils::int_format::write_i64_to(&mut digits, n);
   out.extend_from_slice(s.as_bytes());
}

#[cfg(test)]
mod tests {
   #[test]
   fn fast_parse_f64_handles_large_integers_without_wrapping() {
      let cases = [
         "0",
         "-0",
         "42",
         "-42.5",
         "0.125",
         "9007199254740991",
         "9007199254740993",
         "18446744073709551615",
         "18446744073709551616",
         "99999999999999999999",
         "-99999999999999999999999",
         "12345678901234567890.5",
         "1e25",
         "1.234567890123456789",
      ];
      for raw in cases {
         let expected: f64 = raw.parse().unwrap();
         let got = super::fast_parse_f64(raw).unwrap();
         assert_eq!(
            got.to_bits(),
            expected.to_bits(),
            "raw={raw} got={got} expected={expected}"
         );
      }
      assert!(super::fast_parse_f64("nan").is_some_and(f64::is_nan));
      assert!(super::fast_parse_f64("NaN").is_some_and(f64::is_nan));
      assert_eq!(super::fast_parse_f64("+inf"), Some(f64::INFINITY));
      assert_eq!(super::fast_parse_f64("-inf"), Some(f64::NEG_INFINITY));
      assert_eq!(super::fast_parse_f64(""), None);
      assert_eq!(super::fast_parse_f64("."), None);
   }

   #[test]
   fn bulk_headers_preserve_binary_payloads_prefixes_and_digit_boundaries() {
      for length in (0..=1025).chain([9998, 9999, 10_000, 10_001, 65_536]) {
         let value: Vec<_> = (0..length).map(|i| (i % 256) as u8).collect();
         let mut expected = b"+prefix\r\n".to_vec();
         expected.extend_from_slice(format!("${length}\r\n").as_bytes());
         expected.extend_from_slice(&value);
         expected.extend_from_slice(b"\r\n+OK\r\n");
         for spare in [0, 1, length + 32] {
            let mut out = Vec::with_capacity(9 + spare);
            out.extend_from_slice(b"+prefix\r\n");
            super::write_bulk_bytes(&mut out, &value);
            super::write_ok(&mut out);
            assert_eq!(out, expected, "length={length}, spare={spare}");
         }
      }
   }
}
