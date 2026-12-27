use super::*;

const BATCH: usize = customhash::PREFETCH_BATCH;

#[inline]
fn read_int(buf: &[u8], mut i: usize) -> Option<(usize, usize)> {
   // Almost every length in a command frame is one digit.
   if let Some(&[d @ b'0'..=b'9', b'\r', b'\n']) = buf.get(i..i + 3) {
      return Some(((d - b'0') as usize, i + 3));
   }
   let mut n = 0usize;
   let start = i;
   while i < buf.len() {
      let b = buf[i];
      if b == b'\r' {
         if i == start || i + 1 >= buf.len() || buf[i + 1] != b'\n' {
            return None;
         }
         return Some((n, i + 2));
      }
      if !b.is_ascii_digit() || i - start >= 12 {
         return None;
      }
      n = n.checked_mul(10)?.checked_add((b - b'0') as usize)?;
      i += 1;
   }
   None
}

#[inline(always)]
fn names_key(c: &[u8]) -> bool {
   // Length and first letter of every entry below, so most names skip the list.
   let listed = match c.first().map_or(0, |b| b | 0x20) {
      b'p' => matches!(c.len(), 4 | 7 | 10 | 12),
      b's' => matches!(c.len(), 6 | 8 | 9),
      b'u' => c.len() == 11,
      b'e' => matches!(c.len(), 4 | 7),
      b'a' | b'i' => c.len() == 4,
      b'h' | b'm' => c.len() == 5,
      b'c' => matches!(c.len(), 6 | 7),
      b'f' => matches!(c.len(), 7 | 9 | 12),
      _ => false,
   };
   if !listed {
      return true;
   }
   const NON_KEY: &[&[u8]] = &[
      b"PUBLISH",
      b"SPUBLISH",
      b"SUBSCRIBE",
      b"PSUBSCRIBE",
      b"UNSUBSCRIBE",
      b"PUNSUBSCRIBE",
      b"PING",
      b"ECHO",
      b"AUTH",
      b"SELECT",
      b"HELLO",
      b"CLIENT",
      b"CONFIG",
      b"INFO",
      b"CLUSTER",
      b"COMMAND",
      b"MULTI",
      b"EXEC",
      // Their first argument is the script.
      b"EVAL",
      b"EVALSHA",
      b"FT.SEARCH",
      b"FT.AGGREGATE",
      b"FT.HYBRID",
      b"FT.CREATE",
      b"FT.INFO",
   ];
   !NON_KEY.iter().any(|r| r.eq_ignore_ascii_case(c))
}

pub(super) fn scan_keys<'a>(buf: &'a [u8], out: &mut [&'a [u8]; BATCH]) -> (usize, usize) {
   let mut count = 0;
   let mut pos = 0;
   let mut scanned = 0;
   while scanned < BATCH && pos < buf.len() && buf[pos] == b'*' {
      scanned += 1;
      let Some((argc, mut i)) = read_int(buf, pos + 1) else {
         break;
      };
      if argc > 64 {
         break;
      }
      let mut key: Option<&'a [u8]> = None;
      let mut read = false;
      let mut ok = true;
      for arg in 0..argc {
         if i >= buf.len() || buf[i] != b'$' {
            ok = false;
            break;
         }
         let Some((len, body)) = read_int(buf, i + 1) else {
            ok = false;
            break;
         };
         let Some(end) = body.checked_add(len) else {
            ok = false;
            break;
         };
         if end > buf.len().saturating_sub(2) {
            ok = false;
            break;
         }
         if arg == 0 {
            read = names_key(&buf[body..end]);
         } else if arg == 1 && read {
            key = Some(&buf[body..end]);
         }
         i = end + 2;
      }
      if !ok {
         break;
      }
      if let Some(k) = key
         && (count == 0 || out[count - 1] != k)
      {
         out[count] = k;
         count += 1;
      }
      pos = i;
   }
   (count, pos)
}

/// Whether the first two frames are the same run command, which prefetches for itself.
#[inline]
fn starts_read_run(buf: &[u8]) -> bool {
   let (Some((argc, name)), b'*') = (read_int(buf, 1), buf[0]) else {
      return false;
   };
   let Some((len, body)) = read_int(buf, name + 1) else {
      return false;
   };
   let head = body + len + 2;
   if !matches!(argc, 2 | 3)
      || buf
         .get(body..head - 2)
         .is_none_or(|cmd| cmd_id(cmd).read_run_arity() != argc)
   {
      return false;
   }
   let mut at = head;
   for _ in 1..argc {
      let Some((len, body)) = read_int(buf, at + 1) else {
         return false;
      };
      at = body + len + 2;
   }
   buf.get(at..)
      .is_some_and(|rest| rest.starts_with(&buf[..head]))
}

pub(super) fn peek_cmd_key(buf: &[u8]) -> Option<(&[u8], &[u8])> {
   if buf.first() != Some(&b'*') {
      return None;
   }
   let (argc, mut i) = read_int(buf, 1)?;
   if argc < 2 {
      return None;
   }
   let mut take = || -> Option<&[u8]> {
      if buf.get(i) != Some(&b'$') {
         return None;
      }
      let (len, body) = read_int(buf, i + 1)?;
      let end = body.checked_add(len)?;
      if end > buf.len().saturating_sub(2) {
         return None;
      }
      i = end + 2;
      Some(&buf[body..end])
   };
   let cmd = take()?;
   let key = take()?;
   Some((cmd, key))
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Hint {
   ptr: usize,
   len: usize,
   hash: u64,
   entry: *const (),
}

pub(crate) struct PrefetchState {
   pub(crate) hints: [Hint; customhash::PREFETCH_BATCH],
   pub(crate) hint_n: u8,
   pub(crate) hint_idx: u8,
   pub(crate) pf_backoff: u8,
}

impl Default for PrefetchState {
   fn default() -> Self {
      Self {
         hints: [Hint::default(); customhash::PREFETCH_BATCH],
         hint_n: 0,
         hint_idx: 0,
         pf_backoff: 0,
      }
   }
}

impl Conn<'_> {
   /// Drops what `prefetch_ahead` found, for when the keyspace may have changed
   /// under it. What was read ahead is not read again.
   #[inline]
   pub(super) fn forget_hints(&mut self) {
      if let Some(pf) = self.prefetch.as_mut() {
         pf.hint_n = 0;
         pf.hint_idx = 0;
      }
   }

   #[inline]
   pub(super) fn prefetch_ahead(&mut self) -> usize {
      let p = &self.parser;
      let buf = &p.rbuf[p.pos..p.filled];
      if buf.len() < 16 {
         if let Some(pf) = self.prefetch.as_mut() {
            pf.hint_n = 0;
            pf.hint_idx = 0;
         }
         return p.filled;
      }
      if buf.len() >= 20 {
         const T2: u32 = u32::from_ne_bytes(*b"*2\r\n");
         const H_GET_UPPER: u64 = u64::from_ne_bytes(*b"$3\r\nGET\r");
         const H_GET_LOWER: u64 = u64::from_ne_bytes(*b"$3\r\nget\r");
         const H_DEL_UPPER: u64 = u64::from_ne_bytes(*b"$3\r\nDEL\r");
         const H_DEL_LOWER: u64 = u64::from_ne_bytes(*b"$3\r\ndel\r");
         let tag = unsafe { std::ptr::read_unaligned(buf.as_ptr() as *const u32) };
         if tag == T2 {
            let w8 = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(4) as *const u64) };
            if matches!(w8, H_GET_UPPER | H_GET_LOWER | H_DEL_UPPER | H_DEL_LOWER) {
               if let Some(pf) = self.prefetch.as_mut() {
                  pf.hint_n = 0;
                  pf.hint_idx = 0;
               }
               return p.pos;
            }
         }
      }
      if buf.len() >= 24 {
         const T3: u32 = u32::from_ne_bytes(*b"*3\r\n");
         const H_SET_UPPER: u64 = u64::from_ne_bytes(*b"$3\r\nSET\r");
         const H_SET_LOWER: u64 = u64::from_ne_bytes(*b"$3\r\nset\r");
         let tag = unsafe { std::ptr::read_unaligned(buf.as_ptr() as *const u32) };
         if tag == T3 {
            let w8 = unsafe { std::ptr::read_unaligned(buf.as_ptr().add(4) as *const u64) };
            if w8 == H_SET_UPPER || w8 == H_SET_LOWER {
               if let Some(pf) = self.prefetch.as_mut() {
                  pf.hint_n = 0;
                  pf.hint_idx = 0;
               }
               return p.pos;
            }
         }
      }
      if starts_read_run(buf) {
         if let Some(pf) = self.prefetch.as_mut() {
            pf.hint_n = 0;
            pf.hint_idx = 0;
         }
         return p.pos;
      }
      let mut keys: [&[u8]; BATCH] = [&[]; BATCH];
      let (n, used) = scan_keys(buf, &mut keys);
      if n < 2 {
         let pf = self.prefetch.get_or_insert_with(Box::default);
         pf.hint_n = 0;
         pf.hint_idx = 0;
         pf.pf_backoff = (pf.pf_backoff + 1).min(5);
         return p.pos + (used.max(1) << pf.pf_backoff);
      }
      let pf = self.prefetch.get_or_insert_with(Box::default);
      pf.hint_n = 0;
      pf.hint_idx = 0;
      pf.pf_backoff = 0;
      let next = p.pos + used.max(1);
      {
         let mut hashes = [0u64; BATCH];
         let mut tables = [std::ptr::null(); BATCH];
         let mut entries = [std::ptr::null(); BATCH];
         self
            .store
            .data
            .prefetch_slots(&keys[..n], &mut hashes[..n], &mut tables[..n]);
         self
            .store
            .data
            .probe_and_prefetch_entries(&tables[..n], &hashes[..n], &mut entries[..n]);
         let pf = self.prefetch.get_or_insert_with(Box::default);
         for (h, (k, (&hash, &entry))) in pf.hints.iter_mut().zip(
            keys[..n]
               .iter()
               .zip(hashes[..n].iter().zip(entries[..n].iter())),
         ) {
            *h = Hint {
               ptr: k.as_ptr() as usize,
               len: k.len(),
               hash,
               entry,
            };
         }
         pf.hint_n = n as u8;
         pf.hint_idx = 0;
      }
      next
   }

   #[inline(always)]
   pub(super) fn next_is_same_write(&self, raw: &[(*const u8, usize)]) -> bool {
      let p = &self.parser;
      if p.pos >= p.filled {
         return false;
      }
      let buf = &p.rbuf[p.pos..p.filled];
      let arity = raw.len();
      if !(2..10).contains(&arity) {
         return false;
      }
      let (cur_cmd, cur_key) = unsafe { (part_bytes(raw[0]), part_bytes(raw[1])) };
      let cmd_len = cur_cmd.len();
      let key_len = cur_key.len();
      if cmd_len >= 10 {
         return false;
      }
      let cmd_hdr_len = 4 + 4 + cmd_len + 2;
      if buf.len() < cmd_hdr_len + 4 + key_len + 2 {
         return false;
      }
      if buf[0] != b'*' || buf[1] != b'0' + arity as u8 || buf[2] != b'\r' || buf[3] != b'\n' {
         return false;
      }
      if buf[4] != b'$' || buf[5] != b'0' + cmd_len as u8 || buf[6] != b'\r' || buf[7] != b'\n' {
         return false;
      }
      if !buf[8..8 + cmd_len].eq_ignore_ascii_case(cur_cmd)
         || buf[8 + cmd_len] != b'\r'
         || buf[9 + cmd_len] != b'\n'
      {
         return false;
      }
      let k_hdr = &buf[cmd_hdr_len..];
      if key_len < 10 {
         if k_hdr[0] != b'$'
            || k_hdr[1] != b'0' + key_len as u8
            || k_hdr[2] != b'\r'
            || k_hdr[3] != b'\n'
         {
            return false;
         }
         if &k_hdr[4..4 + key_len] != cur_key
            || k_hdr[4 + key_len] != b'\r'
            || k_hdr[5 + key_len] != b'\n'
         {
            return false;
         }
         true
      } else if key_len < 100 {
         if k_hdr[0] != b'$'
            || k_hdr[1] != b'0' + (key_len / 10) as u8
            || k_hdr[2] != b'0' + (key_len % 10) as u8
            || k_hdr[3] != b'\r'
            || k_hdr[4] != b'\n'
         {
            return false;
         }
         if &k_hdr[5..5 + key_len] != cur_key || k_hdr[5 + key_len] != b'\r' || k_hdr[6] != b'\n' {
            return false;
         }
         true
      } else {
         let Some((cmd, key)) = peek_cmd_key(buf) else {
            return false;
         };
         cmd.eq_ignore_ascii_case(cur_cmd) && key == cur_key
      }
   }

   #[inline(always)]
   pub(super) fn hint_for(&mut self, part: (*const u8, usize)) -> (Option<u64>, *const ()) {
      let Some(pf) = self.prefetch.as_mut() else {
         return (None, std::ptr::null());
      };
      let idx = pf.hint_idx as usize;
      let n = pf.hint_n as usize;
      if idx < n {
         let h = &pf.hints[idx];
         if h.ptr == part.0 as usize && h.len == part.1 && h.hash != 0 {
            pf.hint_idx += 1;
            return (Some(h.hash), h.entry);
         }
      }
      for i in 0..n {
         let h = &pf.hints[i];
         if h.ptr == part.0 as usize && h.len == part.1 && h.hash != 0 {
            pf.hint_idx = (i + 1) as u8;
            return (Some(h.hash), h.entry);
         }
      }
      (None, std::ptr::null())
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn scans_pipelined_keys_and_stops_at_partial() {
      let buf = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n*3\r\n$3\r\nSET\r\n$2\r\nab\r\n$1\r\nv\r\n*2\r\n$4\r\nhget\r\n$2\r\nhk\r\n*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$5\r\nhel";
      let mut out: [&[u8]; BATCH] = [&[]; BATCH];
      let (n, used) = scan_keys(buf, &mut out);
      assert_eq!(n, 3);
      assert_eq!(out[0], b"foo");
      assert_eq!(out[1], b"ab");
      assert_eq!(out[2], b"hk");
      assert_eq!(&buf[used..used + 4], b"*2\r\n");
   }

   #[test]
   fn collapses_runs_of_the_same_key() {
      let buf = b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\n*2\r\n$4\r\nINCR\r\n$1\r\nk\r\n*2\r\n$3\r\nGET\r\n$1\r\nz\r\n";
      let mut out: [&[u8]; BATCH] = [&[]; BATCH];
      let (n, _) = scan_keys(buf, &mut out);
      assert_eq!(n, 2);
      assert_eq!((out[0], out[1]), (&b"k"[..], &b"z"[..]));
   }

   #[test]
   fn peeks_command_and_key() {
      let buf = b"*3\r\n$3\r\nSET\r\n$2\r\nab\r\n$1\r\nv\r\n";
      assert_eq!(peek_cmd_key(buf), Some((&b"SET"[..], &b"ab"[..])));
      assert_eq!(peek_cmd_key(b"*3\r\n$3\r\nSET\r\n$2\r\na"), None);
      assert_eq!(peek_cmd_key(b"PING\r\n"), None);
   }

   #[test]
   fn rejects_inline_and_garbage() {
      let mut out: [&[u8]; BATCH] = [&[]; BATCH];
      assert_eq!(scan_keys(b"PING\r\n", &mut out), (0, 0));
      assert_eq!(scan_keys(b"*x\r\n", &mut out), (0, 0));
      assert_eq!(scan_keys(b"*2\r\n$99999999999999\r\n", &mut out), (0, 0));
   }
}
