#![allow(clippy::chunks_exact_to_as_chunks, clippy::collapsible_if)]

use super::*;

/// Max same-key queue commands per coalesced run (one lock acquisition).
pub(super) const QUEUE_RUN_MAX: usize = 512;

pub(super) enum PairOutcome {
   Done,
   FallThrough,
   ConnError,
}

/// Is `raw` a plain `SET key value` that could open a coalesced
/// `SET k v` + `EXPIRE k t` pair?
#[inline(always)]
pub(super) fn is_set_expire_pair(conn: &Conn<'_>, raw: &[(*const u8, usize)]) -> bool {
   if raw.len() != 3 {
      return false;
   }
   const EXPIRE_PREFIX: &[u8] = b"*3\r\n$6\r\n";
   conn
      .parser
      .peek_remaining(EXPIRE_PREFIX.len())
      .starts_with(EXPIRE_PREFIX)
}

/// Plain `EXPIRE` seconds: ASCII digits only, without overflow. Anything else
/// (sign, junk, overflow) goes to the generic command path, which owns the
/// error replies.
#[inline]
fn parse_ttl_secs(bytes: &[u8]) -> Option<u64> {
   if bytes.is_empty() {
      return None;
   }
   let mut secs: u64 = 0;
   for &b in bytes {
      if !b.is_ascii_digit() {
         return None;
      }
      secs = secs.checked_mul(10)?.checked_add((b - b'0') as u64)?;
   }
   Some(secs)
}

/// `SET key value` executed on its own (binary-safe).
fn set_plain(conn: &mut Conn<'_>, key_part: (*const u8, usize), value_part: (*const u8, usize)) {
   let (hint, entry) = conn.hint_for(key_part);
   let key = unsafe { part_bytes(key_part) };
   let value = unsafe { part_bytes(value_part) };
   conn.store.set_string_auto_bytes(key, hint, entry, value, 0);
   if conn.store.has_replication() {
      conn.store.record_current_value_bytes(key);
   }
   conn.parser.wbuf.extend_from_slice(b"+OK\r\n");
}

/// Pairs applied per write epoch.
const PAIR_BATCH: usize = 256;

/// `SET k v` + `EXPIRE k secs` pairs, applied as one batch: the pairs are
/// parsed first, their slots and entries prefetched, then applied under one
/// write epoch. Keys and values are binary-safe; a pair the batch cannot
/// express exactly (another command, another key, a non-digit or overflowing
/// TTL) ends the batch and is handled by the generic path.
pub(super) fn dispatch_set_expire_pair(
   conn: &mut Conn<'_>,
   set: &[(*const u8, usize)],
) -> PairOutcome {
   const EXPIRE_PREFIX: &[u8] = b"*3\r\n$6\r\nEXPIRE\r\n";
   if !conn
      .parser
      .peek_remaining(EXPIRE_PREFIX.len())
      .starts_with(EXPIRE_PREFIX)
   {
      return PairOutcome::FallThrough;
   }
   // `set` borrows the parser's argument array, which parsing the EXPIRE
   // overwrites; keep SET's (pointer, length) parts, which point into the
   // read buffer and stay valid.
   let (key_part, value_part) = (set[1], set[2]);

   match conn.parser.parse_one() {
      ParseResult::Complete => {}
      ParseResult::Incomplete => {
         // The EXPIRE has not fully arrived; it runs on the next read.
         set_plain(conn, key_part, value_part);
         return PairOutcome::Done;
      }
      ParseResult::Error => return PairOutcome::ConnError,
   }
   let raw_ptr = conn.parser.parts_raw.as_ptr();
   let raw_len = conn.parser.parts_raw.len();
   let expire = unsafe { std::slice::from_raw_parts(raw_ptr, raw_len) };
   let key = unsafe { part_bytes(key_part) };
   let first_exp = if expire.len() == 3
      && cmd_id(unsafe { part_bytes(expire[0]) }) == CmdId::Expire
      && unsafe { part_bytes(expire[1]) } == key
   {
      // A zero TTL deletes the key, which the plain path does.
      parse_ttl_secs(unsafe { part_bytes(expire[2]) })
         .filter(|&ttl| ttl > 0)
         .and_then(crate::storage::value::expiry_from_secs)
   } else {
      None
   };
   let Some(first_exp) = first_exp else {
      set_plain(conn, key_part, value_part);
      dispatch_raw(conn, expire);
      return PairOutcome::Done;
   };

   let mut keys: [&[u8]; PAIR_BATCH] = [&[]; PAIR_BATCH];
   let mut vals: [(*const u8, usize); PAIR_BATCH] = [(std::ptr::null(), 0); PAIR_BATCH];
   let mut exps = [0u64; PAIR_BATCH];
   keys[0] = key;
   vals[0] = value_part;
   exps[0] = first_exp;
   let mut count = 1;
   while count < PAIR_BATCH {
      let avail = conn.parser.filled - conn.parser.pos;
      if avail < 48 {
         break;
      }
      let saved = conn.parser.pos;
      let buf = unsafe { conn.parser.rbuf.as_ptr().add(saved) };
      let Some((k, v, ttl)) = conn.parser.try_fast_set_expire_pair_at(buf, avail) else {
         break;
      };
      let exp = (ttl > 0).then(|| crate::storage::value::expiry_from_secs(ttl));
      let Some(exp) = exp.flatten() else {
         conn.parser.pos = saved;
         break;
      };
      keys[count] = unsafe { part_bytes(k) };
      vals[count] = v;
      exps[count] = exp;
      count += 1;
   }

   let store = conn.store;
   let mut hashes = [0u64; PAIR_BATCH];
   let mut tables = [std::ptr::null(); PAIR_BATCH];
   let mut entries = [std::ptr::null(); PAIR_BATCH];
   store.prefetch_slots_write(&keys[..count], &mut hashes[..count], &mut tables[..count]);
   store.probe_and_prefetch_entries_write(
      &tables[..count],
      &hashes[..count],
      &mut entries[..count],
   );
   let _pin = customhash::pin();
   let _write_epoch = store.data.write_epoch();
   let replicate = store.has_replication();
   for i in 0..count {
      let value = unsafe { part_bytes(vals[i]) };
      store.set_string_auto_bytes_pinned(
         keys[i],
         Some(hashes[i]),
         entries[i],
         value,
         exps[i],
         &_pin,
      );
      if replicate {
         store.record_current_value_bytes(keys[i]);
      }
   }
   const PAIR_REPLY: &[u8] = b"+OK\r\n:1\r\n";
   let out = &mut conn.parser.wbuf;
   out.reserve(count * PAIR_REPLY.len());
   for _ in 0..count {
      out.extend_from_slice(PAIR_REPLY);
   }
   PairOutcome::Done
}

/// Is `raw` a `PUBLISH channel message` that could open a batched run?
/// The caller has already classified the command as `PUBLISH`.
#[inline(always)]
pub(super) fn is_publish_run(raw: &[(*const u8, usize)]) -> bool {
   raw.len() == 3
}

pub(super) fn dispatch_publish_run(
   conn: &mut Conn<'_>,
   first: &[(*const u8, usize)],
) {
   // Validate the channel the same way the single-command path would.
   let out = &mut conn.parser.wbuf;
   let Some(channel) = part_str(out, first[1]) else {
      return;
   };
   let channel_bytes = channel.as_bytes();

   // first aliases parts_raw (overwritten by each parse_one): copy the
   // message now; allocate only once a real run forms.
   let first_msg = first[2];
   let mut parts = [(std::ptr::null::<u8>(), 0usize); QUEUE_RUN_MAX];
   parts[0] = first_msg;
   let mut cmds = 1usize;

   while cmds < QUEUE_RUN_MAX {
      let avail = conn.parser.filled - conn.parser.pos;
      if avail >= 24 {
         let buf = unsafe { conn.parser.rbuf.as_ptr().add(conn.parser.pos) };
         if let Some(msg_slice) = conn.parser.try_fast_publish_at(buf, avail, channel_bytes) {
            parts[cmds] = msg_slice;
            cmds += 1;
            continue;
         }
      }

      let next_start = conn.parser.pos;
      match conn.parser.parse_one() {
         ParseResult::Complete => {
            let raw_ptr = conn.parser.parts_raw.as_ptr();
            let raw_len = conn.parser.parts_raw.len();
            let raw = unsafe { std::slice::from_raw_parts(raw_ptr, raw_len) };
            let cmd = unsafe { part_bytes(raw[0]) };
            let same = raw.len() == 3
               && cmd_id(cmd) == CmdId::Publish
               && unsafe { part_bytes(raw[1]) } == channel_bytes;
            if !same {
               execute_publish_run(conn, channel, cmds, &parts[..cmds]);
               conn.parser.pos = next_start;
               return;
            }
            parts[cmds] = raw[2];
            cmds += 1;
         }
         ParseResult::Incomplete => break,
         ParseResult::Error => {
            return execute_publish_run(conn, channel, cmds, &parts[..cmds]);
         }
      }
   }

   execute_publish_run(conn, channel, cmds, &parts[..cmds]);
}

pub(super) fn execute_publish_run(
   conn: &mut Conn<'_>,
   channel: &str,
   cmds: usize,
   parts: &[(*const u8, usize)],
) {
   let out = &mut conn.parser.wbuf;
   out.reserve(cmds * 8);
   let mut messages: [&[u8]; QUEUE_RUN_MAX] = [&[]; QUEUE_RUN_MAX];
   for (idx, &part) in parts.iter().enumerate() {
      messages[idx] = unsafe { part_bytes(part) };
   }
   let n = conn.pubsub.publish_batch_bytes(channel, &messages[..cmds]);
   let old_len = out.len();
   crate::utils::resp::write_integer(out, n as i64);
   if cmds > 1 {
      crate::utils::resp::repeat_reply(out, old_len, cmds);
   }
}

#[derive(Clone, Copy, PartialEq)]
pub(super) enum WriteOp {
   Set,
   Incr,
   Hset,
   Sadd,
   Zadd,
   Pfadd,
   Geoadd,
   JsonSet,
   Xadd,
}

impl WriteOp {
   #[inline(always)]
   fn parse(cmd: &[u8]) -> Option<WriteOp> {
      Self::from_id(cmd_id(cmd))
   }

   #[inline(always)]
   fn from_id(id: CmdId) -> Option<WriteOp> {
      match id {
         CmdId::Set => Some(WriteOp::Set),
         CmdId::Incr => Some(WriteOp::Incr),
         CmdId::Hset => Some(WriteOp::Hset),
         CmdId::Sadd => Some(WriteOp::Sadd),
         CmdId::Zadd => Some(WriteOp::Zadd),
         CmdId::Xadd => Some(WriteOp::Xadd),
         CmdId::Pfadd => Some(WriteOp::Pfadd),
         CmdId::Geoadd => Some(WriteOp::Geoadd),
         CmdId::JsonSet => Some(WriteOp::JsonSet),
         _ => None,
      }
   }

   /// Total RESP parts of one command, key included.
   #[inline(always)]
   fn arity(self) -> usize {
      match self {
         WriteOp::Set | WriteOp::Sadd | WriteOp::Pfadd => 3,
         WriteOp::Incr => 2,
         WriteOp::Hset | WriteOp::Zadd | WriteOp::JsonSet => 4,
         WriteOp::Geoadd | WriteOp::Xadd => 5,
      }
   }
}

#[inline(always)]
pub(super) fn is_write_run(raw: &[(*const u8, usize)]) -> bool {
   if raw.is_empty() {
      return false;
   }
   let cmd = unsafe { part_bytes(raw[0]) };
   WriteOp::parse(cmd).is_some_and(|op| raw.len() == op.arity())
}

use crate::utils::resp::format_usize_digits;

#[inline(always)]
fn try_fast_tail(
   buf: *const u8,
   avail: usize,
   prefix_len: usize,
   tail_len: usize,
   out_parts: &mut [(*const u8, usize)],
) -> Option<usize> {
   let mut offset = prefix_len;
   for out_part in out_parts.iter_mut().take(tail_len) {
      if avail < offset + 4 {
         return None;
      }
      if unsafe { *buf.add(offset) } != b'$' {
         return None;
      }
      let (len, hdr_len) =
         unsafe { crate::utils::parser::parse_len_le4(buf.add(offset + 1), avail - (offset + 1)) }?;
      let data_offset = offset + 1 + hdr_len;
      let next_offset = data_offset + len + 2;
      if avail < next_offset {
         return None;
      }
      if unsafe { std::ptr::read_unaligned(buf.add(next_offset - 2) as *const u16) }
         != u16::from_ne_bytes(*b"\r\n")
      {
         return None;
      }
      *out_part = (unsafe { buf.add(data_offset) }, len);
      offset = next_offset;
   }
   Some(offset)
}

/// Execute a same-key write run with one lock acquisition; any
/// non-matching command ends the run and dispatches normally.
pub(super) fn dispatch_write_run(
   conn: &mut Conn<'_>,
   first: &[(*const u8, usize)],
) {
   let first_cmd = unsafe { part_bytes(first[0]) };
   let op = WriteOp::parse(first_cmd).expect("is_write_run checked the first command");

   let out = &mut conn.parser.wbuf;
   let Some(key) = part_str(out, first[1]) else {
      return;
   };
   let key_bytes = key.as_bytes();

   let tail_len = op.arity() - 2;
   let mut parts: [(*const u8, usize); QUEUE_RUN_MAX * 3] =
      [(std::ptr::null(), 0); QUEUE_RUN_MAX * 3];
   for (i, &p) in first[2..].iter().enumerate() {
      parts[i] = p;
   }
   let mut cmds = 1usize;

   let mut prefix_buf = [0u8; 192];
   let mut prefix_len = 0;
   let can_fast = key_bytes.len() + first_cmd.len() + 32 <= prefix_buf.len() && tail_len <= 3;
   if can_fast {
      let arity_bytes: &[u8] = match op.arity() {
         2 => b"*2\r\n",
         3 => b"*3\r\n",
         4 => b"*4\r\n",
         5 => b"*5\r\n",
         _ => b"",
      };
      prefix_buf[..4].copy_from_slice(arity_bytes);
      prefix_len = 4;

      prefix_buf[prefix_len] = b'$';
      prefix_len += 1;
      let mut num_buf = [0u8; 20];
      let num_str = format_usize_digits(first_cmd.len(), &mut num_buf);
      prefix_buf[prefix_len..prefix_len + num_str.len()].copy_from_slice(num_str);
      prefix_len += num_str.len();
      prefix_buf[prefix_len..prefix_len + 2].copy_from_slice(b"\r\n");
      prefix_len += 2;
      prefix_buf[prefix_len..prefix_len + first_cmd.len()].copy_from_slice(first_cmd);
      prefix_len += first_cmd.len();
      prefix_buf[prefix_len..prefix_len + 2].copy_from_slice(b"\r\n");
      prefix_len += 2;

      prefix_buf[prefix_len] = b'$';
      prefix_len += 1;
      let num_str = format_usize_digits(key_bytes.len(), &mut num_buf);
      prefix_buf[prefix_len..prefix_len + num_str.len()].copy_from_slice(num_str);
      prefix_len += num_str.len();
      prefix_buf[prefix_len..prefix_len + 2].copy_from_slice(b"\r\n");
      prefix_len += 2;
      prefix_buf[prefix_len..prefix_len + key_bytes.len()].copy_from_slice(key_bytes);
      prefix_len += key_bytes.len();
      prefix_buf[prefix_len..prefix_len + 2].copy_from_slice(b"\r\n");
      prefix_len += 2;
   }

   let prefix = &prefix_buf[..prefix_len];
   while cmds < QUEUE_RUN_MAX {
      if can_fast {
         let avail = conn.parser.filled - conn.parser.pos;
         if avail >= prefix_len + tail_len * 4 {
            let buf = unsafe { conn.parser.rbuf.as_ptr().add(conn.parser.pos) };
            if unsafe { std::slice::from_raw_parts(buf, prefix_len) } == prefix {
               if let Some(parsed_len) = try_fast_tail(
                  buf,
                  avail,
                  prefix_len,
                  tail_len,
                  &mut parts[cmds * tail_len..],
               ) {
                  conn.parser.pos += parsed_len;
                  cmds += 1;
                  continue;
               }
            }
         }
      }

      let next_start = conn.parser.pos;
      match conn.parser.parse_one() {
         ParseResult::Complete => {
            let raw_ptr = conn.parser.parts_raw.as_ptr();
            let raw_len = conn.parser.parts_raw.len();
            let raw = unsafe { std::slice::from_raw_parts(raw_ptr, raw_len) };
            let cmd = unsafe { part_bytes(raw[0]) };
            let same = WriteOp::parse(cmd) == Some(op)
               && raw.len() == op.arity()
               && unsafe { part_bytes(raw[1]) } == key_bytes;
            if !same {
               let tail = &parts[..cmds * tail_len];
               execute_write_run(conn, key, op, cmds, tail);
               conn.parser.pos = next_start;
               return;
            }
            let dst = &mut parts[cmds * tail_len..(cmds + 1) * tail_len];
            dst.copy_from_slice(&raw[2..]);
            cmds += 1;
         }
         ParseResult::Incomplete => break,
         ParseResult::Error => {
            let tail = &parts[..cmds * tail_len];
            return execute_write_run(conn, key, op, cmds, tail);
         }
      }
   }

   let tail = &parts[..cmds * tail_len];
   execute_write_run(conn, key, op, cmds, tail);
}

/// Runs a batch command by command, for batches one storage call can't express.
fn run_individually(
   conn: &mut Conn<'_>,
   name: &'static [u8],
   key: &str,
   cmds: usize,
   parts: &[(*const u8, usize)],
) {
   let args = parts.len() / cmds;
   let mut raw = [(std::ptr::null(), 0); 5];
   raw[0] = (name.as_ptr(), name.len());
   raw[1] = (key.as_ptr(), key.len());
   for chunk in parts.chunks_exact(args) {
      raw[2..2 + args].copy_from_slice(chunk);
      dispatch_raw(conn, &raw[..2 + args]);
   }
}

fn text(part: (*const u8, usize)) -> Option<&'static str> {
   // The slice points into the read buffer, which outlives the run.
   std::str::from_utf8(unsafe { part_bytes(part) }).ok()
}

/// Run one coalesced write batch.
pub(super) fn execute_write_run(
   conn: &mut Conn<'_>,
   key: &str,
   op: WriteOp,
   cmds: usize,
   parts: &[(*const u8, usize)],
) {
   let store = conn.store;
   let _write_epoch = store.data.write_epoch();
   let replication = conn.store.has_replication();

   match op {
      WriteOp::Set => {
         // Sequential SETs fully overwrite: one call reproduces the final
         // state. Plain SET clears TTL. Bytes-native: no value scan.
         let last = parts[parts.len() - 1];
         let value = unsafe { part_bytes(last) };
         conn
            .store
            .set_string_auto_bytes(key.as_bytes(), None, std::ptr::null(), value, 0);
         for _ in 0..cmds {
            conn.parser.wbuf.extend_from_slice(b"+OK\r\n");
         }
      }
      WriteOp::Incr => {
         // One incrby: replies are cur+1..=cur+K. Overflow needs the sequential
         // fallback (partial application differs from one checked_add).
         match conn.store.incrby(key, cmds as i64) {
            Ok(final_value) => {
               let out = &mut conn.parser.wbuf;
               out.reserve(cmds * 24);
               for i in 1..=cmds as i64 {
                  crate::utils::resp::write_integer(out, final_value - (cmds as i64 - i));
               }
            }
            Err("increment or decrement would overflow") => {
               conn.parser.wbuf.reserve(cmds * 24);
               for _ in 0..cmds {
                  match conn.store.incr(key) {
                     Ok(n) => crate::utils::resp::write_integer(&mut conn.parser.wbuf, n),
                     Err(e) => crate::utils::resp::write_err(&mut conn.parser.wbuf, e),
                  }
               }
            }
            Err(e) => {
               let out = &mut conn.parser.wbuf;
               out.reserve(cmds * 32);
               for _ in 0..cmds {
                  crate::utils::resp::write_err(out, e);
               }
            }
         }
      }
      WriteOp::Hset => {
         let mut fields: [(&str, &[u8]); QUEUE_RUN_MAX] = [("", &[]); QUEUE_RUN_MAX];
         for (i, pair) in parts.chunks_exact(2).enumerate() {
            let Some(f) = text(pair[0]) else {
               return run_individually(conn, b"HSET", key, cmds, parts);
            };
            fields[i] = (f, unsafe { part_bytes(pair[1]) });
         }
         match conn.store.hset_bytes_added_flags(key, &fields[..cmds]) {
            Ok(flags) => {
               let out = &mut conn.parser.wbuf;
               out.reserve(flags.len() * 4);
               for added in flags {
                  crate::utils::resp::write_integer(out, added as i64);
               }
            }
            Err(e) => {
               let out = &mut conn.parser.wbuf;
               out.reserve(cmds * 32);
               for _ in 0..cmds {
                  crate::utils::resp::write_err(out, e);
               }
            }
         }
      }
      WriteOp::Sadd => {
         let mut members: [&str; QUEUE_RUN_MAX] = [""; QUEUE_RUN_MAX];
         for (i, &part) in parts.iter().enumerate() {
            let Some(m) = text(part) else {
               return run_individually(conn, b"SADD", key, cmds, parts);
            };
            members[i] = m;
         }
         let out = &mut conn.parser.wbuf;
         if let Err(e) = conn.store.sadd_added_flags_into(key, &members[..cmds], out) {
            out.reserve(cmds * 32);
            for _ in 0..cmds {
               crate::utils::resp::write_err(out, e);
            }
         }
      }
      WriteOp::Pfadd => {
         let mut elements: [&str; QUEUE_RUN_MAX] = [""; QUEUE_RUN_MAX];
         for (i, &part) in parts.iter().enumerate() {
            let Some(m) = text(part) else {
               return run_individually(conn, b"PFADD", key, cmds, parts);
            };
            elements[i] = m;
         }
         match conn.store.pfadd_run(key, &elements[..cmds]) {
            Ok(flags) => {
               let out = &mut conn.parser.wbuf;
               out.reserve(flags.len() * 4);
               for changed in flags {
                  crate::utils::resp::write_integer(out, changed as i64);
               }
            }
            Err(e) => {
               let out = &mut conn.parser.wbuf;
               for _ in 0..cmds {
                  crate::utils::resp::write_err(out, e);
               }
            }
         }
      }
      WriteOp::Zadd => {
         let mut members: [(f64, &str); QUEUE_RUN_MAX] = [(0.0, ""); QUEUE_RUN_MAX];
         for (i, pair) in parts.chunks_exact(2).enumerate() {
            let score = crate::utils::resp::fast_parse_f64_bytes(unsafe { part_bytes(pair[0]) })
               .filter(|s| !s.is_nan());
            let (Some(score), Some(member)) = (score, text(pair[1])) else {
               return run_individually(conn, b"ZADD", key, cmds, parts);
            };
            members[i] = (score, member);
         }
         let out = &mut conn.parser.wbuf;
         if let Err(e) = conn.store.zadd_added_flags_into(key, &members[..cmds], out) {
            out.reserve(cmds * 32);
            for _ in 0..cmds {
               crate::utils::resp::write_err(out, e);
            }
         }
      }
      WriteOp::Geoadd => {
         let mut members: [(f64, &str); QUEUE_RUN_MAX] = [(0.0, ""); QUEUE_RUN_MAX];
         for (i, chunk) in parts.chunks_exact(3).enumerate() {
            let lon = crate::utils::resp::fast_parse_f64_bytes(unsafe { part_bytes(chunk[0]) })
               .filter(|lon| (-180.0..=180.0).contains(lon));
            let lat = crate::utils::resp::fast_parse_f64_bytes(unsafe { part_bytes(chunk[1]) })
               .filter(|lat| (-85.05112878..=85.05112878).contains(lat));
            let (Some(lon), Some(lat), Some(member)) = (lon, lat, text(chunk[2])) else {
               return run_individually(conn, b"GEOADD", key, cmds, parts);
            };
            let hash = crate::storage::geo::geohash_encode(lon, lat);
            members[i] = (f64::from_bits(hash), member);
         }
         let out = &mut conn.parser.wbuf;
         out.reserve(cmds * 4);
         if let Err(e) = conn.store.zadd_added_flags_into(key, &members[..cmds], out) {
            for _ in 0..cmds {
               crate::utils::resp::write_err(out, e);
            }
         }
      }
      WriteOp::Xadd => {
         let mut entries: [(&str, &str, &str); QUEUE_RUN_MAX] = [("", "", ""); QUEUE_RUN_MAX];
         for (i, chunk) in parts.chunks_exact(3).enumerate() {
            let (Some(id), Some(f), Some(v)) = (text(chunk[0]), text(chunk[1]), text(chunk[2]))
            else {
               return run_individually(conn, b"XADD", key, cmds, parts);
            };
            entries[i] = (id, f, v);
         }
         let out = &mut conn.parser.wbuf;
         out.reserve(cmds * 24);
         let start = out.len();
         let (mut replied, mut added) = (0, 0);
         let res = conn.store.xadd_batch(key, cmds, |s, i| {
            if i == 0 {
               // Re-run after losing a creation race.
               out.truncate(start);
               (replied, added) = (0, 0);
            }
            let (id, f, v) = entries[i];
            let result = crate::storage::stream::IdSpec::parse(id)
               .ok_or(crate::storage::stream::ERR_INVALID_ID)
               .and_then(|spec| s.add(spec, &[(f, v)]));
            match result {
               Ok(id) => {
                  id.write_to_resp(out);
                  added += 1;
               }
               Err(e) => crate::utils::resp::write_store_err(out, e),
            }
            replied += 1;
            // Nothing stored: don't leave an empty stream behind.
            if replied == cmds && added == 0 { Err("") } else { Ok(()) }
         });
         if let Err(e) = res {
            for _ in replied..cmds {
               crate::utils::resp::write_store_err(out, e);
            }
         }
      }
      WriteOp::JsonSet => {
         // Each command may name another path, so none can stand for the rest.
         return run_individually(conn, b"JSON.SET", key, cmds, parts);
      }
   }
   if replication {
      conn.store.record_current_value(key);
   }
}

/// A queue command eligible for run coalescing.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum QueueOp {
   PushFront,
   PushBack,
   PopFront,
   PopBack,
}

impl QueueOp {
   #[inline(always)]
   fn parse(cmd: &[u8]) -> Option<QueueOp> {
      match cmd_id(cmd) {
         CmdId::Lpush => Some(QueueOp::PushFront),
         CmdId::Rpush => Some(QueueOp::PushBack),
         _ => None,
      }
   }

   #[inline(always)]
   fn parse_pop(cmd: &[u8]) -> Option<QueueOp> {
      match cmd_id(cmd) {
         CmdId::Lpop => Some(QueueOp::PopFront),
         CmdId::Rpop => Some(QueueOp::PopBack),
         _ => None,
      }
   }

   #[inline(always)]
   fn from_id(id: CmdId) -> Option<QueueOp> {
      match id {
         CmdId::Lpush => Some(QueueOp::PushFront),
         CmdId::Rpush => Some(QueueOp::PushBack),
         CmdId::Lpop => Some(QueueOp::PopFront),
         CmdId::Rpop => Some(QueueOp::PopBack),
         _ => None,
      }
   }

   #[inline(always)]
   fn is_pop(self) -> bool {
      matches!(self, QueueOp::PopFront | QueueOp::PopBack)
   }
}

/// Does the first parsed command open a coalescible run? (Fast pre-filter:
/// exact uppercase 3-arg LPUSH/RPUSH or 2-arg LPOP/RPOP.)
#[inline(always)]
pub(super) fn is_coalescible_queue(raw: &[(*const u8, usize)], id: CmdId) -> bool {
   match id {
      CmdId::Lpush | CmdId::Rpush => raw.len() == 3,
      CmdId::Lpop | CmdId::Rpop => raw.len() == 2,
      _ => false,
   }
}

pub(super) fn dispatch_queue_run(
   conn: &mut Conn<'_>,
   first: &[(*const u8, usize)],
) {
   let first_cmd = unsafe { part_bytes(first[0]) };
   let op =
      QueueOp::from_id(cmd_id(first_cmd)).expect("is_coalescible_queue checked the first command");

   let key_bytes: &[u8] = unsafe { part_bytes(first[1]) };
   let Some(key) = std::str::from_utf8(key_bytes).ok() else {
      crate::utils::resp::write_err(&mut conn.parser.wbuf, "invalid UTF-8 in request");
      return;
   };

   // first aliases parts_raw (overwritten per parse_one): copy the value
   // now; allocate only once a real run forms. Pops read no value.
   let first_value = if op.is_pop() {
      (std::ptr::null(), 0)
   } else {
      first[2]
   };
   let mut parts = [(std::ptr::null::<u8>(), 0usize); QUEUE_RUN_MAX];
   parts[0] = first_value;
   let mut cmds = 1usize;
   let tail_len = if op.is_pop() { 0 } else { 1 };

   let mut prefix_buf = [0u8; 192];
   let mut prefix_len = 0;
   let can_fast = key_bytes.len() + first_cmd.len() + 32 <= prefix_buf.len();
   if can_fast {
      let arity_bytes: &[u8] = if op.is_pop() { b"*2\r\n" } else { b"*3\r\n" };
      prefix_buf[..4].copy_from_slice(arity_bytes);
      prefix_len = 4;

      prefix_buf[prefix_len] = b'$';
      prefix_len += 1;
      let mut num_buf = [0u8; 20];
      let num_str = format_usize_digits(first_cmd.len(), &mut num_buf);
      prefix_buf[prefix_len..prefix_len + num_str.len()].copy_from_slice(num_str);
      prefix_len += num_str.len();
      prefix_buf[prefix_len..prefix_len + 2].copy_from_slice(b"\r\n");
      prefix_len += 2;
      prefix_buf[prefix_len..prefix_len + first_cmd.len()].copy_from_slice(first_cmd);
      prefix_len += first_cmd.len();
      prefix_buf[prefix_len..prefix_len + 2].copy_from_slice(b"\r\n");
      prefix_len += 2;

      prefix_buf[prefix_len] = b'$';
      prefix_len += 1;
      let num_str = format_usize_digits(key_bytes.len(), &mut num_buf);
      prefix_buf[prefix_len..prefix_len + num_str.len()].copy_from_slice(num_str);
      prefix_len += num_str.len();
      prefix_buf[prefix_len..prefix_len + 2].copy_from_slice(b"\r\n");
      prefix_len += 2;
      prefix_buf[prefix_len..prefix_len + key_bytes.len()].copy_from_slice(key_bytes);
      prefix_len += key_bytes.len();
      prefix_buf[prefix_len..prefix_len + 2].copy_from_slice(b"\r\n");
      prefix_len += 2;
   }

   let prefix = &prefix_buf[..prefix_len];
   while cmds < QUEUE_RUN_MAX {
      if can_fast {
         let avail = conn.parser.filled - conn.parser.pos;
         if avail >= prefix_len + tail_len * 4 {
            let buf = unsafe { conn.parser.rbuf.as_ptr().add(conn.parser.pos) };
            if unsafe { std::slice::from_raw_parts(buf, prefix_len) } == prefix {
               if let Some(parsed_len) = try_fast_tail(
                  buf,
                  avail,
                  prefix_len,
                  tail_len,
                  &mut parts[cmds..cmds + tail_len.max(1)],
               ) {
                  conn.parser.pos += parsed_len;
                  cmds += 1;
                  continue;
               }
            }
         }
      }

      let next_start = conn.parser.pos;
      match conn.parser.parse_one() {
         ParseResult::Complete => {
            let raw_ptr = conn.parser.parts_raw.as_ptr();
            let raw_len = conn.parser.parts_raw.len();
            let raw = unsafe { std::slice::from_raw_parts(raw_ptr, raw_len) };
            let cmd = unsafe { part_bytes(raw[0]) };
            let same_shape = match op {
               QueueOp::PushFront | QueueOp::PushBack => {
                  raw.len() == 3 && QueueOp::parse(cmd) == Some(op)
               }
               QueueOp::PopFront | QueueOp::PopBack => {
                  raw.len() == 2 && QueueOp::parse_pop(cmd) == Some(op)
               }
            };
            if !same_shape || unsafe { part_bytes(raw[1]) } != key_bytes {
               let tail = if op.is_pop() { &[] } else { &parts[..cmds] };
               execute_queue_run(conn, key, op, cmds, tail);
               conn.parser.pos = next_start;
               return;
            }
            if !op.is_pop() {
               parts[cmds] = raw[2];
            }
            cmds += 1;
         }
         ParseResult::Incomplete => break,
         ParseResult::Error => {
            let tail = if op.is_pop() { &[] } else { &parts[..cmds] };
            return execute_queue_run(conn, key, op, cmds, tail);
         }
      }
   }

   let tail = if op.is_pop() { &[] } else { &parts[..cmds] };
   execute_queue_run(conn, key, op, cmds, tail);
}

/// Run one coalesced batch.
pub(super) fn execute_queue_run(
   conn: &mut Conn<'_>,
   key: &str,
   op: QueueOp,
   cmds: usize,
   parts: &[(*const u8, usize)],
) {
   let store = conn.store;
   let _write_epoch = store.data.write_epoch();

   match op {
      QueueOp::PushFront | QueueOp::PushBack => {
         let front = op == QueueOp::PushFront;
         let mut values: smallvec::SmallVec<[&str; 64]> = smallvec::SmallVec::new();
         for &part in parts {
            let Some(v) = text(part) else {
               let name: &[u8] = if front { b"LPUSH" } else { b"RPUSH" };
               return run_individually(conn, name, key, cmds, parts);
            };
            values.push(v);
         }
         let out = &mut conn.parser.wbuf;
         let result = if front {
            store.lpush(key, &values)
         } else {
            store.rpush(key, &values)
         };
         match result {
            Ok(final_len) => {
               let start = final_len.saturating_sub(values.len());
               for i in 0..values.len() {
                  crate::utils::resp::write_integer(out, (start + i + 1) as i64);
               }
            }
            Err(_) => {
               for _ in &values {
                  crate::utils::resp::write_wrong_type(out);
               }
            }
         }
      }
      QueueOp::PopFront | QueueOp::PopBack => {
         let out = &mut conn.parser.wbuf;
         match store.pop_many_to_buf(key, cmds, op == QueueOp::PopBack, out) {
            Ok(n) => {
               for _ in n..cmds {
                  out.extend_from_slice(b"$-1\r\n");
               }
            }
            Err(_) => {
               for _ in 0..cmds {
                  crate::utils::resp::write_wrong_type(out);
               }
            }
         }
      }
   }

   if conn.store.has_replication() {
      conn.store.record_current_value(key);
   }
}
