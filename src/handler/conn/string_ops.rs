//! The common commands on one string or one deadline. Each frame becomes an `Op`; a run of
//! them, of any mix, has all its keys hashed and prefetched before the first one runs.

use super::*;
use crate::storage::string::{SetCond, parse_i64_bytes};
use crate::storage::value::{
   approx_now_ms, expiry_from_ms, expiry_from_ms_signed, expiry_from_secs, expiry_from_secs_signed,
   expiry_from_unix_secs,
};
use crate::utils::resp;

const RUN: usize = 64;

impl CmdId {
   #[inline(always)]
   pub(super) fn is_string_op(self) -> bool {
      matches!(
         self,
         CmdId::Set
            | CmdId::Setnx
            | CmdId::Setex
            | CmdId::Psetex
            | CmdId::Getset
            | CmdId::Incr
            | CmdId::Decr
            | CmdId::Incrby
            | CmdId::Decrby
            | CmdId::Expire
            | CmdId::Pexpire
            | CmdId::Append
            | CmdId::Setrange
            | CmdId::Getrange
      )
   }
}

#[derive(Clone, Copy)]
enum Action<'a> {
   Set {
      expires_ms: u64,
   },
   /// `SETNX` answers with a number, `SET .. NX` with `OK` or nil.
   SetNx {
      expires_ms: u64,
      number: bool,
   },
   SetIf {
      expires_ms: u64,
      cond: SetCond<'a>,
      keep_ttl: bool,
      get: bool,
   },
   Getset,
   Add(i64),
   ExpireAt(u64),
   Append,
   Setrange(usize),
   Getrange(i64, i64),
}

#[derive(Clone, Copy)]
struct Op<'a> {
   key: &'a [u8],
   value: &'a [u8],
   action: Action<'a>,
   /// Where the frame begins in the read buffer.
   start: usize,
}

impl AsRef<[u8]> for Op<'_> {
   #[inline(always)]
   fn as_ref(&self) -> &[u8] {
      self.key
   }
}

/// The options of `SET`.
#[inline(always)]
fn set_action<'a>(mut options: &[(*const u8, usize)]) -> Option<Action<'a>> {
   let (mut cond, mut expires_ms) = (SetCond::Always, 0);
   let (mut keep_ttl, mut get) = (false, false);
   while let [option, rest @ ..] = options {
      options = rest;
      let option = unsafe { part_bytes(*option) };
      let &[a, b] = option else {
         match option.len() {
            3 if option.eq_ignore_ascii_case(b"GET") => get = true,
            7 if option.eq_ignore_ascii_case(b"KEEPTTL") => keep_ttl = true,
            4 if cond == SetCond::Always && option[..2].eq_ignore_ascii_case(b"IF") => {
               let [operand, rest @ ..] = options else {
                  return None;
               };
               options = rest;
               // SAFETY: as for the key in `decode`.
               let operand = unsafe { part_bytes(*operand) };
               cond = match [option[2] | 0x20, option[3] | 0x20] {
                  [b'e', b'q'] => SetCond::IfEq(operand),
                  [b'n', b'e'] => SetCond::IfNe(operand),
                  _ => return None,
               };
            }
            4 if expires_ms == 0 && option[1..].eq_ignore_ascii_case(b"XAT") => {
               let [time, rest @ ..] = options else {
                  return None;
               };
               options = rest;
               let time = positive(*time)?;
               let deadline = match option[0] | 0x20 {
                  b'e' => expiry_from_unix_secs(time)?,
                  b'p' => time,
                  _ => return None,
               };
               // One in the past is rare, and left to the other path.
               let valid = approx_now_ms() + 1..=i64::MAX as u64;
               expires_ms = Some(deadline).filter(|at| valid.contains(at))?;
            }
            _ => return None,
         }
         continue;
      };
      match (&[a | 0x20, b | 0x20], options) {
         (b"nx", _) if matches!(cond, SetCond::Always | SetCond::Nx) => cond = SetCond::Nx,
         (b"xx", _) if matches!(cond, SetCond::Always | SetCond::Xx) => cond = SetCond::Xx,
         (unit @ (b"ex" | b"px"), [time, rest @ ..]) if expires_ms == 0 => {
            options = rest;
            let time = positive(*time)?;
            expires_ms = if unit == b"ex" {
               expiry_from_secs(time)
            } else {
               expiry_from_ms(time)
            }?;
         }
         _ => return None,
      }
   }
   Some(match cond {
      _ if keep_ttl && expires_ms != 0 => return None,
      SetCond::Always if !keep_ttl && !get => Action::Set { expires_ms },
      SetCond::Nx if !keep_ttl && !get => Action::SetNx {
         expires_ms,
         number: false,
      },
      _ => Action::SetIf {
         expires_ms,
         cond,
         keep_ttl,
         get,
      },
   })
}

#[inline(always)]
fn int(part: (*const u8, usize)) -> Option<i64> {
   parse_i64_bytes(unsafe { part_bytes(part) })
}

#[inline(always)]
fn positive(part: (*const u8, usize)) -> Option<u64> {
   int(part).filter(|&n| n > 0).map(|n| n as u64)
}

/// `None` for everything that needs another path, such as each frame that ends in an error
/// for its arguments.
#[inline(always)]
fn decode<'a>(id: CmdId, raw: &[(*const u8, usize)], start: usize) -> Option<Op<'a>> {
   let (key, args) = match raw {
      [_, key, args @ ..] => (*key, args),
      _ => return None,
   };
   let mut value = (key.0, 0);
   let action = match (id, args) {
      (CmdId::Set, [v, options @ ..]) if !options.is_empty() => {
         value = *v;
         set_action(options)?
      }
      (CmdId::Setnx, [v]) => {
         value = *v;
         Action::SetNx {
            expires_ms: 0,
            number: true,
         }
      }
      (CmdId::Setex, [secs, v]) => {
         value = *v;
         Action::Set {
            expires_ms: expiry_from_secs(positive(*secs)?)?,
         }
      }
      (CmdId::Psetex, [ms, v]) => {
         value = *v;
         Action::Set {
            expires_ms: expiry_from_ms(positive(*ms)?)?,
         }
      }
      (CmdId::Getset, [v]) => {
         value = *v;
         Action::Getset
      }
      (CmdId::Incr, []) => Action::Add(1),
      (CmdId::Decr, []) => Action::Add(-1),
      (CmdId::Incrby, [by]) => Action::Add(int(*by)?),
      (CmdId::Decrby, [by]) => Action::Add(int(*by)?.checked_neg()?),
      // A deadline in the past deletes the key.
      (CmdId::Expire, [secs]) => {
         Action::ExpireAt(expiry_from_secs_signed(positive(*secs)? as i64)?)
      }
      (CmdId::Pexpire, [ms]) => Action::ExpireAt(expiry_from_ms_signed(positive(*ms)? as i64)?),
      (CmdId::Append, [v]) => {
         value = *v;
         Action::Append
      }
      (CmdId::Setrange, [offset, v]) => {
         value = *v;
         Action::Setrange(usize::try_from(int(*offset)?).ok()?)
      }
      (CmdId::Getrange, [from, to]) => Action::Getrange(int(*from)?, int(*to)?),
      _ => return None,
   };
   // SAFETY: frames stay in the read buffer until the run is answered.
   let (key, value) = unsafe { (part_bytes(key), part_bytes(value)) };
   Some(Op {
      key,
      value,
      action,
      start,
   })
}

/// Runs one command. `false`: nothing was done, and it needs another path.
#[inline]
pub(super) fn dispatch_string_op(
   conn: &mut Conn<'_>,
   id: CmdId,
   raw: &[(*const u8, usize)],
) -> bool {
   let Some(op) = decode(id, raw, 0) else {
      return false;
   };
   let (hash, entry) = conn.hint_for(raw[1]);
   let hash = hash.unwrap_or_else(|| conn.store.data.locate_bytes(op.key).0);
   let logs = conn.store.has_replication();
   run(
      conn.store,
      &op,
      hash,
      entry,
      logs,
      &customhash::pin(),
      &mut conn.parser.wbuf,
   );
   true
}

/// The command of the next buffered frame, if it can be part of a run. Its few arguments
/// also mean that the parser saves no progress on a frame that has not fully arrived.
#[inline(always)]
pub(super) fn next_string_op(parser: &crate::utils::parser::RespParser) -> Option<CmdId> {
   match &parser.rbuf[parser.pos..parser.filled] {
      [
         b'*',
         b'2'..=b'6',
         b'\r',
         b'\n',
         b'$',
         len @ b'3'..=b'8',
         b'\r',
         b'\n',
         rest @ ..,
      ] => {
         let name = rest.get(..usize::from(len - b'0'))?;
         Some(cmd_id(name)).filter(|id| id.is_string_op())
      }
      _ => None,
   }
}

/// Runs `raw` and the string commands behind it. `false`: as for `dispatch_string_op`.
pub(super) fn dispatch_string_run<const CLUSTER: bool>(
   conn: &mut Conn<'_>,
   id: CmdId,
   raw: &[(*const u8, usize)],
   pin: &customhash::Guard,
) -> bool {
   if next_string_op(&conn.parser).is_none() {
      note_run_key(conn, raw);
      return dispatch_string_op(conn, id, raw);
   }
   let Some(first) = decode(id, raw, 0) else {
      return false;
   };
   let first_reads = id == CmdId::Getrange;
   let mut ops = smallvec::SmallVec::<[Op<'_>; RUN]>::new();
   ops.push(first);
   while ops.len() < RUN
      && let Some(id) = next_string_op(&conn.parser)
   {
      let start = conn.parser.pos;
      if !matches!(conn.parser.parse_one(), ParseResult::Complete) {
         conn.parser.pos = start;
         break;
      }
      let Some(op) = decode(id, &conn.parser.parts_raw, start) else {
         conn.parser.pos = start;
         break;
      };
      // A run that was let in as reads must stay one.
      if CLUSTER && (first_reads && id != CmdId::Getrange || !conn.serves(op.key)) {
         conn.parser.pos = start;
         break;
      }
      // Increments of one key are cheaper as a single one.
      if !CLUSTER
         && id == CmdId::Incr
         && let [_, .., last] = &ops[..]
         && matches!(last.action, Action::Add(1))
         && last.key == op.key
      {
         conn.parser.pos = last.start;
         ops.pop();
         break;
      }
      ops.push(op);
   }

   let store = conn.store;
   let count = ops.len();
   let mut hashes = [0u64; RUN];
   let mut tables = [std::ptr::null(); RUN];
   let mut entries = [std::ptr::null(); RUN];
   store.prefetch_slots_write(&ops, &mut hashes[..count], &mut tables[..count]);
   store.probe_and_prefetch_entries_write(
      &tables[..count],
      &hashes[..count],
      &mut entries[..count],
   );
   let logs = store.has_replication();
   if store.tracks_use() {
      store.note_use_of(&hashes[..count]);
   }
   let _epoch = (!logs && !store.limits_memory()).then(|| store.data.write_epoch());
   for (i, op) in ops.iter().enumerate() {
      // The full path decides about each command that finds no room.
      if i > 0 && store.at_key_capacity() {
         conn.parser.pos = op.start;
         break;
      }
      run(
         store,
         op,
         hashes[i],
         entries[i],
         logs,
         pin,
         &mut conn.parser.wbuf,
      );
   }
   true
}

/// `entry` is null or was probed for the key under `pin`.
#[inline(always)]
fn run(
   store: &Store,
   op: &Op<'_>,
   hash: u64,
   entry: *const (),
   logs: bool,
   pin: &customhash::Guard,
   out: &mut Vec<u8>,
) {
   let &Op { key, value, .. } = op;
   let changed = match op.action {
      Action::Set { expires_ms } => {
         store.set_string_auto_bytes_pinned(key, Some(hash), entry, value, expires_ms, pin);
         resp::write_ok(out);
         true
      }
      Action::SetNx { expires_ms, number } => {
         let stored = store.set_nx_at(key, hash, entry, value, expires_ms, pin);
         match (number, stored) {
            (true, _) => resp::write_boolean(out, stored),
            (false, true) => resp::write_ok(out),
            (false, false) => resp::write_nil(out),
         }
         stored
      }
      Action::SetIf {
         expires_ms,
         cond,
         keep_ttl,
         get,
      } => {
         let set = store.set_if_at(key, hash, entry, value, expires_ms, keep_ttl, get, cond);
         crate::commands::string::write_set_if(out, get, set)
      }
      Action::Getset => match store.getset_to_buf(key, hash, entry, value, out) {
         Ok(()) => true,
         Err(_) => {
            resp::write_wrong_type(out);
            false
         }
      },
      Action::Add(by) => write_result(out, store.add_at(key, hash, entry, by)),
      Action::ExpireAt(at) => {
         let found = store.expire_at(key, hash, entry, at);
         resp::write_boolean(out, found);
         found
      }
      Action::Append => write_result(
         out,
         store.append_at(key, hash, entry, value).map(|n| n as i64),
      ),
      Action::Setrange(offset) => {
         let len = store.setrange_at(key, hash, entry, offset, value);
         write_result(out, len.map(|n| n as i64))
      }
      Action::Getrange(from, to) => {
         if store
            .getrange_at(key, hash, entry, from, to, pin, out)
            .is_err()
         {
            resp::write_wrong_type(out);
         }
         false
      }
   };
   if changed && logs {
      store.record_current_value_bytes(key);
   }
}

#[inline(always)]
fn write_result(out: &mut Vec<u8>, result: Result<i64, &'static str>) -> bool {
   match result {
      Ok(n) => resp::write_integer(out, n),
      Err(e) => resp::write_store_err(out, e),
   }
   result.is_ok()
}
