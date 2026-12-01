//! Runs of the same single-key read, answered like a GET batch: hash and
//! prefetch every key first, then read the entries found.

use super::*;
use crate::commands::{connection, hash, keys, list, set, string, zset};
use crate::storage::value::StoreValue;
use crate::utils::resp;

const RUN: usize = 64;

impl CmdId {
   /// Frame length of the commands a run can hold.
   #[inline(always)]
   pub(super) fn read_run_arity(self) -> usize {
      match self {
         CmdId::Exists
         | CmdId::Ttl
         | CmdId::Pttl
         | CmdId::Type
         | CmdId::Strlen
         | CmdId::Hlen
         | CmdId::Llen
         | CmdId::Scard
         | CmdId::Zcard => 2,
         CmdId::Hget | CmdId::Hexists | CmdId::Sismember | CmdId::Zscore => 3,
         _ => usize::MAX,
      }
   }
}

/// `raw` is a complete frame of `id.read_run_arity()` parts.
#[inline]
pub(super) fn dispatch_read_run(
   conn: &mut Conn<'_>,
   id: CmdId,
   raw: &[(*const u8, usize)],
   pin: &customhash::Guard,
) {
   if next_is_same_command(conn, raw) {
      return dispatch_batch(conn, id, raw, pin);
   }
   let out = &mut conn.parser.wbuf;
   let Some(key) = part_str(out, raw[1]) else {
      return;
   };
   let arg = match raw.get(2) {
      Some(&arg) => match part_str(out, arg) {
         Some(arg) => arg,
         None => return,
      },
      None => "",
   };
   answer_by_key(conn.store, id, key, arg, out);
}

/// Whether the next buffered frame has this one's name and argument count.
#[inline(always)]
fn next_is_same_command(conn: &Conn<'_>, raw: &[(*const u8, usize)]) -> bool {
   let p = &conn.parser;
   let cmd = unsafe { part_bytes(raw[0]) };
   // Every run command's name has fewer than ten letters.
   matches!(&p.rbuf[p.pos..p.filled],
      [b'*', argc, b'\r', b'\n', b'$', len, b'\r', b'\n', rest @ ..]
         if *argc == b'0' + raw.len() as u8
            && *len == b'0' + cmd.len() as u8
            && rest.len() > cmd.len()
            && rest[..cmd.len()].eq_ignore_ascii_case(cmd))
}

#[inline(never)]
fn dispatch_batch(
   conn: &mut Conn<'_>,
   id: CmdId,
   raw: &[(*const u8, usize)],
   pin: &customhash::Guard,
) {
   let arity = raw.len();
   // SAFETY: frames stay in the read buffer until the run is answered.
   let part = |i: usize, raw: &[(*const u8, usize)]| unsafe { part_bytes(raw[i]) };
   // A missing argument still points into the buffer: comparing empty slices at
   // a dangling address stalls libc's masked `bcmp` for hundreds of cycles.
   let arg = |raw: &[(*const u8, usize)]| {
      if raw.len() > 2 {
         part(2, raw)
      } else {
         &part(1, raw)[..0]
      }
   };
   let mut keys: [&[u8]; RUN] = [&[]; RUN];
   let mut args: [&[u8]; RUN] = [&[]; RUN];
   (keys[0], args[0]) = (part(1, raw), arg(raw));
   let mut count = 1;
   while count < RUN && conn.parser.pos < conn.parser.filled {
      let start = conn.parser.pos;
      match conn.parser.parse_one() {
         ParseResult::Complete => {
            let next = &conn.parser.parts_raw;
            if next.len() != arity || cmd_id(part(0, next)) != id {
               conn.parser.pos = start;
               break;
            }
            (keys[count], args[count]) = (part(1, next), arg(next));
            count += 1;
         }
         ParseResult::Incomplete => break,
         ParseResult::Error => {
            conn.parser.pos = start;
            break;
         }
      }
   }

   let store = conn.store;
   let out = &mut conn.parser.wbuf;
   let mut hashes = [0u64; RUN];
   let mut entries = [std::ptr::null(); RUN];
   if count > 1 {
      let mut tables = [std::ptr::null(); RUN];
      store.prefetch_slots(&keys[..count], &mut hashes[..count], &mut tables[..count]);
      store.probe_and_prefetch_entries(&tables[..count], &hashes[..count], &mut entries[..count]);
   }
   let mut i = 0;
   while i < count {
      let same = |n: usize| keys[n] == keys[i] && args[n] == args[i];
      let end = (i + 1..count).find(|&n| !same(n)).unwrap_or(count);
      let start = out.len();
      match (std::str::from_utf8(keys[i]), std::str::from_utf8(args[i])) {
         (Ok(key), Ok(arg)) => {
            let found = Found {
               hash: hashes[i],
               entry: entries[i],
               pin,
            };
            if !answer(store, id, key, arg, found, out) {
               answer_by_key(store, id, key, arg, out);
            }
         }
         _ => resp::write_err(out, "invalid UTF-8 in request"),
      }
      resp::repeat_reply(out, start, end - i);
      i = end;
   }
}

struct Found<'a> {
   hash: u64,
   entry: *const (),
   pin: &'a customhash::Guard,
}

/// From the probed entry; false when it does not hold `key` any more (or never did).
#[inline(always)]
fn answer(
   store: &Store,
   id: CmdId,
   key: &str,
   arg: &str,
   found: Found<'_>,
   out: &mut Vec<u8>,
) -> bool {
   let Found { hash, entry, pin } = found;
   if entry.is_null() {
      return false;
   }
   let name = key.as_bytes();
   // SAFETY: probed under `pin`; the closures read only the value's own bytes.
   let peeked = unsafe {
      match id {
         CmdId::Exists => store
            .data
            .peek_entry(name, hash, entry, pin, StoreValue::peek_exists)
            .map(|live| resp::write_boolean(out, live)),
         CmdId::Type => store
            .data
            .peek_entry(name, hash, entry, pin, StoreValue::peek_type)
            .map(|name| resp::write_simple(out, name)),
         CmdId::Ttl | CmdId::Pttl => store
            .data
            .peek_entry(name, hash, entry, pin, |e| Some(e.ttl_value_ms()))
            .map(|ms| {
               let reply = if id == CmdId::Ttl {
                  keys::ttl_seconds(ms)
               } else {
                  ms
               };
               resp::write_integer(out, reply)
            }),
         CmdId::Strlen => store
            .data
            .peek_entry(name, hash, entry, pin, |e| Some(e.strlen()))
            .map(|len| write_len(out, len)),
         _ => None,
      }
   };
   if peeked.is_some() {
      return true;
   }
   let Some(v) = (unsafe { store.data.read_entry(name, hash, entry, pin) }) else {
      return false;
   };
   let live = !v.is_expired();
   match id {
      CmdId::Hlen => write_len(out, part_of(live, v.value.as_hash(), 0, |h| h.len())),
      CmdId::Llen => write_len(out, part_of(live, v.value.as_list(), 0, |l| l.len())),
      CmdId::Scard => write_len(out, part_of(live, v.value.as_set(), 0, |s| s.len())),
      CmdId::Zcard => write_len(out, part_of(live, v.value.as_zset(), 0, |z| z.len())),
      CmdId::Hexists => write_bool(
         out,
         part_of(live, v.value.as_hash(), false, |h| h.contains_key(arg)),
      ),
      CmdId::Sismember => write_bool(
         out,
         part_of(live, v.value.as_set(), false, |s| s.contains(arg)),
      ),
      CmdId::Zscore => match part_of(live, v.value.as_zset(), None, |z| z.get_score(arg)) {
         Ok(Some(score)) => resp::write_float(out, score),
         Ok(None) => resp::write_nil(out),
         Err(_) => resp::write_wrong_type(out),
      },
      CmdId::Hget => match (live, v.value.as_hash()) {
         (false, _) => resp::write_nil(out),
         (true, None) => resp::write_wrong_type(out),
         (true, Some(h)) => match h.get(arg) {
            Some(value) => value.write_resp(out),
            None => resp::write_nil(out),
         },
      },
      CmdId::Exists | CmdId::Type if v.is_expired_precise() || v.value.is_drained_collection() => {
         if id == CmdId::Exists {
            resp::write_boolean(out, false)
         } else {
            resp::write_simple(out, "none")
         }
      }
      CmdId::Exists => resp::write_boolean(out, true),
      CmdId::Type => resp::write_simple(out, v.value.type_name()),
      _ => return false,
   }
   true
}

/// The way the text path answers: look the key up again.
fn answer_by_key(store: &Store, id: CmdId, key: &str, arg: &str, out: &mut Vec<u8>) {
   let (one, two) = (&["", key][..], &["", key, arg][..]);
   match id {
      CmdId::Exists => keys::exists_check(one, store, out),
      CmdId::Ttl => keys::ttl_check(one, store, out),
      CmdId::Pttl => keys::pttl_check(one, store, out),
      CmdId::Type => connection::type_of(one, store, out),
      CmdId::Strlen => string::strlen(one, store, out),
      CmdId::Hlen => hash::hlen(one, store, out),
      CmdId::Llen => list::llen(one, store, out),
      CmdId::Scard => set::scard(one, store, out),
      CmdId::Zcard => zset::zcard(one, store, out),
      CmdId::Hget => hash::hget(two, store, out),
      CmdId::Hexists => hash::hexists(two, store, out),
      CmdId::Sismember => set::sismember(two, store, out),
      CmdId::Zscore => zset::zscore(two, store, out),
      _ => unreachable!("not a run command"),
   }
}

/// `f` of the collection, `default` for an expired key, `Err` for another type.
#[inline(always)]
fn part_of<T, R>(
   live: bool,
   part: Option<&T>,
   default: R,
   f: impl FnOnce(&T) -> R,
) -> Result<R, &'static str> {
   if !live {
      Ok(default)
   } else {
      part.map(f).ok_or("WRONGTYPE")
   }
}

#[inline(always)]
fn write_len(out: &mut Vec<u8>, len: Result<usize, &'static str>) {
   match len {
      Ok(n) => resp::write_integer(out, n as i64),
      Err(_) => resp::write_wrong_type(out),
   }
}

#[inline(always)]
fn write_bool(out: &mut Vec<u8>, yes: Result<bool, &'static str>) {
   match yes {
      Ok(yes) => resp::write_boolean(out, yes),
      Err(_) => resp::write_wrong_type(out),
   }
}
