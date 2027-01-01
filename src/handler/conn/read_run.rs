//! Runs of single-key commands, answered like a GET batch: hash and
//! prefetch every key first, then read the entries found.

use super::*;
use crate::commands::{connection, hash, json, keys, list, set, string, zset};
use crate::storage::hash::{write_hash, write_hash_values};
use crate::storage::json::write_path;
use crate::storage::list::{write_at, write_range};
use crate::storage::set::write_members;
use crate::storage::value::StoreValue;
use crate::utils::resp;
use smallvec::SmallVec;

const RUN: usize = 64;
/// The arguments after the keys that a run may have in all.
const ARGS: usize = 2 * RUN;
/// Shorter runs lock each entry, so that they do not hold up writers.
const EPOCH_MIN: usize = 32;
pub(super) const MIXED_MIN_BYTES: usize = 1024;

impl CmdId {
   /// Bounded scalar replies, with at most two arguments after the key.
   /// Pushes and pops keep their existing wakeup and coalescing paths.
   #[inline]
   fn fits_mixed(self, parts: usize) -> bool {
      match self {
         CmdId::Hset | CmdId::Hsetnx | CmdId::Hincrby | CmdId::Lset => parts == 4,
         CmdId::Hdel | CmdId::Sadd | CmdId::Srem => parts == 3,
         CmdId::Hgetall | CmdId::Smembers | CmdId::Hmget | CmdId::Lrange | CmdId::JsonGet => false,
         _ => parts <= 3 && self.fits_read_run(parts),
      }
   }

   /// Whether a run can hold the command, of `parts` parts.
   #[inline(always)]
   pub(super) fn fits_read_run(self, parts: usize) -> bool {
      match self {
         CmdId::Exists
         | CmdId::Ttl
         | CmdId::Pttl
         | CmdId::Type
         | CmdId::Strlen
         | CmdId::Hlen
         | CmdId::Llen
         | CmdId::Scard
         | CmdId::Zcard
         | CmdId::Hgetall
         | CmdId::Smembers => parts == 2,
         CmdId::Hget
         | CmdId::Hexists
         | CmdId::Sismember
         | CmdId::Zscore
         | CmdId::Zrank
         | CmdId::Zrevrank
         | CmdId::Lindex => parts == 3,
         CmdId::JsonGet => parts == 3,
         CmdId::Lrange => parts == 4,
         CmdId::Hmget => (3..=34).contains(&parts),
         _ => false,
      }
   }
}

/// Look ahead without consuming the next frame. Identical commands have
/// their own runs, including a shortcut for repeated reads of the same key.
#[inline]
pub(super) fn starts_mixed(id: CmdId, parts: usize, next: &[u8]) -> bool {
   // Avoid building a batch for short pipelines. A typical run of 32
   // single-key frames has about a KiB left after its first command.
   if next.len() < MIXED_MIN_BYTES || !id.fits_mixed(parts) {
      return false;
   }
   let [
      b'*',
      argc @ b'2'..=b'4',
      b'\r',
      b'\n',
      b'$',
      len @ b'3'..=b'9',
      b'\r',
      b'\n',
      rest @ ..,
   ] = next
   else {
      return false;
   };
   let Some(name) = rest.get(..usize::from(len - b'0')) else {
      return false;
   };
   let other = cmd_id(name);
   other != id && other.fits_mixed(usize::from(argc - b'0'))
}

/// The first command is admitted. Only lookups run ahead, never commands.
/// A primary with a log can batch reads but must stop before any write.
#[inline(never)]
pub(super) fn dispatch_mixed(
   conn: &mut Conn<'_>,
   first: CmdId,
   raw: &[(*const u8, usize)],
   read_only: &mut bool,
   pin: &customhash::Guard,
   can_write: bool,
) {
   const LIMIT: usize = 32;
   struct Command<'a> {
      id: CmdId,
      args: [&'a str; 2],
      argc: u8,
      end: usize,
   }
   let mut keys: [&[u8]; LIMIT] = [&[]; LIMIT];
   let mut commands = SmallVec::<[Command<'_>; LIMIT]>::new();
   let mut writes = false;
   let most = flush_at(conn);
   let (mut id, mut frame) = (first, raw);
   loop {
      // Copy the descriptors before parse_one reuses parts_raw. The bytes
      // themselves stay in the read buffer through the last reply.
      keys[commands.len()] = unsafe { part_bytes(frame[1]) };
      let mut args = [""; 2];
      for (arg, &part) in args.iter_mut().zip(&frame[2..]) {
         *arg = part_key(part);
      }
      writes |= id.is_collection_write(frame.len());
      commands.push(Command {
         id,
         args,
         argc: (frame.len() - 2) as u8,
         end: conn.parser.pos,
      });
      if commands.len() == LIMIT
         || !matches!(
            conn.parser.peek_remaining(4),
            [b'*', b'2'..=b'4', b'\r', b'\n']
         )
      {
         break;
      }
      let start = conn.parser.pos;
      match conn.parser.parse_one() {
         ParseResult::Complete => {
            frame = &conn.parser.parts_raw;
            id = cmd_id(unsafe { part_bytes(frame[0]) });
            if !id.fits_mixed(frame.len())
               || !can_write && id.is_collection_write(frame.len())
               || conn.store.cluster.enabled && !conn.serves(unsafe { part_bytes(frame[1]) })
            {
               conn.parser.rewind(start);
               break;
            }
         }
         ParseResult::Incomplete => break,
         ParseResult::Error => {
            conn.parser.rewind(start);
            break;
         }
      }
   }

   let store = conn.store;
   let count = commands.len();
   let keys = &keys[..count];
   let mut hashes = [0; LIMIT];
   let mut tables = [std::ptr::null(); LIMIT];
   let mut entries = [std::ptr::null(); LIMIT];
   *read_only &= !writes;
   let mut epoch = (*read_only && count >= EPOCH_MIN)
      .then(|| store.data.try_read_epoch())
      .flatten();
   store.prefetch_slots(keys, &mut hashes[..count], &mut tables[..count]);
   store.probe_and_prefetch_entries(&tables[..count], &hashes[..count], &mut entries[..count]);
   let _writer = writes.then(|| store.data.write_epoch());
   for (i, cmd) in commands.iter().enumerate() {
      let key = crate::storage::key_str(keys[i]);
      let out = &mut conn.parser.wbuf;
      let argc = usize::from(cmd.argc);
      if cmd.id.is_collection_write(argc + 2) {
         let parts = ["", key, cmd.args[0], cmd.args[1]];
         cmd.id.collection_handler()(&parts[..argc + 2], store, out);
      } else {
         if epoch.as_ref().is_some_and(|e| e.writer_waiting()) {
            epoch = None;
         }
         let args = &cmd.args[..argc];
         let found = Found {
            hash: hashes[i],
            entry: entries[i],
            epoch: epoch.as_ref(),
            pin,
         };
         if !answer(store, cmd.id, key, args, found, out) {
            epoch = None;
            answer_by_key(store, cmd.id, key, args, out);
         }
      }
      if i + 1 < count && (out.len() >= most || resp::ReplyCap::overflowed()) {
         conn.parser.rewind(cmd.end);
         break;
      }
   }
}

/// These look at a key without using it; see `note_key_use`.
#[inline]
fn notes_use(id: CmdId) -> bool {
   !matches!(id, CmdId::Ttl | CmdId::Pttl | CmdId::Type)
}

/// `raw` is a complete frame that `id.fits_read_run`.
#[inline]
pub(super) fn dispatch_read_run<const CLUSTER: bool>(
   conn: &mut Conn<'_>,
   id: CmdId,
   raw: &[(*const u8, usize)],
   read_only: bool,
   pin: &customhash::Guard,
) {
   if next_is_same_command(conn, raw) {
      return dispatch_batch(conn, id, raw, read_only, pin, CLUSTER);
   }
   if notes_use(id) {
      note_run_key(conn, raw);
   }
   let out = &mut conn.parser.wbuf;
   let args: SmallVec<[&str; 8]> = raw[2..].iter().map(|&arg| part_key(arg)).collect();
   answer_by_key(conn.store, id, part_key(raw[1]), &args, out);
}

/// Whether the next buffered frame has this one's name and argument count.
#[inline(always)]
pub(super) fn next_is_same_command(conn: &Conn<'_>, raw: &[(*const u8, usize)]) -> bool {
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

/// Keep one copy of the read loop for all argument counts and routing modes.
#[inline(never)]
fn dispatch_batch(
   conn: &mut Conn<'_>,
   id: CmdId,
   raw: &[(*const u8, usize)],
   read_only: bool,
   pin: &customhash::Guard,
   cluster: bool,
) {
   // SAFETY: frames stay in the read buffer until the run is answered.
   let bytes = |part| unsafe { part_bytes(part) };
   let mut keys: [&[u8]; RUN] = [&[]; RUN];
   // It stays on the stack, and is not cleared for a run that is shorter.
   let mut args: SmallVec<[&str; ARGS]> = SmallVec::new();
   // Where the frame of each command ends.
   let mut ends = [0; RUN];
   let mut count = 0;
   let argc = raw.len() - 2;
   let most = ARGS.checked_div(argc).map_or(RUN, |most| most.min(RUN));
   let mut frame = raw;
   loop {
      keys[count] = bytes(frame[1]);
      match argc {
         0 => {}
         1 => args.push(part_key(frame[2])),
         _ => args.extend(frame[2..].iter().map(|&arg| part_key(arg))),
      }
      ends[count] = conn.parser.pos;
      count += 1;
      if count == most || conn.parser.pos >= conn.parser.filled {
         break;
      }
      let start = conn.parser.pos;
      match conn.parser.parse_one() {
         ParseResult::Complete => {
            frame = &conn.parser.parts_raw;
            if frame.len() != argc + 2
               || cmd_id(bytes(frame[0])) != id
               || cluster && !conn.serves(bytes(frame[1]))
            {
               conn.parser.pos = start;
               break;
            }
         }
         ParseResult::Incomplete => break,
         ParseResult::Error => {
            conn.parser.pos = start;
            break;
         }
      }
   }
   let (keys, args) = (&keys[..count], &args[..count * argc]);

   let store = conn.store;
   let most = flush_at(conn);
   let mut epoch = (read_only && count >= EPOCH_MIN)
      .then(|| store.data.try_read_epoch())
      .flatten();
   let out = &mut conn.parser.wbuf;
   let mut hashes = [0u64; RUN];
   let mut entries = [std::ptr::null(); RUN];
   if count > 1 {
      let mut tables = [std::ptr::null(); RUN];
      store.prefetch_slots(keys, &mut hashes[..count], &mut tables[..count]);
      store.probe_and_prefetch_entries(&tables[..count], &hashes[..count], &mut entries[..count]);
      if store.tracks_use() && notes_use(id) {
         store.note_use_of(&hashes[..count]);
      }
   } else if store.tracks_use() && notes_use(id) {
      store.note_use(keys[0]);
   }
   let args_of = |n: usize| &args[n * argc..][..argc];
   let mut i = 0;
   while i < count {
      // Long replies go out between commands, where the output limit holds.
      if i != 0 && (out.len() >= most || resp::ReplyCap::overflowed()) {
         return conn.parser.rewind(ends[i - 1]);
      }
      if epoch.as_ref().is_some_and(|epoch| epoch.writer_waiting()) {
         epoch = None;
      }
      let key = crate::storage::key_str(keys[i]);
      let args = args_of(i);
      let start = out.len();
      let found = Found {
         hash: hashes[i],
         entry: entries[i],
         epoch: epoch.as_ref(),
         pin,
      };
      if !answer(store, id, key, args, found, out) {
         // Looking an expired key up may remove it, which waits for the epoch.
         epoch = None;
         answer_by_key(store, id, key, args, out);
      }
      let same = |n: usize| {
         keys[n] == keys[i]
            && match argc {
               0 => true,
               1 => args_of(n)[0] == args[0],
               _ => args_of(n) == args,
            }
      };
      let mut end = (i + 1..count).find(|&n| !same(n)).unwrap_or(count);
      if (out.len() - start).saturating_mul(end - i) > most {
         end = i + 1;
      }
      resp::repeat_reply(out, start, end - i);
      i = end;
   }
}

struct Found<'a> {
   hash: u64,
   entry: *const (),
   epoch: Option<&'a customhash::ReadEpochGuard<'a>>,
   pin: &'a customhash::Guard,
}

/// From the probed entry; false when it does not hold `key` any more (or never did).
#[inline(always)]
fn answer(
   store: &Store,
   id: CmdId,
   key: &str,
   args: &[&str],
   found: Found<'_>,
   out: &mut Vec<u8>,
) -> bool {
   let Found {
      hash,
      entry,
      epoch,
      pin,
   } = found;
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
   let locked;
   // SAFETY: probed under `pin`, and under `epoch` when there is one.
   let v: &StoreValue = match epoch {
      Some(epoch) => {
         let Some(v) = (unsafe { store.data.read_in_epoch(name, hash, entry, epoch) }) else {
            return false;
         };
         v
      }
      None => {
         locked = unsafe { store.data.read_entry(name, hash, entry, pin) };
         let Some(v) = &locked else {
            return false;
         };
         v
      }
   };
   let live = !v.is_expired();
   let arg = args.first().copied().unwrap_or_default();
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
      CmdId::Zrank | CmdId::Zrevrank => {
         let rank = part_of(live, v.value.as_zset(), None, |z| match id {
            CmdId::Zrank => z.rank(arg),
            _ => z.rev_rank(arg),
         });
         match rank {
            Ok(Some(rank)) => resp::write_integer(out, rank as i64),
            Ok(None) => resp::write_nil(out),
            Err(_) => resp::write_wrong_type(out),
         }
      }
      CmdId::Hget => match (live, v.value.as_hash()) {
         (false, _) => resp::write_nil(out),
         (true, None) => resp::write_wrong_type(out),
         (true, Some(h)) => match h.get(arg) {
            Some(value) => value.write_resp(out),
            None => resp::write_nil(out),
         },
      },
      CmdId::Hmget => match part_of(live, v.value.as_hash(), None, Some) {
         Ok(h) => write_hash_values(h, args, out),
         Err(_) => resp::write_wrong_type(out),
      },
      CmdId::Hgetall => match part_of(live, v.value.as_hash(), None, Some) {
         Ok(Some(h)) => write_hash(h, out),
         Ok(None) => resp::write_array_header(out, 0),
         Err(_) => resp::write_wrong_type(out),
      },
      CmdId::Smembers => match part_of(live, v.value.as_set(), None, Some) {
         Ok(Some(s)) => write_members(s, out),
         Ok(None) => resp::write_array_header(out, 0),
         Err(_) => resp::write_wrong_type(out),
      },
      CmdId::Lrange => {
         let (Ok(start), Ok(stop)) = (arg.parse(), args[1].parse()) else {
            return false;
         };
         match part_of(live, v.value.as_list(), None, Some) {
            Ok(Some(l)) => {
               write_range(l, start, stop, out);
            }
            Ok(None) => resp::write_array_header(out, 0),
            Err(_) => resp::write_wrong_type(out),
         }
      }
      CmdId::Lindex => {
         let Ok(index) = arg.parse() else {
            return false;
         };
         match part_of(live, v.value.as_list(), None, Some) {
            Ok(Some(l)) => write_at(l, index, out),
            Ok(None) => resp::write_nil(out),
            Err(_) => resp::write_wrong_type(out),
         }
      }
      CmdId::JsonGet => {
         if !arg.is_ascii() {
            return false;
         }
         match part_of(live, v.value.as_json_str(), None, Some) {
            Ok(Some(raw)) => match write_path(raw, arg, out) {
               Ok(true) => {}
               Ok(false) => resp::write_nil(out),
               Err(e) => resp::write_store_err(out, e),
            },
            Ok(None) => resp::write_nil(out),
            Err(e) => resp::write_store_err(out, e),
         }
      }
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
fn answer_by_key(store: &Store, id: CmdId, key: &str, args: &[&str], out: &mut Vec<u8>) {
   let mut parts: SmallVec<[&str; 8]> = smallvec::smallvec!["", key];
   parts.extend_from_slice(args);
   let parts = &parts[..];
   // Numbers and paths have to be text; see `commands::binary`.
   if matches!(id, CmdId::Lrange | CmdId::Lindex | CmdId::JsonGet)
      && args
         .iter()
         .any(|arg| std::str::from_utf8(arg.as_bytes()).is_err())
   {
      return resp::write_err(out, "invalid UTF-8 in request");
   }
   match id {
      CmdId::JsonGet => json::json_get(parts, store, out),
      CmdId::Hmget => hash::hmget(parts, store, out),
      CmdId::Hgetall => hash::hgetall(parts, store, out),
      CmdId::Smembers => set::smembers(parts, store, out),
      CmdId::Lrange => list::lrange(parts, store, out),
      CmdId::Lindex => list::lindex(parts, store, out),
      CmdId::Exists => keys::exists_check(parts, store, out),
      CmdId::Ttl => keys::ttl_check(parts, store, out),
      CmdId::Pttl => keys::pttl_check(parts, store, out),
      CmdId::Type => connection::type_of(parts, store, out),
      CmdId::Strlen => string::strlen(parts, store, out),
      CmdId::Hlen => hash::hlen(parts, store, out),
      CmdId::Llen => list::llen(parts, store, out),
      CmdId::Scard => set::scard(parts, store, out),
      CmdId::Zcard => zset::zcard(parts, store, out),
      CmdId::Hget => hash::hget(parts, store, out),
      CmdId::Hexists => hash::hexists(parts, store, out),
      CmdId::Sismember => set::sismember(parts, store, out),
      CmdId::Zscore => zset::zscore(parts, store, out),
      CmdId::Zrank => zset::zrank(parts, store, out),
      CmdId::Zrevrank => zset::zrevrank(parts, store, out),
      _ => unreachable!("not a run command"),
   }
}

/// `f` of the collection, `default` for an expired key, `Err` for another type.
#[inline(always)]
fn part_of<'a, T: ?Sized, R>(
   live: bool,
   part: Option<&'a T>,
   default: R,
   f: impl FnOnce(&'a T) -> R,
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
