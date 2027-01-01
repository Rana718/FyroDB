#![allow(clippy::collapsible_if)]

use super::*;
use std::mem::MaybeUninit;

// Small mixed runs keep entry guards so they do not delay concurrent writes.
const READ_EPOCH_MIN: usize = 32;

const OK_BLOCK: [u8; 256 * 5] = {
   let mut b = [0u8; 256 * 5];
   let mut i = 0;
   while i < 256 * 5 {
      b[i] = b'+';
      b[i + 1] = b'O';
      b[i + 2] = b'K';
      b[i + 3] = b'\r';
      b[i + 4] = b'\n';
      i += 5;
   }
   b
};

/// Command identity resolved from one lowercased 8-byte window, so a command
/// is classified once instead of being re-compared at every dispatch gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CmdId {
   Other,
   Get,
   Set,
   Del,
   Ping,
   Auth,
   Quit,
   Hello,
   Hget,
   Hset,
   Incr,
   Rpop,
   Lpop,
   Sadd,
   Zadd,
   Xadd,
   Lpush,
   Rpush,
   Pfadd,
   Expire,
   Setbit,
   Geoadd,
   Pfcount,
   Geodist,
   Bitcount,
   Publish,
   JsonSet,
   JsonGet,
   Ttl,
   Pttl,
   Type,
   Hlen,
   Llen,
   Scard,
   Zcard,
   Exists,
   Strlen,
   Hexists,
   Sismember,
   Zscore,
   Zrank,
   Zcount,
   Zrange,
   Zrem,
   Zincrby,
   Zpopmin,
   Zpopmax,
   Zmscore,
   Zrevrank,
   Zrevrange,
   Zrangebyscore,
   Zrevrangebyscore,
   Lrange,
   Lindex,
   Hmget,
   Hgetall,
   Smembers,
   Mget,
   Getrange,
   Getbit,
   Xlen,
   Setnx,
   Setex,
   Psetex,
   Getset,
   Decr,
   Incrby,
   Decrby,
   Pexpire,
   Append,
   Setrange,
   Mset,
   Srem,
   Spop,
   Hdel,
   Hincrby,
   Hsetnx,
   Lset,
   Xrange,
   Xrevrange,
   Xread,
   Xreadgroup,
   Xack,
   Scan,
}

impl CmdId {
   #[inline(always)]
   pub(super) fn is_queue(self) -> bool {
      matches!(
         self,
         CmdId::Lpush | CmdId::Rpush | CmdId::Lpop | CmdId::Rpop
      )
   }

   /// Commands on one sorted set, answered by `run_zset`.
   #[inline(always)]
   pub(super) fn is_zset(self) -> bool {
      matches!(
         self,
         CmdId::Zadd
            | CmdId::Zcard
            | CmdId::Zscore
            | CmdId::Zrank
            | CmdId::Zcount
            | CmdId::Zrange
            | CmdId::Zrem
            | CmdId::Zincrby
            | CmdId::Zpopmin
            | CmdId::Zpopmax
            | CmdId::Zmscore
            | CmdId::Zrevrank
            | CmdId::Zrevrange
            | CmdId::Zrangebyscore
            | CmdId::Zrevrangebyscore
      )
   }

   #[inline(always)]
   pub(super) fn is_write_run_candidate(self) -> bool {
      matches!(
         self,
         CmdId::Set
            | CmdId::Incr
            | CmdId::Hset
            | CmdId::Sadd
            | CmdId::Zadd
            | CmdId::Xadd
            | CmdId::Pfadd
            | CmdId::Geoadd
            | CmdId::JsonSet
      )
   }
}

/// Space-padded little-endian word for a command name of at most 8 bytes.
#[inline(always)]
const fn cmd_word(name: &[u8]) -> u64 {
   let mut w = [b' '; 8];
   let mut i = 0;
   while i < name.len() {
      w[i] = name[i];
      i += 1;
   }
   u64::from_le_bytes(w)
}

const W_GET: u64 = cmd_word(b"get");
const W_SET: u64 = cmd_word(b"set");
const W_DEL: u64 = cmd_word(b"del");
const W_PING: u64 = cmd_word(b"ping");
const W_AUTH: u64 = cmd_word(b"auth");
const W_QUIT: u64 = cmd_word(b"quit");
const W_HELLO: u64 = cmd_word(b"hello");
const W_HGET: u64 = cmd_word(b"hget");
const W_HSET: u64 = cmd_word(b"hset");
const W_INCR: u64 = cmd_word(b"incr");
const W_RPOP: u64 = cmd_word(b"rpop");
const W_LPOP: u64 = cmd_word(b"lpop");
const W_SADD: u64 = cmd_word(b"sadd");
const W_ZADD: u64 = cmd_word(b"zadd");
const W_XADD: u64 = cmd_word(b"xadd");
const W_LPUSH: u64 = cmd_word(b"lpush");
const W_RPUSH: u64 = cmd_word(b"rpush");
const W_PFADD: u64 = cmd_word(b"pfadd");
const W_EXPIRE: u64 = cmd_word(b"expire");
const W_SETBIT: u64 = cmd_word(b"setbit");
const W_GEOADD: u64 = cmd_word(b"geoadd");
const W_PFCOUNT: u64 = cmd_word(b"pfcount");
const W_GEODIST: u64 = cmd_word(b"geodist");
const W_BITCOUNT: u64 = cmd_word(b"bitcount");
const W_PUBLISH: u64 = cmd_word(b"publish");
const W_JSONSET: u64 = cmd_word(b"json.set");
const W_JSONGET: u64 = cmd_word(b"json.get");
const W_TTL: u64 = cmd_word(b"ttl");
const W_PTTL: u64 = cmd_word(b"pttl");
const W_TYPE: u64 = cmd_word(b"type");
const W_HLEN: u64 = cmd_word(b"hlen");
const W_LLEN: u64 = cmd_word(b"llen");
const W_SCARD: u64 = cmd_word(b"scard");
const W_ZCARD: u64 = cmd_word(b"zcard");
const W_EXISTS: u64 = cmd_word(b"exists");
const W_STRLEN: u64 = cmd_word(b"strlen");
const W_HEXISTS: u64 = cmd_word(b"hexists");
const W_ZSCORE: u64 = cmd_word(b"zscore");
const W_ZRANK: u64 = cmd_word(b"zrank");
const W_ZCOUNT: u64 = cmd_word(b"zcount");
const W_ZRANGE: u64 = cmd_word(b"zrange");
const W_ZREM: u64 = cmd_word(b"zrem");
const W_ZINCRBY: u64 = cmd_word(b"zincrby");
const W_ZPOPMIN: u64 = cmd_word(b"zpopmin");
const W_ZPOPMAX: u64 = cmd_word(b"zpopmax");
const W_ZMSCORE: u64 = cmd_word(b"zmscore");
const W_ZREVRANK: u64 = cmd_word(b"zrevrank");
// Both ends of the names longer than a word.
const W_SISMEMBER: u64 = cmd_word(b"sismembe");
const W_ISMEMBER: u64 = cmd_word(b"ismember");
const W_ZREVRANG: u64 = cmd_word(b"zrevrang");
const W_XREVRANG: u64 = cmd_word(b"xrevrang");
const W_XREADGRO: u64 = cmd_word(b"xreadgro");
const W_EADGROUP: u64 = cmd_word(b"eadgroup");
const W_REVRANGE: u64 = cmd_word(b"revrange");
const W_ZRANGEBY: u64 = cmd_word(b"zrangeby");
const W_EBYSCORE: u64 = cmd_word(b"ebyscore");
const W_LRANGE: u64 = cmd_word(b"lrange");
const W_LINDEX: u64 = cmd_word(b"lindex");
const W_HMGET: u64 = cmd_word(b"hmget");
const W_HGETALL: u64 = cmd_word(b"hgetall");
const W_SMEMBERS: u64 = cmd_word(b"smembers");
const W_MGET: u64 = cmd_word(b"mget");
const W_GETRANGE: u64 = cmd_word(b"getrange");
const W_GETBIT: u64 = cmd_word(b"getbit");
const W_XLEN: u64 = cmd_word(b"xlen");
const W_SETNX: u64 = cmd_word(b"setnx");
const W_SETEX: u64 = cmd_word(b"setex");
const W_PSETEX: u64 = cmd_word(b"psetex");
const W_GETSET: u64 = cmd_word(b"getset");
const W_DECR: u64 = cmd_word(b"decr");
const W_INCRBY: u64 = cmd_word(b"incrby");
const W_DECRBY: u64 = cmd_word(b"decrby");
const W_PEXPIRE: u64 = cmd_word(b"pexpire");
const W_APPEND: u64 = cmd_word(b"append");
const W_SETRANGE: u64 = cmd_word(b"setrange");
const W_MSET: u64 = cmd_word(b"mset");
const W_SREM: u64 = cmd_word(b"srem");
const W_SPOP: u64 = cmd_word(b"spop");
const W_HDEL: u64 = cmd_word(b"hdel");
const W_HINCRBY: u64 = cmd_word(b"hincrby");
const W_HSETNX: u64 = cmd_word(b"hsetnx");
const W_LSET: u64 = cmd_word(b"lset");
const W_XRANGE: u64 = cmd_word(b"xrange");
const W_XREAD: u64 = cmd_word(b"xread");
const W_XACK: u64 = cmd_word(b"xack");
const W_SCAN: u64 = cmd_word(b"scan");

/// `cmd_id` of a name that does not fit in its word.
#[inline]
fn long_cmd_id(cmd: &[u8]) -> CmdId {
   let (Some(head), Some(tail)) = (cmd.first_chunk::<8>(), cmd.last_chunk::<8>()) else {
      return CmdId::Other;
   };
   // Two words cover the name; as in `cmd_id`, bit 5 folds the case.
   let fold = |word: &[u8; 8]| u64::from_le_bytes(*word) | 0x2020_2020_2020_2020;
   match (cmd.len(), fold(head), fold(tail)) {
      (9, W_SISMEMBER, W_ISMEMBER) => CmdId::Sismember,
      (9, W_ZREVRANG, W_REVRANGE) => CmdId::Zrevrange,
      (9, W_XREVRANG, W_REVRANGE) => CmdId::Xrevrange,
      (10, W_XREADGRO, W_EADGROUP) => CmdId::Xreadgroup,
      (13, W_ZRANGEBY, W_EBYSCORE) => CmdId::Zrangebyscore,
      (16, W_ZREVRANG, W_EBYSCORE) => CmdId::Zrevrangebyscore,
      _ => CmdId::Other,
   }
}

#[inline(always)]
pub(super) fn cmd_id(cmd: &[u8]) -> CmdId {
   let n = cmd.len();
   if n == 0 || n > 8 || cmd[n - 1] <= b' ' {
      return long_cmd_id(cmd);
   }
   // Two overlapping loads; a variable-length copy costs more than the match.
   let w = if n >= 4 {
      // SAFETY: both offsets below leave four bytes. With checks this is a call.
      let word =
         |at: usize| u32::from_le(unsafe { cmd.as_ptr().add(at).cast::<u32>().read_unaligned() });
      u64::from(word(0)) | u64::from(word(n - 4)) << (8 * (n - 4))
   } else {
      u64::from(cmd[0])
         | u64::from(cmd[n / 2]) << (8 * (n / 2))
         | u64::from(cmd[n - 1]) << (8 * (n - 1))
   };
   // Bit 5 is the ASCII case bit: setting it folds uppercase letters, leaves the
   // digits and '.' in command names untouched and pads a short name with spaces.
   match w | 0x2020_2020_2020_2020 {
      W_GET => CmdId::Get,
      W_SET => CmdId::Set,
      W_DEL => CmdId::Del,
      W_PING => CmdId::Ping,
      W_AUTH => CmdId::Auth,
      W_QUIT => CmdId::Quit,
      W_HGET => CmdId::Hget,
      W_HSET => CmdId::Hset,
      W_INCR => CmdId::Incr,
      W_RPOP => CmdId::Rpop,
      W_LPOP => CmdId::Lpop,
      W_SADD => CmdId::Sadd,
      W_ZADD => CmdId::Zadd,
      W_XADD => CmdId::Xadd,
      W_HELLO => CmdId::Hello,
      W_LPUSH => CmdId::Lpush,
      W_RPUSH => CmdId::Rpush,
      W_PFADD => CmdId::Pfadd,
      W_EXPIRE => CmdId::Expire,
      W_SETBIT => CmdId::Setbit,
      W_GEOADD => CmdId::Geoadd,
      W_PFCOUNT => CmdId::Pfcount,
      W_GEODIST => CmdId::Geodist,
      W_PUBLISH => CmdId::Publish,
      W_BITCOUNT => CmdId::Bitcount,
      W_TTL => CmdId::Ttl,
      W_PTTL => CmdId::Pttl,
      W_TYPE => CmdId::Type,
      W_HLEN => CmdId::Hlen,
      W_LLEN => CmdId::Llen,
      W_SCARD => CmdId::Scard,
      W_ZCARD => CmdId::Zcard,
      W_EXISTS => CmdId::Exists,
      W_STRLEN => CmdId::Strlen,
      W_HEXISTS => CmdId::Hexists,
      W_ZSCORE => CmdId::Zscore,
      W_ZRANK => CmdId::Zrank,
      W_ZCOUNT => CmdId::Zcount,
      W_ZRANGE => CmdId::Zrange,
      W_ZREM => CmdId::Zrem,
      W_ZINCRBY => CmdId::Zincrby,
      W_ZPOPMIN => CmdId::Zpopmin,
      W_ZPOPMAX => CmdId::Zpopmax,
      W_ZMSCORE => CmdId::Zmscore,
      W_ZREVRANK => CmdId::Zrevrank,
      W_LRANGE => CmdId::Lrange,
      W_LINDEX => CmdId::Lindex,
      W_HMGET => CmdId::Hmget,
      W_HGETALL => CmdId::Hgetall,
      W_SMEMBERS => CmdId::Smembers,
      W_MGET => CmdId::Mget,
      W_GETRANGE => CmdId::Getrange,
      W_GETBIT => CmdId::Getbit,
      W_XLEN => CmdId::Xlen,
      W_SETNX => CmdId::Setnx,
      W_SETEX => CmdId::Setex,
      W_PSETEX => CmdId::Psetex,
      W_GETSET => CmdId::Getset,
      W_DECR => CmdId::Decr,
      W_INCRBY => CmdId::Incrby,
      W_DECRBY => CmdId::Decrby,
      W_PEXPIRE => CmdId::Pexpire,
      W_APPEND => CmdId::Append,
      W_SETRANGE => CmdId::Setrange,
      W_MSET => CmdId::Mset,
      W_SREM => CmdId::Srem,
      W_SPOP => CmdId::Spop,
      W_HDEL => CmdId::Hdel,
      W_HINCRBY => CmdId::Hincrby,
      W_HSETNX => CmdId::Hsetnx,
      W_LSET => CmdId::Lset,
      W_XRANGE => CmdId::Xrange,
      W_XREAD => CmdId::Xread,
      W_XACK => CmdId::Xack,
      W_SCAN => CmdId::Scan,
      W_JSONSET if cmd[4] == b'.' => CmdId::JsonSet,
      W_JSONGET if cmd[4] == b'.' => CmdId::JsonGet,
      _ => CmdId::Other,
   }
}

struct PointCache {
   key: [u8; 32],
   key_len: usize,
   reply: [u8; 32],
   reply_len: usize,
   stamp: Option<customhash::ReadStamp>,
   /// Consecutive stamp checks that failed because some writer ran.
   failures: u32,
   /// Repeated-key GETs left to serve without checking or learning a stamp.
   backoff: u32,
}

impl PointCache {
   /// Tracks a new key (<=32 bytes), resetting backoff/failures so contention
   /// on the prior key cannot starve the next hot key.
   fn switch_to(&mut self, key: &[u8]) {
      self.key[..key.len()].copy_from_slice(key);
      self.key_len = key.len();
      self.stamp = None;
      self.failures = 0;
      self.backoff = 0;
   }
}

/// Disables stamp checks after consecutive invalidations to avoid cross-core
/// writer-stripe cacheline bouncing under concurrent writes.
const POINT_CACHE_MAX_FAILURES: u32 = 4;
const POINT_CACHE_BACKOFF: u32 = 1 << 16;

thread_local! {
   static POINT_CACHE: std::cell::RefCell<PointCache> = const { std::cell::RefCell::new(PointCache {
      key: [0; 32], key_len: 0, reply: [0; 32], reply_len: 0, stamp: None, failures: 0, backoff: 0,
   }) };
}

/// Whether another `name` (its `$3` header with it, in lower case) of `parts` parts comes next.
#[inline(always)]
pub(super) fn next_is(conn: &Conn<'_>, parts: &[u8; 4], name: &[u8; 8]) -> bool {
   const LOWER: u64 = u64::from_ne_bytes(*b"\0\0\0\0   \0");
   let next = &conn.parser.rbuf[conn.parser.pos..conn.parser.filled];
   match next.first_chunk::<12>() {
      Some([a, b, c, d, rest @ ..]) => {
         [*a, *b, *c, *d] == *parts
            && u64::from_ne_bytes(*rest) | LOWER == u64::from_ne_bytes(*name)
      }
      None => false,
   }
}

/// A plain GET followed by SET or vice versa, outside a transaction.
/// Only the probes run ahead. A GET must see earlier writes, even when its
/// key was missing at probe time. False leaves the first frame to the caller.
#[inline(never)]
pub(super) fn dispatch_mixed_run(
   conn: &mut Conn<'_>,
   first: &[(*const u8, usize)],
   pin: &customhash::Guard,
) -> bool {
   const RUN: usize = 64;
   let store = conn.store;
   if store.has_replication()
      || store.data.capacity_limit() != usize::MAX
      || store.limits_memory()
      || store.tracks_use()
      || crate::storage::persistence::aof::is_full()
      || is_null_store()
   {
      return false;
   }

   let most = flush_at(conn);
   // The fast parsers only advance the cursor. All slices stay in rbuf
   // until the batch is finished, including empty SET payloads.
   let bytes = |part| unsafe { part_bytes(part) };
   let mut keys = smallvec::SmallVec::<[&[u8]; RUN]>::new();
   let mut commands = smallvec::SmallVec::<[(Option<&[u8]>, usize); RUN]>::new();
   keys.push(bytes(first[1]));
   commands.push((first.get(2).copied().map(bytes), conn.parser.pos));
   while keys.len() < RUN {
      let avail = conn.parser.pending();
      let buf = conn.parser.rbuf.as_ptr().wrapping_add(conn.parser.pos);
      let (key, value) = match conn.parser.peek_remaining(4) {
         b"*2\r\n" => {
            let Some(key) = conn.parser.try_fast_get_key_at(buf, avail) else {
               break;
            };
            (key, None)
         }
         b"*3\r\n" => {
            let Some((key, value)) = conn.parser.try_fast_set_key_val_at(buf, avail) else {
               break;
            };
            (key, Some(bytes(value)))
         }
         _ => break,
      };
      if store.cluster.enabled && !conn.serves(bytes(key)) {
         conn.parser.rewind(commands.last().unwrap().1);
         break;
      }
      keys.push(bytes(key));
      commands.push((value, conn.parser.pos));
   }
   let n = keys.len();
   if n == 1 {
      return false;
   }

   let mut hashes = [0; RUN];
   let mut tables = [std::ptr::null(); RUN];
   let mut entries = [std::ptr::null(); RUN];
   store.prefetch_slots_write(&keys, &mut hashes[..n], &mut tables[..n]);
   store.probe_and_prefetch_entries_write(&tables[..n], &hashes[..n], &mut entries[..n]);
   let _epoch = store.data.write_epoch();
   for (i, &(value, end)) in commands.iter().enumerate() {
      let out = &mut conn.parser.wbuf;
      if let Some(value) = value {
         store.set_string_auto_bytes_pinned(keys[i], Some(hashes[i]), entries[i], value, 0, pin);
         out.extend_from_slice(b"+OK\r\n");
      } else if !store.get_to_buf_with_hint_bytes(keys[i], hashes[i], entries[i], out) {
         crate::utils::resp::write_nil(out);
      }
      if i + 1 < n && (out.len() >= most || crate::utils::resp::ReplyCap::overflowed()) {
         conn.parser.rewind(end);
         break;
      }
   }
   true
}

#[inline(always)]
fn dispatch_get_one<const STREAM_IO: bool>(
   conn: &mut Conn<'_>,
   key_part: (*const u8, usize),
   pin: &customhash::Guard,
) {
   let store = conn.store;
   let key = unsafe { part_bytes(key_part) };
   let mut learn = None;
   if key.len() <= 32 {
      let hit = POINT_CACHE.with_borrow_mut(|cache| {
         if cache.key_len == key.len() && &cache.key[..key.len()] == key {
            if cache.backoff != 0 {
               cache.backoff -= 1;
               return false;
            }
            if let Some(stamp) = cache.stamp.as_ref() {
               if store.data.stamp_is_current(stamp) {
                  cache.failures = 0;
                  conn
                     .parser
                     .wbuf
                     .extend_from_slice(&cache.reply[..cache.reply_len]);
                  return true;
               }
               cache.failures += 1;
               if cache.failures >= POINT_CACHE_MAX_FAILURES {
                  cache.failures = 0;
                  cache.stamp = None;
                  cache.backoff = POINT_CACHE_BACKOFF;
                  return false;
               }
            }
            cache.stamp = None;
            learn = store.data.read_stamp();
         } else {
            cache.switch_to(key);
         }
         false
      });
      if hit {
         return;
      }
   }
   let (hash, idx) = match conn.hint_for(key_part).0 {
      Some(hash) => (hash, store.data.shard_of(hash)),
      None => store.data.locate_bytes(key),
   };
   let start = conn.parser.wbuf.len();
   if let Some((value, expires_ms)) = store.peek_inline(key, hash, idx, pin) {
      if let Some(s) = value.value.as_string() {
         s.write_resp(&mut conn.parser.wbuf);
      }
      // A reply left out by the output limit is not one to repeat.
      if let Some(stamp) = learn
         && expires_ms == 0
         && conn.parser.wbuf.len() > start
      {
         POINT_CACHE.with_borrow_mut(|cache| {
            let reply = &conn.parser.wbuf[start..];
            cache.reply[..reply.len()].copy_from_slice(reply);
            cache.reply_len = reply.len();
            cache.stamp = Some(stamp);
         });
      }
      return;
   }
   dispatch_pinned_get::<STREAM_IO>(conn, key, hash, idx, pin);
}

#[inline(always)]
fn dispatch_pinned_get<const STREAM_IO: bool>(
   conn: &mut Conn<'_>,
   key: &[u8],
   hash: u64,
   idx: usize,
   pin: &customhash::Guard,
) {
   let store = conn.store;
   let Some(read) = store.data.read_pinned_hashed(key, hash, idx, pin) else {
      return crate::utils::resp::write_nil(&mut conn.parser.wbuf);
   };
   if read.is_expired() {
      drop(read);
      if !store.data.read_epoch_active() {
         store.data.remove_if_bytes(key, |v| v.is_expired());
      }
      return crate::utils::resp::write_nil(&mut conn.parser.wbuf);
   }
   let Some(value) = read.value.as_string() else {
      return crate::utils::resp::write_wrong_type(&mut conn.parser.wbuf);
   };
   if STREAM_IO
      && value.len() >= super::bulk::DIRECT_SEND_MIN
      && conn.write_offset == conn.parser.wbuf.len()
   {
      conn.store.settle_records();
      if !crate::storage::persistence::aof::withholds_replies() {
         send_large_value(conn, value.as_bytes());
         return;
      }
   }
   value.write_resp(&mut conn.parser.wbuf);
}

fn send_large_value(conn: &mut Conn<'_>, payload: &[u8]) {
   use std::io::IoSlice;

   let mut hdr = [0u8; 24];
   let hl = crate::utils::resp::format_bulk_header(payload.len(), &mut hdr);
   let total = hl + payload.len() + 2;

   let mut written = 0;
   let mut slices = [
      IoSlice::new(&hdr[..hl]),
      IoSlice::new(payload),
      IoSlice::new(b"\r\n"),
   ];
   let mut pending = &mut slices[..];
   for _ in 0..32 {
      if pending.is_empty() {
         break;
      }
      match conn.stream.write_vectored(pending) {
         Ok(0) => break,
         Ok(n) => {
            written += n;
            if written >= total {
               conn.parser.wbuf.clear();
               conn.write_offset = 0;
               return;
            }
            IoSlice::advance_slices(&mut pending, n);
         }
         Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
         Err(_) => break,
      }
   }

   conn.parser.wbuf.clear();
   conn.write_offset = 0;
   if conn.parser.wbuf.capacity() < total - written
      && !crate::utils::resp::reserve_resp(&mut conn.parser.wbuf, total - written)
   {
      return;
   }
   let mut pos = written;
   for src in [&hdr[..hl], payload, b"\r\n" as &[u8]] {
      if pos >= src.len() {
         pos -= src.len();
         continue;
      }
      conn.parser.wbuf.extend_from_slice(&src[pos..]);
      pos = 0;
   }
   conn.write_offset = 0;
}

/// Room on the stack that costs nothing until it is filled.
#[inline(always)]
fn unset<T, const N: usize>() -> [MaybeUninit<T>; N] {
   [const { MaybeUninit::uninit() }; N]
}

#[inline(always)]
fn fill<T: Copy>(space: &mut [MaybeUninit<T>], value: T) -> &mut [T] {
   for slot in &mut *space {
      slot.write(value);
   }
   // SAFETY: the loop has written every slot.
   unsafe { space.assume_init_mut() }
}

#[inline(always)]
fn same_parts(a: &[u8], b: &[u8]) -> bool {
   let len = a.len();
   if len != b.len() {
      return false;
   }
   if std::ptr::eq(a.as_ptr(), b.as_ptr()) || len == 0 {
      return true;
   }
   (unsafe { *a.as_ptr().add(len - 1) == *b.as_ptr().add(len - 1) }) && a == b
}

#[inline(always)]
pub(super) fn dispatch_get_run<const STREAM_IO: bool, const CLUSTER: bool>(
   conn: &mut Conn<'_>,
   first_key: (*const u8, usize),
   read_only: bool,
   pin: &customhash::Guard,
) {
   // A batch notes its other keys.
   if conn.store.tracks_use() {
      conn.store.note_use(unsafe { part_bytes(first_key) });
   }
   if !next_is(conn, b"*2\r\n", b"$3\r\nget\r") && !is_null_store() {
      dispatch_get_one::<true>(conn, first_key, pin);
      return;
   }
   dispatch_get_batch::<STREAM_IO, CLUSTER>(conn, first_key, read_only, pin);
}

#[inline(never)]
fn dispatch_repeated_get<const STREAM_IO: bool>(
   conn: &mut Conn<'_>,
   key: &[u8],
   count: usize,
   pin: &customhash::Guard,
) {
   let store = conn.store;
   let out = &mut conn.parser.wbuf;
   let start = out.len();
   let read = store.data.read_pinned_bytes(key, pin);
   if let Some(value) = read
      .as_deref()
      .filter(|v| !v.is_expired())
      .and_then(|v| v.value.as_string())
   {
      if STREAM_IO
         && value.len() >= super::bulk::MIN_STREAM_BYTES
         && store.worker_capacity() > 1
         && value.len().saturating_mul(count) <= conn.output_limit
      {
         super::bulk::send_repeated_value(
            &mut conn.stream,
            out,
            &mut conn.write_offset,
            value.as_bytes(),
            count,
         );
         return;
      }
      if value.len().saturating_mul(count) > conn.output_limit {
         for _ in 0..count {
            value.write_resp(&mut conn.parser.wbuf);
            if conn.parser.wbuf.len() >= flush_at(conn) && !conn.do_write() {
               return;
            }
         }
         return;
      }
      value.write_resp(out);
      drop(read);
   } else {
      let expired = read.as_deref().map(|v| v.is_expired());
      drop(read);
      if expired == Some(true) && !store.data.read_epoch_active() {
         store.data.remove_if_bytes(key, |v| v.is_expired());
      }
      if expired == Some(false) {
         crate::utils::resp::write_wrong_type(out);
      } else {
         crate::utils::resp::write_nil(out);
      }
   }
   crate::utils::resp::repeat_reply(out, start, count);
}

const GET_EPOCH_BACKOFF: u8 = 8;
const CONTENDED_GET_BACKOFF: u8 = 64;
const LONG_GET_BATCH: usize = 16;
thread_local! {
   static SKIP_GET_EPOCHS: std::cell::Cell<u8> = const { std::cell::Cell::new(0) };
}

#[inline(never)]
fn dispatch_get_batch<const STREAM_IO: bool, const CLUSTER: bool>(
   conn: &mut Conn<'_>,
   first_key: (*const u8, usize),
   read_only: bool,
   pin: &customhash::Guard,
) {
   const BATCH: usize = 256;
   let mut key_space = unset::<&[u8], BATCH>();

   let k0_bytes = unsafe { std::slice::from_raw_parts(first_key.0, first_key.1) };
   key_space[0].write(k0_bytes);
   let mut count = 1;

   const T2: u32 = u32::from_ne_bytes(*b"*2\r\n");
   while count < BATCH {
      let avail = conn.parser.filled - conn.parser.pos;
      if avail < 20 {
         break;
      }
      let buf = unsafe { conn.parser.rbuf.as_ptr().add(conn.parser.pos) };
      let tag = unsafe { std::ptr::read_unaligned(buf as *const u32) };
      if tag != T2 {
         break;
      }
      let start = conn.parser.pos;
      if let Some(k_ptr) = conn.parser.try_fast_get_key_at(buf, avail) {
         let key = unsafe { std::slice::from_raw_parts(k_ptr.0, k_ptr.1) };
         if CLUSTER && !conn.serves(key) {
            conn.parser.pos = start;
            break;
         }
         key_space[count].write(key);
         count += 1;
      } else {
         break;
      }
   }

   if is_null_store() {
      let out = &mut conn.parser.wbuf;
      out.reserve(count * 11);
      const GET_REPLY_11: &[u8] = b"$5\r\nvalue\r\n";
      let old_len = out.len();
      unsafe {
         out.set_len(old_len + count * 11);
         let mut p = out.as_mut_ptr().add(old_len);
         for _ in 0..count {
            std::ptr::copy_nonoverlapping(GET_REPLY_11.as_ptr(), p, 11);
            p = p.add(11);
         }
      }
      return;
   }

   if count == 1 {
      dispatch_get_one::<true>(conn, first_key, pin);
      return;
   }

   // SAFETY: the first `count` keys were written above.
   let keys = unsafe { key_space[..count].assume_init_ref() };
   if same_parts(keys[0], keys[1]) && keys[2..].iter().all(|&key| same_parts(key, keys[0])) {
      dispatch_repeated_get::<STREAM_IO>(conn, keys[0], count, pin);
      return;
   }
   let store = conn.store;
   let remaining = SKIP_GET_EPOCHS.get();
   let try_epoch = read_only && remaining == 0;
   let read_epoch = if try_epoch && count >= 4 {
      store.data.try_read_epoch()
   } else {
      None
   };

   let (mut hashes, mut tables, mut entries) = (
      unset::<_, BATCH>(),
      unset::<_, BATCH>(),
      unset::<_, BATCH>(),
   );
   let hashes = fill(&mut hashes[..count], 0);
   let tables = fill(&mut tables[..count], std::ptr::null());
   let entries = fill(&mut entries[..count], std::ptr::null());
   store.prefetch_slots(keys, hashes, tables);
   if store.tracks_use() {
      store.note_use_of(hashes);
   }
   store.probe_and_prefetch_entries(tables, hashes, entries);
   let first_payload_len = if let Some(epoch) = read_epoch.as_ref() {
      unsafe { store.string_payload_len_epoch(hashes[0], entries[0], epoch) }
   } else {
      unsafe { store.string_payload_len_unguarded(hashes[0], entries[0]) }
   };
   let mut read_epoch =
      if try_epoch && count < 4 && first_payload_len >= super::bulk::MIN_STREAM_BYTES {
         store.data.try_read_epoch()
      } else {
         read_epoch
      };
   let next_is_set = || {
      conn.parser.pos < conn.parser.filled
         && prefetch::peek_cmd_key(&conn.parser.rbuf[conn.parser.pos..conn.parser.filled])
            .is_some_and(|(cmd, _)| cmd.eq_ignore_ascii_case(b"SET"))
   };
   let busy = try_epoch && read_epoch.is_none();
   let long_batch = count >= LONG_GET_BATCH;
   if first_payload_len >= super::bulk::MIN_STREAM_BYTES && (busy || !read_only || next_is_set()) {
      drop(read_epoch.take());
      SKIP_GET_EPOCHS.set(if busy && long_batch {
         CONTENDED_GET_BACKOFF
      } else {
         GET_EPOCH_BACKOFF
      });
   } else if remaining != 0 {
      SKIP_GET_EPOCHS.set(remaining - 1);
   }
   let prefetch_payloads = (24..=8192).contains(&first_payload_len)
      && (first_payload_len <= 1024 || store.worker_capacity() == 1);
   let stream_minimum = if store.worker_capacity() == 1 {
      4 * 1024
   } else {
      super::bulk::MIN_STREAM_BYTES
   };
   let stream_floor = if read_epoch.is_some()
      || (read_only && long_batch)
      || (remaining != 0 && first_payload_len.saturating_mul(count) > RETAINED_WRITE_BUFFER)
   {
      stream_minimum
   } else {
      super::bulk::DIRECT_SEND_MIN
   };
   // Replies that may pass the output limit go out one by one, so it holds.
   let one_by_one = first_payload_len.saturating_mul(count) > conn.output_limit;
   if STREAM_IO
      && !one_by_one
      && first_payload_len >= stream_floor
      && unsafe { super::bulk::try_stream_get_run(conn, keys, hashes, entries, &mut read_epoch) }
   {
      if long_batch
         && read_epoch
            .as_ref()
            .is_some_and(|epoch| epoch.writer_waiting())
      {
         SKIP_GET_EPOCHS.set(CONTENDED_GET_BACKOFF);
      }
      return;
   }
   // Short runs never reach the 16-entry lookahead below. Warm medium
   // payloads up front, leaving streaming-size replies on their normal path.
   if count <= 16
      && (512..super::bulk::MIN_STREAM_BYTES).contains(&first_payload_len)
      && store.worker_capacity() == 1
      && let Some(epoch) = &read_epoch
   {
      for &entry in entries.iter() {
         // SAFETY: the pin and read epoch cover all probed entries.
         unsafe { store.prefetch_string_epoch(entry, epoch) };
      }
   }
   let mut i = 0;
   while i < count {
      if read_epoch
         .as_ref()
         .is_some_and(|epoch| epoch.writer_waiting())
      {
         drop(read_epoch.take());
         SKIP_GET_EPOCHS.set(GET_EPOCH_BACKOFF);
      }
      if conn.parser.wbuf.len() >= flush_at(conn) {
         drop(read_epoch.take());
         if !conn.do_write() {
            return;
         }
      }
      if prefetch_payloads
         && i + 16 < count
         && let Some(epoch) = &read_epoch
      {
         unsafe { store.prefetch_string_epoch(entries[i + 16], epoch) };
      }
      let mut end = i + 1;
      while !one_by_one && end < count && same_parts(keys[end], keys[i]) {
         end += 1;
      }
      let run_len = end - i;
      let start_offset = conn.parser.wbuf.len();
      let found = unsafe {
         if let Some(epoch) = &read_epoch {
            store.get_to_buf_epoch_entry_bytes(
               keys[i],
               hashes[i],
               entries[i].cast(),
               epoch,
               &mut conn.parser.wbuf,
            )
         } else {
            store.get_to_buf_fast_entry_bytes(
               keys[i],
               hashes[i],
               entries[i].cast(),
               &mut conn.parser.wbuf,
            )
         }
      };
      if !found {
         conn.parser.wbuf.extend_from_slice(b"$-1\r\n");
      }
      if run_len > 1 {
         crate::utils::resp::repeat_reply(&mut conn.parser.wbuf, start_offset, run_len);
      }
      i = end;
   }
}

/// Flush a GET batch's replies once this much is buffered, which bounds
/// per-connection output memory (8 MiB per connection before).
const GET_BATCH_FLUSH_BYTES: usize = 1024 * 1024;

/// Early enough for a client that reads to stay below its output limit.
#[inline(always)]
pub(super) fn flush_at(conn: &Conn<'_>) -> usize {
   GET_BATCH_FLUSH_BYTES.min(conn.output_limit / 2)
}

#[inline(always)]
fn dispatch_set_one(
   conn: &mut Conn<'_>,
   key_part: (*const u8, usize),
   value_part: (*const u8, usize),
   pin: &customhash::Guard,
) {
   let (hint, entry) = conn.hint_for(key_part);
   let out = &mut conn.parser.wbuf;
   let key = unsafe { part_bytes(key_part) };
   let bytes = unsafe { part_bytes(value_part) };
   conn
      .store
      .set_string_auto_bytes_pinned(key, hint, entry, bytes, 0, pin);
   if conn.store.has_replication() {
      conn.store.record_current_value_bytes(key);
   }
   out.extend_from_slice(b"+OK\r\n");
}

#[inline(always)]
pub(super) fn dispatch_set_run<const CLUSTER: bool>(
   conn: &mut Conn<'_>,
   first_key: (*const u8, usize),
   first_val: (*const u8, usize),
   pin: &customhash::Guard,
) {
   // A batch notes its other keys.
   if conn.store.tracks_use() {
      conn.store.note_use(unsafe { part_bytes(first_key) });
   }
   if !next_is(conn, b"*3\r\n", b"$3\r\nset\r") && !is_null_store() {
      dispatch_set_one(conn, first_key, first_val, pin);
      return;
   }
   if first_val.1 >= 1024 {
      dispatch_set_batch::<64, CLUSTER>(conn, first_key, first_val, pin);
   } else {
      dispatch_set_batch::<256, CLUSTER>(conn, first_key, first_val, pin);
   }
}

#[inline(never)]
fn dispatch_set_batch<const BATCH: usize, const CLUSTER: bool>(
   conn: &mut Conn<'_>,
   first_key: (*const u8, usize),
   first_val: (*const u8, usize),
   pin: &customhash::Guard,
) {
   let mut key_space = unset::<&[u8], BATCH>();
   let mut val_space = unset::<(*const u8, usize), BATCH>();

   let k0_bytes = unsafe { std::slice::from_raw_parts(first_key.0, first_key.1) };
   key_space[0].write(k0_bytes);
   val_space[0].write(first_val);
   let mut count = 1;

   const T3: u32 = u32::from_ne_bytes(*b"*3\r\n");
   while count < BATCH {
      let avail = conn.parser.filled - conn.parser.pos;
      if avail < 24 {
         break;
      }
      let buf = unsafe { conn.parser.rbuf.as_ptr().add(conn.parser.pos) };
      let tag = unsafe { std::ptr::read_unaligned(buf as *const u32) };
      if tag != T3 {
         break;
      }
      let start = conn.parser.pos;
      if let Some((k_ptr, v_ptr)) = conn.parser.try_fast_set_key_val_at(buf, avail) {
         let key = unsafe { std::slice::from_raw_parts(k_ptr.0, k_ptr.1) };
         if CLUSTER && !conn.serves(key) {
            conn.parser.pos = start;
            break;
         }
         key_space[count].write(key);
         val_space[count].write(v_ptr);
         count += 1;
      } else {
         break;
      }
   }

   if is_null_store() {
      let out = &mut conn.parser.wbuf;
      out.reserve(count * 5);
      let old_len = out.len();
      unsafe {
         out.set_len(old_len + count * 5);
         std::ptr::copy_nonoverlapping(OK_BLOCK.as_ptr(), out.as_mut_ptr().add(old_len), count * 5);
      }
      return;
   }

   if count == 1 {
      dispatch_set_one(conn, first_key, first_val, pin);
      return;
   }

   // SAFETY: the first `count` keys and values were written above.
   let (keys, vals) = unsafe {
      (
         key_space[..count].assume_init_ref(),
         val_space[..count].assume_init_ref(),
      )
   };
   let store = conn.store;
   if count >= 4
      && !store.has_replication()
      && !store.data.observing()
      && same_parts(keys[0], keys[count - 1])
      && keys[1..count - 1]
         .iter()
         .all(|key| same_parts(keys[0], key))
   {
      let (hash, shard) = store.data.locate_bytes(keys[0]);
      if let Some(entry) = store.data.probe_entry_fast_bytes(keys[0], hash, shard) {
         let value = unsafe { part_bytes(vals[count - 1]) };
         // The existing-key batch already coalesces consecutive overwrites under one entry lock.
         unsafe { store.set_string_fast_entry_bytes(keys[0], hash, entry, value, 0) };
         conn.parser.wbuf.extend_from_slice(&OK_BLOCK[..count * 5]);
         return;
      }
   }
   let (mut hashes, mut tables, mut entries) = (
      unset::<_, BATCH>(),
      unset::<_, BATCH>(),
      unset::<_, BATCH>(),
   );
   let hashes = fill(&mut hashes[..count], 0);
   let tables = fill(&mut tables[..count], std::ptr::null());
   let entries = fill(&mut entries[..count], std::ptr::null());
   store.prefetch_slots_write(keys, hashes, tables);
   if store.tracks_use() {
      store.note_use_of(hashes);
   }
   store.probe_and_prefetch_entries_write(tables, hashes, entries);
   let write_epoch = store.data.write_epoch();
   let has_replication = store.has_replication();
   let observing = store.data.observing();
   let out = &mut conn.parser.wbuf;
   out.reserve(count * 5);
   let old_len = out.len();
   let mut i = 0;
   while i < count {
      let mut end = i + 1;
      while end < count && same_parts(keys[end], keys[i]) {
         end += 1;
      }

      let p = entries[i];
      let mut updated = false;
      if !p.is_null() && !has_replication {
         let e = unsafe { &*p.cast::<customhash::Entry<crate::storage::value::StoreValue>>() };
         let mut current = e.state.load(std::sync::atomic::Ordering::Relaxed);
         let expected = ((hashes[i] as u32 as u64) << 32) | customhash::STATE_OCCUPIED;
         if (current & (0xFFFF_FFFF_0000_0000 | customhash::STATE_OCCUPIED)) == expected
            && e.key.eq_bytes(keys[i])
         {
            let last_val = vals[end - 1];
            let val_bytes = unsafe { std::slice::from_raw_parts(last_val.0, last_val.1) };
            let mut backoff = 1u32;
            for _ in 0..512 {
               while current & customhash::STATE_LOCK != 0 {
                  for _ in 0..backoff {
                     std::hint::spin_loop();
                  }
                  if backoff < 128 {
                     backoff <<= 1;
                  }
                  current = e.state.load(std::sync::atomic::Ordering::Relaxed);
               }
               if (current & customhash::STATE_OCCUPIED) == 0 || !e.key.eq_bytes(keys[i]) {
                  break;
               }
               let locked = customhash::bump_seq(current) | customhash::STATE_LOCK;
               match e.state.compare_exchange_weak(
                  current,
                  locked,
                  std::sync::atomic::Ordering::Acquire,
                  std::sync::atomic::Ordering::Relaxed,
               ) {
                  Ok(_) => {
                     // Optimistic readers must see the lock before any new byte.
                     std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
                     conn.store.data.snap_before_write(e);
                     let val = unsafe { (*e.value.get()).assume_init_mut() };
                     let old_expires = val.expires_ms;
                     val.expires_ms = 0;
                     if let crate::storage::value::FyroDB::String(ref mut s) = val.value {
                        s.overwrite_bytes(val_bytes);
                     } else {
                        val.value = crate::storage::value::FyroDB::String(
                           crate::storage::value::SmallStr::from_slice(val_bytes),
                        );
                     }
                     customhash::unlock_write(&e.state, locked, true);
                     if observing {
                        conn.store.data.touched_bytes(keys[i]);
                     }
                     if old_expires != 0 {
                        conn.store.sub_ttl();
                     }
                     updated = true;
                     break;
                  }
                  Err(observed) => {
                     current = observed;
                     for _ in 0..backoff {
                        std::hint::spin_loop();
                     }
                     if backoff < 128 {
                        backoff <<= 1;
                     }
                  }
               }
            }
         }
      }

      if !updated {
         for k in i..end {
            let key_bytes = keys[k];
            let val_bytes = unsafe { std::slice::from_raw_parts(vals[k].0, vals[k].1) };
            if entries[k].is_null() && !has_replication {
               let written = unsafe {
                  store.data.insert_slot_fast_located_pinned_bytes_with(
                     hashes[k],
                     store.data.shard_of(hashes[k]),
                     key_bytes,
                     || {
                        crate::storage::value::StoreValue::string_small(
                           crate::storage::value::SmallStr::from_slice(val_bytes),
                        )
                     },
                     &write_epoch,
                     pin,
                  )
               };
               if written {
                  if observing {
                     store.data.touched_bytes(key_bytes);
                  }
               } else {
                  store.set_string_fast_bytes(key_bytes, hashes[k], val_bytes);
               }
            } else {
               conn.store.set_string_auto_bytes_pinned(
                  key_bytes,
                  Some(hashes[k]),
                  entries[k],
                  val_bytes,
                  0,
                  pin,
               );
               if has_replication {
                  conn.store.record_current_value_bytes(key_bytes);
               }
            }
         }
      }
      i = end;
   }
   unsafe {
      out.set_len(old_len + count * 5);
      std::ptr::copy_nonoverlapping(OK_BLOCK.as_ptr(), out.as_mut_ptr().add(old_len), count * 5);
   }
}

/// Runs the `DEL key` commands that arrived together: each key is hashed once, and
/// fetched from memory while the ones before it are removed.
pub(super) fn dispatch_del_run<const CLUSTER: bool>(
   conn: &mut Conn<'_>,
   first_key: (*const u8, usize),
   pin: &customhash::Guard,
) {
   const BATCH: usize = 64;
   const T2: u32 = u32::from_ne_bytes(*b"*2\r\n");
   let store = conn.store;
   let first = unsafe { part_bytes(first_key) };
   if !next_is(conn, b"*2\r\n", b"$3\r\ndel\r") {
      let hint = conn.hint_for(first_key).0;
      let hash = hint.unwrap_or_else(|| store.data.locate_bytes(first).0);
      let deleted = store.del_hashed(first, hash, pin).0;
      return crate::utils::resp::write_boolean(&mut conn.parser.wbuf, deleted);
   }
   let mut keys: [&[u8]; BATCH] = [&[]; BATCH];
   // Where the command after each key starts.
   let mut ends = [0usize; BATCH];
   keys[0] = first;
   ends[0] = conn.parser.pos;
   let mut count = 1;
   while count < BATCH {
      let start = conn.parser.pos;
      let avail = conn.parser.filled - start;
      if avail < 20 {
         break;
      }
      let buf = unsafe { conn.parser.rbuf.as_ptr().add(start) };
      if unsafe { std::ptr::read_unaligned(buf.cast::<u32>()) } != T2 {
         break;
      }
      let Some(key) = conn.parser.try_fast_key_at(buf, avail, b"$3\r\ndel\r") else {
         break;
      };
      let key = unsafe { part_bytes(key) };
      if CLUSTER && !conn.serves(key) {
         conn.parser.pos = start;
         break;
      }
      keys[count] = key;
      ends[count] = conn.parser.pos;
      count += 1;
   }
   if count == 1 {
      let deleted = store.del_bytes(keys[0]);
      return crate::utils::resp::write_boolean(&mut conn.parser.wbuf, deleted);
   }

   let mut hashes = [0u64; BATCH];
   let mut tables = [std::ptr::null(); BATCH];
   let mut entries = [std::ptr::null(); BATCH];
   store.prefetch_slots_write(&keys[..count], &mut hashes[..count], &mut tables[..count]);
   store.probe_and_prefetch_entries_write(
      &tables[..count],
      &hashes[..count],
      &mut entries[..count],
   );
   conn.parser.wbuf.reserve(count * 4);
   for i in 0..count {
      let (deleted, collection) = store.del_hashed(keys[i], hashes[i], pin);
      crate::utils::resp::write_boolean(&mut conn.parser.wbuf, deleted);
      // The caller looks at its time limits between large values.
      if collection {
         conn.parser.pos = ends[i];
         return;
      }
   }
}

pub(super) fn dispatch_json_set_run(
   conn: &mut Conn<'_>,
   first_raw: &[(*const u8, usize)],
   pin: &customhash::Guard,
) -> bool {
   if first_raw.len() != 4 {
      return false;
   }
   let first_path = unsafe { part_bytes(first_raw[2]) };
   if !matches!(first_path, b"." | b"$") {
      return false;
   }
   const BATCH: usize = 256;
   let mut keys: [&[u8]; BATCH] = [&[]; BATCH];
   let mut vals: [(*const u8, usize); BATCH] = [(std::ptr::null(), 0); BATCH];
   let mut hashes = [0u64; BATCH];
   let mut tables = [std::ptr::null(); BATCH];

   keys[0] = unsafe { part_bytes(first_raw[1]) };
   vals[0] = first_raw[3];
   let mut count = 1;

   while count < BATCH {
      let avail = conn.parser.filled - conn.parser.pos;
      if avail < 32 {
         break;
      }
      let buf = unsafe { conn.parser.rbuf.as_ptr().add(conn.parser.pos) };
      if let Some((k_ptr, v_ptr)) = conn.parser.try_fast_json_set_key_val_at(buf, avail) {
         keys[count] = unsafe { std::slice::from_raw_parts(k_ptr.0, k_ptr.1) };
         vals[count] = v_ptr;
         count += 1;
      } else {
         break;
      }
   }

   if count == 1 {
      let (hint, entry) = conn.hint_for(first_raw[1]);
      let out = &mut conn.parser.wbuf;
      let key = part_key(first_raw[1]);
      let Some(val) = part_str(out, first_raw[3]) else {
         return true;
      };
      if !conn.store.set_json_auto(key, hint, entry, val) {
         crate::utils::resp::write_store_err(out, "ERR invalid JSON");
         return true;
      }
      if conn.store.has_replication() {
         conn.store.record_current_value(key);
      }
      crate::utils::resp::write_ok(out);
      return true;
   }

   conn
      .store
      .prefetch_slots_write(&keys[..count], &mut hashes[..count], &mut tables[..count]);
   let store = conn.store;
   let epoch = store.data.write_epoch();
   let out = &mut conn.parser.wbuf;
   out.reserve(count * 5);

   for i in 0..count {
      let key_str = crate::storage::key_str(keys[i]);
      let val_bytes = unsafe { std::slice::from_raw_parts(vals[i].0, vals[i].1) };
      let Ok(val_str) = std::str::from_utf8(val_bytes) else {
         crate::utils::resp::write_err(out, "invalid UTF-8 in request");
         continue;
      };
      if !crate::storage::value::json_scan::is_valid(val_str) {
         crate::utils::resp::write_store_err(out, "ERR invalid JSON");
         continue;
      }
      let hash = hashes[i];
      store.data.insert_str_hashed_pinned(
         key_str,
         crate::storage::value::StoreValue::json_str(val_str),
         hash,
         store.data.shard_of(hash),
         &epoch,
         pin,
      );
      crate::utils::resp::write_ok(out);
      if conn.store.has_replication() {
         conn.store.record_current_value(key_str);
      }
   }

   true
}

pub(super) fn dispatch_repeated_read_run(conn: &mut Conn<'_>, first: &[(*const u8, usize)]) {
   let mut saved = [(std::ptr::null(), 0); 8];
   saved[..first.len()].copy_from_slice(first);
   let first = &saved[..first.len()];
   let id = cmd_id(unsafe { part_bytes(first[0]) });
   let mut count = 1;
   while count < 256 {
      let start = conn.parser.pos;
      match conn.parser.parse_one() {
         ParseResult::Complete => {
            let next = &conn.parser.parts_raw;
            if next.len() == first.len()
               && cmd_id(unsafe { part_bytes(next[0]) }) == id
               && next[1..]
                  .iter()
                  .zip(&first[1..])
                  .all(|(&a, &b)| unsafe { part_bytes(a) == part_bytes(b) })
            {
               count += 1;
            } else {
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
   let start = conn.parser.wbuf.len();
   dispatch_raw(conn, first);
   crate::utils::resp::repeat_reply(&mut conn.parser.wbuf, start, count);
}

pub(super) fn dispatch_setbit_run(conn: &mut Conn<'_>, first: &[(*const u8, usize)]) {
   let store = conn.store;
   let _write_epoch = store.data.write_epoch();
   dispatch_raw(conn, first);
   for _ in 1..256 {
      let start = conn.parser.pos;
      match conn.parser.parse_one() {
         ParseResult::Complete => {
            let raw = unsafe {
               std::slice::from_raw_parts(
                  conn.parser.parts_raw.as_ptr(),
                  conn.parser.parts_raw.len(),
               )
            };
            if raw.len() == 4 && cmd_id(unsafe { part_bytes(raw[0]) }) == CmdId::Setbit {
               dispatch_raw(conn, raw);
            } else {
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
}

pub(super) fn dispatch_json_get_run(
   conn: &mut Conn<'_>,
   first_raw: &[(*const u8, usize)],
   read_only: bool,
) -> bool {
   if first_raw.len() != 3 {
      return false;
   }
   let path = unsafe { part_bytes(first_raw[2]) };
   if path != b"." {
      return false;
   }
   const BATCH: usize = 256;
   let mut keys: [&[u8]; BATCH] = [&[]; BATCH];
   let mut hashes = [0u64; BATCH];
   let mut tables = [std::ptr::null(); BATCH];
   let mut entries = [std::ptr::null(); BATCH];

   keys[0] = unsafe { part_bytes(first_raw[1]) };
   let mut count = 1;

   while count < BATCH {
      let avail = conn.parser.filled - conn.parser.pos;
      if avail < 24 {
         break;
      }
      let buf = unsafe { conn.parser.rbuf.as_ptr().add(conn.parser.pos) };
      if let Some(k_ptr) = conn.parser.try_fast_json_get_key_at(buf, avail) {
         keys[count] = unsafe { std::slice::from_raw_parts(k_ptr.0, k_ptr.1) };
         count += 1;
      } else {
         break;
      }
   }

   if count == 1 || keys[1..count].iter().all(|key| *key == keys[0]) {
      let out = &mut conn.parser.wbuf;
      let start = out.len();
      let key = part_key(first_raw[1]);
      match conn.store.json_get_to_buf(key, &["."], out) {
         Ok(true) => {}
         Ok(false) => crate::utils::resp::write_nil(out),
         Err(e) => crate::utils::resp::write_store_err(out, e),
      }
      crate::utils::resp::repeat_reply(out, start, count);
      return true;
   }

   let store = conn.store;
   let read_epoch = if read_only && count >= READ_EPOCH_MIN {
      store.data.try_read_epoch()
   } else {
      None
   };

   conn
      .store
      .prefetch_slots(&keys[..count], &mut hashes[..count], &mut tables[..count]);
   if read_epoch.is_some() {
      conn.store.probe_and_prefetch_entries(
         &tables[..count],
         &hashes[..count],
         &mut entries[..count],
      );
   } else {
      conn.store.probe_and_prefetch_entries_write(
         &tables[..count],
         &hashes[..count],
         &mut entries[..count],
      );
   }

   let out = &mut conn.parser.wbuf;
   out.reserve(count * 64);

   for i in 0..count {
      let p = entries[i];
      let mut found = false;
      if !p.is_null() {
         let e = unsafe { &*p.cast::<customhash::Entry<crate::storage::value::StoreValue>>() };
         let state = e.state.load(std::sync::atomic::Ordering::Relaxed);
         let expected = ((hashes[i] as u32 as u64) << 32) | customhash::STATE_OCCUPIED;
         if (state & (0xFFFF_FFFF_0000_0000 | customhash::STATE_OCCUPIED)) == expected
            && e.key.eq_bytes(keys[i])
         {
            let read = if read_epoch.is_some() && state & customhash::STATE_LOCK == 0 {
               None
            } else {
               let Some(read) = e.read() else {
                  crate::utils::resp::write_nil(out);
                  continue;
               };
               Some(read)
            };
            let val = match &read {
               Some(read) => &**read,
               None => unsafe { (*e.value.get()).assume_init_ref() },
            };
            if val.expires_ms == 0 || !val.is_expired() {
               if let Some(raw) = val.value.as_json_str() {
                  crate::utils::resp::write_bulk(out, raw);
                  found = true;
               }
            }
         }
      }
      if !found {
         let key_str = crate::storage::key_str(keys[i]);
         match conn.store.json_get_to_buf(key_str, &["."], out) {
            Ok(true) => {}
            Ok(false) => crate::utils::resp::write_nil(out),
            Err(e) => crate::utils::resp::write_store_err(out, e),
         }
      }
   }
   true
}

type ReadHandler = fn(&[&str], &Store, &mut Vec<u8>);

/// Stream commands that need no more of `dispatch` than the capture of what they changed.
#[inline]
fn stream_handler(id: CmdId, raw: &[(*const u8, usize)]) -> Option<ReadHandler> {
   use crate::commands::stream;
   let waits = || park::is_blocking_stream_read(unsafe { part_bytes(raw[0]) }, raw);
   match id {
      CmdId::Xadd => Some(stream::xadd),
      CmdId::Xack => Some(stream::xack),
      CmdId::Xread if !waits() => Some(stream::xread),
      CmdId::Xreadgroup if !waits() => Some(stream::xreadgroup),
      _ => None,
   }
}

/// Reads whose handler is all that `dispatch` would run for them.
#[inline]
fn plain_read(id: CmdId) -> Option<ReadHandler> {
   use crate::commands::{
      bitmap, connection, hash, json, keys, list, scan, set, stream, string, zset,
   };
   Some(match id {
      CmdId::Exists => keys::exists_check,
      CmdId::Ttl => keys::ttl_check,
      CmdId::Pttl => keys::pttl_check,
      CmdId::Type => connection::type_of,
      CmdId::Strlen => string::strlen,
      CmdId::Hlen => hash::hlen,
      CmdId::Llen => list::llen,
      CmdId::Scard => set::scard,
      CmdId::Zcard => zset::zcard,
      CmdId::Hexists => hash::hexists,
      CmdId::Sismember => set::sismember,
      CmdId::Zscore => zset::zscore,
      CmdId::Lrange => list::lrange,
      CmdId::Lindex => list::lindex,
      CmdId::Hmget => hash::hmget,
      CmdId::Hgetall => hash::hgetall,
      CmdId::Smembers => set::smembers,
      CmdId::Mget => string::mget,
      CmdId::Getrange => string::getrange,
      CmdId::Getbit => bitmap::getbit,
      CmdId::Xlen => stream::xlen,
      CmdId::Xrange => stream::xrange,
      CmdId::Xrevrange => stream::xrevrange,
      CmdId::Scan => scan::scan,
      CmdId::JsonGet => json::json_get,
      _ => return None,
   })
}

#[inline]
pub(super) fn dispatch_raw(conn: &mut Conn<'_>, raw: &[(*const u8, usize)]) {
   if raw.is_empty() {
      return;
   }
   dispatch_raw_id(conn, raw, cmd_id(unsafe { part_bytes(raw[0]) }));
}

/// For the LRU policies of `maxmemory`. Looking at a key's state is no use of it.
#[cold]
fn note_key_use(store: &Store, cmd: &[u8], raw: &[(*const u8, usize)]) {
   const LOOKS: [&[u8]; 6] = [
      b"OBJECT",
      b"TTL",
      b"PTTL",
      b"TYPE",
      b"EXPIRETIME",
      b"PEXPIRETIME",
   ];
   if LOOKS.iter().any(|name| cmd.eq_ignore_ascii_case(name)) {
      return;
   }
   let args: smallvec::SmallVec<[&[u8]; 16]> = raw[1..]
      .iter()
      .map(|&part| unsafe { part_bytes(part) })
      .collect();
   for index in crate::cluster::key_indices(cmd, &args) {
      store.note_use(args[index]);
   }
}

/// `id` is `cmd_id` of `raw[0]`.
#[inline]
pub(super) fn dispatch_raw_id(conn: &mut Conn<'_>, raw: &[(*const u8, usize)], id: CmdId) {
   if raw.is_empty() {
      return;
   }

   let cmd_len = raw[0].1;
   let cmd: &[u8] = unsafe { part_bytes(raw[0]) };

   if is_null_store() {
      let out = &mut conn.parser.wbuf;
      if id == CmdId::Get {
         out.extend_from_slice(b"$5\r\nvalue\r\n");
      } else if id == CmdId::Ping {
         out.extend_from_slice(b"+PONG\r\n");
      } else {
         out.extend_from_slice(b"+OK\r\n");
      }
      return;
   }

   if !conn.authenticated {
      handle_unauth(conn, raw, cmd);
      return;
   }

   if conn.store.tracks_use() {
      note_key_use(conn.store, cmd, raw);
   }

   // RESP3 tells messages from replies, so its subscribers may send any command.
   if matches!(conn.mode, ConnMode::Subscribed { .. })
      && (!conn.resp3 || crate::handler::dispatch::ends_subscription(cmd))
   {
      if id == CmdId::Ping {
         if raw.len() > 2 {
            crate::utils::resp::write_wrong_args(&mut conn.parser.wbuf, "ping");
         } else {
            conn.parser.wbuf.extend_from_slice(b"*2\r\n$4\r\npong\r\n");
            let message = raw
               .get(1)
               .map_or(&[][..], |part| unsafe { part_bytes(*part) });
            crate::utils::resp::write_bulk_bytes(&mut conn.parser.wbuf, message);
         }
      } else if [
         b"SUBSCRIBE".as_slice(),
         b"UNSUBSCRIBE",
         b"PSUBSCRIBE",
         b"PUNSUBSCRIBE",
         b"ASKING",
         b"RESET",
         b"QUIT",
      ]
      .iter()
      .any(|allowed| cmd.eq_ignore_ascii_case(allowed))
      {
         dispatch_text(conn, raw);
      } else {
         crate::utils::resp::write_err(
            &mut conn.parser.wbuf,
            "Command not allowed in subscribed state",
         );
      }
      return;
   }

   if id == CmdId::Auth {
      handle_auth(conn, raw);
      return;
   } else if id == CmdId::Hello {
      handle_hello(conn, raw);
      return;
   }

   if !conn.mode.executing_transaction()
      && !conn.store.cluster.enabled
      && !conn.store.at_key_capacity()
   {
      match id {
         CmdId::Get if raw.len() == 2 => {
            dispatch_get_run::<false, false>(conn, raw[1], false, &customhash::pin());
            return;
         }
         CmdId::Set if raw.len() == 3 => {
            dispatch_set_run::<false>(conn, raw[1], raw[2], &customhash::pin());
            return;
         }
         CmdId::Del if raw.len() == 2 => {
            let key = unsafe { part_bytes(raw[1]) };
            crate::utils::resp::write_boolean(&mut conn.parser.wbuf, conn.store.del_bytes(key));
            return;
         }
         _ if id.is_string_op() && dispatch_string_op(conn, id, raw) => return,
         _ if try_simple(conn, id, raw) => return,
         CmdId::Zadd if raw.len() == 4 => {
            let out = &mut conn.parser.wbuf;
            let key = part_key(raw[1]);
            let score = crate::utils::resp::fast_parse_f64_bytes(unsafe { part_bytes(raw[2]) });
            if score.is_none() && part_str(out, raw[2]).is_none() {
               return;
            }
            let member = part_key(raw[3]);
            if let Some(score) = score.filter(|s| !s.is_nan()) {
               match conn.store.zadd(key, &[(score, member)], Default::default()) {
                  Ok(n) => {
                     if conn.store.has_replication() {
                        conn.store.record_member(key, member);
                     }
                     crate::utils::resp::write_integer(out, n as i64)
                  }
                  Err(_) => crate::utils::resp::write_wrong_type(out),
               }
            } else {
               out.extend_from_slice(b"-ERR value is not a valid float\r\n");
            }
            return;
         }
         CmdId::Xadd if raw.len() == 5 => {
            let out = &mut conn.parser.wbuf;
            let key = part_key(raw[1]);
            let Some(id_str) = part_str(out, raw[2]) else {
               return;
            };
            let f = part_key(raw[3]);
            let v = part_key(raw[4]);
            match conn.store.xadd_id(key, id_str, &[(f, v)], None, false) {
               Ok(Some(id)) => {
                  id.write_to_resp(out);
                  if conn.store.has_replication() {
                     conn.store.record_current_value(key);
                  }
               }
               Ok(None) => crate::utils::resp::write_nil(out),
               Err(e) => crate::utils::resp::write_store_err(out, e),
            }
            return;
         }
         CmdId::Expire if raw.len() == 3 => {
            let out = &mut conn.parser.wbuf;
            let key = unsafe { part_bytes(raw[1]) };
            let Some(secs) = part_str(out, raw[2]) else {
               return;
            };
            let reply = match secs
               .parse::<i64>()
               .ok()
               .and_then(crate::storage::value::expiry_from_secs_signed)
            {
               Some(exp) => {
                  let ok = conn.store.expire_ms_bytes(key, exp);
                  if ok && conn.store.has_replication() {
                     conn.store.record_current_value_bytes(key);
                  }
                  if ok {
                     crate::utils::resp::ONE
                  } else {
                     crate::utils::resp::ZERO
                  }
               }
               None => b"-ERR invalid expire time in 'expire' command\r\n" as &[u8],
            };
            out.extend_from_slice(reply);
            return;
         }
         CmdId::Setbit if raw.len() == 4 => {
            let out = &mut conn.parser.wbuf;
            let key = part_key(raw[1]);
            let Some(offset_str) = part_str(out, raw[2]) else {
               return;
            };
            let Some(value_str) = part_str(out, raw[3]) else {
               return;
            };
            if let (Ok(off), Ok(val)) = (offset_str.parse::<u64>(), value_str.parse::<u8>()) {
               if val <= 1 {
                  match conn.store.setbit(key, off, val == 1) {
                     Ok(prev) => {
                        if conn.store.has_replication() {
                           conn.store.record_current_value(key);
                        }
                        crate::utils::resp::write_integer(out, prev as i64);
                     }
                     Err(e) => crate::utils::resp::write_store_err(out, e),
                  }
               } else {
                  out.extend_from_slice(b"-ERR bit is not an integer or out of range\r\n");
               }
            } else {
               out.extend_from_slice(b"-ERR value is not an integer or out of range\r\n");
            }
            return;
         }
         CmdId::Geoadd if raw.len() == 5 => {
            let out = &mut conn.parser.wbuf;
            let key = part_key(raw[1]);
            let Some(lon_str) = part_str(out, raw[2]) else {
               return;
            };
            let Some(lat_str) = part_str(out, raw[3]) else {
               return;
            };
            let member = part_key(raw[4]);
            if let (Ok(lon), Ok(lat)) = (lon_str.parse::<f64>(), lat_str.parse::<f64>()) {
               if (-180.0..=180.0).contains(&lon) && (-85.05112878..=85.05112878).contains(&lat) {
                  match conn
                     .store
                     .geoadd(key, &[(lon, lat, member)], false, false, false)
                  {
                     Ok(n) => {
                        if conn.store.has_replication() {
                           conn.store.record_current_value(key);
                        }
                        crate::utils::resp::write_integer(out, n as i64);
                     }
                     Err(e) => crate::utils::resp::write_store_err(out, e),
                  }
               } else {
                  out.extend_from_slice(b"-ERR invalid longitude,latitude pair\r\n");
               }
            } else {
               out.extend_from_slice(b"-ERR value is not a valid float\r\n");
            }
            return;
         }
         CmdId::Pfcount if raw.len() == 2 => {
            let out = &mut conn.parser.wbuf;
            let key = part_key(raw[1]);
            match conn.store.pfcount(&[key]) {
               Ok(n) => crate::utils::resp::write_integer(out, n as i64),
               Err(e) => crate::utils::resp::write_store_err(out, e),
            }
            return;
         }
         CmdId::Geodist if raw.len() == 4 => {
            let out = &mut conn.parser.wbuf;
            let key = part_key(raw[1]);
            let m1 = part_key(raw[2]);
            let m2 = part_key(raw[3]);
            match conn
               .store
               .geodist(key, m1, m2, crate::storage::geo::GeoUnit::M)
            {
               Ok(Some(d)) => crate::utils::resp::write_float(out, d),
               Ok(None) => crate::utils::resp::write_nil(out),
               Err(e) => crate::utils::resp::write_store_err(out, e),
            }
            return;
         }
         CmdId::Publish if raw.len() == 3 => {
            let out = &mut conn.parser.wbuf;
            let channel = part_key(raw[1]);
            let message = unsafe { part_bytes(raw[2]) };
            let n = conn.pubsub.publish_bytes(channel, message);
            crate::utils::resp::write_integer(out, n as i64);
            return;
         }
         CmdId::Bitcount if raw.len() == 2 => {
            let out = &mut conn.parser.wbuf;
            let key = part_key(raw[1]);
            match conn.store.bitcount(key, 0, -1, false) {
               Ok(c) => crate::utils::resp::write_integer(out, c as i64),
               Err(_) => crate::utils::resp::write_wrong_type(out),
            }
            return;
         }
         CmdId::JsonSet if raw.len() == 4 => {
            let out = &mut conn.parser.wbuf;
            let key = part_key(raw[1]);
            let Some(path) = part_str(out, raw[2]) else {
               return;
            };
            let Some(value) = part_str(out, raw[3]) else {
               return;
            };
            match conn.store.json_set(key, path, value, false, false) {
               Ok(true) => {
                  if conn.store.has_replication() {
                     conn.store.record_current_value(key);
                  }
                  crate::utils::resp::write_ok(out);
               }
               Ok(false) => crate::utils::resp::write_nil(out),
               Err(e) => crate::utils::resp::write_store_err(out, e),
            }
            return;
         }
         CmdId::JsonGet if raw.len() == 2 || raw.len() == 3 => {
            let out = &mut conn.parser.wbuf;
            let key = part_key(raw[1]);
            let res = if raw.len() == 2 {
               conn.store.json_get_to_buf(key, &[], out)
            } else {
               let Some(path) = part_str(out, raw[2]) else {
                  return;
               };
               conn.store.json_get_to_buf(key, &[path], out)
            };
            match res {
               Ok(true) => {}
               Ok(false) => crate::utils::resp::write_nil(out),
               Err(e) => crate::utils::resp::write_store_err(out, e),
            }
            return;
         }
         _ => {
            if let Some(handler) = plain_read(id) {
               let store = conn.store;
               let out = &mut conn.parser.wbuf;
               if !with_text_parts(raw, |parts| handler(parts, store, out)) {
                  crate::utils::resp::write_err(out, "invalid UTF-8 in request");
               }
               return;
            }
            if let Some(handler) = stream_handler(id, raw) {
               let store = conn.store;
               let out = &mut conn.parser.wbuf;
               let at = out.len();
               let ran = with_text_parts(raw, |parts| {
                  handler(parts, store, out);
                  crate::handler::dispatch::record_mutation(store, parts, &out[at..]);
               });
               if !ran {
                  crate::utils::resp::write_err(out, "invalid UTF-8 in request");
               }
               return;
            }
         }
      }
   }

   // Only pay for the write gate when cluster is actually enabled and the
   // command is a write.
   let cluster_is_write = conn.store.cluster.enabled && crate::cluster::is_write_command(cmd);

   if cmd.len() == 4 && cmd.eq_ignore_ascii_case(b"WAIT") && !conn.mode.executing_transaction() {
      park::dispatch_wait(conn, raw);
      return;
   }

   let store = conn.store;
   // A transaction took its ticket with the isolation it runs under.
   let (mut _ticket, mut _isolation) = (None, None);
   if cluster_is_write && !conn.mode.executing_transaction() {
      if super::transaction::is_atomic(cmd) {
         let (ticket, isolation) = store.begin_atomic_write(conn.worker);
         (_ticket, _isolation) = (Some(ticket), Some(isolation));
      } else {
         _ticket = Some(store.begin_write(conn.worker));
      }
   }

   // EXEC has routed the commands of its transaction already.
   if conn.store.cluster.enabled
      && !conn.mode.executing_transaction()
      && !cluster_admits(conn, id, cmd, raw, cluster_is_write)
   {
      return;
   }
   // Only now: the node that a client is sent to may have room.
   if let Some(refusal) = store.refusal(cmd, conn.mode.executing_transaction()) {
      conn.parser.wbuf.extend_from_slice(refusal);
      return;
   }

   if !conn.mode.executing_transaction() && migrate::is_migrate(cmd) {
      drop((_ticket, _isolation));
      migrate::dispatch(conn, raw);
      return;
   }
   if !conn.mode.executing_transaction() && park::is_blocking_cmd(cmd) {
      park::dispatch_blocking(conn, raw);
      return;
   }
   if !conn.mode.executing_transaction() && park::is_blocking_stream_read(cmd, raw) {
      park::dispatch_stream_read(conn, raw);
      return;
   }

   match id {
      CmdId::Set if raw.len() == 3 => {
         dispatch_set_one(conn, raw[1], raw[2], &customhash::pin());
         return;
      }
      CmdId::Get if raw.len() == 2 => {
         let (hint, entry) = conn.hint_for(raw[1]);
         let out = &mut conn.parser.wbuf;
         let key = unsafe { part_bytes(raw[1]) };
         if !conn.store.get_to_buf_auto_bytes(key, hint, entry, out) {
            out.extend_from_slice(b"$-1\r\n");
         }
         return;
      }
      CmdId::Del if raw.len() == 2 => {
         let key = unsafe { part_bytes(raw[1]) };
         if conn.store.del_bytes(key) {
            conn.parser.wbuf.extend_from_slice(b":1\r\n");
         } else {
            conn.parser.wbuf.extend_from_slice(b":0\r\n");
         }
         return;
      }
      _ if id.is_string_op() && dispatch_string_op(conn, id, raw) => return,
      _ if try_simple(conn, id, raw) => return,
      CmdId::Expire if raw.len() == 3 => {
         let out = &mut conn.parser.wbuf;
         let key = part_key(raw[1]);
         let Some(secs) = part_str(out, raw[2]) else {
            return;
         };
         let reply = match secs
            .parse::<i64>()
            .ok()
            .and_then(crate::storage::value::expiry_from_secs_signed)
         {
            Some(exp) => {
               let ok = conn.store.expire_ms(key, exp);
               if conn.store.has_replication() {
                  conn.store.record_current_value(key);
               }
               if ok {
                  crate::utils::resp::ONE
               } else {
                  crate::utils::resp::ZERO
               }
            }
            None => b"-ERR invalid expire time in 'expire' command\r\n" as &[u8],
         };
         conn.parser.wbuf.extend_from_slice(reply);
         return;
      }
      _ => {}
   }
   if cmd_len == 9
      && (cmd.eq_ignore_ascii_case(b"FT.SEARCH") || cmd.eq_ignore_ascii_case(b"FT.HYBRID"))
      && raw.len() >= 3
   {
      return ft_search_raw(conn, raw);
   }
   if !conn.mode.executing_transaction() {
      if is_offloaded_ft(cmd) {
         return ft_offload_generic(conn, raw);
      }
      if let Some(offload) = extension_offload(conn.store, cmd, raw) {
         return offload_extension(conn, raw, offload);
      }
   }

   dispatch_text(conn, raw);
}

/// Runs the simple commands that need the same work with and without the checks of the full path.
#[inline(always)]
fn try_simple(conn: &mut Conn<'_>, id: CmdId, raw: &[(*const u8, usize)]) -> bool {
   let out = &mut conn.parser.wbuf;
   match id {
      CmdId::Hget if raw.len() == 3 => {
         let key = part_key(raw[1]);
         let field = part_key(raw[2]);
         match conn.store.hget_to_buf(key, field, out) {
            Ok(true) => {}
            Ok(false) => crate::utils::resp::write_nil(out),
            Err(_) => crate::utils::resp::write_wrong_type(out),
         }
      }
      CmdId::Ping if raw.len() == 1 => out.extend_from_slice(crate::utils::resp::PONG),
      CmdId::Ping if raw.len() == 2 => {
         crate::utils::resp::write_bulk_bytes(out, unsafe { part_bytes(raw[1]) });
      }
      CmdId::Zadd if raw.len() == 4 && conn.store.replication.get().is_some() => {
         return with_text_parts(raw, |parts| {
            collection_run::run_one(crate::commands::zset::zadd, parts, conn.store, out);
         });
      }
      _ if id.is_collection_write(raw.len()) => write_collection(conn.store, id, raw, out),
      _ if id.is_zset() => return run_zset(conn.store, id, raw, out),
      _ => return false,
   }
   true
}

/// Runs a sorted set command without the steps of `dispatch_text` that do nothing
/// for it; false, with nothing done, for the forms left to that.
fn run_zset(store: &Store, id: CmdId, raw: &[(*const u8, usize)], out: &mut Vec<u8>) -> bool {
   use crate::commands::zset;
   const PARTS: usize = 8;
   let (handler, writes, any_bytes): (ReadHandler, bool, bool) = match id {
      // The caller answers a single new member, with an error text of its own.
      CmdId::Zadd if raw.len() != 4 => (zset::zadd, true, true),
      CmdId::Zincrby => (zset::zincrby, true, true),
      CmdId::Zrem => (zset::zrem, true, true),
      CmdId::Zpopmin => (zset::zpopmin, true, false),
      CmdId::Zpopmax => (zset::zpopmax, true, false),
      CmdId::Zcard => (zset::zcard, false, false),
      CmdId::Zscore => (zset::zscore, false, true),
      CmdId::Zmscore => (zset::zmscore, false, true),
      CmdId::Zrank => (zset::zrank, false, true),
      CmdId::Zrevrank => (zset::zrevrank, false, true),
      CmdId::Zcount => (zset::zcount, false, false),
      CmdId::Zrange => (zset::zrange, false, true),
      CmdId::Zrevrange => (zset::zrevrange, false, true),
      CmdId::Zrangebyscore => (zset::zrangebyscore, false, false),
      CmdId::Zrevrangebyscore => (zset::zrevrangebyscore, false, false),
      _ => return false,
   };
   let mut stack = [""; PARTS];
   let mut heap = Vec::new();
   let parts: &[&str] = if raw.len() <= PARTS {
      for (text, &part) in stack.iter_mut().zip(raw) {
         *text = part_key(part);
      }
      &stack[..raw.len()]
   } else {
      heap.extend(raw.iter().map(|&part| part_key(part)));
      &heap
   };
   let start = out.len();
   handler(parts, store, out);
   if out.get(start) == Some(&b'-') {
      // Nothing was done. Bytes that are not text have an error of their own.
      let is_text = |part: &&str| std::str::from_utf8(part.as_bytes()).is_ok();
      if !any_bytes && !parts.iter().skip(2).all(is_text) {
         out.truncate(start);
         return false;
      }
   } else if writes && store.has_replication() {
      crate::handler::dispatch::record_collection_change(store, parts);
   }
   true
}

fn dispatch_text(conn: &mut Conn<'_>, raw: &[(*const u8, usize)]) {
   if !with_text_parts(raw, |parts| dispatch(conn, parts)) {
      crate::utils::resp::write_err(&mut conn.parser.wbuf, "invalid UTF-8 in request");
   }
}

/// Calls `f` with the arguments as text; false (without calling it) when one is
/// binary and its command doesn't take binary there.
fn with_text_parts(raw: &[(*const u8, usize)], f: impl FnOnce(&[&str])) -> bool {
   const STACK_CAP: usize = 32;
   let mut stack = [""; STACK_CAP];
   let mut heap: Vec<&str> = Vec::new();
   let parts: &mut [&str] = if raw.len() <= STACK_CAP {
      &mut stack[..raw.len()]
   } else {
      heap.resize(raw.len(), "");
      &mut heap
   };
   let mut text = true;
   for (part, &raw) in parts.iter_mut().zip(raw) {
      text &= crate::utils::util::is_utf8(unsafe { part_bytes(raw) });
      *part = part_key(raw);
   }
   if !text && !crate::commands::binary::accepts(parts) {
      return false;
   }
   f(parts);
   true
}

/// `MSET` without stopping the other workers. `false`: nothing was done, and the
/// command has to run under the exclusive guard.
pub(super) fn try_mset_shared(conn: &mut Conn<'_>, raw: &[(*const u8, usize)]) -> bool {
   let store = conn.store;
   if raw.len() < 3
      || raw.len().is_multiple_of(2)
      || store.cluster.enabled
      || store.at_key_capacity()
      || is_null_store()
   {
      return false;
   }
   let mut pairs: smallvec::SmallVec<[(&[u8], &[u8]); 16]> = smallvec::SmallVec::new();
   for &[key, value] in raw[1..].as_chunks::<2>().0 {
      let (key, value) = unsafe { (part_bytes(key), part_bytes(value)) };
      pairs.push((key, value));
   }
   if !store.try_mset(conn.worker, &pairs) {
      return false;
   }
   if store.tracks_use() {
      pairs.iter().for_each(|(key, _)| store.note_use(key));
   }
   if store.has_replication() {
      for (key, _) in &pairs {
         store.record_current_value_bytes(key);
      }
   }
   conn.parser.wbuf.extend_from_slice(b"+OK\r\n");
   true
}

/// Answers an `MSETNX` that some existing key refuses, writing nothing. `false`: it has to run under the exclusive
/// guard, which alone can tell that every key is absent.
pub(super) fn msetnx_refused(conn: &mut Conn<'_>, raw: &[(*const u8, usize)]) -> bool {
   if raw.len() < 3
      || raw.len().is_multiple_of(2)
      || conn.store.cluster.enabled
      || conn.store.at_key_capacity()
   {
      return false;
   }
   let pairs = raw[1..].as_chunks::<2>().0;
   let exists = pairs
      .iter()
      .any(|&[key, _]| conn.store.exists(part_key(key)));
   if exists {
      conn.parser.wbuf.extend_from_slice(crate::utils::resp::ZERO);
   }
   exists
}

/// Whether a command of `args` parts may look at more than one key. Unknown
/// commands count.
#[inline]
pub(super) fn is_multi_key(id: CmdId, cmd: &[u8], args: usize) -> bool {
   if id.is_string_op() || args == 2 && matches!(id, CmdId::Del | CmdId::Exists) {
      return false;
   }
   if id.fits_read_run(args) || id.is_collection_write(args) {
      return false;
   }
   // MGET reads under a map epoch, which an MSET cannot overlap.
   !matches!(id, CmdId::Get | CmdId::Ping | CmdId::Publish | CmdId::Mget)
      && !id.is_zset()
      && (!crate::cluster::is_single_key(cmd)
      // Routed by their first key, but they can name others.
      || cmd.eq_ignore_ascii_case(b"SORT")
      || cmd.eq_ignore_ascii_case(b"PFCOUNT"))
}

/// Whether a key of the command is being sent to another node right now.
#[cold]
fn names_moving_key(store: &Store, cmd: &[u8], raw: &[(*const u8, usize)]) -> bool {
   let args: Vec<&[u8]> = raw[1..]
      .iter()
      .map(|&part| unsafe { part_bytes(part) })
      .collect();
   store.any_moving(crate::cluster::key_indices(cmd, &args).map(|index| args[index]))
}

/// How many of the command's keys this node still holds, and how many it has.
#[cold]
fn keys_held(conn: &Conn<'_>, cmd: &[u8], raw: &[(*const u8, usize)]) -> (usize, usize) {
   let args: Vec<&[u8]> = raw[1..]
      .iter()
      .map(|&part| unsafe { part_bytes(part) })
      .collect();
   crate::cluster::key_indices(cmd, &args).fold((0, 0), |(held, keys), index| {
      let value = conn.store.data.get_ref_bytes(args[index]);
      let here = value.is_some_and(|value| !value.is_expired());
      (held + usize::from(here), keys + 1)
   })
}

/// Routes a command of a transaction; `false` when it cannot run here and the
/// answer says why.
pub(super) fn admits_queued(conn: &mut Conn<'_>, raw: &[(*const u8, usize)]) -> bool {
   let cmd = unsafe { part_bytes(raw[0]) };
   let is_write = crate::cluster::is_write_command(cmd);
   cluster_admits(conn, cmd_id(cmd), cmd, raw, is_write)
}

/// Whether a client blocked on `keys` may go on waiting here; `false` when it was
/// answered, because they are now another node's.
pub(super) fn admits_blocked(conn: &mut Conn<'_>, keys: &[String], writes: bool) -> bool {
   let cmd: &[u8] = if writes { b"DEL" } else { b"EXISTS" };
   let raw: Vec<_> = std::iter::once(cmd)
      .chain(keys.iter().map(|key| key.as_bytes()))
      .map(|part| (part.as_ptr(), part.len()))
      .collect();
   // It may have been let in by an ASKING, which only an importing slot heeds.
   conn.asking = true;
   cluster_admits(conn, cmd_id(cmd), cmd, &raw, writes)
}

/// What a client needs to connect and find its nodes, none of which reads a key:
/// a replica answers it even while its data is being replaced.
#[cold]
fn answers_while_installing(cmd: &[u8], raw: &[(*const u8, usize)]) -> bool {
   let any = |names: &[&[u8]], name: &[u8]| names.iter().any(|n| name.eq_ignore_ascii_case(n));
   if cmd.eq_ignore_ascii_case(b"CLUSTER") {
      let layout: &[&[u8]] = &[b"SLOTS", b"SHARDS", b"NODES", b"INFO", b"MYID", b"KEYSLOT"];
      return raw
         .get(1)
         .is_some_and(|&part| any(layout, unsafe { part_bytes(part) }));
   }
   let session: &[&[u8]] = &[
      b"HELLO",
      b"AUTH",
      b"CLIENT",
      b"COMMAND",
      b"SELECT",
      b"INFO",
      b"READONLY",
      b"READWRITE",
   ];
   any(session, cmd)
}

#[inline]
fn cluster_admits(
   conn: &mut Conn<'_>,
   id: CmdId,
   cmd: &[u8],
   raw: &[(*const u8, usize)],
   cluster_is_write: bool,
) -> bool {
   if conn.store.replica_installing() && !answers_while_installing(cmd, raw) {
      conn
         .parser
         .wbuf
         .extend_from_slice(b"-CLUSTERDOWN Replica snapshot is installing\r\n");
      return false;
   }
   conn.refresh_topology();
   if cluster_is_write && !conn.local_primary {
      conn
         .parser
         .wbuf
         .extend_from_slice(b"-READONLY You can't write against a read only replica.\r\n");
      return false;
   }

   if cluster_is_write && !conn.store.holds_write_lease() {
      conn.parser.wbuf.extend_from_slice(
         b"-CLUSTERDOWN The cluster is down: this primary cannot reach most of the nodes\r\n",
      );
      return false;
   }

   if cluster_is_write && !conn.store.has_enough_replicas() {
      conn
         .parser
         .wbuf
         .extend_from_slice(b"-NOREPLICAS Not enough good replicas to write.\r\n");
      return false;
   }

   let asking = std::mem::take(&mut conn.asking);

   // The argument slice is materialized only for multi-key commands;
   // keyless and single-key commands skip it.
   let scope = match id {
      CmdId::Get | CmdId::Set => crate::cluster::RoutingScope::FirstKey,
      _ => crate::cluster::routing_scope(cmd),
   };
   let decision = match scope {
      crate::cluster::RoutingScope::Keyless => crate::cluster::RouteDecision::Local,
      crate::cluster::RoutingScope::FirstKey => match raw.get(1) {
         Some(&part) => {
            let (topology, routing) = conn.cached_topology();
            crate::cluster::route_single_key(
               &conn.store.cluster,
               conn.store.cluster_state_ref(),
               topology,
               routing,
               unsafe { part_bytes(part) },
               asking,
            )
         }
         None => crate::cluster::RouteDecision::Local,
      },
      crate::cluster::RoutingScope::ManyKeys => {
         const STACK_ARGS: usize = 32;
         let mut stack_args = [&[][..]; STACK_ARGS];
         if raw.len().saturating_sub(1) > STACK_ARGS {
            let args: Vec<&[u8]> = raw[1..]
               .iter()
               .map(|&part| unsafe { part_bytes(part) })
               .collect();
            route_cached(conn, cmd, &args, asking)
         } else {
            for (index, part) in raw[1..].iter().enumerate() {
               stack_args[index] = unsafe { part_bytes(*part) };
            }
            let args = &stack_args[..raw.len() - 1];
            route_cached(conn, cmd, args, asking)
         }
      }
   };
   let decision = match decision {
      // Looked at before what is held: a key stops moving once it is gone.
      crate::cluster::RouteDecision::Ask { .. }
         if cluster_is_write && names_moving_key(conn.store, cmd, raw) =>
      {
         conn
            .parser
            .wbuf
            .extend_from_slice(b"-TRYAGAIN The key is being moved to another node\r\n");
         return false;
      }
      // A slot being handed off: keys that are still here are served here.
      crate::cluster::RouteDecision::Ask { .. } => match keys_held(conn, cmd, raw) {
         (0, _) => decision,
         (held, keys) if held == keys => crate::cluster::RouteDecision::Local,
         _ => {
            conn
               .parser
               .wbuf
               .extend_from_slice(b"-TRYAGAIN Multiple keys request during rehashing of slot\r\n");
            return false;
         }
      },
      decision => decision,
   };
   match decision {
      crate::cluster::RouteDecision::Local => {}
      // Nothing here wakes a client that blocks on the primary's keys.
      crate::cluster::RouteDecision::MovedNode { node, .. }
         if conn.readonly
            && !cluster_is_write
            && node == conn.source_index
            && conn.store.is_replica_in_sync()
            && !park::is_blocking_stream_read(cmd, raw) => {}
      other => {
         let topology = conn
            .topology_cache
            .as_ref()
            .map(|(_, topology, _)| topology.as_ref());
         write_route_decision(&mut conn.parser.wbuf, other, topology);
         return false;
      }
   }
   true
}

/// A mixed run may start with a read and contain writes. Hold the handoff
/// ticket before checking ownership. On any refusal, route the first command
/// normally so a later write never turns a successful read into an error.
#[inline(never)]
pub(super) fn dispatch_cluster_mixed(
   conn: &mut Conn<'_>,
   id: CmdId,
   first: &[(*const u8, usize)],
   read_only: &mut bool,
   pin: &customhash::Guard,
) -> bool {
   let strings = matches!(id, CmdId::Get | CmdId::Set);
   let mixed = match (id, first.len()) {
      (CmdId::Get, 2) => next_is(conn, b"*3\r\n", b"$3\r\nset\r"),
      (CmdId::Set, 3) => next_is(conn, b"*2\r\n", b"$3\r\nget\r"),
      _ => read_run::starts_mixed(
         id,
         first.len(),
         &conn.parser.rbuf[conn.parser.pos..conn.parser.filled],
      ),
   };
   if !mixed {
      return false;
   }
   let store = conn.store;
   if store.tracks_use() || store.limits_memory() || store.data.capacity_limit() != usize::MAX {
      return false;
   }
   let writes = strings || id.is_collection_write(first.len());
   let _ticket = writes.then(|| store.begin_write(conn.worker));
   conn.refresh_topology();
   if !conn.local_primary
      || store.replica_installing()
      || !conn.serves(unsafe { part_bytes(first[1]) })
   {
      return false;
   }
   if writes
      && (store.has_replication()
         || crate::storage::persistence::aof::is_full()
         || !store.holds_write_lease()
         || !store.has_enough_replicas())
   {
      return false;
   }
   if strings {
      if !dispatch_mixed_run(conn, first, pin) {
         return false;
      }
      *read_only = false;
   } else {
      read_run::dispatch_mixed(conn, id, first, read_only, pin, writes);
   }
   true
}

pub(super) fn dispatch_cluster_strings<const SET: bool, const STREAM_IO: bool>(
   conn: &mut Conn<'_>,
   first: &[(*const u8, usize)],
   read_only: bool,
   pin: &customhash::Guard,
) {
   let store = conn.store;
   // Held from routing to the last write: a slot handoff waits for it.
   let _ticket = SET.then(|| store.begin_write(conn.worker));
   let (id, cmd): (_, &[u8]) = if SET {
      (CmdId::Set, b"SET")
   } else {
      (CmdId::Get, b"GET")
   };
   if !cluster_admits(conn, id, cmd, first, SET) {
      return;
   }
   if SET && let Some(refusal) = store.refusal(cmd, false) {
      conn.parser.wbuf.extend_from_slice(refusal);
      return;
   }
   // The run ends before the first key that needs a redirect.
   if SET {
      dispatch_set_run::<true>(conn, first[1], first[2], pin);
   } else {
      dispatch_get_run::<STREAM_IO, true>(conn, first[1], read_only, pin);
   }
}

/// Whether `first` and the next command may make a run for `dispatch_cluster_run`. Kept
/// small and apart: every command that is not part of a run pays for it.
#[inline(never)]
pub(super) fn starts_cluster_run(conn: &Conn<'_>, id: CmdId, first: &[(*const u8, usize)]) -> bool {
   // `ASKING` lets in only one command.
   if conn.asking {
      return false;
   }
   if id.is_string_op() {
      return super::string_ops::next_string_op(&conn.parser).is_some();
   }
   (id.fits_read_run(first.len()) || id.is_collection_write(first.len()) && first.len() <= 8)
      && super::read_run::next_is_same_command(conn, first)
}

/// Runs `first` and the commands after it that this node serves too. `false`: nothing was
/// done, and `first` needs the full path.
#[inline(never)]
pub(super) fn dispatch_cluster_run(
   conn: &mut Conn<'_>,
   id: CmdId,
   first: &[(*const u8, usize)],
   read_only: bool,
   pin: &customhash::Guard,
) -> bool {
   let read = id.fits_read_run(first.len());
   let store = conn.store;
   let writes = !read && id != CmdId::Getrange;
   // Held from routing to the last write: a slot handoff waits for it.
   let _ticket = writes.then(|| store.begin_write(conn.worker));
   let cmd = unsafe { part_bytes(first[0]) };
   if !cluster_admits(conn, id, cmd, first, writes) {
      return true;
   }
   if let Some(refusal) = store.refusal(cmd, false) {
      conn.parser.wbuf.extend_from_slice(refusal);
      return true;
   }
   // At most one bounded integer or error reply per command. Keep the
   // per-command results in the inline flag buffers.
   const HOT_RUN: usize = 32;
   const MAX_REPLY: usize = 128;
   // The coalescer consumes only identical keys. Never carry admission
   // across a migrating slot, a capacity boundary or a reply limit.
   if matches!(id, CmdId::Incr | CmdId::Hset | CmdId::Sadd)
      && is_write_run(first)
      && conn.next_is_same_write(first)
      && conn.parser.wbuf.len().saturating_add(HOT_RUN * MAX_REPLY) <= flush_at(conn)
      && store.data.capacity_limit() == usize::MAX
      && !store.limits_memory()
      && !store.tracks_use()
      && conn.serves(unsafe { part_bytes(first[1]) })
   {
      dispatch_write_run::<HOT_RUN>(conn, first);
      return true;
   }
   if id.is_string_op() {
      return super::string_ops::dispatch_string_run::<true>(conn, id, first, pin);
   }
   if read {
      super::read_run::dispatch_read_run::<true>(conn, id, first, read_only, pin);
   } else {
      super::collection_run::dispatch_collection_run::<true>(conn, id, first);
   }
   true
}

/// `dispatch_del_run` up to the first key that needs a redirect.
pub(super) fn dispatch_cluster_del(
   conn: &mut Conn<'_>,
   first: &[(*const u8, usize)],
   pin: &customhash::Guard,
) {
   let store = conn.store;
   // Held from routing to the last delete: a slot handoff waits for it.
   let _ticket = store.begin_write(conn.worker);
   if !cluster_admits(conn, CmdId::Del, b"DEL", first, true) {
      return;
   }
   if let Some(refusal) = store.refusal(b"DEL", false) {
      conn.parser.wbuf.extend_from_slice(refusal);
      return;
   }
   dispatch_del_run::<true>(conn, first[1], pin);
}

/// Route one command against this connection's cached topology snapshot.
#[inline(always)]
pub(super) fn route_cached(
   conn: &Conn<'_>,
   cmd: &[u8],
   args: &[&[u8]],
   asking: bool,
) -> crate::cluster::RouteDecision<'static> {
   let (topology, routing) = conn.cached_topology();
   crate::cluster::route_command_with_snapshot(
      &conn.store.cluster,
      conn.store.cluster_state_ref(),
      topology,
      routing,
      cmd,
      args,
      asking,
   )
}

/// Write a non-Local routing decision into the output buffer.
#[cold]
#[inline(never)]
pub(super) fn write_route_decision(
   out: &mut Vec<u8>,
   decision: crate::cluster::RouteDecision<'_>,
   topology: Option<&crate::cluster::Topology>,
) {
   #[inline]
   fn write_redirect(out: &mut Vec<u8>, kind: &[u8], slot: crate::cluster::Slot, address: &str) {
      out.extend_from_slice(kind);
      crate::utils::resp::write_usize(out, slot.value() as usize);
      out.push(b' ');
      out.extend_from_slice(address.as_bytes());
      out.extend_from_slice(b"\r\n");
   }
   match decision {
      crate::cluster::RouteDecision::Moved { slot, address } => {
         write_redirect(out, b"-MOVED ", slot, address);
      }
      crate::cluster::RouteDecision::MovedNode { slot, node } => {
         if let Some(address) = topology.and_then(|topology| topology.nodes.get(node)) {
            write_redirect(out, b"-MOVED ", slot, &address.address);
         }
      }
      crate::cluster::RouteDecision::Ask { slot, node } => {
         if let Some(address) = topology.and_then(|topology| topology.nodes.get(node)) {
            write_redirect(out, b"-ASK ", slot, &address.address);
         }
      }
      crate::cluster::RouteDecision::CrossSlot => {
         out.extend_from_slice(b"-CROSSSLOT Keys in request don't hash to the same slot\r\n");
      }
      crate::cluster::RouteDecision::Unassigned(_) => {
         out.extend_from_slice(b"-CLUSTERDOWN Hash slot not served\r\n");
      }
      crate::cluster::RouteDecision::Local => {}
   }
}

#[inline(never)]
pub(super) fn handle_auth(conn: &mut Conn<'_>, raw: &[(*const u8, usize)]) {
   if raw.len() == 2 || raw.len() == 3 {
      let pass_idx = if raw.len() == 3 { 2 } else { 1 };
      let Some(pass) = part_str(&mut conn.parser.wbuf, raw[pass_idx]) else {
         return;
      };
      if let Some(expected) = conn.auth_required {
         if constant_time_eq(pass.as_bytes(), expected.as_bytes()) {
            conn.authenticated = true;
            conn.parser.wbuf.extend_from_slice(b"+OK\r\n");
         } else {
            conn.authenticated = false;
            conn
               .parser
               .wbuf
               .extend_from_slice(b"-WRONGPASS invalid username-password pair\r\n");
         }
      } else {
         conn.authenticated = true;
         conn.parser.wbuf.extend_from_slice(b"+OK\r\n");
      }
   } else {
      crate::utils::resp::write_wrong_args(&mut conn.parser.wbuf, "auth");
   }
}

#[inline(never)]
pub(super) fn handle_hello(conn: &mut Conn<'_>, raw: &[(*const u8, usize)]) {
   let mut resp3 = conn.resp3;
   let mut auth_pass = None;
   if raw.len() >= 2 {
      resp3 = match std::str::from_utf8(unsafe { part_bytes(raw[1]) }).map(str::parse) {
         Ok(Ok(2)) => false,
         Ok(Ok(3)) => true,
         Ok(Ok(0..)) => {
            let error = b"-NOPROTO unsupported protocol version\r\n";
            return conn.parser.wbuf.extend_from_slice(error);
         }
         _ => {
            let error = "Protocol version is not an integer or out of range";
            return crate::utils::resp::write_err(&mut conn.parser.wbuf, error);
         }
      };
   }
   let mut i = 2;
   while i < raw.len() {
      if let Some(kw) = part_str(&mut conn.parser.wbuf, raw[i])
         && kw.eq_ignore_ascii_case("AUTH")
         && i + 2 < raw.len()
      {
         auth_pass = part_str(&mut conn.parser.wbuf, raw[i + 2]);
         i += 3;
         continue;
      }
      i += 1;
   }

   if let Some(expected) = conn.auth_required
      && let Some(pass) = auth_pass
   {
      if !constant_time_eq(pass.as_bytes(), expected.as_bytes()) {
         conn.authenticated = false;
         conn
            .parser
            .wbuf
            .extend_from_slice(b"-WRONGPASS invalid username-password pair\r\n");
         return;
      }
      conn.authenticated = true;
   }

   let clustered = conn.store.cluster.enabled;
   if clustered {
      conn.refresh_topology();
   }
   let mode = if clustered { "cluster" } else { "standalone" };
   let role = if clustered && !conn.local_primary {
      "replica"
   } else {
      "master"
   };
   conn.set_resp3(resp3);
   if resp3 {
      crate::utils::resp3::write_hello_resp3(&mut conn.parser.wbuf, mode, role);
   } else {
      let out = &mut conn.parser.wbuf;
      crate::utils::resp::write_array_header(out, 14);
      crate::utils::resp::write_bulk(out, "server");
      crate::utils::resp::write_bulk(out, "fyrodb");
      crate::utils::resp::write_bulk(out, "version");
      crate::utils::resp::write_bulk(out, "8.2.0");
      crate::utils::resp::write_bulk(out, "proto");
      crate::utils::resp::write_integer(out, 2);
      crate::utils::resp::write_bulk(out, "id");
      crate::utils::resp::write_integer(out, 1);
      crate::utils::resp::write_bulk(out, "mode");
      crate::utils::resp::write_bulk(out, mode);
      crate::utils::resp::write_bulk(out, "role");
      crate::utils::resp::write_bulk(out, role);
      crate::utils::resp::write_bulk(out, "modules");
      crate::utils::resp::write_array_header(out, 0);
   }
}

#[cold]
#[inline(never)]
pub(super) fn handle_unauth(conn: &mut Conn<'_>, raw: &[(*const u8, usize)], cmd: &[u8]) {
   let id = cmd_id(cmd);
   if id == CmdId::Auth {
      handle_auth(conn, raw);
   } else if id == CmdId::Hello {
      handle_hello(conn, raw);
   } else if id == CmdId::Ping {
      conn.parser.wbuf.extend_from_slice(b"+PONG\r\n");
   } else if id == CmdId::Quit {
      conn.parser.wbuf.extend_from_slice(b"+OK\r\n");
   } else {
      conn
         .parser
         .wbuf
         .extend_from_slice(b"-NOAUTH Authentication required.\r\n");
   }
}

#[inline(never)]
pub(crate) fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
   // Fold the length difference at full width: casting to u8 let lengths differing by 256 compare equal.
   let mut diff = a.len() ^ b.len();
   for i in 0..a.len().max(b.len()) {
      let x = a.get(i).copied().unwrap_or(0);
      let y = b.get(i).copied().unwrap_or(0);
      diff |= usize::from(x ^ y);
   }
   // Keeps the optimizer from turning the loop into an early exit.
   std::hint::black_box(diff) == 0
}

enum Offload {
   /// Waits on the network.
   Remote,
   /// Enough CPU work to stall the worker's other connections.
   Compute,
}

/// Distance-kernel floats above which a vector query leaves the worker (~0.2 ms).
const COMPUTE_FLOATS: usize = 4 << 20;

fn extension_offload(
   store: &crate::storage::store::Store,
   cmd: &[u8],
   raw: &[(*const u8, usize)],
) -> Option<Offload> {
   let is = |name: &[u8]| cmd.eq_ignore_ascii_case(name);
   match cmd.len() {
      4 | 6 if is(b"VSIM") || is(b"VQUERY") => {
         let key = part_key(*raw.get(1)?);
         let (len, dims) = store.vset_shape(key)?;
         let (mut filtered, mut depth) = (false, crate::storage::vset::DEFAULT_EF_SEARCH);
         for pair in raw[2..].windows(2) {
            let name = unsafe { part_bytes(pair[0]) };
            if name.eq_ignore_ascii_case(b"FILTER") || name.eq_ignore_ascii_case(b"TENANT") {
               filtered = true;
            } else if [&b"EF"[..], b"COUNT", b"LIMIT", b"KNN"]
               .iter()
               .any(|option| name.eq_ignore_ascii_case(option))
            {
               let n = std::str::from_utf8(unsafe { part_bytes(pair[1]) })
                  .ok()?
                  .parse()
                  .ok()?;
               depth = depth.max(n);
            }
         }
         // A selective filter can degrade to scanning the whole set.
         let visited = if filtered {
            len
         } else {
            len.min(depth.saturating_mul(32))
         };
         (search_offloaded() && visited.saturating_mul(dims) > COMPUTE_FLOATS)
            .then_some(Offload::Compute)
      }
      14 | 15 if is(b"AI.CACHE.LOOKUP") || is(b"AI.CACHE.STORE") || is(b"AI.CACHE.BLOCK") => store
         .ai()
         .semcache()
         .embeds_remotely()
         .then_some(Offload::Remote),
      _ => None,
   }
}

fn offload_extension(conn: &mut Conn<'_>, raw: &[(*const u8, usize)], offload: Offload) {
   let owned: Vec<Vec<u8>> = raw
      .iter()
      .map(|&p| unsafe { part_bytes(p) }.to_vec())
      .collect();
   let store = Arc::clone(conn.store);
   let run = move |out: &mut Vec<u8>| {
      let raw: Vec<_> = owned.iter().map(|p| (p.as_ptr(), p.len())).collect();
      let spec = crate::commands::registry::lookup(&owned[0]).expect("an extension command");
      if !with_text_parts(&raw, |parts| (spec.handler)(parts, &store, out)) {
         crate::utils::resp::write_err(out, "invalid UTF-8 in request");
      }
   };
   match offload {
      Offload::Remote => conn.submit_remote(run),
      Offload::Compute => conn.submit(run),
   }
}

/// Offloads search commands to the vector pool to avoid stalling workers;
/// `FYRODB_SEARCH_INLINE=1` overrides to keep them inline.
fn search_offloaded() -> bool {
   static INLINE: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
   !*INLINE.get_or_init(|| std::env::var("FYRODB_SEARCH_INLINE").is_ok_and(|v| v == "1"))
}

pub(super) fn is_offloaded_ft(cmd: &[u8]) -> bool {
   cmd.len() > 3
      && cmd[..3].eq_ignore_ascii_case(b"FT.")
      && (cmd.eq_ignore_ascii_case(b"FT.AGGREGATE")
         || cmd.eq_ignore_ascii_case(b"FT.CURSOR")
         || cmd.eq_ignore_ascii_case(b"FT.PROFILE"))
}

/// FT.AGGREGATE / FT.CURSOR / FT.PROFILE: owned copies of the arguments go
/// to the pool with the store handle.
pub(super) fn ft_offload_generic(conn: &mut Conn<'_>, raw: &[(*const u8, usize)]) {
   let mut parts: Vec<String> = Vec::with_capacity(raw.len());
   for &p in raw {
      match std::str::from_utf8(unsafe { part_bytes(p) }) {
         Ok(s) => parts.push(s.to_string()),
         Err(_) => {
            conn
               .parser
               .wbuf
               .extend_from_slice(b"-ERR invalid UTF-8 in request\r\n");
            return;
         }
      }
   }
   let store = Arc::clone(conn.store);
   let run = move |out: &mut Vec<u8>| {
      let refs: Vec<&str> = parts.iter().map(String::as_str).collect();
      crate::commands::ft::execute_ft(&refs, &store, out);
   };
   if search_offloaded() {
      conn.submit(run);
   } else {
      run(&mut conn.parser.wbuf);
   }
}

pub(super) fn ft_search_raw(conn: &mut Conn<'_>, raw: &[(*const u8, usize)]) {
   let inline = conn.mode.executing_transaction()
      || !search_offloaded()
      || (raw.len() >= 2 && {
         std::str::from_utf8(unsafe { part_bytes(raw[1]) })
            .is_ok_and(|idx| conn.store.search_state().hnsw_graph_is_clean(idx))
      });

   if inline {
      const STACK_PARTS: usize = 32;
      if raw.len() <= STACK_PARTS {
         let mut stack_parts = [""; STACK_PARTS];
         let mut binaries: Vec<(usize, Vec<u8>)> = Vec::new();
         for (i, &part) in raw.iter().enumerate() {
            let bytes = unsafe { part_bytes(part) };
            match std::str::from_utf8(bytes) {
               Ok(s) => stack_parts[i] = s,
               Err(_) if i >= 3 => {
                  binaries.push((i, bytes.to_vec()));
                  stack_parts[i] = "";
               }
               Err(_) => {
                  conn
                     .parser
                     .wbuf
                     .extend_from_slice(b"-ERR invalid UTF-8 in request\r\n");
                  return;
               }
            }
         }
         crate::commands::ft::search_dispatch(
            &stack_parts[..raw.len()],
            &binaries,
            conn.store,
            &mut conn.parser.wbuf,
         );
         return;
      }
   }

   // Owned copies: the job outlives this read buffer when submitted to pool.
   let mut parts: Vec<String> = Vec::with_capacity(raw.len());
   let mut binaries: Vec<(usize, Vec<u8>)> = Vec::new();
   for (i, &part) in raw.iter().enumerate() {
      let bytes = unsafe { part_bytes(part) };
      match std::str::from_utf8(bytes) {
         Ok(s) => parts.push(s.to_string()),
         Err(_) if i >= 3 => {
            binaries.push((i, bytes.to_vec()));
            parts.push(String::new());
         }
         Err(_) => {
            conn
               .parser
               .wbuf
               .extend_from_slice(b"-ERR invalid UTF-8 in request\r\n");
            return;
         }
      }
   }
   let store = Arc::clone(conn.store);
   let run = move |out: &mut Vec<u8>| {
      let refs: Vec<&str> = parts.iter().map(String::as_str).collect();
      crate::commands::ft::search_dispatch(&refs, &binaries, &store, out);
   };
   if search_offloaded() && !inline {
      conn.submit(run);
   } else {
      run(&mut conn.parser.wbuf);
   }
}

#[test]
fn contended_get_backoff_scales_with_batch_length_and_expires() {
   use super::sock::tests::{frame, run};
   let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
   let value = "a".repeat(super::bulk::MIN_STREAM_BYTES);
   store.set_string("first", &value, 0);
   store.set_string("second", &value, 0);
   let first = frame(&[b"GET", b"first"]);
   let second = frame(&[b"GET", b"second"]);
   for (count, backoff) in [
      (LONG_GET_BATCH - 1, GET_EPOCH_BACKOFF),
      (LONG_GET_BATCH, CONTENDED_GET_BACKOFF),
   ] {
      let mut gets = first.clone();
      gets.extend(second.repeat(count - 1));
      let writer = store.data.write_epoch();
      assert!(run(&store, gets.clone()).0);
      drop(writer);
      for remaining in (1..=backoff).rev() {
         assert_eq!(SKIP_GET_EPOCHS.get(), remaining);
         assert!(run(&store, gets.clone()).0);
      }
      assert_eq!(SKIP_GET_EPOCHS.get(), 0);
      assert!(run(&store, gets).0);
      assert_eq!(SKIP_GET_EPOCHS.get(), 0);
   }
}

#[test]
fn mixed_get_backoff_is_bounded_and_only_triggered_by_large_values() {
   use super::sock::tests::{frame, run};
   let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
   let mut gets = Vec::new();
   for key in ["first", "second", "third", "fourth"] {
      store.set_string(key, "small", 0);
      gets.extend(frame(&[b"GET", key.as_bytes()]));
   }
   let mut mixed = gets.clone();
   mixed.extend(frame(&[b"sEt", b"other", b"written"]));
   assert!(run(&store, mixed.clone()).0);
   assert_eq!(SKIP_GET_EPOCHS.get(), 0);
   store.set_string("first", &"a".repeat(super::bulk::MIN_STREAM_BYTES), 0);
   assert!(run(&store, mixed).0);
   for remaining in (1..=GET_EPOCH_BACKOFF).rev() {
      assert_eq!(SKIP_GET_EPOCHS.get(), remaining);
      assert!(run(&store, gets.clone()).0);
   }
   assert_eq!(SKIP_GET_EPOCHS.get(), 0);
}

#[cfg(test)]
mod cmd_id_tests {
   use super::{CmdId, cmd_id};

   #[test]
   fn classifies_case_insensitively_and_rejects_others() {
      assert_eq!(cmd_id(b"GET"), CmdId::Get);
      assert_eq!(cmd_id(b"get"), CmdId::Get);
      assert_eq!(cmd_id(b"GeT"), CmdId::Get);
      assert_eq!(cmd_id(b"JSON.SET"), CmdId::JsonSet);
      assert_eq!(cmd_id(b"json.set"), CmdId::JsonSet);
      assert_eq!(cmd_id(b"LPUSH"), CmdId::Lpush);
      assert_eq!(cmd_id(b"BITCOUNT"), CmdId::Bitcount);
      assert_eq!(cmd_id(b"ExIsTs"), CmdId::Exists);
      assert_eq!(cmd_id(b"hexists"), CmdId::Hexists);
      assert_eq!(cmd_id(b"PTTL"), CmdId::Pttl);
      assert_eq!(cmd_id(b"TYPE "), CmdId::Other);
      assert_eq!(cmd_id(b"HPTTL"), CmdId::Other);
      assert_eq!(cmd_id(b""), CmdId::Other);
      assert_eq!(cmd_id(b"GETX"), CmdId::Other);
      assert_eq!(cmd_id(b"GET\0"), CmdId::Other);
      assert_eq!(cmd_id(b"SET "), CmdId::Other);
      assert_eq!(cmd_id(b"JSON\x0eGET"), CmdId::Other);
      assert_eq!(cmd_id(b"JSON\x0eSET"), CmdId::Other);
      assert_eq!(cmd_id(b"FT.SEARCH"), CmdId::Other);
      assert_eq!(cmd_id(b"SIsMEMBER"), CmdId::Sismember);
      assert_eq!(cmd_id(b"zrevRANGE"), CmdId::Zrevrange);
      assert_eq!(cmd_id(b"ZRANGEBYSCORE"), CmdId::Zrangebyscore);
      assert_eq!(cmd_id(b"ZRevRangeByScore"), CmdId::Zrevrangebyscore);
      assert_eq!(cmd_id(b"ZREVRANGEBYLEX"), CmdId::Other);
      assert_eq!(cmd_id(b"SMISMEMBER"), CmdId::Other);
      assert_eq!(cmd_id(b"ZRANGEBYSCORF"), CmdId::Other);
   }
}

#[cfg(test)]
mod point_cache_tests {
   use super::*;

   #[test]
   fn a_new_hot_key_does_not_inherit_the_previous_keys_backoff() {
      let mut cache = PointCache {
         key: [0; 32],
         key_len: 0,
         reply: [0; 32],
         reply_len: 0,
         stamp: None,
         failures: POINT_CACHE_MAX_FAILURES - 1,
         backoff: POINT_CACHE_BACKOFF,
      };
      cache.switch_to(b"key:b");
      assert_eq!(&cache.key[..cache.key_len], b"key:b");
      assert_eq!(cache.backoff, 0);
      assert_eq!(cache.failures, 0);
      assert!(cache.stamp.is_none());
   }
}

#[cfg(test)]
mod constant_time_eq_tests {
   use super::constant_time_eq;

   #[test]
   fn equal_only_for_identical_bytes_whatever_the_length_difference() {
      assert!(constant_time_eq(b"secret", b"secret"));
      assert!(constant_time_eq(b"", b""));
      assert!(!constant_time_eq(b"secret", b"secreT"));
      assert!(!constant_time_eq(b"secret", b"secre"));
      // A length difference of 256 with zero padding used to compare equal.
      let mut padded = b"secret".to_vec();
      padded.extend(std::iter::repeat_n(0u8, 256));
      assert!(!constant_time_eq(b"secret", &padded));
      assert!(!constant_time_eq(&padded, b"secret"));
      assert!(!constant_time_eq(b"", &[0u8; 512]));
   }
}
