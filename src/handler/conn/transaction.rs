use super::*;
use crate::commands::ComdType;
use crate::storage::store::WatchedKey;

#[derive(Default)]
pub struct Transaction {
   queue: Queue,
   dirty: bool,
   active: bool,
   executing: bool,
   watches: Watches,
}

/// Queued commands: argument bytes back to back, with their end offsets.
#[derive(Default)]
struct Queue {
   bytes: Vec<u8>,
   arg_ends: Vec<usize>,
   command_ends: Vec<usize>,
}

impl Queue {
   fn push(&mut self, raw: &[(*const u8, usize)]) {
      for &part in raw {
         self.bytes.extend_from_slice(unsafe { part_bytes(part) });
         self.arg_ends.push(self.bytes.len());
      }
      self.command_ends.push(self.arg_ends.len());
   }

   fn commands(&self) -> Commands<'_> {
      Commands {
         queue: self,
         command: 0,
         arg: 0,
         start: 0,
      }
   }

   /// Nothing, or one command on a single key, which is atomic by itself. One
   /// that names several keys is only isolated under the exclusive guard.
   fn needs_no_isolation(&self) -> bool {
      match self.command_ends.len() {
         0 => true,
         1 => {
            let cmd = &self.bytes[..self.arg_ends[0]];
            crate::cluster::is_single_key(cmd)
               && !is_multi_key(cmd_id(cmd), cmd, self.arg_ends.len())
         }
         _ => false,
      }
   }
}

/// Goes through the commands of a queue.
struct Commands<'a> {
   queue: &'a Queue,
   command: usize,
   arg: usize,
   start: usize,
}

impl Commands<'_> {
   /// Puts the arguments of the next command into `raw`; `false` after the last.
   fn next_into(&mut self, raw: &mut Vec<(*const u8, usize)>) -> bool {
      let Some(&command_end) = self.queue.command_ends.get(self.command) else {
         return false;
      };
      raw.clear();
      for &end in &self.queue.arg_ends[self.arg..command_end] {
         let arg = &self.queue.bytes[self.start..end];
         raw.push((arg.as_ptr(), arg.len()));
         self.start = end;
      }
      self.command += 1;
      self.arg = command_end;
      true
   }
}

thread_local! {
   /// The last transaction to end on this worker, emptied, for its buffers.
   static SPARE: std::cell::Cell<Option<Box<Transaction>>> = const { std::cell::Cell::new(None) };
}

/// Larger buffers go back to the allocator.
const SPARE_BYTES: usize = 4096;

fn retire(mut tx: Box<Transaction>) {
   let queue = &mut tx.queue;
   let args = SPARE_BYTES / size_of::<usize>();
   if queue.bytes.capacity() > SPARE_BYTES
      || queue.arg_ends.capacity() > args
      || queue.command_ends.capacity() > args
      || tx.watches.capacity() > 0
   {
      return;
   }
   queue.bytes.clear();
   queue.arg_ends.clear();
   queue.command_ends.clear();
   (tx.dirty, tx.active, tx.executing) = (false, false, false);
   SPARE.set(Some(tx));
}

pub(super) type Watches = foldhash::HashMap<String, WatchedKey>;

#[inline]
pub(super) fn is_control(cmd: &[u8]) -> bool {
   matches!(cmd.len(), 4 | 5 | 7)
      && (cmd.eq_ignore_ascii_case(b"MULTI")
         || cmd.eq_ignore_ascii_case(b"EXEC")
         || cmd.eq_ignore_ascii_case(b"DISCARD")
         || cmd.eq_ignore_ascii_case(b"WATCH")
         || cmd.eq_ignore_ascii_case(b"UNWATCH"))
}

#[inline]
pub(super) fn is_atomic(cmd: &[u8]) -> bool {
   let is = |name: &[u8]| cmd.eq_ignore_ascii_case(name);
   (match cmd.len() {
      4 => is(b"EVAL") || is(b"EXEC") || is(b"MSET") || is(b"SAVE"),
      5 => is(b"WATCH") || is(b"FLUSH"),
      6 => is(b"MSETNX") || is(b"BGSAVE"),
      7 => is(b"EVALSHA") || is(b"FLUSHDB") || is(b"CLUSTER"),
      8 => is(b"FLUSHALL"),
      _ => false,
   }) || crate::commands::registry::lookup(cmd).is_some_and(|s| s.atomic)
}

fn session(mode: &mut ConnMode) -> &mut Transaction {
   if !matches!(mode, ConnMode::Transaction(_)) {
      *mode = ConnMode::Transaction(SPARE.take().unwrap_or_default());
   }
   match mode {
      ConnMode::Transaction(state) => state,
      _ => unreachable!(),
   }
}

impl ConnMode {
   #[inline]
   pub(super) fn in_transaction(&self) -> bool {
      matches!(self, Self::Transaction(state) if state.active)
   }

   #[inline]
   pub(super) fn executing_transaction(&self) -> bool {
      matches!(self, Self::Transaction(state) if state.executing)
   }

   pub(super) fn clear_transaction(&mut self) {
      if matches!(self, Self::Transaction(_))
         && let Self::Transaction(tx) = std::mem::replace(self, Self::Normal)
      {
         retire(tx);
      }
   }
}

fn reject(conn: &mut Conn<'_>, message: &str) {
   if conn.mode.in_transaction() {
      session(&mut conn.mode).dirty = true;
   }
   crate::utils::resp::write_err(&mut conn.parser.wbuf, message);
}

pub(super) fn handle(conn: &mut Conn<'_>, raw: &[(*const u8, usize)]) {
   let cmd = unsafe { part_bytes(raw[0]) };
   if !cmd.is_ascii() {
      return reject(conn, "unknown command");
   }
   let kind = ComdType::from_bytes(cmd);
   if matches!(conn.mode, ConnMode::Subscribed { .. }) {
      return reject(conn, "no transactions in subscribed state");
   }
   let out = &mut conn.parser.wbuf;
   match kind {
      ComdType::MULTI => {
         if raw.len() != 1 {
            return reject(conn, "wrong number of arguments for 'multi' command");
         }
         if conn.mode.in_transaction() {
            return crate::utils::resp::write_err(out, "MULTI calls can not be nested");
         }
         session(&mut conn.mode).active = true;
         return crate::utils::resp::write_ok(out);
      }
      ComdType::DISCARD => {
         if raw.len() != 1 {
            return reject(conn, "wrong number of arguments for 'discard' command");
         }
         if !conn.mode.in_transaction() {
            return crate::utils::resp::write_err(out, "DISCARD without MULTI");
         }
         conn.mode.clear_transaction();
         return crate::utils::resp::write_ok(out);
      }
      ComdType::WATCH => {
         if raw.len() < 2 {
            return reject(conn, "wrong number of arguments for 'watch' command");
         }
         if conn.mode.in_transaction() {
            return crate::utils::resp::write_err(out, "WATCH inside MULTI is not allowed");
         }
         let _guard = conn.store.atomic_command_guard();
         let mut keys = Vec::with_capacity(raw.len() - 1);
         for &part in &raw[1..] {
            keys.push(part_key(part));
         }
         let watches = &mut session(&mut conn.mode).watches;
         for key in keys {
            watches
               .entry(key.to_owned())
               .or_insert_with(|| conn.store.watch_key(key));
         }
         return crate::utils::resp::write_ok(out);
      }
      ComdType::UNWATCH if !conn.mode.in_transaction() => {
         if raw.len() != 1 {
            return reject(conn, "wrong number of arguments for 'unwatch' command");
         }
         conn.mode.clear_transaction();
         return crate::utils::resp::write_ok(out);
      }
      ComdType::Exec if cmd.eq_ignore_ascii_case(b"EXEC") => {
         if raw.len() != 1 {
            return reject(conn, "wrong number of arguments for 'exec' command");
         }
         if !conn.mode.in_transaction() {
            return crate::utils::resp::write_err(out, "EXEC without MULTI");
         }
         let ConnMode::Transaction(mut tx) = std::mem::replace(&mut conn.mode, ConnMode::Normal)
         else {
            unreachable!()
         };
         let store = conn.store;
         if tx.dirty {
            return out.extend_from_slice(
               b"-EXECABORT Transaction discarded because of previous errors.\r\n",
            );
         }
         // A change seen now is final, so an abort needs no guard either.
         if tx.watches.values().any(WatchedKey::changed) {
            return out.extend_from_slice(b"*-1\r\n");
         }
         let _guard = if store.cluster.enabled {
            let (ticket, isolation) = store.begin_atomic_write(conn.worker);
            (Some(ticket), isolation)
         } else if tx.watches.is_empty() && tx.queue.needs_no_isolation() {
            (None, store.command_guard(conn.worker))
         } else {
            (None, store.atomic_command_guard())
         };
         if tx.watches.values().any(WatchedKey::changed) {
            return out.extend_from_slice(b"*-1\r\n");
         }
         tx.watches.clear();
         let queue = std::mem::take(&mut tx.queue);
         tx.active = false;
         tx.executing = true;
         conn.mode = ConnMode::Transaction(tx);
         let mut raw: Vec<(*const u8, usize)> = Vec::new();
         // Slots may have moved since the commands were queued. All of them run
         // here or none does.
         if store.cluster.enabled {
            let mut commands = queue.commands();
            while commands.next_into(&mut raw) {
               if !fast_path::admits_queued(conn, &raw) {
                  conn.mode.clear_transaction();
                  return;
               }
            }
         }
         if crate::storage::persistence::aof::is_full() {
            let mut commands = queue.commands();
            while commands.next_into(&mut raw) {
               if crate::cluster::is_write_command(unsafe { part_bytes(raw[0]) }) {
                  let refusal = crate::storage::persistence::aof::full_reply();
                  conn.parser.wbuf.extend_from_slice(refusal);
                  conn.mode.clear_transaction();
                  return;
               }
            }
         }
         crate::utils::resp::write_array_header(&mut conn.parser.wbuf, queue.command_ends.len());
         if conn.resp3 {
            conn.reply_from = conn.parser.wbuf.len();
         }
         let mut commands = queue.commands();
         while commands.next_into(&mut raw) {
            if conn.resp3 {
               conn.expect_reply_to(&raw);
            }
            if unsafe { part_bytes(raw[0]) }.eq_ignore_ascii_case(b"UNWATCH") {
               crate::utils::resp::write_ok(&mut conn.parser.wbuf);
            } else {
               dispatch_raw(conn, &raw);
            }
            if conn.resp3 {
               conn.settle_resp3();
            }
         }
         if let ConnMode::Transaction(tx) = &mut conn.mode {
            tx.queue = queue;
         }
         conn.mode.clear_transaction();
         return;
      }
      _ => {}
   }
   let publish = cmd.eq_ignore_ascii_case(b"PUBLISH");
   // Extension commands validate their own arguments when they run.
   let extension = crate::commands::registry::lookup(cmd).is_some();
   if !publish && !extension && !kind.as_str().as_bytes().eq_ignore_ascii_case(cmd) {
      return reject(conn, "unknown command");
   }
   if (publish && raw.len() != 3) || (!publish && !extension && !valid_arity(kind, raw.len())) {
      return reject(
         conn,
         &format!(
            "wrong number of arguments for '{}' command",
            String::from_utf8_lossy(cmd).to_ascii_lowercase()
         ),
      );
   }
   if let Some(refusal) = conn.store.refusal(cmd, false) {
      session(&mut conn.mode).dirty = true;
      return out.extend_from_slice(refusal);
   }
   if conn.store.cluster.enabled && !fast_path::admits_queued(conn, raw) {
      session(&mut conn.mode).dirty = true;
      return;
   }
   session(&mut conn.mode).queue.push(raw);
   conn.parser.wbuf.extend_from_slice(b"+QUEUED\r\n");
}

fn valid_arity(kind: ComdType, count: usize) -> bool {
   use ComdType::*;
   let arity: isize = match kind {
      ACL => 0,
      Exec | FLUSH | DBSIZE | LASTSAVE | TIME | QUIT | RESET | RANDOMKEY | MULTI | DISCARD
      | UNWATCH | FTALIASLIST | FTALIST => 1,
      ECHO | TYPE | SELECT | GET | GETDEL | INCR | DECR | STRLEN | TTL | PTTL | EXPIRETIME
      | PEXPIRETIME | PERSIST | KEYS | HGETALL | HLEN | HKEYS | HVALS | LLEN | SMEMBERS | SCARD
      | ZCARD | XLEN | MODULE | FTALIASDEL => 2,
      SETNX | GETSET | INCRBY | DECRBY | INCRBYFLOAT | APPEND | RENAME | RENAMENX | HGET
      | HEXISTS | LINDEX | RPOPLPUSH | SISMEMBER | ZSCORE | GETBIT | JSONTOGGLE | FTALIASADD
      | FTALIASUPDATE => 3,
      SETEX | PSETEX | GETRANGE | SETRANGE | SUBSTR | HSETNX | HINCRBY | HINCRBYFLOAT | LSET
      | LRANGE | LTRIM | LREM | SMOVE | ZCOUNT | ZLEXCOUNT | ZINCRBY | SETBIT | JSONNUMINCRBY
      | JSONNUMMULTBY => 4,
      LINSERT | LMOVE | JSONARRTRIM => 5,
      BLMOVE => 6,
      PING | INFO | BGSAVE | SAVE | COMMAND | HELLO | FLUSHALL | FLUSHDB => -1,
      DBCACHE | PURGE | CLUSTER | AUTH | CLIENT | CONFIG | SLOWLOG | OBJECT | SORT | GETEX
      | MGET | DEL | UNLINK | EXISTS | SCAN | TOUCH | HRANDFIELD | LPOP | RPOP | SPOP
      | SRANDMEMBER | SUNION | SINTER | SDIFF | ZPOPMIN | ZPOPMAX | ZRANDMEMBER | BITCOUNT
      | BITFIELD | PFCOUNT | PFMERGE | JSONGET | JSONDEL | JSONFORGET | JSONTYPE | JSONSTRLEN
      | JSONARRLEN | JSONARRPOP | JSONOBJKEYS | JSONOBJLEN | JSONCLEAR | JSONRESP | GEOPOS
      | GEOHASH | XINFO | WATCH | FTCREATE | FTINFO | FTDROPINDEX | SCRIPT => -2,
      SET | LCS | EXPIRE | PEXPIRE | PEXPIREAT | EXPIREAT | COPY | HMGET | HDEL | HSCAN | LPUSH
      | RPUSH | LPOS | BLPOP | BRPOP | SADD | SREM | SMISMEMBER | SUNIONSTORE | SINTERSTORE
      | SDIFFSTORE | SINTERCARD | SSCAN | ZREM | ZMSCORE | ZRANK | ZREVRANK | BZPOPMIN
      | BZPOPMAX | ZUNION | ZINTER | ZDIFF | ZSCAN | BITPOS | PFADD | JSONSTRAPPEND | JSONMGET
      | XREAD | XDEL | XGROUP | XPENDING | FTALTER | FTSEARCH | FTAGGREGATE | FTCURSOR
      | FTCONFIG | EVAL | EVALSHA => -3,
      ZADD | ZRANGE | ZREVRANGE | ZRANGEBYSCORE | ZREVRANGEBYSCORE | ZRANGEBYLEX | ZUNIONSTORE
      | ZINTERSTORE | ZDIFFSTORE | BITOP | JSONSET | JSONARRAPPEND | JSONARRINDEX | GEODIST
      | XRANGE | XREVRANGE | XTRIM | XACK => -4,
      ZRANGESTORE | JSONARRINSERT | GEOADD | XADD => -5,
      XREADGROUP | XCLAIM | XAUTOCLAIM => -6,
      GEOSEARCH => -7,
      GEOSEARCHSTORE => -8,
      HSET | HMSET => return count >= 4 && count.is_multiple_of(2),
      MSET | MSETNX => return count >= 3 && count % 2 == 1,
   };
   if arity > 0 {
      count == arity as usize
   } else {
      count >= (-arity) as usize
   }
}
