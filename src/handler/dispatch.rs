use crate::commands;
use crate::pubsub::encode_sub_reply;
use crate::storage::store::Store;
use crate::utils::resp;

use super::conn::{Conn, ConnMode};
use super::pubsub_cmds::pubsub_info;
use super::subscription::{
   handle_psubscribe, handle_punsubscribe, handle_subscribe, handle_unsubscribe,
};

pub fn dispatch(conn: &mut Conn<'_>, parts: &[&str]) {
   if parts.is_empty() {
      conn
         .parser
         .wbuf
         .extend_from_slice(b"-ERR empty command\r\n");
      return;
   }

   let cmd = parts[0].as_bytes();

   if conn.auth_required.is_some() && !conn.authenticated {
      if cmd_eq(cmd, b"AUTH") {
         handle_dispatch_auth(conn, parts);
         return;
      }
      if cmd_eq(cmd, b"QUIT") {
         resp::write_ok(&mut conn.parser.wbuf);
         return;
      }
      conn
         .parser
         .wbuf
         .extend_from_slice(b"-NOAUTH Authentication required.\r\n");
      return;
   }

   if cmd_eq(cmd, b"AUTH") {
      handle_dispatch_auth(conn, parts);
      return;
   }

   if cmd_eq(cmd, b"RESET") {
      (conn.asking, conn.readonly) = (false, false);
      conn.set_resp3(false);
   }
   let switch = [&b"ASKING"[..], b"READONLY", b"READWRITE"]
      .into_iter()
      .position(|name| cmd_eq(cmd, name));
   if let Some(switch) = switch {
      if parts.len() != 1 {
         return resp::write_wrong_args(&mut conn.parser.wbuf, &parts[0].to_ascii_lowercase());
      }
      if !conn.store.cluster.enabled {
         return resp::write_err(
            &mut conn.parser.wbuf,
            "This instance has cluster support disabled",
         );
      }
      match switch {
         0 => conn.asking = true,
         1 => conn.readonly = true,
         _ => conn.readonly = false,
      }
      return resp::write_ok(&mut conn.parser.wbuf);
   }

   match &conn.mode {
      ConnMode::Subscribed { .. } if !conn.resp3 || ends_subscription(cmd) => {
         if cmd_eq(cmd, b"SUBSCRIBE") {
            handle_subscribe(conn, parts);
         } else if cmd_eq(cmd, b"UNSUBSCRIBE") {
            handle_unsubscribe(conn, parts);
         } else if cmd_eq(cmd, b"PSUBSCRIBE") {
            handle_psubscribe(conn, parts);
         } else if cmd_eq(cmd, b"PUNSUBSCRIBE") {
            handle_punsubscribe(conn, parts);
         } else if cmd_eq(cmd, b"PING") {
            let out = &mut conn.parser.wbuf;
            let msg = parts.get(1).copied().unwrap_or("");
            if msg.is_empty() {
               out.extend_from_slice(b"*2\r\n$4\r\npong\r\n$0\r\n\r\n");
            } else {
               out.extend_from_slice(b"*2\r\n$4\r\npong\r\n");
               resp::write_bulk(out, msg);
            }
         } else if cmd_eq(cmd, b"RESET") || cmd_eq(cmd, b"QUIT") {
            super::subscription::do_full_unsubscribe(conn);
            resp::write_simple(&mut conn.parser.wbuf, "OK");
         } else {
            conn
               .parser
               .wbuf
               .extend_from_slice(b"-ERR Command not allowed in subscribed state\r\n");
         }
      }
      _ => {
         match cmd.first().map(|b| b.to_ascii_uppercase()) {
            Some(b'S') => {
               if cmd_eq(cmd, b"SET") {
                  let response_start = conn.parser.wbuf.len();
                  commands::string::set(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"SADD") {
                  let response_start = conn.parser.wbuf.len();
                  commands::set::sadd(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"SCARD") {
                  return commands::set::scard(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"SMEMBERS") {
                  return commands::set::smembers(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"SISMEMBER") {
                  return commands::set::sismember(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"STRLEN") {
                  return commands::string::strlen(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"SETNX") {
                  let response_start = conn.parser.wbuf.len();
                  commands::string::setnx(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"SETEX") {
                  let response_start = conn.parser.wbuf.len();
                  commands::string::setex(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               }
            }
            Some(b'G') => {
               if cmd_eq(cmd, b"GET") {
                  return commands::string::get(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"GETDEL") {
                  let response_start = conn.parser.wbuf.len();
                  commands::string::getdel(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"GETSET") {
                  let response_start = conn.parser.wbuf.len();
                  commands::string::getset(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"GETEX") {
                  let response_start = conn.parser.wbuf.len();
                  commands::string::getex(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"GETRANGE") {
                  return commands::string::getrange(parts, conn.store, &mut conn.parser.wbuf);
               }
            }
            Some(b'D') => {
               if cmd_eq(cmd, b"DEL") {
                  return commands::keys::del(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"DECR") {
                  let response_start = conn.parser.wbuf.len();
                  commands::string::decr(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"DECRBY") {
                  let response_start = conn.parser.wbuf.len();
                  commands::string::decrby(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"DBSIZE") {
                  return commands::connection::dbsize(conn.store, &mut conn.parser.wbuf);
               }
            }
            Some(b'I') if cmd_eq(cmd, b"INCR") => {
               let response_start = conn.parser.wbuf.len();
               commands::string::incr(parts, conn.store, &mut conn.parser.wbuf);
               capture_if_success(conn, parts, response_start);
               return;
            }
            Some(b'H') => {
               if cmd_eq(cmd, b"HSET") {
                  let response_start = conn.parser.wbuf.len();
                  commands::hash::hset(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"HGET") {
                  return commands::hash::hget(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"HDEL") {
                  let response_start = conn.parser.wbuf.len();
                  commands::hash::hdel(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"HLEN") {
                  return commands::hash::hlen(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"HEXISTS") {
                  return commands::hash::hexists(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"HGETALL") {
                  return commands::hash::hgetall(parts, conn.store, &mut conn.parser.wbuf);
               }
            }
            Some(b'L') => {
               if cmd_eq(cmd, b"LPUSH") {
                  let response_start = conn.parser.wbuf.len();
                  commands::list::lpush(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"LPOP") {
                  let response_start = conn.parser.wbuf.len();
                  commands::list::lpop(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"LRANGE") {
                  return commands::list::lrange(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"LLEN") {
                  return commands::list::llen(parts, conn.store, &mut conn.parser.wbuf);
               }
            }
            Some(b'R') => {
               if cmd_eq(cmd, b"RPUSH") {
                  let response_start = conn.parser.wbuf.len();
                  commands::list::rpush(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"RPOP") {
                  let response_start = conn.parser.wbuf.len();
                  commands::list::rpop(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               }
            }
            Some(b'E') => {
               if cmd_eq(cmd, b"EXPIRE") {
                  return commands::keys::expire(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"EXISTS") {
                  return commands::keys::exists_check(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"ECHO") {
                  return commands::connection::echo(parts, &mut conn.parser.wbuf);
               }
            }
            Some(b'P') => {
               if cmd_eq(cmd, b"PING") {
                  return commands::connection::ping(parts, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"PTTL") {
                  return commands::keys::pttl_check(parts, conn.store, &mut conn.parser.wbuf);
               }
            }
            Some(b'T') => {
               if cmd_eq(cmd, b"TTL") {
                  return commands::keys::ttl_check(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"TYPE") {
                  return commands::connection::type_of(parts, conn.store, &mut conn.parser.wbuf);
               }
            }
            Some(b'M') => {
               if cmd_eq(cmd, b"MGET") {
                  return commands::string::mget(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"MSET") {
                  let response_start = conn.parser.wbuf.len();
                  commands::execute(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               }
            }
            Some(b'Z') => {
               if cmd_eq(cmd, b"ZADD") {
                  let response_start = conn.parser.wbuf.len();
                  commands::zset::zadd(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"ZCARD") {
                  return commands::zset::zcard(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"ZSCORE") {
                  return commands::zset::zscore(parts, conn.store, &mut conn.parser.wbuf);
               } else if cmd_eq(cmd, b"ZREM") {
                  let response_start = conn.parser.wbuf.len();
                  commands::zset::zrem(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               }
            }
            Some(b'J') if cmd.len() == 8 => {
               if cmd_eq(cmd, b"JSON.SET") {
                  let response_start = conn.parser.wbuf.len();
                  commands::json::json_set(parts, conn.store, &mut conn.parser.wbuf);
                  capture_if_success(conn, parts, response_start);
                  return;
               } else if cmd_eq(cmd, b"JSON.GET") {
                  return commands::json::json_get(parts, conn.store, &mut conn.parser.wbuf);
               }
            }
            _ => {}
         }

         if cmd_eq(cmd, b"SUBSCRIBE") {
            handle_subscribe(conn, parts);
         } else if cmd_eq(cmd, b"PSUBSCRIBE") {
            handle_psubscribe(conn, parts);
         } else if cmd_eq(cmd, b"UNSUBSCRIBE") || cmd_eq(cmd, b"PUNSUBSCRIBE") {
            encode_sub_reply("unsubscribe", "", 0, &mut conn.parser.wbuf);
         } else if cmd_eq(cmd, b"PUBLISH") {
            match parts {
               [_, channel, message] => {
                  let n = conn.pubsub.publish(channel, message);
                  resp::write_integer(&mut conn.parser.wbuf, n as i64);
               }
               _ => resp::write_wrong_args(&mut conn.parser.wbuf, "publish"),
            }
         } else if cmd_eq(cmd, b"PUBSUB") {
            pubsub_info(parts, conn.pubsub, &mut conn.parser.wbuf);
         } else {
            let response_start = conn.parser.wbuf.len();
            commands::execute(parts, conn.store, &mut conn.parser.wbuf);
            capture_if_success(conn, parts, response_start);
         }
      }
   }
}

/// The commands that a RESP3 subscriber needs its subscriptions for.
pub(crate) fn ends_subscription(cmd: &[u8]) -> bool {
   ["UNSUBSCRIBE", "PUNSUBSCRIBE", "RESET", "QUIT"]
      .iter()
      .any(|name| cmd.eq_ignore_ascii_case(name.as_bytes()))
}

#[inline]
fn capture_if_success(conn: &mut Conn, parts: &[&str], response_start: usize) {
   record_mutation(conn.store, parts, &conn.parser.wbuf[response_start..]);
}

/// Hands the keys a command changed to the AOF and replicas, going by its reply.
#[inline]
pub(crate) fn record_mutation(store: &Store, parts: &[&str], reply: &[u8]) {
   if !store.has_replication() || reply.starts_with(b"-") {
      return;
   }
   // `SET .. GET` and `GETSET` store a first value and still answer nil.
   let old_value =
      || parts[0].eq_ignore_ascii_case("SET") || parts[0].eq_ignore_ascii_case("GETSET");
   if reply != b"$-1\r\n" || old_value() {
      capture_command_mutation(store, parts);
   }
}

/// Key index to capture for replication, or None; dispatches on
/// (len, first_byte) for a jump table.
#[inline]
fn mutation_key_index(command: &[u8]) -> Option<usize> {
   let first = command.first().map(|b| b.to_ascii_uppercase())?;
   match (command.len(), first) {
      (4, b'M') if command.eq_ignore_ascii_case(b"MSET") => return None,
      (6, b'M') if command.eq_ignore_ascii_case(b"MSETNX") => return None,
      (6, b'R') if command.eq_ignore_ascii_case(b"RENAME") => return None,
      (8, b'R') if command.eq_ignore_ascii_case(b"RENAMENX") => return None,
      (5, b'S') if command.eq_ignore_ascii_case(b"SMOVE") => return None,
      (5, b'L') if command.eq_ignore_ascii_case(b"LMOVE") => return None,
      (9, b'R') if command.eq_ignore_ascii_case(b"RPOPLPUSH") => return None,
      (4, b'C') if command.eq_ignore_ascii_case(b"COPY") => return None,
      (5, b'B') if command.eq_ignore_ascii_case(b"BITOP") => return None,
      (11, b'S') if command.eq_ignore_ascii_case(b"SUNIONSTORE") => return Some(1),
      (11, b'S') if command.eq_ignore_ascii_case(b"SINTERSTORE") => return Some(1),
      (10, b'S') if command.eq_ignore_ascii_case(b"SDIFFSTORE") => return Some(1),
      (11, b'Z') if command.eq_ignore_ascii_case(b"ZUNIONSTORE") => return Some(1),
      (11, b'Z') if command.eq_ignore_ascii_case(b"ZINTERSTORE") => return Some(1),
      (10, b'Z') if command.eq_ignore_ascii_case(b"ZDIFFSTORE") => return Some(1),
      (11, b'Z') if command.eq_ignore_ascii_case(b"ZRANGESTORE") => return Some(1),
      (7, b'P') if command.eq_ignore_ascii_case(b"PFMERGE") => return Some(1),
      (14, b'G') if command.eq_ignore_ascii_case(b"GEOSEARCHSTORE") => return Some(1),
      (8, b'B') if command.eq_ignore_ascii_case(b"BITFIELD") => return Some(1),
      (11, b'J') if command.eq_ignore_ascii_case(b"JSON.FORGET") => return Some(1),
      _ => {}
   }
   let is_mutation = match first {
      b'S' => {
         matches!(
             command.len(),
             3 if command.eq_ignore_ascii_case(b"SET")
         ) || command.eq_ignore_ascii_case(b"SETNX")
            || command.eq_ignore_ascii_case(b"SETEX")
            || command.eq_ignore_ascii_case(b"SETRANGE")
            || command.eq_ignore_ascii_case(b"SETBIT")
            || command.eq_ignore_ascii_case(b"SADD")
            || command.eq_ignore_ascii_case(b"SREM")
            || command.eq_ignore_ascii_case(b"SPOP")
      }
      b'G' => {
         command.eq_ignore_ascii_case(b"GETDEL")
            || command.eq_ignore_ascii_case(b"GETSET")
            || command.eq_ignore_ascii_case(b"GETEX")
            || command.eq_ignore_ascii_case(b"GEOADD")
      }
      b'I' => {
         command.eq_ignore_ascii_case(b"INCR")
            || command.eq_ignore_ascii_case(b"INCRBY")
            || command.eq_ignore_ascii_case(b"INCRBYFLOAT")
      }
      b'D' => command.eq_ignore_ascii_case(b"DECR") || command.eq_ignore_ascii_case(b"DECRBY"),
      b'A' => command.eq_ignore_ascii_case(b"APPEND"),
      b'P' => {
         command.eq_ignore_ascii_case(b"PERSIST")
            || command.eq_ignore_ascii_case(b"PFADD")
            || command.eq_ignore_ascii_case(b"PSETEX")
      }
      b'H' => {
         command.eq_ignore_ascii_case(b"HSET")
            || command.eq_ignore_ascii_case(b"HSETNX")
            || command.eq_ignore_ascii_case(b"HMSET")
            || command.eq_ignore_ascii_case(b"HDEL")
            || command.eq_ignore_ascii_case(b"HINCRBY")
            || command.eq_ignore_ascii_case(b"HINCRBYFLOAT")
      }
      b'L' => {
         command.eq_ignore_ascii_case(b"LPUSH")
            || command.eq_ignore_ascii_case(b"LPOP")
            || command.eq_ignore_ascii_case(b"LSET")
            || command.eq_ignore_ascii_case(b"LTRIM")
            || command.eq_ignore_ascii_case(b"LREM")
            || command.eq_ignore_ascii_case(b"LINSERT")
      }
      b'R' => command.eq_ignore_ascii_case(b"RPUSH") || command.eq_ignore_ascii_case(b"RPOP"),
      b'Z' => {
         command.eq_ignore_ascii_case(b"ZADD")
            || command.eq_ignore_ascii_case(b"ZREM")
            || command.eq_ignore_ascii_case(b"ZINCRBY")
            || command.eq_ignore_ascii_case(b"ZPOPMIN")
            || command.eq_ignore_ascii_case(b"ZPOPMAX")
      }
      b'J' => {
         command.eq_ignore_ascii_case(b"JSON.SET")
            || command.eq_ignore_ascii_case(b"JSON.DEL")
            || command.eq_ignore_ascii_case(b"JSON.NUMINCRBY")
            || command.eq_ignore_ascii_case(b"JSON.NUMMULTBY")
            || command.eq_ignore_ascii_case(b"JSON.STRAPPEND")
            || command.eq_ignore_ascii_case(b"JSON.ARRAPPEND")
            || command.eq_ignore_ascii_case(b"JSON.ARRINSERT")
            || command.eq_ignore_ascii_case(b"JSON.ARRPOP")
            || command.eq_ignore_ascii_case(b"JSON.ARRTRIM")
            || command.eq_ignore_ascii_case(b"JSON.TOGGLE")
            || command.eq_ignore_ascii_case(b"JSON.CLEAR")
      }
      b'X' => {
         command.eq_ignore_ascii_case(b"XADD")
            || command.eq_ignore_ascii_case(b"XTRIM")
            || command.eq_ignore_ascii_case(b"XDEL")
            || command.eq_ignore_ascii_case(b"XACK")
            || command.eq_ignore_ascii_case(b"XCLAIM")
            || command.eq_ignore_ascii_case(b"XAUTOCLAIM")
      }
      _ => false,
   };
   if is_mutation { Some(1) } else { None }
}

/// Called only after a successful command. ZADD flags precede the pairs,
/// and final scores come from the stored set, including for NX/XX and GT/LT.
pub(crate) fn record_collection_change(store: &Store, parts: &[&str]) {
   let [command, key, args @ ..] = parts else {
      return;
   };
   if args.len() == 2 && command.eq_ignore_ascii_case("HSET") {
      store.record_member(key, args[0]);
   } else if command.eq_ignore_ascii_case("ZADD") {
      let flags = args
         .iter()
         .take_while(|arg| {
            ["NX", "XX", "GT", "LT", "CH"]
               .iter()
               .any(|flag| arg.eq_ignore_ascii_case(flag))
         })
         .count();
      store.record_members(
         key,
         args[flags..].as_chunks::<2>().0.iter().map(|pair| pair[1]),
      );
   } else if ["SADD", "SREM", "HDEL", "ZREM"]
      .iter()
      .any(|name| command.eq_ignore_ascii_case(name))
   {
      store.record_members(key, args.iter().copied());
   } else {
      store.record_current_value(key);
   }
}

fn capture_command_mutation(store: &Store, parts: &[&str]) {
   let Some(command) = parts.first() else { return };
   let command = command.as_bytes();

   if let Some(key_index) = mutation_key_index(command) {
      if key_index == 1
         && matches!(
            command.first().map(u8::to_ascii_uppercase),
            Some(b'H' | b'Z' | b'S')
         )
      {
         record_collection_change(store, parts);
      } else if let Some(key) = parts.get(key_index) {
         store.record_current_value(key);
      }
      return;
   }

   let capture = |index: usize| {
      if let Some(key) = parts.get(index) {
         store.record_current_value(key);
      }
   };

   if let Some(spec) = crate::commands::registry::lookup(command) {
      if spec.capture {
         for index in spec.key_indices(&parts[1..]) {
            capture(index + 1);
         }
      }
      return;
   }

   if command.eq_ignore_ascii_case(b"MSET") || command.eq_ignore_ascii_case(b"MSETNX") {
      for index in (1..parts.len()).step_by(2) {
         capture(index);
      }
   } else if command.eq_ignore_ascii_case(b"RENAME")
      || command.eq_ignore_ascii_case(b"RENAMENX")
      || command.eq_ignore_ascii_case(b"SMOVE")
      || command.eq_ignore_ascii_case(b"LMOVE")
      || command.eq_ignore_ascii_case(b"RPOPLPUSH")
   {
      capture(1);
      capture(2);
   } else if command.eq_ignore_ascii_case(b"COPY")
      || command.eq_ignore_ascii_case(b"BITOP")
      || command.eq_ignore_ascii_case(b"XGROUP")
   {
      capture(2);
   } else if command.eq_ignore_ascii_case(b"SORT") {
      if let Some(pos) = parts.iter().position(|p| p.eq_ignore_ascii_case("STORE")) {
         capture(pos + 1);
      }
   } else if command.eq_ignore_ascii_case(b"XREADGROUP")
      && let Some(pos) = parts.iter().position(|p| p.eq_ignore_ascii_case("STREAMS"))
   {
      let n = (parts.len() - pos - 1) / 2;
      for index in pos + 1..pos + 1 + n {
         capture(index);
      }
   }
}

fn handle_dispatch_auth(conn: &mut Conn<'_>, parts: &[&str]) {
   if parts.len() == 2 || parts.len() == 3 {
      let pass = if parts.len() == 3 { parts[2] } else { parts[1] };
      if let Some(expected) = conn.auth_required {
         if crate::handler::conn::fast_path::constant_time_eq(pass.as_bytes(), expected.as_bytes())
         {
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
      resp::write_wrong_args(&mut conn.parser.wbuf, "auth");
   }
}

#[inline(always)]
pub fn cmd_eq(a: &[u8], upper: &[u8]) -> bool {
   a.eq_ignore_ascii_case(upper)
}
