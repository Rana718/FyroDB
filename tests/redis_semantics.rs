//! Replies and key states that a model check against Valkey found to differ.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

fn spawn_server() -> u16 {
   let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
   let port = probe.local_addr().unwrap().port();
   drop(probe);
   let store = Arc::new(fyro_db::storage::store::Store::with_config(2, usize::MAX));
   let pubsub = Arc::new(fyro_db::pubsub::PubSub::new());
   std::thread::spawn(move || {
      fyro_db::worker::run_worker(&store, &pubsub, port, "127.0.0.1", None, 0)
   });
   std::thread::sleep(Duration::from_millis(500));
   port
}

fn frame(command: &str) -> Vec<u8> {
   frame_bytes(&command.split(' ').map(str::as_bytes).collect::<Vec<_>>())
}

fn frame_bytes(parts: &[&[u8]]) -> Vec<u8> {
   let mut out = format!("*{}\r\n", parts.len()).into_bytes();
   for part in parts {
      out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
      out.extend_from_slice(part);
      out.extend_from_slice(b"\r\n");
   }
   out
}

fn read_until(s: &mut TcpStream, end: &[u8]) -> String {
   let mut reply = Vec::new();
   let mut chunk = [0; 4096];
   while !reply.ends_with(end) {
      match s.read(&mut chunk) {
         Ok(0) | Err(_) => break,
         Ok(n) => reply.extend_from_slice(&chunk[..n]),
      }
   }
   String::from_utf8(reply).unwrap()
}

/// Runs the script once as a pipeline and once command by command (up to a MULTI).
fn check(port: u16, script: &[(&str, &str)]) {
   let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
   s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
   let echo = frame("ECHO ~done~");
   let end = "$6\r\n~done~\r\n";
   let want: String = script.iter().map(|(_, reply)| *reply).collect();
   let mut pipeline: Vec<u8> = script
      .iter()
      .flat_map(|(command, _)| frame(command))
      .collect();
   pipeline.extend_from_slice(&echo);
   s.write_all(&frame("FLUSHALL")).unwrap();
   assert_eq!(read_until(&mut s, b"+OK\r\n"), "+OK\r\n");
   s.write_all(&pipeline).unwrap();
   assert_eq!(read_until(&mut s, end.as_bytes()), want + end);
   s.write_all(&frame("FLUSHALL")).unwrap();
   assert_eq!(read_until(&mut s, b"+OK\r\n"), "+OK\r\n");
   for (command, reply) in script.iter().take_while(|(command, _)| *command != "MULTI") {
      s.write_all(&[frame(command), echo.clone()].concat())
         .unwrap();
      assert_eq!(
         read_until(&mut s, end.as_bytes()),
         format!("{reply}{end}"),
         "{command}"
      );
   }
}

const OK: &str = "+OK\r\n";
const NIL: &str = "$-1\r\n";
const ZERO: &str = ":0\r\n";
const ONE: &str = ":1\r\n";
const TWO: &str = ":2\r\n";
const WRONGTYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

#[test]
fn watch_then_set_in_one_pipeline_aborts_exec() {
   let port = spawn_server();
   check(
      port,
      &[
         ("SET k before", OK),
         ("WATCH k", OK),
         ("SET k after", OK),
         ("MULTI", OK),
         ("GET k", "+QUEUED\r\n"),
         ("EXEC", "*-1\r\n"),
      ],
   );
   check(
      port,
      &[
         ("WATCH missing", OK),
         ("SET missing inserted", OK),
         ("MULTI", OK),
         ("GET missing", "+QUEUED\r\n"),
         ("EXEC", "*-1\r\n"),
      ],
   );
}

#[test]
fn an_emptied_collection_is_deleted() {
   let port = spawn_server();
   check(
      port,
      &[
         ("SADD s a", ONE),
         ("SREM s a", ONE),
         ("EXISTS s", ZERO),
         ("SADD s a", ONE),
         ("SPOP s", "$1\r\na\r\n"),
         ("TYPE s", "+none\r\n"),
         ("SADD s a", ONE),
         ("SMOVE s s2 a", ONE),
         ("EXISTS s", ZERO),
         ("HSET h f 1", ONE),
         ("HDEL h f", ONE),
         ("EXISTS h", ZERO),
         ("ZADD z 1 a", ONE),
         ("ZREM z a", ONE),
         ("EXISTS z", ZERO),
         ("ZADD z 1 a", ONE),
         ("ZPOPMIN z", "*2\r\n$1\r\na\r\n$1\r\n1\r\n"),
         ("EXISTS z", ZERO),
         ("RPUSH l a", ONE),
         ("LPOP l", "$1\r\na\r\n"),
         ("EXISTS l", ZERO),
         ("RPUSH l a", ONE),
         ("LREM l 0 a", ONE),
         ("EXISTS l", ZERO),
         ("RPUSH l a", ONE),
         ("LTRIM l 5 9", OK),
         ("EXISTS l", ZERO),
         ("RPUSH l a", ONE),
         ("RPOPLPUSH l l2", "$1\r\na\r\n"),
         ("EXISTS l", ZERO),
         // The emptied name is free for another type, without its old TTL.
         ("SADD l a", ONE),
         ("EXPIRE l 100", ONE),
         ("SREM l a", ONE),
         ("RPUSH l b", ONE),
         ("TTL l", ":-1\r\n"),
      ],
   );
}

#[test]
fn counted_replies_match_redis() {
   let port = spawn_server();
   check(
      port,
      &[
         ("ZADD z 1 a 2 a 3 b", TWO),
         ("ZSCORE z a", "$1\r\n2\r\n"),
         ("ZADD z CH 2 a 5 b 1 c", TWO),
         ("LPOP none 2", "*-1\r\n"),
         ("RPOP none 2", "*-1\r\n"),
         ("LINSERT none BEFORE a b", ZERO),
         ("SET str hello", OK),
         ("GETRANGE str -1 -3", "$0\r\n\r\n"),
         ("GETRANGE str -3 -1", "$3\r\nllo\r\n"),
         ("BITCOUNT str -1 -3", ZERO),
         ("FT.CREATE ix ON HASH PREFIX 1 d: SCHEMA g TAG", OK),
         ("HSET d:1 g x", ONE),
         ("HSET d:2 g x", ONE),
         (
            "FT.AGGREGATE ix * GROUPBY 1 @g REDUCE COUNT 0 AS n",
            "*2\r\n:1\r\n*4\r\n$1\r\ng\r\n$1\r\nx\r\n$1\r\nn\r\n$1\r\n2\r\n",
         ),
         ("FT.DROPINDEX ix", OK),
      ],
   );
}

#[test]
fn a_deadline_can_be_replaced_or_already_past() {
   let port = spawn_server();
   check(
      port,
      &[
         ("SET k v", OK),
         ("EXPIRE k 100", ONE),
         ("EXPIRE k 200", ONE),
         ("TTL k", ":200\r\n"),
         ("EXPIRE k -1", ONE),
         ("EXISTS k", ZERO),
         ("EXPIRE k 10", ZERO),
         ("SET k v", OK),
         ("EXPIRE k 0", ONE),
         ("GET k", NIL),
         ("SET k v", OK),
         ("PEXPIRE k -5", ONE),
         ("GET k", NIL),
         ("SET k v", OK),
         ("MULTI", OK),
         ("EXPIRE k -1", "+QUEUED\r\n"),
         ("EXISTS k", "+QUEUED\r\n"),
         ("EXEC", "*2\r\n:1\r\n:0\r\n"),
      ],
   );
   let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
   s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
   s.write_all(&[frame("SET gone v PX 1"), frame("SET live v")].concat())
      .unwrap();
   assert_eq!(read_until(&mut s, b"+OK\r\n+OK\r\n"), "+OK\r\n+OK\r\n");
   std::thread::sleep(Duration::from_millis(20));
   for (command, reply) in [
      ("RENAMENX live gone", ONE),
      ("SET gone v PX 1", OK),
      ("PING", "+PONG\r\n"),
   ] {
      s.write_all(&frame(command)).unwrap();
      assert_eq!(read_until(&mut s, reply.as_bytes()), reply, "{command}");
   }
   std::thread::sleep(Duration::from_millis(20));
   s.write_all(&frame("DEL gone")).unwrap();
   assert_eq!(
      read_until(&mut s, b"\r\n"),
      ZERO,
      "an expired key is not counted"
   );
}

#[test]
fn a_key_of_another_type_is_left_alone() {
   let port = spawn_server();
   check(
      port,
      &[
         ("RPUSH l a", ONE),
         ("SET l v GET", WRONGTYPE),
         ("GETSET l v", WRONGTYPE),
         ("GETDEL l", WRONGTYPE),
         ("LRANGE l 0 -1", "*1\r\n$1\r\na\r\n"),
         ("SADD s m", ONE),
         ("SMOVE s l m", WRONGTYPE),
         ("SISMEMBER s m", ONE),
         ("SET k v", OK),
         ("RENAMENX k k", ZERO),
         ("RENAMENX none none", "-ERR no such key\r\n"),
         (
            "COPY k k",
            "-ERR source and destination objects are the same\r\n",
         ),
      ],
   );
}

#[test]
fn copy_options_do_not_consume_keys_or_overwrite_on_error() {
   check(
      spawn_server(),
      &[
         ("SET REPLACE a", OK),
         ("SET dst b", OK),
         ("COPY REPLACE dst", ZERO),
         ("COPY dst REPLACE", ZERO),
         ("COPY dst REPLACE invalid", "-ERR syntax error\r\n"),
         (
            "COPY dst REPLACE DB 1 REPLACE",
            "-ERR FyroDB only supports DB 0\r\n",
         ),
         ("GET REPLACE", "$1\r\na\r\n"),
         ("GET dst", "$1\r\nb\r\n"),
         ("COPY dst REPLACE DB 0 REPLACE", ONE),
         ("GET REPLACE", "$1\r\nb\r\n"),
      ],
   );
}

#[test]
fn bit_operations_handle_aliases_empty_results_and_out_of_range_starts() {
   check(
      spawn_server(),
      &[
         ("SET mask A", OK),
         ("BITOP NOT mask mask", ONE),
         ("BITOP XOR mask mask mask", ONE),
         ("BITPOS mask 0 8 -1 BIT", ":-1\r\n"),
         ("SETBIT mask 7 1", ZERO),
         ("BITCOUNT mask 8 8 BIT", ZERO),
         ("BITCOUNT mask 0 8 bogus", "-ERR syntax error\r\n"),
         ("BITPOS mask 0 0 8 bogus", "-ERR syntax error\r\n"),
         (
            "GETBIT mask 4294967296",
            "-ERR bit offset is not an integer or out of range\r\n",
         ),
         ("BITOP OR mask missing", ZERO),
         ("EXISTS mask", ZERO),
      ],
   );
}

#[test]
fn past_deadlines_delete_and_overflow_leaves_expiry_unchanged() {
   check(
      spawn_server(),
      &[
         ("SET k v", OK),
         ("EXPIREAT k -1", ONE),
         ("EXISTS k", ZERO),
         ("SET k v", OK),
         ("PEXPIREAT k -1", ONE),
         ("EXISTS k", ZERO),
         ("SET k v", OK),
         (
            "EXPIRE k 9223372036854776",
            "-ERR invalid expire time in 'expire' command\r\n",
         ),
         (
            "PEXPIRE k 9223372036854775807",
            "-ERR invalid expire time in 'pexpire' command\r\n",
         ),
         ("PTTL k", ":-1\r\n"),
         ("SADD s member", ONE),
         ("GETEX s", WRONGTYPE),
         ("GETEX s EX 1", WRONGTYPE),
         ("PTTL s", ":-1\r\n"),
      ],
   );
}

#[test]
fn zadd_applies_modifiers_to_repeated_members_on_creation() {
   check(
      spawn_server(),
      &[
         ("ZADD s NX 2 a 3 a", ONE),
         ("ZSCORE s a", "$1\r\n2\r\n"),
         ("ZADD t CH 2 a 3 a", TWO),
         ("ZADD u GT 2 a 1 a", ONE),
         ("ZSCORE u a", "$1\r\n2\r\n"),
      ],
   );
}

#[test]
fn invalid_options_return_errors_before_writing() {
   check(
      spawn_server(),
      &[
         ("ZADD z 1 a", ONE),
         (
            "ZADD z NX GT 2 b",
            "-ERR GT, LT, and/or NX options at the same time are not compatible\r\n",
         ),
         (
            "ZADD z LT GT 2 a",
            "-ERR GT, LT, and/or NX options at the same time are not compatible\r\n",
         ),
         ("ZCARD z", ONE),
         ("ZSCORE z a", "$1\r\n1\r\n"),
         ("ZREVRANGE z 0 -1 invalid", "-ERR syntax error\r\n"),
         ("LCS a b invalid", "-ERR syntax error\r\n"),
         (
            "RANDOMKEY extra",
            "-ERR wrong number of arguments for 'randomkey' command\r\n",
         ),
         (
            "SINTERCARD 0",
            "-ERR wrong number of arguments for 'sintercard' command\r\n",
         ),
      ],
   );
}

#[test]
fn watch_survives_denied_set_ifne_but_aborts_after_an_applied_write() {
   let port = spawn_server();
   for (command, reply) in [
      ("SET k after IFNE before", NIL),
      ("SET k after IFNE before GET", "$6\r\nbefore\r\n"),
   ] {
      check(
         port,
         &[
            ("SET k before", OK),
            ("WATCH k", OK),
            (command, reply),
            ("MULTI", OK),
            ("GET k", "+QUEUED\r\n"),
            ("EXEC", "*1\r\n$6\r\nbefore\r\n"),
         ],
      );
   }
   check(
      port,
      &[
         ("SET k before", OK),
         ("WATCH k", OK),
         ("SET k after IFNE other GET", "$6\r\nbefore\r\n"),
         ("MULTI", OK),
         ("GET k", "+QUEUED\r\n"),
         ("EXEC", "*-1\r\n"),
      ],
   );
}

#[test]
fn set_accepts_binary_comparison_operands_over_resp() {
   let port = spawn_server();
   let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
   s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
   let commands: &[&[&[u8]]] = &[
      &[b"SET", b"k", b"\xff\0"],
      &[b"SET", b"k", b"x", b"iFnE", b"\xff\0"],
      &[b"SET", b"k", b"x", b"IFEQ", b"\xff\x01"],
      &[b"SET", b"k", b"\xff\x02", b"ifEq", b"\xff\0"],
      &[b"SET", b"k", b"y", b"IFNE", b"\xff\x01"],
      &[b"SET", b"k", b"z", b"IFNE", b"IFNE"],
      &[b"SET", b"k", b"x", b"IFNE", b"IFNE", b"\xff"],
      &[b"SET", b"k", b"x", b"PX", b"IFNE", b"\xff"],
      &[b"SET", b"b", b"\xff\0"],
      &[b"DELIFEQ", b"b", b"\xff\x01"],
      &[b"DELIFEQ", b"b", b"\xff\0"],
      &[b"GET", b"k"],
      &[b"ECHO", b"~done~"],
   ];
   let pipeline: Vec<u8> = commands
      .iter()
      .flat_map(|parts| frame_bytes(parts))
      .collect();
   s.write_all(&pipeline).unwrap();
   assert_eq!(
      read_until(&mut s, b"$6\r\n~done~\r\n"),
      concat!(
         "+OK\r\n$-1\r\n$-1\r\n+OK\r\n+OK\r\n+OK\r\n",
         "-ERR syntax error\r\n-ERR syntax error\r\n+OK\r\n:0\r\n:1\r\n",
         "$1\r\nz\r\n$6\r\n~done~\r\n"
      )
   );
}
