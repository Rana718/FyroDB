//! Runs of string commands: each is answered as if it had arrived alone.

mod wire;

use std::io::Write;
use std::time::Duration;
use wire::{cmd, command, conn, read_reply, spawn_server};

/// Sends every command in one write, and compares the replies.
fn check(port: u16, script: &[(&str, &str)]) {
   let (mut s, mut r) = conn(port);
   let wire: Vec<u8> = (script.iter())
      .flat_map(|(line, _)| cmd(&line.split(' ').collect::<Vec<_>>()))
      .collect();
   s.write_all(&wire).unwrap();
   for (line, expected) in script {
      let reply = String::from_utf8(read_reply(&mut r)).unwrap();
      assert_eq!(reply.trim_end().replace("\r\n", " "), *expected, "{line}");
   }
}

const WRONG_TYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value";

#[test]
fn a_mixed_run_sees_its_own_writes() {
   let port = spawn_server(usize::MAX);
   check(
      port,
      &[
         ("SET a 1 EX 100", "+OK"),
         ("TTL a", ":100"),
         ("SET a 2 NX", "$-1"),
         ("set a 2 xx px 50000", "+OK"),
         ("TTL a", ":50"),
         ("SET a 3 KEEPTTL GET", "$1 2"),
         ("TTL a", ":50"),
         ("GETSET a 7", "$1 3"),
         ("TTL a", ":-1"),
         ("INCR a", ":8"),
         ("INCRBY a -10", ":-2"),
         ("DECR a", ":-3"),
         ("DECRBY a 7", ":-10"),
         ("APPEND a 5", ":4"),
         ("GETRANGE a 0 -2", "$3 -10"),
         ("SETRANGE a 6 xy", ":8"),
         ("STRLEN a", ":8"),
         ("SETNX a no", ":0"),
         ("SETNX b yes", ":1"),
         ("SETNX b yes", ":0"),
         ("EXPIRE b 100", ":1"),
         ("EXPIRE none 100", ":0"),
         ("PEXPIRE b 200000", ":1"),
         ("TTL b", ":200"),
         ("SETEX b 30 v", "+OK"),
         ("TTL b", ":30"),
         ("EXPIRE b 0", ":1"),
         ("GET b", "$-1"),
         ("SET lock me NX PX 60000", "+OK"),
         ("SET lock you NX PX 60000", "$-1"),
         ("DEL lock", ":1"),
         ("SET lock you NX PX 60000", "+OK"),
         ("GET lock", "$3 you"),
         ("TTL lock", ":60"),
         ("GETSET fresh 1", "$-1"),
         ("SET at v EXAT 99999999999", "+OK"),
         ("EXPIRE at 100 GT", ":0"),
         ("SET at w PXAT 99999999999999 XX", "+OK"),
         ("EXPIRE at 100 LT", ":1"),
         ("SET at x EXAT 1", "+OK"),
         ("GET at", "$-1"),
         ("SET eq v IFEQ v", "$-1"),
         ("SET eq v IFNE v", "+OK"),
         ("SET eq w IFEQ v EX 100", "+OK"),
         ("SET eq x IFEQ v GET", "$1 w"),
         ("SET eq x IFEQ w NX", "-ERR syntax error"),
         ("SET eq x NX IFEQ w", "-ERR syntax error"),
         ("GET eq", "$1 w"),
         ("SET none x XX EX 5", "$-1"),
         ("GET none", "$-1"),
      ],
   );
}

#[test]
fn bad_arguments_and_wrong_types_end_no_run() {
   let port = spawn_server(usize::MAX);
   check(
      port,
      &[
         ("RPUSH l x", ":1"),
         ("SET a x EX 100", "+OK"),
         ("INCR a", "-ERR value is not an integer or out of range"),
         ("INCR l", WRONG_TYPE),
         ("GETSET l v", WRONG_TYPE),
         ("APPEND l v", WRONG_TYPE),
         ("SETRANGE l 0 v", WRONG_TYPE),
         ("GETRANGE l 0 1", WRONG_TYPE),
         ("SET l v GET", WRONG_TYPE),
         ("SETNX l v", ":0"),
         ("EXPIRE l 100", ":1"),
         ("LRANGE l 0 -1", "*1 $1 x"),
         ("SET a y EX 0", "-ERR invalid expire time in 'set' command"),
         ("SET a y EX", "-ERR syntax error"),
         ("SET a y EX 5 KEEPTTL", "-ERR syntax error"),
         ("SET a y NX XX", "-ERR syntax error"),
         (
            "SETNX a",
            "-ERR wrong number of arguments for 'setnx' command",
         ),
         ("SETRANGE a -1 v", "-ERR offset is out of range"),
         ("GET a", "$1 x"),
         ("TTL a", ":100"),
         ("SET a 9223372036854775807 PX 100000", "+OK"),
         ("INCR a", "-ERR increment or decrement would overflow"),
         ("SET l v EX 100", "+OK"),
         ("GET l", "$1 v"),
      ],
   );
}

#[test]
fn a_run_of_increments_of_other_keys_and_then_one() {
   let port = spawn_server(usize::MAX);
   let mut script = vec![("INCR a", ":1"), ("INCR b", ":1"), ("INCR b", ":2")];
   script.extend([("INCR b", ":3"), ("INCR a", ":2"), ("DECR a", ":1")]);
   script.extend([("INCR a", ":2"), ("INCR a", ":3"), ("GET b", "$1 3")]);
   check(port, &script);
}

#[test]
fn an_expired_key_counts_as_missing() {
   let port = spawn_server(usize::MAX);
   let names = ["n", "g", "x", "a", "r", "e"];
   let set: Vec<String> = (names.iter()).map(|k| format!("SET {k} 5 PX 20")).collect();
   let set: Vec<_> = set.iter().map(|line| (line.as_str(), "+OK")).collect();
   check(port, &set);
   std::thread::sleep(Duration::from_millis(60));
   check(
      port,
      &[
         ("INCR n", ":1"),
         ("TTL n", ":-1"),
         ("GETSET g 6", "$-1"),
         ("TTL g", ":-1"),
         ("SET x 6 NX EX 50", "+OK"),
         ("TTL x", ":50"),
         ("APPEND a 6", ":1"),
         ("TTL a", ":-1"),
         ("GETRANGE r 0 -1", "$0"),
         ("EXPIRE e 100", ":0"),
         ("GET e", "$-1"),
      ],
   );
}

#[test]
fn commands_split_between_two_reads_run_once() {
   let port = spawn_server(usize::MAX);
   let (mut s, mut r) = conn(port);
   let one = cmd(&["INCRBY", "n", "3"]);
   let wire = one.repeat(3);
   for cut in 1..wire.len() {
      s.write_all(&wire[..cut]).unwrap();
      std::thread::sleep(Duration::from_millis(1));
      s.write_all(&wire[cut..]).unwrap();
      for i in 1..=3 {
         let expected = format!(":{}\r\n", (cut as i64 - 1) * 9 + i * 3);
         assert_eq!(read_reply(&mut r), expected.as_bytes(), "cut at {cut}");
      }
   }
}

/// A refused write is no change, and a key that is not text can be watched too.
#[test]
fn watched_keys_notice_exactly_the_writes_of_a_run() {
   let port = spawn_server(usize::MAX);
   let (mut a, mut ra) = conn(port);
   let (mut b, mut rb) = conn(port);
   let key: &[u8] = b"\xff\x80";
   let ping = cmd(&["PING"]);
   for (write, aborts) in [
      (command(&[b"SET", key, b"1", b"EX", b"100"]), true),
      (command(&[b"SETNX", key, b"2"]), false),
      (command(&[b"SET", key, b"2", b"NX", b"PX", b"100"]), false),
      (command(&[b"SET", key, b"2"]), true),
      (command(&[b"INCR", key]), true),
      (command(&[b"GETRANGE", key, b"0", b"5"]), false),
      (command(&[b"EXPIRE", key, b"100"]), true),
      (command(&[b"DEL", key]), true),
      (command(&[b"SETNX", key, b"2"]), true),
   ] {
      a.write_all(&[command(&[b"WATCH", key]), cmd(&["MULTI"]), ping.clone()].concat())
         .unwrap();
      for _ in 0..3 {
         read_reply(&mut ra);
      }
      b.write_all(&[write.clone(), command(&[b"GETRANGE", key, b"0", b"0"])].concat())
         .unwrap();
      read_reply(&mut rb);
      read_reply(&mut rb);
      a.write_all(&cmd(&["EXEC"])).unwrap();
      let aborted = read_reply(&mut ra) == b"*-1\r\n";
      assert_eq!(aborted, aborts, "{}", String::from_utf8_lossy(&write));
   }
}

#[test]
fn plain_get_set_runs_respect_types_expiry_and_capacity() {
   let port = spawn_server(usize::MAX);
   check(
      port,
      &[
         ("HSET h f 1", ":1"),
         ("SET a 1 EX 100", "+OK"),
         ("GET h", WRONG_TYPE),
         ("SET h new", "+OK"),
         ("GET h", "$3 new"),
         ("SET a 2", "+OK"),
         ("GET a", "$1 2"),
         ("TTL a", ":-1"),
      ],
   );
   let limited = spawn_server(1);
   check(
      limited,
      &[
         ("GET a", "$-1"),
         ("SET a 1", "+OK"),
         ("GET a", "$1 1"),
         (
            "SET b 2",
            "-OOM command not allowed when used memory > 'maxmemory'.",
         ),
         ("GET b", "$-1"),
      ],
   );
}

#[test]
fn a_run_respects_the_limit_on_keys() {
   let port = spawn_server(4);
   let (mut s, mut r) = conn(port);
   let wire: Vec<u8> = (0..32)
      .flat_map(|i| cmd(&["SET", &format!("k{i}"), "v", "EX", "100"]))
      .collect();
   s.write_all(&wire).unwrap();
   let stored = (0..32).filter(|_| read_reply(&mut r) == b"+OK\r\n").count();
   assert_eq!(stored, 4);
   // What needs no room still runs.
   s.write_all(&[cmd(&["EXPIRE", "k0", "50"]), cmd(&["TTL", "k0"])].concat())
      .unwrap();
   assert_eq!(read_reply(&mut r), b":1\r\n");
   assert_eq!(read_reply(&mut r), b":50\r\n");
}
