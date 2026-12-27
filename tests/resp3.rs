//! Replies after `HELLO 3`: types, transactions, parked commands and messages.

mod wire;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;
use wire::{cmd, conn, spawn_server};

/// Sends the commands at once and returns everything up to the reply to a last `ECHO`.
fn ask(s: &mut TcpStream, commands: &[&str]) -> String {
   let mut wire: Vec<u8> = commands
      .iter()
      .flat_map(|command| cmd(&command.split(' ').collect::<Vec<_>>()))
      .collect();
   wire.extend_from_slice(&cmd(&["ECHO", "~end~"]));
   s.write_all(&wire).unwrap();
   let end = b"$5\r\n~end~\r\n";
   let mut reply = Vec::new();
   let mut chunk = [0; 65536];
   while !reply.ends_with(end) {
      let n = s.read(&mut chunk).unwrap();
      assert_ne!(n, 0, "closed after {}", String::from_utf8_lossy(&reply));
      reply.extend_from_slice(&chunk[..n]);
   }
   reply.truncate(reply.len() - end.len());
   String::from_utf8(reply).unwrap()
}

fn resp3(port: u16) -> TcpStream {
   let (mut s, _) = conn(port);
   assert!(ask(&mut s, &["HELLO 3"]).starts_with("%7\r\n"));
   s
}

const SETUP: &[&str] = &[
   "SET s v",
   "HSET h f v",
   "SADD st a",
   "ZADD z 1.5 a",
   "XADD x 1-1 f v",
   "RPUSH l a",
];

const REPLIES: &[(&str, &str)] = &[
   ("GET s", "$1\r\nv\r\n"),
   ("GET no", "_\r\n"),
   ("HGET h no", "_\r\n"),
   ("MGET s no", "*2\r\n$1\r\nv\r\n_\r\n"),
   ("HGETALL h", "%1\r\n$1\r\nf\r\n$1\r\nv\r\n"),
   ("HGETALL no", "%0\r\n"),
   ("SMEMBERS st", "~1\r\n$1\r\na\r\n"),
   ("ZSCORE z a", ",1.5\r\n"),
   (
      "ZRANGE z 0 -1 WITHSCORES",
      "*1\r\n*2\r\n$1\r\na\r\n,1.5\r\n",
   ),
   ("ZRANGE z 0 -1", "*1\r\n$1\r\na\r\n"),
   (
      "XREAD STREAMS x 0",
      "%1\r\n$1\r\nx\r\n*1\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n",
   ),
   ("LPOP no", "_\r\n"),
   ("BLPOP no 0.05", "_\r\n"),
   ("SET s w IFEQ other", "_\r\n"),
   (
      "HGETALL s",
      "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n",
   ),
   ("STRLEN s", ":1\r\n"),
];

#[test]
fn replies_have_their_resp3_type_alone_in_a_pipeline_and_in_a_transaction() {
   let port = spawn_server(usize::MAX);
   let mut s = resp3(port);
   ask(&mut s, SETUP);
   for (command, reply) in REPLIES {
      assert_eq!(ask(&mut s, &[command]), *reply, "{command}");
   }
   let commands: Vec<&str> = REPLIES.iter().map(|(command, _)| *command).collect();
   let replies: String = REPLIES.iter().map(|(_, reply)| *reply).collect();
   for _ in 0..20 {
      assert_eq!(ask(&mut s, &commands), replies);
   }
   let mut transaction = vec!["MULTI"];
   transaction.extend(&commands);
   transaction.push("EXEC");
   let queued = "+QUEUED\r\n".repeat(commands.len());
   let expected = format!("+OK\r\n{queued}*{}\r\n{replies}", commands.len());
   assert_eq!(ask(&mut s, &transaction), expected);
   assert_eq!(
      ask(&mut s, &["WATCH s", "SET s v", "MULTI", "GET s", "EXEC"]),
      "+OK\r\n+OK\r\n+OK\r\n+QUEUED\r\n_\r\n"
   );
}

#[test]
fn a_long_pipeline_keeps_every_reply_in_its_place() {
   let port = spawn_server(usize::MAX);
   let mut s = resp3(port);
   let long = "x".repeat(3_000);
   let set = format!("SET big {long}");
   ask(&mut s, &[&set]);
   let mut commands = Vec::new();
   let mut expected = String::new();
   for i in 0..4_000 {
      if i % 3 == 0 {
         commands.push("GET no");
         expected.push_str("_\r\n");
      } else {
         commands.push("GET big");
         expected.push_str(&format!("$3000\r\n{long}\r\n"));
      }
   }
   assert!(ask(&mut s, &commands) == expected);
}

#[test]
fn the_protocol_is_chosen_by_hello_and_ends_with_reset() {
   let port = spawn_server(usize::MAX);
   let mut s = resp3(port);
   for (command, reply) in [
      ("GET no", "_\r\n"),
      ("HELLO 4", "-NOPROTO unsupported protocol version\r\n"),
      (
         "HELLO x",
         "-ERR Protocol version is not an integer or out of range\r\n",
      ),
      ("GET no", "_\r\n"),
   ] {
      assert_eq!(ask(&mut s, &[command]), reply, "{command}");
   }
   assert!(ask(&mut s, &["HELLO"]).starts_with("%7\r\n"));
   assert!(ask(&mut s, &["HELLO 2"]).starts_with("*14\r\n"));
   assert_eq!(ask(&mut s, &["GET no", "HGETALL no"]), "$-1\r\n*0\r\n");
   assert!(ask(&mut s, &["HELLO 3", "GET no"]).ends_with("_\r\n"));
   assert_eq!(ask(&mut s, &["RESET", "GET no"]), "+RESET\r\n$-1\r\n");
   let (mut other, _) = conn(port);
   assert_eq!(ask(&mut other, &["GET no"]), "$-1\r\n");
}

#[test]
fn a_parked_command_answers_in_resp3() {
   let port = spawn_server(usize::MAX);
   let mut s = resp3(port);
   let waits = std::thread::spawn(move || {
      let served = ask(&mut s, &["BZPOPMIN z 5", "GET no"]);
      (served, s)
   });
   std::thread::sleep(Duration::from_millis(200));
   let (mut other, _) = conn(port);
   ask(&mut other, &["ZADD z 2.5 m"]);
   let (served, _s) = waits.join().unwrap();
   assert_eq!(served, "*3\r\n$1\r\nz\r\n$1\r\nm\r\n,2.5\r\n_\r\n");
}

#[test]
fn a_subscriber_gets_pushes_and_may_send_any_command() {
   let port = spawn_server(usize::MAX);
   let mut s = resp3(port);
   assert_eq!(
      ask(&mut s, &["SUBSCRIBE ch", "GET no", "PING", "HGETALL no"]),
      ">3\r\n$9\r\nsubscribe\r\n$2\r\nch\r\n:1\r\n_\r\n+PONG\r\n%0\r\n"
   );
   assert!(ask(&mut s, &["MULTI"]).starts_with("-ERR"));
   let (mut other, _) = conn(port);
   for _ in 0..50 {
      ask(&mut other, &["PUBLISH ch hi"]);
   }
   std::thread::sleep(Duration::from_millis(200));
   let message = ">3\r\n$7\r\nmessage\r\n$2\r\nch\r\n$2\r\nhi\r\n";
   assert_eq!(ask(&mut s, &[]), message.repeat(50));
   assert_eq!(
      ask(&mut s, &["UNSUBSCRIBE ch", "GET no"]),
      ">3\r\n$11\r\nunsubscribe\r\n$2\r\nch\r\n:0\r\n_\r\n"
   );
}
