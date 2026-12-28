//! Pipelined same-key runs must reply and apply exactly like single commands.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Server(Child, u16);

impl Server {
   fn start() -> Self {
      let port = std::net::TcpListener::bind("127.0.0.1:0")
         .unwrap()
         .local_addr()
         .unwrap()
         .port();
      let mut cmd = Command::new(env!("CARGO_BIN_EXE_fyro_db"));
      for (name, _) in std::env::vars().filter(|(n, _)| n.starts_with("FYRODB_")) {
         cmd.env_remove(name);
      }
      let child = cmd
         .env("FYRODB_BIND", "127.0.0.1")
         .env("FYRODB_PORT", port.to_string())
         .env("FYRODB_WORKERS", "2")
         .env("FYRODB_RDB_INTERVAL", "0")
         .env(
            "FYRODB_RDB_PATH",
            std::env::temp_dir().join(format!("fyro-pipelined-{port}.rdb")),
         )
         .stdout(Stdio::null())
         .stderr(Stdio::null())
         .spawn()
         .unwrap();
      let deadline = Instant::now() + Duration::from_secs(10);
      while TcpStream::connect(("127.0.0.1", port)).is_err() {
         assert!(Instant::now() < deadline, "server did not start");
         std::thread::sleep(Duration::from_millis(10));
      }
      Server(child, port)
   }

   /// Sends every command in one write; returns the raw reply stream.
   fn pipeline(&self, commands: &[&[&[u8]]]) -> String {
      let mut request = Vec::new();
      for parts in commands
         .iter()
         .copied()
         .chain([&[&b"ECHO"[..], b"done"][..]])
      {
         request.extend_from_slice(format!("*{}\r\n", parts.len()).as_bytes());
         for part in parts {
            request.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
            request.extend_from_slice(part);
            request.extend_from_slice(b"\r\n");
         }
      }
      let mut stream = TcpStream::connect(("127.0.0.1", self.1)).unwrap();
      stream
         .set_read_timeout(Some(Duration::from_secs(5)))
         .unwrap();
      stream.write_all(&request).unwrap();
      let mut reply = Vec::new();
      let mut buf = [0u8; 4096];
      while !reply.ends_with(b"$4\r\ndone\r\n") {
         let n = stream.read(&mut buf).expect("a reply to every command");
         assert!(
            n > 0,
            "connection closed after {:?}",
            String::from_utf8_lossy(&reply)
         );
         reply.extend_from_slice(&buf[..n]);
      }
      reply.truncate(reply.len() - 10);
      String::from_utf8_lossy(&reply).replace("\r\n", "|")
   }
}

impl Drop for Server {
   fn drop(&mut self) {
      let _ = self.0.kill();
      let _ = self.0.wait();
   }
}

const BAD: &[u8] = b"\xff\xfe";

#[test]
fn runs_match_single_commands_even_when_one_fails() {
   let s = Server::start();
   let get = |key: &[u8]| s.pipeline(&[&[b"JSON.GET", key, b"$"]]);

   s.pipeline(&[&[b"JSON.SET", b"j", b"$", b"{}"]]);
   let sets: &[&[&[u8]]] = &[
      &[b"JSON.SET", b"j", b"$.a", b"1"],
      &[b"JSON.SET", b"j", b"$.b", b"2"],
      &[b"JSON.SET", b"j", b"$.c", b"bad"],
      &[b"JSON.SET", b"j", b"$.d", b"4"],
   ];
   assert_eq!(s.pipeline(sets), "+OK|+OK|-ERR invalid JSON|+OK|");
   assert_eq!(get(b"j"), "$19|{\"a\":1,\"b\":2,\"d\":4}|");

   let roots: &[&[&[u8]]] = &[
      &[b"JSON.SET", b"r", b".", b"{\"x\":1}"],
      &[b"JSON.SET", b"r", b".", b"nope"],
      &[b"JSON.SET", b"r2", b".", b"[2]"],
   ];
   assert_eq!(s.pipeline(roots), "+OK|-ERR invalid JSON|+OK|");
   assert_eq!(get(b"r"), "$7|{\"x\":1}|");

   let xadds = s.pipeline(&[
      &[b"XADD", b"x", b"5-1", b"f", b"1"],
      &[b"XADD", b"x", b"1-1", b"f", b"2"],
      &[b"XADD", b"x", b"zz", b"f", b"3"],
      &[b"XADD", b"x", b"6-1", b"f", b"4"],
   ]);
   assert_eq!(xadds.matches("-ERR").count(), 2, "{xadds}");
   assert_eq!(s.pipeline(&[&[b"XLEN", b"x"]]), ":2|");
   // Only failures: no empty stream may be left behind.
   s.pipeline(&[
      &[b"XADD", b"e", b"zz", b"f", b"1"],
      &[b"XADD", b"e", b"zz", b"f", b"2"],
   ]);
   assert_eq!(s.pipeline(&[&[b"EXISTS", b"e"]]), ":0|");

   for (name, replies) in [
      (&b"LPUSH"[..], ":1|:2|:3|"),
      (b"RPUSH", ":1|:2|:3|"),
      (b"SADD", ":1|:1|:1|"),
   ] {
      let run: &[&[&[u8]]] = &[&[name, name, b"a"], &[name, name, BAD], &[name, name, b"b"]];
      assert_eq!(s.pipeline(run), replies);
   }
   let zadds: &[&[&[u8]]] = &[
      &[b"ZADD", b"z", b"1", b"a"],
      &[b"ZADD", b"z", b"nan", b"b"],
      &[b"ZADD", b"z", b"3", BAD],
      &[b"ZADD", b"z", b"4", b"d"],
   ];
   assert_eq!(
      s.pipeline(zadds),
      ":1|-ERR value is not a valid float|:1|:1|"
   );
   for name in [&b"LPUSH"[..], b"SADD", b"INCR", b"PUBLISH"] {
      let one: &[&[u8]] = if name == b"INCR" {
         &[name, BAD]
      } else {
         &[name, BAD, b"v"]
      };
      let reply = s.pipeline(&[one, one]);
      assert_eq!(
         reply.matches('|').count(),
         2,
         "{} -> {reply}",
         String::from_utf8_lossy(name)
      );
   }
}

#[test]
fn string_values_and_packed_vectors_may_be_binary() {
   let s = Server::start();
   let get = |key: &[u8]| s.pipeline(&[&[b"GET", key]]);
   let expect = "$2|\u{fffd}\u{fffd}|";
   let writes: &[(&[&[u8]], &str)] = &[
      (&[b"SET", b"a", BAD, b"EX", b"100"], "+OK|"),
      (&[b"SETEX", b"b", b"100", BAD], "+OK|"),
      (&[b"PSETEX", b"c", b"100000", BAD], "+OK|"),
      (&[b"SETNX", b"d", BAD], ":1|"),
      (&[b"GETSET", b"e", BAD], "$-1|"),
      (&[b"APPEND", b"f", BAD], ":2|"),
      (&[b"SETRANGE", b"g", b"0", BAD], ":2|"),
      (&[b"MSET", b"h", BAD, b"i", BAD], "+OK|"),
   ];
   for (parts, reply) in writes {
      assert_eq!(s.pipeline(&[parts]), *reply);
   }
   for key in [b"a", b"b", b"c", b"d", b"e", b"f", b"g", b"h", b"i"] {
      assert_eq!(get(key), expect, "{}", String::from_utf8_lossy(key));
   }
   assert_eq!(
      s.pipeline(&[&[b"MULTI"], &[b"SETEX", b"m", b"9", BAD], &[b"EXEC"]]),
      "+OK|+QUEUED|*1|+OK|"
   );
   assert_eq!(get(b"m"), expect);
   // Commands that still need text say so and keep the connection.
   assert!(
      s.pipeline(&[&[b"SETEX", b"k", BAD, b"v"]])
         .starts_with("-ERR")
   );

   let blob: Vec<u8> = [0.25f32, -1.5, 3.0e-9, 7.0]
      .iter()
      .flat_map(|f| f.to_le_bytes())
      .collect();
   assert!(std::str::from_utf8(&blob).is_err());
   assert_eq!(
      s.pipeline(&[&[b"VADD", b"vs", b"FP32", &blob, b"el"]]),
      ":1|"
   );
   assert_eq!(
      s.pipeline(&[&[b"VSIM", b"vs", b"FP32", &blob]]),
      "*1|$2|el|"
   );
   assert!(s.pipeline(&[&[b"VEMB", b"vs", b"el"]]).contains("0.25"));
}

#[test]
fn json_get_multi_path_matches_inside_and_outside_multi() {
   let s = Server::start();
   assert_eq!(
      s.pipeline(&[&[b"JSON.SET", b"j", b"$", br#"{"a":1,"b":2,"c":3}"#]]),
      "+OK|"
   );
   assert_eq!(s.pipeline(&[&[b"SET", b"str", b"hello"]]), "+OK|");

   let forms: &[&[&[u8]]] = &[
      &[b"JSON.GET", b"j"],
      &[b"JSON.GET", b"j", b"$.a"],
      &[b"JSON.GET", b"j", b"$.a", b"$.b"],
      &[b"JSON.GET", b"j", b"$.a", b"$.b", b"$.z"],
      &[b"JSON.GET", b"missing", b"$.a", b"$.b"],
      &[b"JSON.GET", b"str", b"$.a", b"$.b"],
   ];

   for cmd in forms {
      let outside = s.pipeline(&[cmd]);
      let tx: [&[&[u8]]; 3] = [&[b"MULTI"], cmd, &[b"EXEC"]];
      let inside = s.pipeline(&tx);
      let after_exec = inside
         .strip_prefix("+OK|+QUEUED|*1|")
         .unwrap_or_else(|| panic!("unexpected MULTI reply for {cmd:?}: {inside:?}"));
      assert_eq!(outside, after_exec, "mismatch for {cmd:?}");
   }

   assert_eq!(
      s.pipeline(&[&[b"JSON.GET", b"j", b"$.a", b"$.b"]]),
      "$17|{\"$.a\":1,\"$.b\":2}|"
   );
   assert_eq!(
      s.pipeline(&[&[b"JSON.GET"]]),
      "-ERR wrong number of arguments for 'json.get' command|"
   );
}

#[test]
fn members_may_be_any_bytes_and_survive_a_script() {
   const LATER: &[u8] = b"\xff\xff";
   let s = Server::start();
   let binary = "$2|\u{fffd}\u{fffd}|";
   let checks: &[(&[&[u8]], String)] = &[
      (&[b"RPUSH", b"l", LATER, BAD, b"t"], ":3|".into()),
      (&[b"LPOS", b"l", BAD], ":1|".into()),
      (&[b"LREM", b"l", b"0", LATER], ":1|".into()),
      (&[b"LRANGE", b"l", b"0", b"-1"], format!("*2|{binary}$1|t|")),
      (&[b"HSET", b"h", BAD, LATER], ":1|".into()),
      (&[b"HGET", b"h", BAD], binary.into()),
      (&[b"HGET", b"h", LATER], "$-1|".into()),
      (&[b"SADD", b"s", BAD, LATER, BAD], ":2|".into()),
      (&[b"SMISMEMBER", b"s", BAD, b"t"], "*2|:1|:0|".into()),
      (&[b"ZADD", b"z", b"1", LATER, b"1", BAD], ":2|".into()),
      (&[b"ZRANK", b"z", LATER], ":1|".into()),
      (&[b"ZLEXCOUNT", b"z", b"[\x80", b"(\xff\xff"], ":1|".into()),
      (&[b"XADD", b"x", b"1-1", BAD, LATER], "$3|1-1|".into()),
      (
         &[
            b"EVAL",
            b"return redis.call('SREM', KEYS[1], ARGV[1])",
            b"1",
            b"s",
            BAD,
         ],
         ":1|".into(),
      ),
      (
         &[
            b"EVAL",
            b"return redis.call('LINDEX', KEYS[1], 0)",
            b"1",
            b"l",
         ],
         binary.into(),
      ),
      (
         &[b"JSON.SET", b"j", b"$", BAD],
         "-ERR invalid UTF-8 in request|".into(),
      ),
   ];
   for (i, (parts, reply)) in checks.iter().enumerate() {
      assert_eq!(&s.pipeline(&[parts]), reply, "check {i}");
   }
}

#[test]
fn range_and_sort_options_are_applied_or_refused() {
   let s = Server::start();
   let run = |line: &str| {
      let parts: Vec<&[u8]> = line.split(' ').map(str::as_bytes).collect();
      s.pipeline(&[&parts])
   };
   run("ZADD z 1 a 2 b 3 c 4 d");
   run("ZADD x 0 a 0 b 0 c");
   for (line, reply) in [
      ("ZRANGE z (1 3 BYSCORE", "*2|$1|b|$1|c|"),
      ("ZRANGE z +inf 2 BYSCORE REV LIMIT 1 1", "*1|$1|c|"),
      ("ZRANGE z 0 1 REV WITHSCORES", "*4|$1|d|$1|4|$1|c|$1|3|"),
      ("ZRANGE x [b + BYLEX", "*2|$1|b|$1|c|"),
      ("ZRANGE x + - BYLEX REV LIMIT 1 5", "*2|$1|b|$1|a|"),
      ("ZREVRANGEBYLEX x [b -", "*2|$1|b|$1|a|"),
      ("ZRANGESTORE d z 2 3 BYSCORE", ":2|"),
      ("ZRANGE d 0 -1", "*2|$1|b|$1|c|"),
      ("ZRANGESTORE d z 9 10 BYSCORE", ":0|"),
      ("EXISTS d", ":0|"),
      ("RPUSH l 1 2 3", ":3|"),
      ("MSET w1 30 w2 20 w3 10", "+OK|"),
      ("SORT l BY w*", "*3|$1|3|$1|2|$1|1|"),
      (
         "SORT l BY nosort DESC GET # GET w*",
         "*6|$1|1|$2|30|$1|2|$2|20|$1|3|$2|10|",
      ),
      ("HSET h1 f 5", ":1|"),
      ("SORT l GET h*->f", "*3|$1|5|$-1|$-1|"),
   ] {
      assert_eq!(run(line), reply, "{line}");
   }
   for line in [
      "ZRANGE z 0 1 LIMIT 0 1",
      "ZRANGE x - + BYLEX WITHSCORES",
      "ZRANGE z 0 1 OTHER",
      "ZRANGESTORE d z 0 1 WITHSCORES",
      "ZRANGEBYSCORE z 0 1 OTHER",
      "SORT l OTHER",
   ] {
      assert!(run(line).starts_with("-ERR"), "{line}");
   }
}
