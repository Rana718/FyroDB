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
fn maxmemory_noeviction_rejects_decrements_that_can_create_keys() {
   let s = Server::start();
   assert_eq!(
      s.pipeline(&[
         &[b"SET", b"existing", b"1"],
         &[b"CONFIG", b"SET", b"maxmemory", b"1"],
      ]),
      "+OK|+OK|"
   );

   assert_eq!(
      s.pipeline(&[
         &[b"DECR", b"missing-decr"],
         &[b"DECRBY", b"missing-decrby", b"2"],
         &[b"EXISTS", b"missing-decr", b"missing-decrby"],
         &[b"DEL", b"existing"],
      ]),
      concat!(
         "-OOM command not allowed when used memory > 'maxmemory'.|",
         "-OOM command not allowed when used memory > 'maxmemory'.|",
         ":0|:1|"
      )
   );
}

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

   let err = "-ERR invalid UTF-8 in request|";
   for (name, replies) in [
      (&b"LPUSH"[..], [":1|", ":2|"]),
      (b"RPUSH", [":1|", ":2|"]),
      (b"SADD", [":1|", ":1|"]),
   ] {
      let run: &[&[&[u8]]] = &[&[name, name, b"a"], &[name, name, BAD], &[name, name, b"b"]];
      assert_eq!(
         s.pipeline(run),
         format!("{}{err}{}", replies[0], replies[1])
      );
   }
   let zadds: &[&[&[u8]]] = &[
      &[b"ZADD", b"z", b"1", b"a"],
      &[b"ZADD", b"z", b"nan", b"b"],
      &[b"ZADD", b"z", b"3", BAD],
      &[b"ZADD", b"z", b"4", b"d"],
   ];
   assert_eq!(
      s.pipeline(zadds),
      format!(":1|-ERR value is not a valid float|{err}:1|")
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
