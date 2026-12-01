use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Server {
   child: Child,
   port: u16,
   directory: PathBuf,
   cleanup: bool,
}

impl Server {
   fn start(directory: PathBuf, cleanup: bool) -> Self {
      let reservation = socket2::Socket::new(
         socket2::Domain::IPV4,
         socket2::Type::STREAM,
         Some(socket2::Protocol::TCP),
      )
      .unwrap();
      reservation.set_reuse_address(true).unwrap();
      reservation.set_reuse_port(true).unwrap();
      reservation
         .bind(
            &"127.0.0.1:0"
               .parse::<std::net::SocketAddr>()
               .unwrap()
               .into(),
         )
         .unwrap();
      let port = reservation
         .local_addr()
         .unwrap()
         .as_socket()
         .unwrap()
         .port();
      std::fs::create_dir_all(&directory).unwrap();
      let mut cmd = Command::new(env!("CARGO_BIN_EXE_fyro_db"));
      for (name, _) in std::env::vars().filter(|(n, _)| n.starts_with("FYRODB_")) {
         cmd.env_remove(name);
      }
      cmd.env("FYRODB_BIND", "127.0.0.1")
         .env("FYRODB_PORT", port.to_string())
         .env("FYRODB_WORKERS", "4")
         .env("FYRODB_SHARDS", "4")
         .env("FYRODB_MAX_KEYS", "0")
         .env("FYRODB_RDB_INTERVAL", "0")
         .env("FYRODB_RDB_PATH", directory.join("dump.rdb"))
         .stdout(Stdio::null())
         .stderr(std::fs::File::create(directory.join("server.log")).unwrap());
      let child = cmd.spawn().unwrap();
      let mut server = Self {
         child,
         port,
         directory,
         cleanup,
      };
      let deadline = Instant::now() + Duration::from_secs(5);
      loop {
         if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            drop(reservation);
            return server;
         }
         assert!(
            server.child.try_wait().unwrap().is_none(),
            "server exited early"
         );
         assert!(Instant::now() < deadline, "server startup timed out");
         std::thread::sleep(Duration::from_millis(10));
      }
   }
}

impl Drop for Server {
   fn drop(&mut self) {
      let _ = self.child.kill();
      let _ = self.child.wait();
      if self.cleanup {
         let _ = std::fs::remove_dir_all(&self.directory);
      }
   }
}

#[derive(Debug, PartialEq)]
enum Resp {
   Simple(String),
   Error(String),
   Integer(i64),
   Bulk(Option<Vec<u8>>),
   Array(Option<Vec<Resp>>),
}

struct Client {
   stream: TcpStream,
   reader: BufReader<TcpStream>,
}

impl Client {
   fn connect(port: u16) -> Self {
      let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
      stream.set_nodelay(true).unwrap();
      stream
         .set_read_timeout(Some(Duration::from_secs(10)))
         .unwrap();
      stream
         .set_write_timeout(Some(Duration::from_secs(10)))
         .unwrap();
      let reader = BufReader::new(stream.try_clone().unwrap());
      Self { stream, reader }
   }

   fn read_line_crlf(&mut self) -> Vec<u8> {
      let mut line = Vec::new();
      self.reader.read_until(b'\n', &mut line).unwrap();
      assert!(line.ends_with(b"\r\n"), "bad RESP line: {line:?}");
      line.truncate(line.len() - 2);
      line
   }

   fn read(&mut self) -> Resp {
      let line = self.read_line_crlf();
      let rest = &line[1..];
      match line[0] {
         b'+' => Resp::Simple(String::from_utf8_lossy(rest).into_owned()),
         b'-' => Resp::Error(String::from_utf8_lossy(rest).into_owned()),
         b':' => Resp::Integer(std::str::from_utf8(rest).unwrap().parse().unwrap()),
         b'$' => {
            let n: isize = std::str::from_utf8(rest).unwrap().parse().unwrap();
            if n < 0 {
               return Resp::Bulk(None);
            }
            let mut buf = vec![0u8; n as usize];
            self.reader.read_exact(&mut buf).unwrap();
            let mut crlf = [0u8; 2];
            self.reader.read_exact(&mut crlf).unwrap();
            assert_eq!(&crlf, b"\r\n");
            Resp::Bulk(Some(buf))
         }
         b'*' => {
            let n: isize = std::str::from_utf8(rest).unwrap().parse().unwrap();
            if n < 0 {
               return Resp::Array(None);
            }
            let items = (0..n).map(|_| self.read()).collect();
            Resp::Array(Some(items))
         }
         other => panic!("unexpected RESP tag: {other:?}"),
      }
   }

   fn call(&mut self, args: &[&str]) -> Resp {
      let mut wire = Vec::new();
      write!(wire, "*{}\r\n", args.len()).unwrap();
      for a in args {
         write!(wire, "${}\r\n{a}\r\n", a.len()).unwrap();
      }
      self.stream.write_all(&wire).unwrap();
      self.read()
   }
}

fn temp_dir(tag: &str) -> PathBuf {
   std::env::temp_dir().join(format!("fyro-ext-{tag}-{}", std::process::id()))
}

#[test]
fn tcp_atomic_cms_merge_and_ai_task_blackboard() {
   let dir = temp_dir("atomic");
   let srv = Server::start(dir, true);
   let mut c = Client::connect(srv.port);

   assert_eq!(
      c.call(&["CMS.INITBYDIM", "cm1", "1024", "4"]),
      Resp::Simple("OK".into())
   );
   assert_eq!(
      c.call(&["CMS.INITBYDIM", "cm2", "1024", "4"]),
      Resp::Simple("OK".into())
   );
   c.call(&["CMS.INCRBY", "cm1", "tok", "5"]);
   c.call(&["CMS.INCRBY", "cm2", "tok", "7"]);
   // Exercises non-blocking TCP worker dispatch on multi-key atomic commands.
   assert_eq!(
      c.call(&[
         "CMS.MERGE",
         "cm_out",
         "2",
         "cm1",
         "cm2",
         "WEIGHTS",
         "1",
         "2"
      ]),
      Resp::Simple("OK".into())
   );
   assert_eq!(
      c.call(&["CMS.QUERY", "cm_out", "tok"]),
      Resp::Array(Some(vec![Resp::Integer(19)]))
   );

   assert_eq!(
      c.call(&[
         "AI.TASK.PUSH",
         "board",
         "work",
         "PRIORITY",
         "10",
         "ID",
         "job1"
      ]),
      Resp::Bulk(Some(b"job1".to_vec()))
   );
   // Duplicate ID must not advance or fail on anything except conflict.
   assert!(matches!(
      c.call(&["AI.TASK.PUSH", "board", "dup", "ID", "job1"]),
      Resp::Error(_)
   ));
   let Resp::Array(Some(claimed)) = c.call(&["AI.TASK.CLAIM", "board", "w1", "LEASE", "10000"])
   else {
      panic!("expected claimed array");
   };
   assert_eq!(claimed.len(), 1);
   // Missing CONSUMER or mismatched owner cannot mutate a leased task.
   assert_eq!(c.call(&["AI.TASK.ACK", "board", "job1"]), Resp::Integer(0));
   assert_eq!(
      c.call(&["AI.TASK.ACK", "board", "job1", "CONSUMER", "w2"]),
      Resp::Integer(0)
   );
   assert_eq!(
      c.call(&["AI.TASK.EXTEND", "board", "job1", "15000", "CONSUMER", "w1"]),
      Resp::Integer(1)
   );
   assert_eq!(
      c.call(&["AI.TASK.NACK", "board", "job1", "CONSUMER", "w1"]),
      Resp::Integer(1)
   );
   let _ = c.call(&["AI.TASK.CLAIM", "board", "w2", "LEASE", "10000"]);
   assert_eq!(
      c.call(&["AI.TASK.ACK", "board", "job1", "CONSUMER", "w2"]),
      Resp::Integer(1)
   );
}

#[test]
fn tcp_extensions_and_bounds() {
   let dir = temp_dir("ext");
   let srv = Server::start(dir, true);
   let mut c = Client::connect(srv.port);

   let Resp::Integer(cnt) = c.call(&["COMMAND", "COUNT"]) else {
      panic!("expected integer");
   };
   assert!(cnt >= 160, "expected full command count, got {cnt}");

   assert_eq!(
      c.call(&[
         "HSETEX", "hv", "PX", "50000", "FIELDS", "2", "a", "1", "b", "2"
      ]),
      Resp::Integer(1)
   );
   let Resp::Array(Some(hvals)) = c.call(&["HGETALL", "hv"]) else {
      panic!("expected hgetall array");
   };
   assert_eq!(hvals.len(), 4);

   assert_eq!(
      c.call(&["VADD", "vq8", "1,0,0", "p1", "Q8"]),
      Resp::Integer(1)
   );
   assert!(matches!(c.call(&["VEMB", "vq8", "p1"]), Resp::Array(Some(v)) if v.len() == 3));
   let deep_filter = format!("{} .x == 1 {}", "(".repeat(80), ")".repeat(80));
   assert!(matches!(
      c.call(&["VSIM", "vq8", "1,0,0", "FILTER", &deep_filter]),
      Resp::Error(_)
   ));

   assert_eq!(
      c.call(&["CF.RESERVE", "cf", "64"]),
      Resp::Simple("OK".into())
   );
   for i in 0..500 {
      assert_eq!(
         c.call(&["CF.ADD", "cf", &format!("i{i}")]),
         Resp::Integer(1)
      );
   }
   assert!(matches!(
      c.call(&["BF.RESERVE", "bf_huge", "0.0001", "100000000000"]),
      Resp::Error(_)
   ));

   assert_eq!(
      c.call(&["TOPK.RESERVE", "tk", "2", "16", "4", "0.9"]),
      Resp::Simple("OK".into())
   );
   c.call(&["TOPK.INCRBY", "tk", "hot", "70000", "cold", "70000"]);
   assert!(matches!(c.call(&["TOPK.LIST", "tk"]), Resp::Array(Some(v)) if !v.is_empty()));

   c.call(&["SADD", "s1", "a", "b"]);
   c.call(&["SADD", "s2", "b", "c"]);
   assert_eq!(c.call(&["SUNIONCARD", "2", "s1", "s2"]), Resp::Integer(3));

   c.call(&["LPUSH", "src", "x"]);
   assert_eq!(
      c.call(&["LMOVEM", "src", "dst", "LEFT", "RIGHT", "1"]),
      Resp::Array(Some(vec![Resp::Bulk(Some(b"x".to_vec()))]))
   );
   assert_eq!(c.call(&["EXISTS", "src"]), Resp::Integer(0));
}

#[test]
fn tcp_ai_commands_and_rdb_roundtrip() {
   let dir = temp_dir("rdb");
   let _ = std::fs::remove_dir_all(&dir);
   let port;
   {
      let srv = Server::start(dir.clone(), false);
      port = srv.port;
      let mut c = Client::connect(port);

      let Resp::Array(Some(dry)) = c.call(&["AI.THROTTLE", "t1", "RPM", "5", "DRYRUN"]) else {
         panic!("expected array");
      };
      assert_eq!(dry[0], Resp::Integer(1));
      assert_eq!(c.call(&["AI.THROTTLE.INFO", "t1"]), Resp::Bulk(None));
      c.call(&[
         "AI.THROTTLE",
         "t1",
         "RPM",
         "5",
         "TPM",
         "100",
         "TOKENS_REQUESTED",
         "40",
      ]);
      assert!(matches!(
         c.call(&["AI.THROTTLE.INFO", "t1"]),
         Resp::Array(Some(_))
      ));

      assert_eq!(
         c.call(&["AI.IDEMPOTENT", "idem:1", "TTL", "60"]),
         Resp::Array(Some(vec![Resp::Integer(1), Resp::Bulk(None)]))
      );
      assert_eq!(
         c.call(&["AI.IDEMPOTENT.COMPLETE", "idem:1", "done"]),
         Resp::Integer(1)
      );
      assert_eq!(
         c.call(&["AI.IDEMPOTENT.RELEASE", "idem:1", "IFEQ", "wrong"]),
         Resp::Integer(0)
      );
      assert_eq!(
         c.call(&["AI.IDEMPOTENT.RELEASE", "idem:1", "IFEQ", "done"]),
         Resp::Integer(1)
      );

      assert_eq!(
         c.call(&[
            "AI.SCHEMA.SET",
            "tool",
            r#"{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}"#
         ]),
         Resp::Simple("OK".into())
      );
      assert!(matches!(
         c.call(&[
            "AI.SCHEMA.SET",
            "cyc",
            r##"{"$ref":"#/$defs/a","$defs":{"a":{"$ref":"#/$defs/a"}}}"##
         ]),
         Resp::Error(_)
      ));
      assert!(matches!(
         c.call(&["AI.TOOLRESULT.SET", "tr:1", "tool", r#"{"ok":"no"}"#]),
         Resp::Error(e) if e.contains("SCHEMAVIOLATION")
      ));
      assert_eq!(
         c.call(&[
            "AI.TOOLRESULT.SET",
            "tr:1",
            "tool",
            r#"{"ok":true}"#,
            "EX",
            "300"
         ]),
         Resp::Simple("OK".into())
      );

      assert!(matches!(
         c.call(&["AI.MEMORY.APPEND", "sess", "user", "hi", "WINDOW", "0"]),
         Resp::Error(_)
      ));
      assert_eq!(
         c.call(&["AI.MEMORY.APPEND", "sess", "user", "hi", "WINDOW", "4"]),
         Resp::Integer(1)
      );
      assert_eq!(
         c.call(&["AI.MEMORY.REMEMBER", "sess", "f1", "prefers rust"]),
         Resp::Integer(1)
      );
      assert!(matches!(
         c.call(&["AI.MEMORY.CONTEXT", "sess", "TEXT", "rust", "FORMAT", "JSON"]),
         Resp::Bulk(Some(b)) if std::str::from_utf8(&b).unwrap().contains("prefers rust")
      ));

      assert!(matches!(
         c.call(&[
            "AI.CACHE.STORE",
            "acme",
            "gpt",
            "How to reset password?",
            "Click reset."
         ]),
         Resp::Integer(_)
      ));
      assert_eq!(c.call(&["SAVE"]), Resp::Simple("OK".into()));
   }

   let srv2 = Server::start(dir, true);
   let mut c2 = Client::connect(srv2.port);
   assert_eq!(
      c2.call(&["AI.SCHEMA.LIST"]),
      Resp::Array(Some(vec![Resp::Bulk(Some(b"tool".to_vec()))]))
   );
   assert!(matches!(
      c2.call(&["AI.MEMORY.TURNS", "sess", "COUNT", "2"]),
      Resp::Array(Some(v)) if v.len() == 1
   ));
   assert!(matches!(
      c2.call(&["AI.MEMORY.RECALL", "sess", "TEXT", "rust", "K", "1"]),
      Resp::Array(Some(v)) if v.len() == 1
   ));
   assert!(matches!(
      c2.call(&["AI.CACHE.LOOKUP", "acme", "gpt", "how do I reset password", "THRESHOLD", "0.7"]),
      Resp::Array(Some(v)) if v.len() == 4
   ));
}
