//! Every acknowledged write must survive `kill -9` with `appendfsync always`,
//! including bulky values whose records are grouped per reply batch.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Server(Child, u16);

fn start(dir: &Path, fsync: &str) -> Server {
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
      .env("FYRODB_WORKERS", "3")
      .env("FYRODB_RDB_INTERVAL", "0")
      .env("FYRODB_RDB_PATH", dir.join("dump.rdb"))
      .env("FYRODB_AOF", "1")
      .env("FYRODB_AOF_DIR", dir.join("aof"))
      .env("FYRODB_AOF_FSYNC", fsync)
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

impl Drop for Server {
   fn drop(&mut self) {
      let _ = self.0.kill();
      let _ = self.0.wait();
   }
}

#[test]
fn an_aof_write_failure_closes_the_connection_without_acknowledging() {
   let dir = std::env::temp_dir().join(format!("fyro-aof-write-fault-{}", std::process::id()));
   std::fs::create_dir_all(&dir).unwrap();
   let mut server = start(&dir, "always");
   let mut client = Client::new(server.1);
   assert_eq!(client.run(&["PING"]), "PONG");
   std::fs::rename(dir.join("aof"), dir.join("original-aof")).unwrap();
   std::fs::File::create(dir.join("aof")).unwrap();
   client
      .0
      .get_mut()
      .write_all(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n")
      .unwrap();
   let mut reply = String::new();
   let result = client.0.read_line(&mut reply);
   assert!(
      matches!(result, Ok(0))
         || result.is_err_and(|e| e.kind() == std::io::ErrorKind::ConnectionReset),
      "{reply:?}"
   );
   let status = server.0.wait().unwrap();
   std::fs::remove_dir_all(dir).unwrap();
   assert!(!status.success());
}

#[test]
fn sorted_set_changes_survive_a_kill() {
   let dir = std::env::temp_dir().join(format!("fyro-aof-zset-{}", std::process::id()));
   std::fs::create_dir_all(&dir).unwrap();
   let read = |client: &mut Client| {
      ["a", "b", "c"].map(|key| client.run(&["ZRANGE", key, "0", "-1", "WITHSCORES"]))
   };
   let mut server = start(&dir, "always");
   let mut client = Client::new(server.1);
   for parts in [
      &["ZADD", "a", "1", "x", "2", "y", "3", "z", "4", "w"][..],
      &["ZINCRBY", "a", "5", "x"],
      &["ZREM", "a", "y"],
      &["ZINCRBY", "b", "1.5", "only"],
      &["ZADD", "c", "1", "x", "2", "y", "3", "z"],
      &["ZPOPMIN", "c"],
      &["ZPOPMAX", "c"],
      &["ZINCRBY", "a", "bad", "x"],
   ] {
      client.run(parts);
   }
   let before = read(&mut client);
   assert_eq!(before, ["w=4,x=6,z=3", "only=1.5", "y=2"]);
   server.0.kill().unwrap();
   server.0.wait().unwrap();
   let server = start(&dir, "always");
   assert_eq!(read(&mut Client::new(server.1)), before);
   drop(server);
   std::fs::remove_dir_all(dir).unwrap();
}

struct Client(BufReader<TcpStream>);

impl Client {
   fn new(port: u16) -> Self {
      let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
      stream
         .set_read_timeout(Some(Duration::from_secs(20)))
         .unwrap();
      Self(BufReader::new(stream))
   }

   fn pipeline(&mut self, commands: &[Vec<String>]) -> Vec<String> {
      let mut request = String::new();
      for parts in commands {
         request.push_str(&format!("*{}\r\n", parts.len()));
         for part in parts {
            request.push_str(&format!("${}\r\n{part}\r\n", part.len()));
         }
      }
      self.0.get_mut().write_all(request.as_bytes()).unwrap();
      commands.iter().map(|_| self.reply()).collect()
   }

   fn run(&mut self, parts: &[&str]) -> String {
      self
         .pipeline(&[parts.iter().map(std::string::ToString::to_string).collect()])
         .remove(0)
   }

   fn reply(&mut self) -> String {
      let mut line = String::new();
      self.0.read_line(&mut line).unwrap();
      let body = line[1..].trim_end().to_string();
      match &line[..1] {
         "$" if body != "-1" => {
            let mut data = vec![0; body.parse::<usize>().unwrap() + 2];
            self.0.read_exact(&mut data).unwrap();
            data.truncate(data.len() - 2);
            String::from_utf8(data).unwrap()
         }
         "*" => {
            let n: usize = body.parse().unwrap_or(0);
            let mut items: Vec<String> = (0..n).map(|_| self.reply()).collect();
            if n.is_multiple_of(2) {
               // Field order of a reloaded hash may differ.
               let mut pairs: Vec<String> = items.chunks(2).map(|p| p.join("=")).collect();
               pairs.sort();
               items = pairs;
            }
            items.join(",")
         }
         _ => body,
      }
   }
}

fn snapshot(client: &mut Client) -> BTreeMap<String, String> {
   let mut state = BTreeMap::new();
   for t in 0..3 {
      for (name, read) in [
         (format!("h{t}"), vec!["HGETALL"]),
         (format!("l{t}"), vec!["LRANGE", "0", "-1"]),
         (format!("z{t}"), vec!["ZRANGE", "0", "-1", "WITHSCORES"]),
         (format!("x{t}"), vec!["XRANGE", "-", "+"]),
         (format!("j{t}"), vec!["JSON.GET", "$"]),
         (format!("s{t}"), vec!["GET"]),
         (format!("gone{t}"), vec!["HLEN"]),
      ] {
         let mut parts = vec![read[0], name.as_str()];
         parts.extend(&read[1..]);
         state.insert(name.clone(), client.run(&parts));
      }
   }
   state
}

fn survives(fsync: &str, dir: PathBuf) {
   let _ = std::fs::remove_dir_all(&dir);
   std::fs::create_dir_all(&dir).unwrap();
   let before = {
      let server = start(&dir, fsync);
      std::thread::scope(|scope| {
         for t in 0..3 {
            let port = server.1;
            scope.spawn(move || {
               let mut client = Client::new(port);
               client.run(&["JSON.SET", &format!("j{t}"), "$", "{}"]);
               for batch in 0..25 {
                  let mut commands: Vec<Vec<String>> = Vec::new();
                  let mut push = |parts: &[String]| commands.push(parts.to_vec());
                  for i in 0..20 {
                     let n = batch * 20 + i;
                     push(&[
                        "HSET".into(),
                        format!("h{t}"),
                        format!("f{n}"),
                        format!("v{n}"),
                     ]);
                     push(&["RPUSH".into(), format!("l{t}"), format!("e{n}")]);
                     push(&[
                        "ZADD".into(),
                        format!("z{t}"),
                        format!("{n}"),
                        format!("m{n}"),
                     ]);
                     push(&[
                        "XADD".into(),
                        format!("x{t}"),
                        format!("{}-0", n + 1),
                        "f".into(),
                        format!("{n}"),
                     ]);
                     push(&[
                        "JSON.SET".into(),
                        format!("j{t}"),
                        format!("$.k{n}"),
                        format!("{n}"),
                     ]);
                     push(&["SET".into(), format!("s{t}"), format!("{n}")]);
                     push(&[
                        "HSET".into(),
                        format!("gone{t}"),
                        format!("f{n}"),
                        "x".into(),
                     ]);
                  }
                  push(&["DEL".into(), format!("gone{t}")]);
                  let replies = client.pipeline(&commands);
                  assert!(replies.iter().all(|r| !r.contains("ERR")), "{replies:?}");
               }
            });
         }
      });
      let state = snapshot(&mut Client::new(server.1));
      drop(server);
      state
   };
   assert!(before["h0"].contains("f499=v499"));
   assert_eq!(before["gone1"], "0");
   let server = start(&dir, fsync);
   assert_eq!(snapshot(&mut Client::new(server.1)), before);
   drop(server);
   let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn acknowledged_writes_survive_kill_9_with_always() {
   survives(
      "always",
      std::env::temp_dir().join(format!("fyro-kill9-always-{}", std::process::id())),
   );
}

/// The kernel keeps written pages when only the process dies.
#[test]
fn acknowledged_writes_survive_a_process_crash_with_everysec() {
   survives(
      "everysec",
      std::env::temp_dir().join(format!("fyro-kill9-sec-{}", std::process::id())),
   );
}

#[test]
fn every_kind_of_write_is_logged() {
   let dir = std::env::temp_dir().join(format!("fyro-aof-kinds-{}", std::process::id()));
   let _ = std::fs::remove_dir_all(&dir);
   std::fs::create_dir_all(&dir).unwrap();
   let mut server = start(&dir, "everysec");
   let mut c = Client::new(server.1);
   // Set-up | write | read that must give the same answer after kill -9
   let cases = [
      "SET a hello|SETRANGE a 1 XY|GET a",
      "SET b hello|SETBIT b 3 1|GET b",
      "SET f aa|BITFIELD f SET u8 0 77|GET f",
      "|SET g v GET|GET g",
      "|GETSET gs v|GET gs",
      "|PSETEX p 1000000 v|GET p",
      "SET e 1 EX 10|EXPIRE e 1000000|EXPIRETIME e",
      "SET e0 1|EXPIRE e0 0|EXISTS e0",
      "|EVAL return(redis.call('SET',KEYS[1],'q')) 1 ev|GET ev",
      "|EVAL return(redis.call('RPUSH','undeclared','1','2')) 0|LRANGE undeclared 0 -1",
      "SET ed 1|EVAL return(redis.call('DEL',KEYS[1])) 1 ed|EXISTS ed",
      "RPUSH so 2 1|SORT so STORE so2|LRANGE so2 0 -1",
      "JSON.SET j $ {\"a\":1,\"b\":2}|JSON.FORGET j $.a|JSON.GET j",
      "HSET h a 1|HDEL h a|EXISTS h",
      "RPUSH l a|LPOP l|EXISTS l",
      "SADD s a|SMOVE s s2 a|SMEMBERS s2",
      "ZADD z 1 a|ZPOPMIN z|EXISTS z",
      "|FT.CREATE idx ON HASH PREFIX 1 d: SCHEMA t TEXT|FT._LIST",
      "BITFIELD bf SET u8 0 65|BITOP NOT bo bf|STRLEN bo",
      "XADD x 1-1 f v|XGROUP CREATE x g 0|XINFO GROUPS x",
   ];
   let words = |line: &str| line.split(' ').map(str::to_string).collect::<Vec<_>>();
   let mut want = Vec::new();
   for case in cases {
      let [setup, write, read] = case.split('|').collect::<Vec<_>>().try_into().unwrap();
      for line in [setup, write].into_iter().filter(|l| !l.is_empty()) {
         c.pipeline(&[words(line)]);
      }
      want.push(c.pipeline(&[words(read)]));
   }
   server.0.kill().unwrap();
   server.0.wait().unwrap();
   let server = start(&dir, "everysec");
   let mut c = Client::new(server.1);
   for (case, want) in cases.iter().zip(want) {
      assert_eq!(
         c.pipeline(&[words(case.rsplit('|').next().unwrap())]),
         want,
         "{case}"
      );
   }
   drop(server);
   let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_pipeline_of_one_write_to_many_keys_is_logged_for_each_of_them() {
   let dir = std::env::temp_dir().join(format!("fyro-aof-runs-{}", std::process::id()));
   let _ = std::fs::remove_dir_all(&dir);
   std::fs::create_dir_all(&dir).unwrap();
   let mut server = start(&dir, "everysec");
   let mut c = Client::new(server.1);
   let to_all = |line: &str| -> Vec<Vec<String>> {
      let command = |key: usize| line.replace('#', &key.to_string());
      (0..100)
         .map(|key| command(key).split(' ').map(str::to_string).collect())
         .collect()
   };
   for write in [
      "HSET h# a 1 b 2 c 3",
      "HINCRBY h# a 41",
      "HDEL h# b",
      "HSETNX h# d 4",
      "RPUSH l# 1 2 3 4",
      "LPUSH l# 0",
      "LPOP l#",
      "RPOP l#",
      "LSET l# 1 two",
      "SADD s# 1 2 3 x",
      "SREM s# 2",
      "SADD gone# m",
      "SPOP gone#",
      "PFADD p# a b",
      "JSON.SET j# $ {\"a\":[1,2]}",
   ] {
      let replies = c.pipeline(&to_all(write));
      assert!(!replies.iter().any(|r| r.starts_with("ERR")), "{write}");
   }
   let reads = [
      ("HMGET h# a b c d", "3=4,42=-1"),
      ("LRANGE l# 0 -1", "1,two,3"),
      ("SCARD s#", "3"),
      ("SISMEMBER s# 2", "0"),
      ("EXISTS gone#", "0"),
      ("PFCOUNT p#", "2"),
      ("JSON.GET j# $.a", "[1,2]"),
   ];
   let mut before = Vec::new();
   for (read, _) in reads {
      before.push(c.pipeline(&to_all(read)));
   }
   server.0.kill().unwrap();
   server.0.wait().unwrap();
   let server = start(&dir, "everysec");
   let mut c = Client::new(server.1);
   for ((read, want), before) in reads.iter().zip(before) {
      let after = c.pipeline(&to_all(read));
      assert_eq!(after, before, "{read}");
      assert_eq!(after, vec![want.to_string(); 100], "{read}");
   }
   drop(server);
   let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn keys_replayed_with_a_deadline_still_expire_on_their_own() {
   let dir = std::env::temp_dir().join(format!("fyro-aof-ttl-{}", std::process::id()));
   let _ = std::fs::remove_dir_all(&dir);
   std::fs::create_dir_all(&dir).unwrap();
   let mut server = start(&dir, "everysec");
   let set: Vec<Vec<String>> = (0..20)
      .map(|i| {
         [
            "SET".into(),
            format!("k{i}"),
            "v".into(),
            "PX".into(),
            "3000".into(),
         ]
         .to_vec()
      })
      .collect();
   Client::new(server.1).pipeline(&set);
   server.0.kill().unwrap();
   server.0.wait().unwrap();
   let server = start(&dir, "everysec");
   let mut c = Client::new(server.1);
   let deadline = Instant::now() + Duration::from_secs(30);
   // DBSIZE does not touch the keys, so only active expiry can remove them.
   while c.run(&["DBSIZE"]) != "0" {
      assert!(
         Instant::now() < deadline,
         "expired keys stay in memory after a restart"
      );
      std::thread::sleep(Duration::from_millis(100));
   }
   drop(server);
   let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn spop_persists_exact_removed_members_in_aof() {
   let dir = std::env::temp_dir().join(format!("fyro-aof-spop-{}", std::process::id()));
   let _ = std::fs::remove_dir_all(&dir);
   std::fs::create_dir_all(&dir).unwrap();
   let mut server = start(&dir, "everysec");
   let mut c = Client::new(server.1);

   let mut add_ints = vec!["SADD".into(), "is".into()];
   add_ints.extend((0..40).map(|i| i.to_string()));
   let mut add_texts = vec!["SADD".into(), "ts".into()];
   add_texts.extend((0..40).map(|i| format!("t{i:02}")));
   c.pipeline(&[add_ints, add_texts]);

   let popped_i = c.run(&["SPOP", "is"]);
   let popped_t = c.run(&["SPOP", "ts"]);
   assert_eq!(c.run(&["SISMEMBER", "is", &popped_i]), "0");
   assert_eq!(c.run(&["SISMEMBER", "ts", &popped_t]), "0");
   let before_is = c.run(&["SCARD", "is"]);
   let before_ts = c.run(&["SCARD", "ts"]);
   assert_eq!(before_is, "39");
   assert_eq!(before_ts, "39");

   server.0.kill().unwrap();
   server.0.wait().unwrap();
   let server = start(&dir, "everysec");
   let mut c = Client::new(server.1);
   assert_eq!(c.run(&["SCARD", "is"]), before_is);
   assert_eq!(c.run(&["SCARD", "ts"]), before_ts);
   assert_eq!(c.run(&["SISMEMBER", "is", &popped_i]), "0");
   assert_eq!(c.run(&["SISMEMBER", "ts", &popped_t]), "0");
   drop(server);
   let _ = std::fs::remove_dir_all(&dir);
}
