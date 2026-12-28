//! `maxmemory` over a socket. Memory in use is counted for the whole process, so
//! the tests here take turns.

#[path = "leak_common.rs"]
mod leak_common;
mod wire;

use fyro_db::storage::store::{Policy, Store};
use std::io::{BufReader, Write};
use std::net::TcpStream;
use std::sync::Mutex;
use std::time::Duration;
use wire::{cmd, conn, read_reply, spawn_server_with};

const OOM: &[u8] = b"-OOM command not allowed when used memory > 'maxmemory'.\r\n";

struct Client(TcpStream, BufReader<TcpStream>);

impl Client {
   fn all(&mut self, commands: &[Vec<&str>]) -> Vec<Vec<u8>> {
      let wire: Vec<u8> = commands.iter().flat_map(|command| cmd(command)).collect();
      self.0.write_all(&wire).unwrap();
      commands.iter().map(|_| read_reply(&mut self.1)).collect()
   }

   fn one(&mut self, command: &str) -> String {
      let reply = self.all(&[command.split(' ').collect()]).remove(0);
      String::from_utf8(reply).unwrap()
   }

   fn info(&mut self, name: &str) -> usize {
      let info = self.one("INFO");
      let line = info
         .lines()
         .find_map(|line| line.strip_prefix(name)?.strip_prefix(':'));
      line.unwrap().trim().parse().unwrap()
   }

   /// Leaves room for this many bytes on an empty server.
   fn start(&mut self, policy: &str, room: usize) {
      self.one("CONFIG SET maxmemory 0");
      self.one("FLUSHALL");
      std::thread::sleep(Duration::from_millis(300));
      let limit = self.info("used_memory") + room;
      let set = format!("CONFIG SET maxmemory {limit} maxmemory-policy {policy}");
      assert_eq!(self.one(&set), "+OK\r\n");
   }

   /// Pipelines of 100 `SET prefix:<n> <2000 bytes>`, with `options`. How many were refused.
   fn fill(&mut self, prefix: &str, from: usize, count: usize, options: &[&str]) -> usize {
      let value = "v".repeat(2_000);
      let keys: Vec<String> = (from..from + count)
         .map(|i| format!("{prefix}:{i}"))
         .collect();
      let mut refused = 0;
      for keys in keys.chunks(100) {
         let commands: Vec<Vec<&str>> = keys
            .iter()
            .map(|key| [&["SET", key, &value], options].concat())
            .collect();
         for reply in self.all(&commands) {
            assert!(reply == b"+OK\r\n" || reply == OOM);
            refused += usize::from(reply == OOM);
         }
      }
      refused
   }

   fn wait_until_under(&mut self, limit: usize) {
      let waits = (0..100).take_while(|_| {
         std::thread::sleep(Duration::from_millis(100));
         self.info("used_memory") > limit
      });
      assert!(waits.count() < 100);
   }

   fn count(&mut self, prefix: &str, keys: usize) -> usize {
      let keys: Vec<String> = (0..keys).map(|i| format!("{prefix}:{i}")).collect();
      let command: Vec<&str> = ["EXISTS"]
         .into_iter()
         .chain(keys.iter().map(String::as_str))
         .collect();
      let reply = self.all(&[command]).remove(0);
      std::str::from_utf8(&reply[1..])
         .unwrap()
         .trim()
         .parse()
         .unwrap()
   }
}

const MB: usize = 1 << 20;

/// Memory in use is counted for the whole process.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// A thread that ran out of time over the limit goes on with its next command, even
/// though what it freed would fit into what it was allowed to use before.
fn eviction_goes_on_with_the_next_command() {
   let store = Store::with_config(64, usize::MAX);
   let limit = rust_zmalloc::used_memory() + 12 * MB;
   store.set_maxmemory(limit, Policy::AllkeysLru, 5);
   assert!(!store.at_key_capacity());
   std::thread::scope(|scope| {
      scope.spawn(|| (0..300_000).for_each(|i| assert!(store.setnx(&format!("other:{i}"), "x"))));
   });
   let _own = std::hint::black_box(vec![1_u8; 8 * MB]);
   let calls = (0..20_000).take_while(|_| {
      assert!(!store.at_key_capacity());
      // Up to 1/64 may be entries of evicted keys.
      rust_zmalloc::used_memory() > limit + limit / 64
   });
   assert!(calls.count() < 20_000);
}

#[test]
fn the_limit_holds_under_every_policy() {
   let _turn = ONE_AT_A_TIME.lock();
   eviction_goes_on_with_the_next_command();
   // Many small tables, as in a real server: a table that is replaced is there twice.
   let port = spawn_server_with(64, usize::MAX);
   let (s, r) = conn(port);
   let mut c = Client(s, r);

   for policy in ["volatile-lru", "volatile-ttl", "allkeys-lru"] {
      c.start(policy, 8 * MB);
      let before = c.info("evicted_keys");
      assert_eq!(c.fill("kept", 0, 200, &[]), 0);
      // 40 MB into 8 MB, faster than any background task could make room.
      assert_eq!(c.fill("k", 0, 20_000, &["EX", "3600"]), 0, "{policy}");
      assert!(c.info("used_memory") <= c.info("maxmemory"), "{policy}");
      assert!(c.info("evicted_keys") - before > 13_500, "{policy}");
      let kept = c.count("kept", 200);
      if policy == "allkeys-lru" {
         // One may share its time of use with a newer key.
         assert!(kept < 10, "{kept}");
      } else {
         assert_eq!(kept, 200, "{policy}");
      }
      let left = c.count("k", 20_000);
      // Room for 4,000, and for 2,000 more once the first tables have shrunk.
      assert!((3_000..6_200).contains(&left), "{policy}: {left}");
   }

   // A key that is read all the time stays, however old it is.
   c.start("allkeys-lru", 8 * MB);
   for i in 0..100 {
      assert_eq!(c.fill("k", i * 200, 200, &[]), 0);
      assert_ne!(c.one("GET k:7"), "$-1\r\n", "round {i}");
      std::thread::sleep(Duration::from_millis(17));
   }

   // So do keys that only commands in a pipeline use, which run in batches.
   let hot = [
      "HINCRBY h:1 f 1|HINCRBY h:2 f 1|HINCRBY h:3 f 1",
      "INCR n:1|INCRBY n:2 1|DECR n:3",
      "GETRANGE s:1 0 1|GETRANGE s:2 0 1",
      "SISMEMBER m:1 a|SISMEMBER m:2 a|SISMEMBER m:3 a",
      "SADD r:1 a|SADD r:1 b|SADD r:1 c",
      "LPUSH l:1 a|LPUSH l:1 b|LPOP l:1|LPOP l:1",
   ];
   c.start("allkeys-lru", 8 * MB);
   for i in 1..4 {
      c.one(&format!("SET s:{i} value"));
      c.one(&format!("SADD m:{i} a"));
   }
   c.one("RPUSH l:1 stays");
   for i in 0..100 {
      assert_eq!(c.fill("k", i * 200, 200, &[]), 0);
      for run in &hot {
         let commands: Vec<Vec<&str>> = run.split('|').map(|c| c.split(' ').collect()).collect();
         c.all(&commands);
      }
      std::thread::sleep(Duration::from_millis(17));
   }
   assert_eq!(c.one("HGET h:2 f"), "$3\r\n100\r\n");
   for key in [
      "h:1", "h:3", "n:1", "n:2", "n:3", "s:1", "s:2", "m:1", "m:2", "m:3", "r:1", "l:1",
   ] {
      assert_eq!(c.one(&format!("EXISTS {key}")), ":1\r\n", "{key}");
   }
   // Nothing used this one.
   assert_eq!(c.one("EXISTS s:3"), ":0\r\n");

   // Small values too, whose memory comes back only with their entries. The client's
   // own copy of the keys is in this process, so it comes before the limit.
   let keys: Vec<String> = (0..300_000).map(|i| format!("small:{i}")).collect();
   c.start("allkeys-lru", 8 * MB);
   for keys in keys.chunks(1_000) {
      let commands: Vec<Vec<&str>> = keys.iter().map(|key| vec!["SET", key, "x"]).collect();
      assert!(c.all(&commands).iter().all(|reply| reply == b"+OK\r\n"));
   }
   // Up to 1/64 may be entries of evicted keys. A slow build catches up in the ticks.
   let limit = c.info("maxmemory");
   c.wait_until_under(limit + limit / 64);
   let left = c.count("small", 300_000);
   assert!(left > 40_000, "{left}");

   // Nothing to evict: writes are refused, what frees memory or reads is not.
   for policy in ["noeviction", "volatile-lru", "volatile-ttl"] {
      c.start(policy, 4 * MB);
      let refused = c.fill("k", 0, 4_000, &[]);
      // Writes go on until the search for a key to evict has seen all of them, which
      // takes a busy machine longer.
      assert!((1_000..3_000).contains(&refused), "{policy}: {refused}");
      // The client gave its own memory back since, and replaced tables go soon.
      std::thread::sleep(Duration::from_millis(300));
      let limit = c.info("used_memory") - MB / 2;
      c.one(&format!("CONFIG SET maxmemory {limit}"));
      // Time for that search again.
      std::thread::sleep(Duration::from_millis(300));
      for command in [
         "SET a 1",
         "DECR a",
         "DECRBY a 2",
         "HSET h f v",
         "EVAL return(1) 0",
      ] {
         assert_eq!(c.one(command).as_bytes(), OOM, "{policy}: {command}");
      }
      assert_eq!(c.one("MULTI"), "+OK\r\n");
      assert_eq!(c.one("SET a 1").as_bytes(), OOM);
      assert!(c.one("EXEC").starts_with("-EXECABORT"));
      assert!(c.one("GET k:0").starts_with("$2000\r\n"));
      assert_eq!(c.one("DELIFEQ k:0 other"), ":0\r\n");
      let keys: Vec<String> = (0..500).map(|i| format!("DEL k:{i}")).collect();
      for del in &keys {
         assert_eq!(c.one(del), ":1\r\n");
      }
      assert_eq!(c.one("SET a 1"), "+OK\r\n", "{policy}");
      if policy != "noeviction" {
         // The first key with a deadline is found, however many have none.
         assert!(c.fill("k", 0, 1_000, &[]) > 0);
         assert_eq!(c.one("PEXPIRE k:900 100000"), ":1\r\n");
         let limit = c.info("used_memory") - 1_000;
         c.one(&format!("CONFIG SET maxmemory {limit}"));
         c.one("SET more 1");
         std::thread::sleep(Duration::from_millis(300));
         assert_eq!(c.one("EXISTS k:900"), ":0\r\n", "{policy}");
      }
   }

   // A lower limit takes effect without any write.
   c.start("allkeys-lru", 16 * MB);
   c.fill("k", 0, 6_000, &[]);
   let lower = c.info("maxmemory") - 8 * MB;
   c.one(&format!("CONFIG SET maxmemory {lower}"));
   c.wait_until_under(lower);
   assert!(c.count("k", 6_000) > 2_000);
}

#[test]
fn config_checks_every_value_before_it_changes_any() {
   let _turn = ONE_AT_A_TIME.lock();
   let store = Store::with_config(2, usize::MAX);
   let config = |command: &str| {
      let parts: Vec<&str> = command.split(' ').collect();
      let mut out = Vec::new();
      fyro_db::commands::connection::config_cmd(&parts, &store, &mut out);
      String::from_utf8(out).unwrap()
   };
   let get = "CONFIG GET MAXMEMORY*";
   let defaults = "*6\r\n$9\r\nmaxmemory\r\n$1\r\n0\r\n$16\r\nmaxmemory-policy\r\n$10\r\nnoeviction\r\n$17\r\nmaxmemory-samples\r\n$1\r\n5\r\n";
   assert_eq!(config(get), defaults);
   for bad in [
      "maxmemory abc",
      "maxmemory -1",
      "maxmemory 1tb",
      "maxmemory 1gb maxmemory-policy nonsense",
      "maxmemory 1gb maxmemory-samples 0",
   ] {
      let error = config(&format!("CONFIG SET {bad}"));
      assert!(
         error.starts_with("-ERR CONFIG SET failed"),
         "{bad}: {error}"
      );
   }
   for incomplete in [
      "CONFIG SET maxmemory 1gb maxmemory-policy",
      "CONFIG SET",
      "CONFIG GET",
      "CONFIG",
   ] {
      assert!(
         config(incomplete).starts_with("-ERR wrong number"),
         "{incomplete}"
      );
   }
   assert_eq!(config(get), defaults);
   assert_eq!(
      config("CONFIG SET maxmemory 1gb maxmemory-policy Allkeys-LRU"),
      "+OK\r\n"
   );
   assert_eq!(
      config("CONFIG GET maxmemory"),
      "*2\r\n$9\r\nmaxmemory\r\n$10\r\n1073741824\r\n"
   );
   assert!(config("CONFIG GET maxmemory-policy").contains("allkeys-lru"));
   assert_eq!(config("CONFIG SET save x"), "+OK\r\n");
   assert_eq!(config("CONFIG GET nothing"), "*0\r\n");
}
