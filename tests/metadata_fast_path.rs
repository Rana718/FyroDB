//! The reads on the connection fast path (EXISTS, TTL, HGET, SISMEMBER, ...) answer
//! the same bytes alone, in runs and through the general dispatch path.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::{Duration, Instant};

use fyro_db::storage::store::Store;

const KEY_ONLY: [&str; 9] = [
   "EXISTS", "TTL", "PTTL", "TYPE", "STRLEN", "HLEN", "LLEN", "SCARD", "ZCARD",
];
const KEYS: [&str; 18] = [
   "missing", "str", "int", "empty", "long", "list", "hash", "set", "zset", "stream", "json",
   "fields", "ключ", "gone", "hll", "geo", "bigset", "drained",
];

/// Reads with more arguments, valid and malformed.
const WITH_ARGS: [(&str, &str); 33] = [
   ("HEXISTS", "f"),
   ("HEXISTS", "nope"),
   ("HGET", "f"),
   ("HGET", "поле"),
   ("SISMEMBER", "a"),
   ("SISMEMBER", "3"),
   ("SISMEMBER", "nope"),
   ("ZSCORE", "a"),
   ("ZSCORE", "nope"),
   ("ZRANK", "b"),
   ("ZRANK", "a WITHSCORE"),
   ("ZCOUNT", "-inf +inf"),
   ("ZCOUNT", "(1 2"),
   ("ZCOUNT", "x 1"),
   ("ZRANGE", "0 -1"),
   ("ZRANGE", "0 -1 WITHSCORES"),
   ("ZRANGE", "a b"),
   ("LRANGE", "0 -1"),
   ("LRANGE", "x 1"),
   ("LINDEX", "0"),
   ("LINDEX", "-99"),
   ("LINDEX", "x"),
   ("HMGET", "f g nope"),
   ("MGET", "str missing list"),
   ("GETRANGE", "0 2"),
   ("GETRANGE", "-3 -1"),
   ("GETRANGE", "a 1"),
   ("GETBIT", "1"),
   ("GETBIT", "-1"),
   ("GETBIT", "x"),
   ("BITCOUNT", "0 1"),
   ("GEODIST", "a b"),
   ("GEODIST", "a nope km"),
];
const ALONE: [&str; 5] = ["HGETALL", "SMEMBERS", "XLEN", "BITCOUNT", "PFCOUNT"];

fn spawn_server(max_keys: usize, auth: Option<&'static str>) -> u16 {
   let port = std::net::TcpListener::bind("127.0.0.1:0")
      .unwrap()
      .local_addr()
      .unwrap()
      .port();
   let store = Arc::new(Store::with_config(2, max_keys));
   let pubsub = Arc::new(fyro_db::pubsub::PubSub::new());
   std::thread::spawn(move || {
      fyro_db::worker::run_worker(&store, &pubsub, port, "127.0.0.1", auth, 0)
   });
   let deadline = Instant::now() + Duration::from_secs(10);
   while TcpStream::connect(("127.0.0.1", port)).is_err() {
      assert!(Instant::now() < deadline, "server did not start");
      std::thread::sleep(Duration::from_millis(10));
   }
   port
}

fn frame(parts: &[&[u8]]) -> Vec<u8> {
   let mut out = format!("*{}\r\n", parts.len()).into_bytes();
   for p in parts {
      out.extend_from_slice(format!("${}\r\n", p.len()).as_bytes());
      out.extend_from_slice(p);
      out.extend_from_slice(b"\r\n");
   }
   out
}

fn text(command: &str) -> Vec<u8> {
   frame(&command.split(' ').map(str::as_bytes).collect::<Vec<_>>())
}

struct Client(TcpStream, BufReader<TcpStream>);

impl Client {
   fn new(port: u16) -> Self {
      let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
      s.set_nodelay(true).unwrap();
      s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
      let r = BufReader::new(s.try_clone().unwrap());
      Self(s, r)
   }

   fn read(&mut self) -> Vec<u8> {
      let mut out = Vec::new();
      self.1.read_until(b'\n', &mut out).unwrap();
      assert!(out.ends_with(b"\r\n"), "connection closed: {out:?}");
      let n: i64 = std::str::from_utf8(&out[1..out.len() - 2])
         .unwrap_or("")
         .parse()
         .unwrap_or(-1);
      match out[0] {
         b'$' if n >= 0 => {
            let mut payload = vec![0u8; n as usize + 2];
            self.1.read_exact(&mut payload).unwrap();
            out.extend_from_slice(&payload);
         }
         b'*' | b'~' => (0..n).for_each(|_| out.extend_from_slice(&self.read())),
         b'%' => (0..2 * n).for_each(|_| out.extend_from_slice(&self.read())),
         _ => {}
      }
      out
   }

   fn pipeline(&mut self, frames: &[Vec<u8>]) -> Vec<Vec<u8>> {
      self.0.write_all(&frames.concat()).unwrap();
      frames.iter().map(|_| self.read()).collect()
   }

   fn run(&mut self, command: &str) -> Vec<u8> {
      self.pipeline(&[text(command)]).remove(0)
   }
}

fn load(c: &mut Client) {
   let long = "x".repeat(5000);
   for command in [
      "SET str hello",
      "SET int 12345",
      &format!("SET long {long}"),
      "RPUSH list a b c",
      "HSET hash f v g w",
      "SADD set a b 3",
      "ZADD zset 1 a 2 b",
      "XADD stream 1-1 f v",
      "JSON.SET json . {\"a\":1}",
      "HSET fields f v g w",
      "HPEXPIRE fields 1 FIELDS 1 f",
      "HSET allgone f v",
      "HPEXPIRE allgone 1 FIELDS 1 f",
      "SET ключ значение",
      "PFADD hll a b c",
      "GEOADD geo 13.36 38.11 a 15.08 37.50 b",
      "SADD bigset 1 2 3 4 5 6 7 8 9 10 x",
      "RPUSH drained a",
      "LPOP drained",
      "SET vol v EX 100000",
      "SET gone v PX 1",
   ] {
      let reply = c.run(command);
      assert_ne!(
         reply[0],
         b'-',
         "{command:.60}: {}",
         String::from_utf8_lossy(&reply)
      );
   }
   assert_eq!(
      c.pipeline(&[frame(&[b"SET", b"empty", b""])])[0],
      b"+OK\r\n"
   );
   std::thread::sleep(Duration::from_millis(50));
}

/// A server whose keyspace is full never takes the fast path.
fn spawn_full() -> (u16, Client) {
   let port = spawn_server(40, None);
   let mut c = Client::new(port);
   load(&mut c);
   // A key the sweeper still has to reap would free room in the middle of a test.
   c.run("DEL gone allgone");
   for i in 0.. {
      if c.run(&format!("SET filler{i} v")).starts_with(b"-OOM") {
         break;
      }
      assert!(i < 200, "the keyspace never filled up");
   }
   (port, c)
}

fn assert_full(c: &mut Client) {
   let reply = c.run("SET one-more v");
   assert!(
      reply.starts_with(b"-OOM"),
      "left the slow path: {}",
      String::from_utf8_lossy(&reply)
   );
}

/// Every command with every key, plus arity, case and encoding variants.
fn requests() -> Vec<Vec<u8>> {
   let mut out = Vec::new();
   for name in KEY_ONLY {
      let lower = name.to_lowercase();
      let mixed = format!("{}{}", &name[..1], &lower[1..]);
      for key in KEYS {
         for n in [name, &lower, &mixed] {
            out.push(text(&format!("{n} {key}")));
         }
      }
      if !matches!(name, "TTL" | "PTTL") {
         out.push(text(&format!("{name} vol")));
      }
      out.push(text(name));
      out.push(text(&format!("{name} str list")));
      out.push(text(&format!("{name} str str missing")));
      out.push(frame(&[name.as_bytes(), b""]));
      out.push(frame(&[name.as_bytes(), b"\xff\xfe"]));
      out.push(frame(&[name.as_bytes(), b"a\r\nb"]));
      out.push(frame(&[format!("{name} ").as_bytes(), b"str"]));
      out.push(frame(&[format!("{name}\0").as_bytes(), b"str"]));
      out.push(frame(&[name.as_bytes(), &[b'k'; 600]]));
   }
   for key in KEYS {
      for field in ["f", "g", "nope", "поле"] {
         for n in ["HEXISTS", "hexists", "HGET"] {
            out.push(text(&format!("{n} {key} {field}")));
         }
      }
   }
   for (name, args) in WITH_ARGS {
      for key in KEYS {
         out.push(text(&format!("{name} {key} {args}")));
      }
      out.push(text(&format!("{} str {args}", name.to_lowercase())));
      out.push(text(name));
      out.push(text(&format!("{name} hash")));
      out.push(text(&format!("{name} hash {args} extra")));
      out.push(frame(&[name.as_bytes(), b"hash", b"\xff"]));
      out.push(frame(&[name.as_bytes(), b"\xff", b"0", b"1"]));
      out.push(frame(&[format!("{name} ").as_bytes(), b"hash", b"f"]));
   }
   for name in ALONE {
      for key in KEYS {
         out.push(text(&format!("{name} {key}")));
      }
      out.push(text(name));
      out.push(text(&format!("{name} str extra")));
      out.push(frame(&[name.as_bytes(), b"\xff"]));
   }
   for n in [&b"HEXISTS"[..], b"HGET"] {
      out.push(frame(&[n]));
      out.push(frame(&[n, b"hash"]));
      out.push(frame(&[n, b"hash", b"f", b"g"]));
      out.push(frame(&[n, b"hash", b""]));
      out.push(frame(&[n, b"hash", b"\xff"]));
      out.push(frame(&[n, b"\xff", b"f"]));
      out.push(frame(&[n, b"\xff", b"\xff"]));
   }
   out
}

struct Rng(u64);

impl Rng {
   fn below(&mut self, n: usize) -> usize {
      self.0 ^= self.0 << 13;
      self.0 ^= self.0 >> 7;
      self.0 ^= self.0 << 17;
      (self.0 % n as u64) as usize
   }
}

fn assert_same(frames: &[Vec<u8>], fast: &[Vec<u8>], slow: &[Vec<u8>]) {
   for ((request, a), b) in frames.iter().zip(fast).zip(slow) {
      let show = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
      assert_eq!(show(a), show(b), "{:?}", show(request));
      assert_eq!(a, b);
   }
}

#[test]
fn replies_match_the_general_path_byte_for_byte() {
   let fast_port = spawn_server(usize::MAX, None);
   let mut fast = Client::new(fast_port);
   load(&mut fast);
   let (_, mut slow) = spawn_full();
   let all = requests();
   for resp3 in [false, true] {
      if resp3 {
         assert_eq!(fast.run("HELLO 3"), slow.run("HELLO 3"));
      }
      for request in &all {
         let one = std::slice::from_ref(request);
         assert_same(one, &fast.pipeline(one), &slow.pipeline(one));
      }
      let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
      for _ in 0..300 {
         let n = 1 + rng.below(64);
         let mut batch: Vec<Vec<u8>> = (0..n).map(|_| all[rng.below(all.len())].clone()).collect();
         // Repeats reach the HGET run, GET reaches the GET run.
         for at in 0..batch.len() {
            if at > 0 && rng.below(4) == 0 {
               batch[at] = batch[at - 1].clone();
            } else if rng.below(8) == 0 {
               batch[at] = text("GET str");
            }
         }
         assert_same(&batch, &fast.pipeline(&batch), &slow.pipeline(&batch));
      }
   }
   assert_full(&mut slow);
}

/// Long runs of one command over many keys, cut by other frames and by the socket.
#[test]
fn runs_match_the_general_path_byte_for_byte() {
   let mut fast = Client::new(spawn_server(usize::MAX, None));
   load(&mut fast);
   let (_, mut slow) = spawn_full();
   let mut rng = Rng(0xD1B5_4A32_D192_ED03);
   let all = requests();
   let names: Vec<(&str, &str)> = KEY_ONLY
      .iter()
      .map(|&n| (n, ""))
      .chain(WITH_ARGS.iter().take(9).copied())
      .collect();
   for round in 0..400 {
      let (name, args) = names[rng.below(names.len())];
      let mut batch = Vec::new();
      for _ in 0..2 + rng.below(150) {
         if rng.below(20) == 0 {
            batch.push(all[rng.below(all.len())].clone());
            continue;
         }
         let key: &[u8] = match rng.below(40) {
            0 => b"\xff\xfe",
            1 => b"",
            _ => KEYS[rng.below(KEYS.len())].as_bytes(),
         };
         let name = if rng.below(8) == 0 {
            name.to_lowercase()
         } else {
            name.to_string()
         };
         let arg: &[u8] = if rng.below(30) == 0 {
            b"\xff"
         } else {
            args.as_bytes()
         };
         if args.is_empty() {
            batch.push(frame(&[name.as_bytes(), key]));
         } else {
            batch.push(frame(&[name.as_bytes(), key, arg]));
         }
      }
      let expect = slow.pipeline(&batch);
      if round % 4 == 0 {
         let wire = batch.concat();
         let cut = 1 + rng.below(wire.len() - 1);
         fast.0.write_all(&wire[..cut]).unwrap();
         std::thread::sleep(Duration::from_millis(2));
         fast.0.write_all(&wire[cut..]).unwrap();
         let got: Vec<_> = batch.iter().map(|_| fast.read()).collect();
         assert_same(&batch, &got, &expect);
      } else {
         assert_same(&batch, &fast.pipeline(&batch), &expect);
      }
   }
   assert_full(&mut slow);
}

/// Every reply is one the key could give, while writers change its type and expiry.
#[test]
fn runs_survive_concurrent_writers() {
   let store = Arc::new(Store::with_config(2, usize::MAX));
   let pubsub = Arc::new(fyro_db::pubsub::PubSub::new());
   let port = std::net::TcpListener::bind("127.0.0.1:0")
      .unwrap()
      .local_addr()
      .unwrap()
      .port();
   for idx in 0..2 {
      let (store, pubsub) = (Arc::clone(&store), Arc::clone(&pubsub));
      std::thread::spawn(move || {
         fyro_db::worker::run_worker(&store, &pubsub, port, "127.0.0.1", None, idx)
      });
   }
   std::thread::sleep(Duration::from_millis(500));
   let end = Instant::now() + Duration::from_millis(1500);
   std::thread::scope(|scope| {
      for w in 0..2u64 {
         scope.spawn(move || {
            let mut c = Client::new(port);
            let mut rng = Rng(0x1234_5678_9ABC_DEF1 + w);
            while Instant::now() < end {
               let key = format!("k{}", rng.below(8));
               // Lengths 5 and 300: inline and heap. A hash always has 2 fields.
               let write = match rng.below(7) {
                  0 => format!("SET {key} 12345"),
                  1 => format!("SET {key} {}", "x".repeat(300)),
                  2 => format!("SET {key} 12345 EX 5000"),
                  3 => format!("DEL {key}"),
                  4 => format!("SET {key} 12345 PX 1"),
                  5 => "FLUSHALL".to_string(),
                  _ => format!("PERSIST {key}"),
               };
               c.run(&write);
            }
         });
      }
      for r in 0..2u64 {
         scope.spawn(move || {
            let mut c = Client::new(port);
            let mut rng = Rng(0x0FED_CBA9_8765_4321 + r);
            while Instant::now() < end {
               let name = ["EXISTS", "TTL", "TYPE", "STRLEN"][rng.below(4)];
               let batch: Vec<_> = (0..40)
                  .map(|_| text(&format!("{name} k{}", rng.below(8))))
                  .collect();
               for reply in c.pipeline(&batch) {
                  let reply = String::from_utf8(reply).unwrap();
                  let body = reply[1..].trim_end();
                  let ok = match name {
                     "EXISTS" => matches!(body, "0" | "1"),
                     "TTL" => matches!(body.parse::<i64>(), Ok(-2..=0 | 4990..=5000)),
                     "TYPE" => matches!(body, "string" | "none"),
                     _ => matches!(body, "0" | "5" | "300"),
                  };
                  assert!(ok, "{name}: {reply}");
               }
            }
         });
      }
   });
}

#[test]
fn replies_match_the_same_command_inside_a_transaction() {
   let mut c = Client::new(spawn_server(usize::MAX, None));
   load(&mut c);
   let mut compared = 0;
   for request in requests() {
      let direct = c.pipeline(std::slice::from_ref(&request)).remove(0);
      let replies = c.pipeline(&[text("MULTI"), request.clone(), text("EXEC")]);
      if replies[1] == b"+QUEUED\r\n" {
         assert_eq!(replies[2], [b"*1\r\n", &direct[..]].concat(), "{request:?}");
         compared += 1;
      } else {
         assert_eq!(direct[0], b'-', "{request:?}");
      }
   }
   assert!(compared > 300, "only {compared} commands ran inside EXEC");
}

#[test]
fn a_volatile_key_reports_its_remaining_time() {
   let mut fast = Client::new(spawn_server(usize::MAX, None));
   load(&mut fast);
   let (_, mut slow) = spawn_full();
   for (name, unit) in [("TTL", 1), ("PTTL", 1000)] {
      for c in [&mut fast, &mut slow] {
         let reply = String::from_utf8(c.run(&format!("{name} vol"))).unwrap();
         let left: i64 = reply.strip_prefix(':').unwrap().trim().parse().unwrap();
         assert!(
            (99_900 * unit..=100_000 * unit).contains(&left),
            "{name} {reply}"
         );
      }
   }
   assert_full(&mut slow);
}

/// Alone, in a run, inside EXEC and on the general path; 300 ms of slack each way.
#[test]
fn ttl_rounds_to_the_nearest_second_on_every_path() {
   let mut fast = Client::new(spawn_server(usize::MAX, None));
   let (_, mut slow) = spawn_full();
   for (ms, want) in [
      (100_800, ":101\r\n"),
      (100_300, ":100\r\n"),
      (1_999_800, ":2000\r\n"),
   ] {
      let ttl = text("TTL vol");
      let set = text(&format!("PEXPIRE vol {ms}"));
      assert_eq!(fast.run(&format!("SET vol v PX {ms}")), b"+OK\r\n");
      let alone = fast.run("TTL vol");
      let run = fast.pipeline(&[set.clone(), ttl.clone(), text("TTL missing"), ttl.clone()]);
      let exec = fast.pipeline(&[set.clone(), text("MULTI"), ttl.clone(), text("EXEC")]);
      let general = slow.pipeline(&[set, ttl]);
      let got = [&alone[..], &run[1], &run[3], &exec[3][4..], &general[1]];
      for reply in got {
         assert_eq!(std::str::from_utf8(reply).unwrap(), want, "{ms} ms");
      }
      assert_eq!(run[2], b":-2\r\n");
   }
   assert_full(&mut slow);
}

#[test]
fn an_expiring_key_never_comes_back() {
   let mut c = Client::new(spawn_server(usize::MAX, None));
   for round in 0..5 {
      let key = format!("exp{round}");
      assert_eq!(c.run(&format!("SET {key} v PX 40")), b"+OK\r\n");
      let deadline = Instant::now() + Duration::from_secs(5);
      let mut expired = [false; 4];
      while expired.contains(&false) {
         assert!(Instant::now() < deadline, "the key never expired");
         let reads = ["EXISTS", "TTL", "TYPE", "STRLEN"].map(|n| text(&format!("{n} {key}")));
         let mut batch = reads.to_vec();
         batch.push(text("MULTI"));
         batch.extend(reads.iter().cloned());
         batch.push(text("EXEC"));
         let replies = c.pipeline(&batch);
         let gone: [&[u8]; 4] = [b":0\r\n", b":-2\r\n", b"+none\r\n", b":0\r\n"];
         let exec = [b"*4\r\n", &gone.concat()[..]].concat();
         for i in 0..4 {
            let now_gone = replies[i] == gone[i];
            assert!(now_gone || !expired[i], "{key}: read {i} came back");
            expired[i] = now_gone;
         }
         if !expired.contains(&false) {
            assert_eq!(replies[9], exec);
         }
      }
   }
}

#[test]
fn gates_before_the_fast_path_still_apply() {
   let port = spawn_server(usize::MAX, Some("secret"));
   let mut c = Client::new(port);
   for request in requests() {
      let reply = c.pipeline(&[request]).remove(0);
      assert_eq!(reply, b"-NOAUTH Authentication required.\r\n");
   }
   assert_eq!(c.run("AUTH secret"), b"+OK\r\n");
   load(&mut c);
   assert_eq!(c.run("EXISTS str"), b":1\r\n");
   assert_eq!(c.run("MULTI"), b"+OK\r\n");
   assert_eq!(c.run("EXISTS str"), b"+QUEUED\r\n");
   assert_eq!(c.run("HEXISTS hash f"), b"+QUEUED\r\n");
   assert_eq!(c.run("DISCARD"), b"+OK\r\n");
   c.run("SUBSCRIBE ch");
   for name in KEY_ONLY {
      let reply = c.run(&format!("{name} str"));
      assert_eq!(
         reply, b"-ERR Command not allowed in subscribed state\r\n",
         "{name}"
      );
   }
}

/// Pins the replies themselves, so both paths cannot be wrong together.
#[test]
fn replies_are_the_documented_ones() {
   let mut c = Client::new(spawn_server(usize::MAX, None));
   load(&mut c);
   // A hash whose fields all expired is a missing key, reaped or not.
   let pair = |name: &str| {
      [
         text(&format!("{name} allgone")),
         text(&format!("{name} hash")),
      ]
   };
   assert_eq!(c.pipeline(&pair("EXISTS")), [b":0\r\n", b":1\r\n"]);
   assert_eq!(c.pipeline(&pair("TYPE")), [&b"+none\r\n"[..], b"+hash\r\n"]);
   let wrong = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
   for (command, want) in [
      ("EXISTS str", ":1\r\n"),
      ("EXISTS missing", ":0\r\n"),
      ("EXISTS str str missing", ":2\r\n"),
      ("EXISTS gone", ":0\r\n"),
      ("EXISTS allgone", ":0\r\n"),
      ("TYPE allgone", "+none\r\n"),
      ("TTL str", ":-1\r\n"),
      ("TTL missing", ":-2\r\n"),
      ("PTTL gone", ":-2\r\n"),
      ("TYPE str", "+string\r\n"),
      ("TYPE list", "+list\r\n"),
      ("TYPE hash", "+hash\r\n"),
      ("TYPE set", "+set\r\n"),
      ("TYPE zset", "+zset\r\n"),
      ("TYPE stream", "+stream\r\n"),
      ("TYPE missing", "+none\r\n"),
      ("STRLEN str", ":5\r\n"),
      ("STRLEN int", ":5\r\n"),
      ("STRLEN empty", ":0\r\n"),
      ("STRLEN long", ":5000\r\n"),
      ("STRLEN list", wrong),
      ("HLEN hash", ":2\r\n"),
      ("HLEN str", wrong),
      ("LLEN list", ":3\r\n"),
      ("LLEN missing", ":0\r\n"),
      ("SCARD set", ":3\r\n"),
      ("SCARD zset", wrong),
      ("ZCARD zset", ":2\r\n"),
      ("HEXISTS hash f", ":1\r\n"),
      ("HEXISTS hash x", ":0\r\n"),
      ("HEXISTS fields f", ":0\r\n"),
      ("HEXISTS fields g", ":1\r\n"),
      ("HEXISTS str f", wrong),
      (
         "TTL",
         "-ERR wrong number of arguments for 'ttl' command\r\n",
      ),
   ] {
      assert_eq!(
         String::from_utf8(c.run(command)).unwrap(),
         want,
         "{command}"
      );
   }
}
