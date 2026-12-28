//! `MSET`, `EXEC` and `EVAL` stay atomic without stopping every worker.

use fyro_db::pubsub::PubSub;
use fyro_db::storage::store::Store;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const WORKERS: usize = 4;

struct Client(BufReader<TcpStream>);

impl Client {
   fn send(&mut self, commands: &[Vec<String>]) {
      let mut wire = Vec::new();
      for parts in commands {
         write!(wire, "*{}\r\n", parts.len()).unwrap();
         for part in parts {
            write!(wire, "${}\r\n{part}\r\n", part.len()).unwrap();
         }
      }
      self.0.get_mut().write_all(&wire).unwrap();
   }

   /// One reply, arrays flattened to their elements joined by commas.
   fn reply(&mut self) -> String {
      let mut line = String::new();
      self.0.read_line(&mut line).unwrap();
      let line = line.trim_end();
      let count = || line[1..].parse::<i64>().unwrap();
      match line.as_bytes()[0] {
         b'$' if count() >= 0 => {
            let mut body = vec![0; count() as usize + 2];
            self.0.read_exact(&mut body).unwrap();
            body.truncate(body.len() - 2);
            String::from_utf8(body).unwrap()
         }
         b'$' => "nil".into(),
         b'*' => {
            let parts: Vec<_> = (0..count()).map(|_| self.reply()).collect();
            parts.join(",")
         }
         _ => line.into(),
      }
   }

   fn call(&mut self, command: &str) -> String {
      self.send(&[words(command)]);
      self.reply()
   }
}

fn words(command: &str) -> Vec<String> {
   command.split(' ').map(String::from).collect()
}

fn server() -> (Arc<Store>, impl Fn() -> Client) {
   let port = {
      let free = TcpListener::bind("127.0.0.1:0").unwrap();
      free.local_addr().unwrap().port()
   };
   let store = Arc::new(Store::with_config_workers(2, usize::MAX, WORKERS));
   let pubsub: &'static PubSub = Box::leak(Box::new(PubSub::new()));
   for index in 0..WORKERS {
      let store = Arc::clone(&store);
      std::thread::spawn(move || {
         fyro_db::worker::run_worker(&store, pubsub, port, "127.0.0.1", None, index)
      });
   }
   let connect = move || {
      let deadline = Instant::now() + Duration::from_secs(10);
      loop {
         if let Ok(stream) = TcpStream::connect(("127.0.0.1", port)) {
            stream
               .set_read_timeout(Some(Duration::from_secs(20)))
               .unwrap();
            stream.set_nodelay(true).unwrap();
            let mut client = Client(BufReader::new(stream));
            assert_eq!(client.call("PING"), "+PONG");
            return client;
         }
         assert!(Instant::now() < deadline, "server did not start");
         std::thread::sleep(Duration::from_millis(10));
      }
   };
   connect();
   (store, connect)
}

/// Runs `writers` until every reader has made its rounds.
fn race(
   writers: Vec<Box<dyn FnMut(usize) + Send>>,
   readers: Vec<Box<dyn FnMut() + Send>>,
   rounds: usize,
) {
   let stop = AtomicBool::new(false);
   std::thread::scope(|scope| {
      for mut write in writers {
         let stop = &stop;
         scope.spawn(move || {
            let mut i = 0;
            while !stop.load(Ordering::Relaxed) {
               write(i);
               i += 1;
            }
         });
      }
      let readers: Vec<_> = readers
         .into_iter()
         .map(|mut read| scope.spawn(move || (0..rounds).for_each(|_| read())))
         .collect();
      let results: Vec<_> = readers
         .into_iter()
         .map(std::thread::ScopedJoinHandle::join)
         .collect();
      stop.store(true, Ordering::Relaxed);
      results.into_iter().for_each(|r| r.unwrap());
   });
}

#[test]
fn readers_of_several_keys_never_see_part_of_an_mset() {
   let (store, connect) = server();
   connect().call("MSET k0 00000000 k1 00000000 k2 00000000 k3 00000000");
   let exclusive = store.isolation_exclusive_total();
   let writers = (0..3)
      .map(|w| {
         let mut client = connect();
         Box::new(move |i: usize| {
            let tag = format!("{w}{:07}", i % 9_999_999);
            // Every writer names the keys in its own order.
            let pairs: Vec<_> = (0..4)
               .map(|k| format!("k{} {tag}", (k * (2 * w + 1) + w) % 4))
               .collect();
            let reply = client.call(&format!("MSET {}", pairs.join(" ")));
            assert_eq!(reply, "+OK");
         }) as Box<dyn FnMut(usize) + Send>
      })
      .collect();
   let readers = (0..6)
      .map(|r| {
         let mut client = connect();
         Box::new(move || {
            if r % 2 == 0 {
               let reply = client.call("MGET k0 k1 k2 k3");
               let values: Vec<_> = reply.split(',').collect();
               assert!(values.iter().all(|v| *v == values[0]), "torn MGET: {reply}");
            } else {
               // The whole tag is common to both keys only when they match.
               assert_eq!(client.call("LCS k0 k3 LEN"), ":8", "torn LCS");
            }
         }) as Box<dyn FnMut() + Send>
      })
      .collect();
   race(writers, readers, 3_000);
   let all: u64 = store.isolation_exclusive_total() - exclusive;
   eprintln!("exclusive fallbacks: {all}");
}

#[test]
fn an_mset_of_new_keys_appears_all_at_once() {
   let (_store, connect) = server();
   let keys: Vec<_> = (0..8).map(|i| format!("new{i}")).collect();
   let set = format!("MSET {} v", keys.join(" v "));
   // A plain DEL of several keys is not isolated from EXISTS; in EXEC it is.
   let del = format!("DEL {}", keys.join(" "));
   let exists = format!("EXISTS {}", keys.join(" "));
   let writers = (0..3)
      .map(|w| {
         let (mut client, set, del) = (connect(), set.clone(), del.clone());
         Box::new(move |i: usize| {
            if (i + w).is_multiple_of(2) {
               assert_eq!(client.call(&set), "+OK");
            } else {
               client.send(&["MULTI", del.as_str(), "EXEC"].map(words));
               let gone = [(); 3].map(|_| client.reply())[2].clone();
               assert!(gone == ":0" || gone == ":8", "part deleted: {gone}");
            }
         }) as Box<dyn FnMut(usize) + Send>
      })
      .collect();
   let readers = (0..4)
      .map(|_| {
         let (mut client, exists) = (connect(), exists.clone());
         Box::new(move || {
            let found = client.call(&exists);
            assert!(found == ":0" || found == ":8", "part of MSET: {found}");
         }) as Box<dyn FnMut() + Send>
      })
      .collect();
   race(writers, readers, 3_000);
}

#[test]
fn later_gets_never_go_back_before_an_observed_mset() {
   let (_store, connect) = server();
   connect().call("MSET a 0 b 0 c 0");
   let mut writer = connect();
   let write = Box::new(move |i: usize| {
      let i = i + 1;
      assert_eq!(writer.call(&format!("MSET a {i} b {i} c {i}")), "+OK");
   });
   let readers = (0..4)
      .map(|_| {
         let mut client = connect();
         Box::new(move || {
            let mut last = 0;
            for key in ["a", "c", "b", "a"] {
               let now: usize = client.call(&format!("GET {key}")).parse().unwrap();
               assert!(now >= last, "{key} went from {last} to {now}");
               last = now;
            }
         }) as Box<dyn FnMut() + Send>
      })
      .collect();
   race(vec![write], readers, 2_000);
}

#[test]
fn concurrent_msets_of_fresh_keys_survive_table_growth() {
   let (store, connect) = server();
   const EACH: usize = 1_500;
   std::thread::scope(|scope| {
      for t in 0..6 {
         let mut client = connect();
         scope.spawn(move || {
            for i in 0..EACH {
               let pairs: Vec<_> = (0..8).map(|k| format!("g{t}:{i}:{k} {i}")).collect();
               assert_eq!(client.call(&format!("MSET {}", pairs.join(" "))), "+OK");
            }
         });
      }
   });
   assert_eq!(store.dbsize(), 6 * EACH * 8);
   let mut client = connect();
   for t in 0..6 {
      for i in 0..EACH {
         let want = [i.to_string(), i.to_string()].join(",");
         assert_eq!(client.call(&format!("MGET g{t}:{i}:0 g{t}:{i}:7")), want);
      }
   }
}

#[test]
fn mset_replaces_types_deadlines_and_repeated_keys() {
   let (store, connect) = server();
   let mut client = connect();
   client.call("HSET h f v");
   client.call("SET t old EX 100");
   client.call("SET gone x PX 1");
   std::thread::sleep(Duration::from_millis(20));
   let before = store.isolation_exclusive_total();
   assert_eq!(client.call("MSET h 1 t 2 gone 3 fresh 4"), "+OK");
   assert_eq!(client.call("MGET h t gone fresh"), "1,2,3,4");
   assert_eq!(client.call("TTL t"), ":-1");
   assert_eq!(client.call("TTL gone"), ":-1");
   assert_eq!(
      store.isolation_exclusive_total(),
      before,
      "stopped every worker"
   );
   assert_eq!(client.call("MSET d 1 e 2 d 3"), "+OK");
   assert_eq!(client.call("MGET d e"), "3,2");
   assert!(client.call("MSET a 1 b").starts_with("-ERR"));
   assert_eq!(client.call("EXISTS a"), ":0");
}

#[test]
fn an_mset_aborts_a_watching_transaction() {
   let (_store, connect) = server();
   let (mut watcher, mut other) = (connect(), connect());
   for key in ["w", "absent"] {
      watcher.call("SET w 1");
      watcher.call(&format!("WATCH {key}"));
      assert_eq!(other.call(&format!("MSET {key} 2 z 2")), "+OK");
      watcher.call("MULTI");
      watcher.call("SET w mine");
      watcher.send(&[words("EXEC")]);
      let mut line = String::new();
      watcher.0.read_line(&mut line).unwrap();
      assert_eq!(line, "*-1\r\n", "{key}");
   }
}

#[test]
fn scripts_and_transactions_lose_no_update() {
   let (store, connect) = server();
   connect().call("MSET n 0 m 0");
   const EACH: usize = 400;
   std::thread::scope(|scope| {
      for t in 0..8 {
         let mut client = connect();
         scope.spawn(move || {
            let script = "local v=redis.call('GET',KEYS[1]) redis.call('SET',KEYS[1],v+1) \
                          redis.call('SET',KEYS[2],v+1) return 1";
            for _ in 0..EACH {
               if t % 2 == 0 {
                  let eval = ["EVAL", script, "2", "n", "m"].map(String::from);
                  client.send(&[eval.to_vec()]);
                  assert_eq!(client.reply(), ":1");
               } else {
                  client.send(&["MULTI", "INCR n", "INCR m", "EXEC"].map(words));
                  let replies: Vec<_> = (0..4).map(|_| client.reply()).collect();
                  let (n, m) = replies[3].split_once(',').unwrap();
                  assert_eq!(n, m, "transaction interleaved");
               }
            }
         });
      }
   });
   let total = (8 * EACH).to_string();
   assert_eq!(connect().call("MGET n m"), format!("{total},{total}"));
   let before = store.isolation_exclusive_total();
   let mut client = connect();
   client.send(&["MULTI", "INCR n", "EXEC", "MULTI", "EXEC"].map(words));
   let replies: Vec<_> = (0..5).map(|_| client.reply()).collect();
   assert_eq!(replies[2], format!(":{}", 8 * EACH + 1));
   assert_eq!(store.isolation_exclusive_total(), before);
   client.send(&["MULTI".to_string(), "EVAL".into()].map(|c| words(&c))[..1]);
   assert_eq!(client.reply(), "+OK");
   client.send(&[["EVAL", "return redis.call('GET','n')", "0"]
      .map(String::from)
      .to_vec()]);
   assert_eq!(client.reply(), "+QUEUED");
   assert_eq!(client.call("EXEC"), (8 * EACH + 1).to_string());
}

#[test]
fn a_snapshot_never_holds_part_of_an_mset() {
   let (store, connect) = server();
   connect().call("MSET k0 0 k1 0 k2 0 k3 0 k4 0 k5 0 k6 0 k7 0");
   let path = std::env::temp_dir().join(format!("fyro-atomic-{}.rdb", std::process::id()));
   let path = path.to_str().unwrap();
   let writers = (0..3)
      .map(|w| {
         let mut client = connect();
         Box::new(move |i: usize| {
            let batch: Vec<_> = (0..32)
               .map(|n| {
                  let pairs: Vec<_> = (0..8).map(|k| format!("k{k} {w}:{i}:{n}")).collect();
                  words(&format!("MSET {}", pairs.join(" ")))
               })
               .collect();
            client.send(&batch);
            batch.iter().for_each(|_| assert_eq!(client.reply(), "+OK"));
         }) as Box<dyn FnMut(usize) + Send>
      })
      .collect();
   let file = path.to_owned();
   let check = Box::new(move || {
      fyro_db::storage::rdb::save(&store, &file).unwrap();
      let loaded = Store::new();
      fyro_db::storage::rdb::load(&loaded, &file).unwrap();
      let values: Vec<_> = (0..8).map(|k| loaded.get(&format!("k{k}"))).collect();
      assert!(values[0].is_some());
      assert!(values.iter().all(|v| *v == values[0]), "torn: {values:?}");
   });
   race(writers, vec![check], 400);
   let _ = std::fs::remove_file(path);
}

#[test]
fn intersections_match_a_plain_model() {
   let store = Store::new();
   for step in 1..40usize {
      let set = |by: usize, n: usize| (0..n).map(|i| format!("m{}", i * by)).collect::<Vec<_>>();
      let sets = [set(step, 90), set(2, 5 + step * 2), set(3, 100)];
      for (i, members) in sets.iter().enumerate() {
         let refs: Vec<&str> = members.iter().map(String::as_str).collect();
         store.del(&format!("s{i}"));
         store.sadd(&format!("s{i}"), &refs).unwrap();
      }
      let mut want: Vec<_> = sets[0]
         .iter()
         .filter(|m| sets[1].contains(m) && sets[2].contains(m))
         .cloned()
         .collect();
      let mut got = store.sinter(&["s0", "s1", "s2"]).unwrap();
      want.sort();
      got.sort();
      assert_eq!(got, want, "step {step}");
   }
}

#[test]
fn a_refused_msetnx_stops_no_worker_and_racing_ones_have_one_winner() {
   let (store, connect) = server();
   let mut client = connect();
   client.call("SET held x");
   let before = store.isolation_exclusive_total();
   assert_eq!(client.call("MSETNX new 1 held 2"), ":0");
   assert_eq!(client.call("GET new"), "nil");
   assert_eq!(store.isolation_exclusive_total(), before);
   for round in 0..200 {
      let wins: usize = std::thread::scope(|scope| {
         let tries: Vec<_> = (0..4)
            .map(|t| {
               let mut client = connect();
               scope.spawn(move || {
                  let reply = client.call(&format!("MSETNX x{round} {t} y{round} {t}"));
                  usize::from(reply == ":1")
               })
            })
            .collect();
         tries.into_iter().map(|t| t.join().unwrap()).sum()
      });
      assert_eq!(wins, 1);
      let pair = client.call(&format!("MGET x{round} y{round}"));
      let (x, y) = pair.split_once(',').unwrap();
      assert_eq!(x, y);
   }
}

#[test]
fn a_transaction_never_sees_what_another_client_queued() {
   let (_store, connect) = server();
   std::thread::scope(|scope| {
      for t in 0..12 {
         let connect = &connect;
         scope.spawn(move || {
            for round in 0..60 {
               let mut client = connect();
               client.call(&format!("SET own{t} {t}:{round}"));
               assert_eq!(client.call("MULTI"), "+OK");
               client.call(&format!("GET own{t}"));
               client.call(&format!("SET left{t} secret"));
               match (t + round) % 4 {
                  // Leaves by closing, by DISCARD, by an error or by EXEC.
                  0 => continue,
                  1 => assert_eq!(client.call("DISCARD"), "+OK"),
                  2 => {
                     assert!(client.call("NOSUCH").starts_with("-ERR"));
                     assert!(client.call("EXEC").starts_with("-EXECABORT"));
                  }
                  _ => assert_eq!(client.call("EXEC"), format!("{t}:{round},+OK")),
               }
               assert!(client.call("EXEC").starts_with("-ERR EXEC without"));
               assert_eq!(client.call("MULTI"), "+OK");
               assert_eq!(client.call("EXEC"), "");
               assert_eq!(client.call("MULTI"), "+OK");
               client.call(&format!("GET own{t}"));
               assert_eq!(client.call("EXEC"), format!("{t}:{round}"));
            }
         });
      }
   });
}
