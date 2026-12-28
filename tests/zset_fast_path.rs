//! Sorted set commands that a connection answers without the text dispatcher
//! reply exactly like `commands::execute`, and leave the same data.

mod wire;

use std::sync::Arc;

use fyro_db::commands::execute;
use fyro_db::storage::store::Store;
use wire::{command, with_socket_pair};

fn stores() -> [Arc<Store>; 2] {
   [(), ()].map(|()| {
      let store = Arc::new(Store::with_config(2, usize::MAX));
      let mut out = Vec::new();
      let members: Vec<String> = (0..600)
         .flat_map(|i| [(i % 90).to_string(), format!("m{i}")])
         .collect();
      for (key, pairs) in [("large", 1200), ("small", 24), ("gone", 24)] {
         let mut parts = vec!["ZADD", key];
         parts.extend(members[..pairs].iter().map(String::as_str));
         execute(&parts, &store, &mut out);
      }
      execute(&["SET", "text", "v"], &store, &mut out);
      execute(&["PEXPIRE", "gone", "1"], &store, &mut out);
      std::thread::sleep(std::time::Duration::from_millis(5));
      store
   })
}

fn commands_to_compare() -> Vec<Vec<Vec<u8>>> {
   let mut all = Vec::new();
   for key in ["large", "small", "gone", "missing", "text"] {
      for line in [
         "ZINCRBY {} 1 m3",
         "ZINCRBY {} 40.5 m3",
         "ZINCRBY {} -200 m3",
         "ZINCRBY {} inf m4",
         "ZINCRBY {} -inf m4",
         "ZINCRBY {} nan m4",
         "ZINCRBY {} x m4",
         "ZINCRBY {} 1",
         "ZADD {} CH GT 50 m5 70 m6 1 new",
         "ZADD {} NX XX 1 m",
         "ZRANK {} m7",
         "ZREVRANK {} m7",
         "ZRANK {} absent",
         "ZMSCORE {} m1 absent m2 m3 m4 m5 m6 m7 m8",
         "ZCOUNT {} (3 50",
         "ZCOUNT {} a 50",
         "ZRANGE {} 2 5 WITHSCORES",
         "ZRANGE {} 60 3 BYSCORE REV LIMIT 1 70",
         "zrevrange {} 100 180",
         "ZREVRANGE {} -5 -2 WITHSCORES",
         "ZREVRANGE {} 5 2",
         "ZRANGEBYSCORE {} 3 9 WITHSCORES LIMIT 0 10",
         "ZRANGEBYSCORE {} (3 +inf LIMIT 0 64",
         "ZRANGEBYSCORE {} -inf +inf",
         "ZRANGEBYSCORE {} 9 3 LIMIT 0 10",
         "ZRANGEBYSCORE {} 3 9 LIMIT 0",
         "zRevRangeByScore {} 9 (3 LIMIT 0 10",
         "ZREVRANGEBYSCORE {} +inf -inf LIMIT 7 60",
         "ZREVRANGEBYSCORE {} 9 3 LIMIT 0 0",
         "ZREM {} m9 absent m10",
         "ZPOPMIN {}",
         "ZPOPMAX {} 3",
         "ZPOPMAX {} x",
         "ZRANGE {} 0 -1 WITHSCORES",
      ] {
         let words = line.split(' ').map(|word| word.replace("{}", key));
         all.push(words.map(String::into_bytes).collect());
      }
   }
   for name in ["ZREM", "ZPOPMIN", "ZRANGEBYSCORE", "ZREVRANGE", "ZRANK"] {
      all.push(vec![name.into()]);
   }
   all
}

fn replies(store: &Arc<Store>, wire: Vec<u8>) -> Vec<u8> {
   with_socket_pair(store.clone(), |conn, _peer| {
      conn.parser.filled = wire.len();
      conn.parser.rbuf = wire;
      assert!(conn.process_buffered());
      conn.parser.wbuf[conn.write_offset..].to_vec()
   })
}

fn frame(parts: &[Vec<u8>]) -> Vec<u8> {
   command(&parts.iter().map(Vec::as_slice).collect::<Vec<_>>())
}

#[test]
fn replies_match_the_text_path_alone_and_in_a_transaction() {
   for transaction in [false, true] {
      let [fast, text] = stores();
      for parts in commands_to_compare() {
         let mut wire = frame(&parts);
         let mut expected = Vec::new();
         let words: Vec<&str> = parts
            .iter()
            .map(|part| std::str::from_utf8(part).unwrap())
            .collect();
         execute(&words, &text, &mut expected);
         if transaction {
            // Wrong argument counts already fail while queueing.
            if expected.starts_with(b"-ERR wrong number") {
               continue;
            }
            wire = [command(&[b"MULTI"]), wire, command(&[b"EXEC"])].concat();
            expected = [&b"+OK\r\n+QUEUED\r\n*1\r\n"[..], &expected].concat();
         }
         let got = replies(&fast, wire);
         assert_eq!(
            String::from_utf8_lossy(&got),
            String::from_utf8_lossy(&expected),
            "{words:?} in a transaction: {transaction}"
         );
      }
   }
}

#[test]
fn bytes_that_are_not_text_are_members_but_not_numbers() {
   let [store, _] = stores();
   let run = |parts: &[&[u8]]| replies(&store, command(parts));
   assert_eq!(
      run(&[b"ZINCRBY", b"small", b"2", b"\xff\x00"]),
      b"$1\r\n2\r\n"
   );
   assert_eq!(run(&[b"ZREM", b"small", b"\xff\x00"]), b":1\r\n");
   for parts in [
      &[&b"ZRANGEBYSCORE"[..], b"small", b"\xff", b"9"][..],
      &[b"ZCOUNT", b"small", b"0", b"\xff"],
      &[b"ZPOPMIN", b"small", b"\xff"],
   ] {
      assert_eq!(run(parts), b"-ERR invalid UTF-8 in request\r\n");
   }
   assert_eq!(run(&[b"ZCARD", b"small"]), b":12\r\n");
}
