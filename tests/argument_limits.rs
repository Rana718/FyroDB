//! Arguments that used to abort the process must come back as errors.

use fyro_db::storage::store::Store;
use std::sync::Arc;

fn run(store: &Arc<Store>, line: &str) -> String {
   let parts: Vec<&str> = line.split(' ').collect();
   let mut out = Vec::new();
   fyro_db::commands::execute(&parts, store, &mut out);
   String::from_utf8(out).unwrap()
}

#[test]
fn huge_counts_never_reserve_memory() {
   let s = Arc::new(Store::new());
   s.sadd("set", &["a", "b"]).unwrap();
   s.hset("hash", &[("f", "1")]).unwrap();
   run(&s, "ZADD zset 1 m");
   for count in [i64::MIN, i64::MIN + 1, -1_000_000_000_000] {
      for line in ["SRANDMEMBER set", "HRANDFIELD hash", "ZRANDMEMBER zset"] {
         assert_eq!(
            run(&s, &format!("{line} {count}")),
            "-ERR value is out of range\r\n"
         );
      }
   }
   assert!(run(&s, "SRANDMEMBER set -5").starts_with("*5\r\n"));
   assert!(run(&s, "HRANDFIELD hash -3 WITHVALUES").starts_with("*6\r\n"));
   assert!(run(&s, "ZRANDMEMBER zset -4 WITHSCORES").starts_with("*8\r\n"));
   for count in [u32::MAX as u64, i64::MAX as u64, u64::MAX] {
      let reply = run(&s, &format!("SCAN 0 COUNT {count}"));
      assert!(reply.starts_with("*2\r\n$1\r\n0\r\n*3\r\n"), "{reply}");
      for line in ["TOPK.RESERVE t", "CF.RESERVE c"] {
         assert!(
            run(&s, &format!("{line} {count}")).starts_with("-"),
            "{line} {count}"
         );
      }
      assert!(run(&s, &format!("CF.INSERT i CAPACITY {count} ITEMS a")).starts_with("-"));
   }
   assert!(run(&s, "CF.RESERVE c 18446744073709551615 BUCKETSIZE 255").starts_with("-"));
}

#[test]
fn scan_visits_every_key_and_reports_only_matches() {
   let s = Arc::new(Store::with_config(4, 100_000));
   for i in 0..5000 {
      run(&s, &format!("SET k:{i} v"));
   }
   run(&s, "SET other v");
   assert_eq!(run(&s, "DBSIZE"), ":5001\r\n");
   let walk = |count: usize, pattern: Option<&str>| {
      let (mut seen, mut cursor, mut calls) = (std::collections::BTreeSet::new(), 0, 0);
      loop {
         let (next, keys) = s.scan(cursor, pattern, count);
         assert!(keys.len() <= count);
         for k in keys {
            assert!(seen.insert(k), "a static keyspace yields each key once");
         }
         calls += 1;
         cursor = next;
         if cursor == 0 {
            return (seen, calls);
         }
      }
   };
   assert_eq!(walk(7, None).0.len(), 5001);
   assert_eq!(walk(100_000, None), (walk(1, None).0, 1));
   assert_eq!(
      walk(10, Some("oth*")).0.into_iter().collect::<Vec<_>>(),
      ["other"]
   );
   let reply = run(&s, "SCAN 0 MATCH oth* COUNT 5000");
   assert_eq!(reply, "*2\r\n$1\r\n0\r\n*1\r\n$5\r\nother\r\n");
}

#[test]
fn search_argument_counts_cannot_wrap_or_spin() {
   let s = Arc::new(Store::with_config(4, 100_000));
   run(
      &s,
      "FT.CREATE idx ON HASH PREFIX 1 d: SCHEMA n NUMERIC w TAG",
   );
   for i in 0..20 {
      run(&s, &format!("HSET d:{i} n {i} w t"));
   }
   for n in [
      u64::MAX,
      u64::MAX - 1,
      u64::MAX - 2,
      u64::MAX - 3,
      i64::MAX as u64,
   ] {
      for line in [
         format!("FT.AGGREGATE idx * PARAMS {n} a b"),
         format!("FT.AGGREGATE idx * LOAD {n} @n"),
         format!("FT.AGGREGATE idx * GROUPBY {n} @w"),
         format!("FT.AGGREGATE idx * GROUPBY 1 @w REDUCE COUNT {n}"),
         format!("FT.AGGREGATE idx * SORTBY {n} @n"),
         format!("FT.AGGREGATE idx * LOAD 1 @n LIMIT 3 {n}"),
         format!("FT.SEARCH idx * INKEYS {n} d:1"),
         format!("FT.SEARCH idx @n:[0,10] LIMIT 3 {n}"),
         format!("FT.SEARCH idx @n:[0,10] LIMIT {n} {n}"),
         format!("FT.SEARCH idx * SORTBY n LIMIT 3 {n}"),
         format!("FT.SEARCH idx * PARAMS {n} a b"),
         format!("FT.CREATE i2 ON HASH STOPWORDS {n} SCHEMA t TEXT"),
      ] {
         let reply = run(&s, &line);
         assert!(!reply.is_empty(), "{line}");
      }
   }
   let parts = [
      "FT.SEARCH",
      "idx",
      "@n:[0 10]",
      "LIMIT",
      "3",
      "18446744073709551615",
      "NOCONTENT",
   ];
   let mut out = Vec::new();
   fyro_db::commands::execute(&parts, &s, &mut out);
   assert!(
      out.starts_with(b"*9\r\n:11\r\n"),
      "{}",
      String::from_utf8_lossy(&out)
   );
}

#[test]
fn aggregate_orders_mixed_values_with_a_total_order() {
   let s = Arc::new(Store::with_config(4, 100_000));
   run(&s, "FT.CREATE idx ON HASH PREFIX 1 d: SCHEMA w TAG");
   let mut seed = 7u64;
   let mut values = Vec::new();
   for i in 0..3000 {
      seed = seed
         .wrapping_mul(6364136223846793005)
         .wrapping_add(1442695040888963407);
      let n = (seed >> 33) % 10u64.pow(1 + (seed >> 60) as u32 % 6);
      let value = format!("{n}{}", ["", "", "a", "x9"][(seed >> 40) as usize % 4]);
      run(&s, &format!("HSET d:{i} w {value}"));
      values.push(value);
   }
   run(&s, "HSET d:missing other 1");
   let key = |v: &String| match v.parse::<f64>() {
      Ok(n) => (0, (n * 1000.0) as i64, String::new()),
      Err(_) => (1, 0, v.clone()),
   };
   values.sort_by_key(key);
   let texts = |line: &str| -> Vec<String> {
      let reply = run(&s, line);
      let mut lines = reply.split("\r\n");
      let mut found = Vec::new();
      while let Some(l) = lines.next() {
         if l == "w" {
            lines.next();
            found.push(lines.next().unwrap().to_string());
         }
      }
      found
   };
   assert_eq!(
      texts("FT.AGGREGATE idx * LOAD 1 @w SORTBY 2 @w ASC"),
      values
   );
   assert_eq!(
      texts("FT.AGGREGATE idx * LOAD 1 @w SORTBY 2 @w ASC LIMIT 100 50"),
      values[100..150]
   );
   assert_eq!(
      texts("FT.AGGREGATE idx * LOAD 1 @w SORTBY 2 @w ASC MAX 30 LIMIT 10 500"),
      values[10..30]
   );
   values.reverse();
   assert_eq!(
      texts("FT.AGGREGATE idx * LOAD 1 @w SORTBY 2 @w DESC LIMIT 1 40"),
      values[..40]
   );
   let mut list: Vec<String> = (0..400)
      .map(|i| ["nan", "3", "-1", "x", "inf"][i * i % 5].to_string())
      .collect();
   for item in &list {
      run(&s, &format!("RPUSH l {item}"));
   }
   list.sort();
   assert!(run(&s, "SORT l").starts_with("*400\r\n"));
}

#[test]
fn infinite_scores_never_turn_into_nan() {
   let s = Arc::new(Store::with_config(1, 1000));
   run(&s, "ZADD a inf m 1 n");
   run(&s, "ZADD b -inf m 2 n");
   for line in [
      "ZUNIONSTORE u 2 a b",
      "ZINTERSTORE u 2 a b",
      "ZUNIONSTORE u 2 a b WEIGHTS 0 0",
      "ZINTERSTORE u 2 a b WEIGHTS 0 0",
   ] {
      assert_eq!(run(&s, line), ":2\r\n", "{line}");
      assert_eq!(run(&s, "ZSCORE u m"), "$1\r\n0\r\n", "{line}");
   }
   assert!(!run(&s, "ZUNION 2 a b WITHSCORES").contains("nan"));
   assert!(!run(&s, "ZINTER 2 a b WEIGHTS 0 0 WITHSCORES").contains("nan"));
}

#[test]
fn vector_queries_with_a_huge_count_return_the_whole_set() {
   let s = Arc::new(Store::with_config(1, 1000));
   for i in 0..5 {
      run(&s, &format!("VADD v VALUES 3 {i} 1 2 e{i}"));
   }
   for count in [4_000_000_000u64, i64::MAX as u64, u64::MAX] {
      for extra in ["", " TRUTH", " EF 10"] {
         let reply = run(
            &s,
            &format!("VSIM v VALUES 3 1e18 1 2 COUNT {count}{extra}"),
         );
         assert!(
            reply.starts_with("*5\r\n") || reply.starts_with('-'),
            "{count}{extra}: {reply}"
         );
      }
   }
   assert!(run(&s, "VSIM v ELE e1 COUNT 4000000000").starts_with("*5\r\n"));
}
