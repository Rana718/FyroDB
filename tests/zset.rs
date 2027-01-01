mod common;
use common::*;
use fyro_db::storage::zset::{ZAddOptions, ZAggregate};

fn zadd_simple(s: &fyro_db::storage::store::Store, key: &str, members: &[(f64, &str)]) {
   s.zadd(key, members, ZAddOptions::default()).unwrap();
}

#[test]
fn zadd_creates_zset() {
   let s = store();
   let members = vec![(1.0, "a"), (2.0, "b"), (3.0, "c")];
   assert_eq!(s.zadd("k", &members, ZAddOptions::default()), Ok(3));
   assert_eq!(s.zcard("k"), Ok(3));
}

#[test]
fn zadd_updates_score() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a")]);
   zadd_simple(&s, "k", &[(5.0, "a")]);
   assert_eq!(s.zscore("k", "a"), Ok(Some(5.0)));
   assert_eq!(s.zcard("k"), Ok(1));
}

#[test]
fn zadd_nx_does_not_update() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a")]);
   let m = vec![(5.0, "a")];
   s.zadd(
      "k",
      &m,
      ZAddOptions {
         nx: true,
         ..Default::default()
      },
   )
   .unwrap();
   assert_eq!(s.zscore("k", "a"), Ok(Some(1.0)));
}

#[test]
fn zadd_xx_only_updates_existing() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a")]);
   let m = vec![(5.0, "a"), (3.0, "b")];
   let added = s
      .zadd(
         "k",
         &m,
         ZAddOptions {
            xx: true,
            ..Default::default()
         },
      )
      .unwrap();
   assert_eq!(added, 0);
   assert_eq!(s.zscore("k", "a"), Ok(Some(5.0)));
   assert_eq!(s.zscore("k", "b"), Ok(None));
}

#[test]
fn zadd_gt_only_increases() {
   let s = store();
   zadd_simple(&s, "k", &[(5.0, "a")]);
   let m = vec![(3.0, "a")];
   s.zadd(
      "k",
      &m,
      ZAddOptions {
         gt: true,
         ..Default::default()
      },
   )
   .unwrap();
   assert_eq!(s.zscore("k", "a"), Ok(Some(5.0)));
   let m2 = vec![(10.0, "a")];
   s.zadd(
      "k",
      &m2,
      ZAddOptions {
         gt: true,
         ..Default::default()
      },
   )
   .unwrap();
   assert_eq!(s.zscore("k", "a"), Ok(Some(10.0)));
}

#[test]
fn zadd_lt_only_decreases() {
   let s = store();
   zadd_simple(&s, "k", &[(5.0, "a")]);
   let m = vec![(10.0, "a")];
   s.zadd(
      "k",
      &m,
      ZAddOptions {
         lt: true,
         ..Default::default()
      },
   )
   .unwrap();
   assert_eq!(s.zscore("k", "a"), Ok(Some(5.0)));
   let m2 = vec![(2.0, "a")];
   s.zadd(
      "k",
      &m2,
      ZAddOptions {
         lt: true,
         ..Default::default()
      },
   )
   .unwrap();
   assert_eq!(s.zscore("k", "a"), Ok(Some(2.0)));
}

#[test]
fn zrem_removes_members() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
   assert_eq!(s.zrem("k", &["a", "c"]), Ok(2));
   assert_eq!(s.zcard("k"), Ok(1));
}

#[test]
fn zrem_missing_returns_zero() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a")]);
   assert_eq!(s.zrem("k", &["z"]), Ok(0));
}

#[test]
fn zscore_existing() {
   let s = store();
   zadd_simple(&s, "k", &[(std::f64::consts::PI, "pi")]);
   let score = s.zscore("k", "pi").unwrap().unwrap();
   assert!((score - std::f64::consts::PI).abs() < 0.001);
}

#[test]
fn zscore_missing_member() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a")]);
   assert_eq!(s.zscore("k", "z"), Ok(None));
}

#[test]
fn zscore_missing_key() {
   let s = store();
   assert_eq!(s.zscore("k", "a"), Ok(None));
}

#[test]
fn zmscore_mixed() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b")]);
   let scores = s.zmscore("k", &["a", "z", "b"]).unwrap();
   assert_eq!(scores[0], Some(1.0));
   assert_eq!(scores[1], None);
   assert_eq!(scores[2], Some(2.0));
}

#[test]
fn zmscore_to_buf_matches_zmscore() {
   let s = store();
   zadd_simple(&s, "k", &[(1.5, "a"), (2.5, "b")]);
   let mut out = Vec::new();
   s.zmscore_to_buf("k", &["a", "z", "b"], &mut out).unwrap();
   assert_eq!(out, b"*3\r\n$3\r\n1.5\r\n$-1\r\n$3\r\n2.5\r\n");

   let mut out = Vec::new();
   s.zmscore_to_buf("nope", &["a"], &mut out).unwrap();
   assert_eq!(out, b"*1\r\n$-1\r\n");
}

#[test]
fn zmscore_to_buf_wrongtype_errors_without_leaking_bytes() {
   let s = store();
   s.set_string("strk", "x", 0);
   let mut out = Vec::new();
   assert_eq!(s.zmscore_to_buf("strk", &["a"], &mut out), Err("WRONGTYPE"));
   assert!(out.is_empty());
}

#[test]
fn zrank_ascending() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
   assert_eq!(s.zrank("k", "a"), Ok(Some(0)));
   assert_eq!(s.zrank("k", "b"), Ok(Some(1)));
   assert_eq!(s.zrank("k", "c"), Ok(Some(2)));
}

#[test]
fn zrank_missing() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a")]);
   assert_eq!(s.zrank("k", "z"), Ok(None));
}

#[test]
fn zrevrank_descending() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
   assert_eq!(s.zrevrank("k", "c"), Ok(Some(0)));
   assert_eq!(s.zrevrank("k", "a"), Ok(Some(2)));
}

#[test]
fn zcard_empty() {
   let s = store();
   assert_eq!(s.zcard("k"), Ok(0));
}

#[test]
fn zcount_range() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b"), (3.0, "c"), (4.0, "d")]);
   assert_eq!(s.zcount("k", 2.0, 3.0), Ok(2));
}

#[test]
fn zcount_all() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
   assert_eq!(s.zcount("k", f64::NEG_INFINITY, f64::INFINITY), Ok(3));
}

#[test]
fn zincrby_existing() {
   let s = store();
   zadd_simple(&s, "k", &[(5.0, "a")]);
   assert_eq!(s.zincrby("k", 3.0, "a"), Ok(8.0));
}

#[test]
fn zincrby_creates_member() {
   let s = store();
   assert_eq!(s.zincrby("k", 7.0, "a"), Ok(7.0));
   assert_eq!(s.zscore("k", "a"), Ok(Some(7.0)));
}

#[test]
fn zrange_by_rank() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
   let items = s.zrange("k", 0, -1, false).unwrap();
   let members: Vec<&str> = items.iter().map(|(m, _)| m.as_str()).collect();
   assert_eq!(members, vec!["a", "b", "c"]);
}

#[test]
fn zrange_subset() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b"), (3.0, "c"), (4.0, "d")]);
   let items = s.zrange("k", 1, 2, false).unwrap();
   let members: Vec<&str> = items.iter().map(|(m, _)| m.as_str()).collect();
   assert_eq!(members, vec!["b", "c"]);
}

#[test]
fn zrange_out_of_range_and_empty_buf() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
   assert!(s.zrange("k", 5, 10, false).unwrap().is_empty());
   assert!(s.zrange("k", -10, -5, false).unwrap().is_empty());
   assert!(s.zrange("k", 2, 1, false).unwrap().is_empty());
   assert!(s.zrevrange("k", 5, 10).unwrap().is_empty());
   assert!(s.zrevrange("k", -10, -5).unwrap().is_empty());
   assert_eq!(
      s.zrange("k", -10, 1, false)
         .unwrap()
         .into_iter()
         .map(|(m, _)| m)
         .collect::<Vec<_>>(),
      vec!["a", "b"]
   );
   assert_eq!(
      s.zrange("k", 1, 100, false)
         .unwrap()
         .into_iter()
         .map(|(m, _)| m)
         .collect::<Vec<_>>(),
      vec!["b", "c"]
   );

   for (args, name) in [
      (["ZRANGE", "missing", "0", "-1"], "missing"),
      (["ZRANGE", "k", "5", "10"], "start_gt_len"),
      (["ZRANGE", "k", "-10", "-5"], "stop_before_start"),
      (["ZRANGE", "k", "2", "1"], "inverted"),
   ] {
      let mut out = Vec::new();
      fyro_db::commands::zset::zrange(&args, &s, &mut out);
      assert_eq!(
         out,
         b"*0\r\n",
         "{name}: {:?}",
         String::from_utf8_lossy(&out)
      );
   }

   let mut rev_out = Vec::new();
   fyro_db::commands::zset::zrevrange(&["ZREVRANGE", "k", "5", "10"], &s, &mut rev_out);
   assert_eq!(rev_out, b"*0\r\n");

   assert!(s.zincrby("k", f64::NAN, "a").is_err());
}

#[test]
fn zrevrange_by_rank() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
   let items = s.zrevrange("k", 0, -1).unwrap();
   let members: Vec<&str> = items.iter().map(|(m, _)| m.as_str()).collect();
   assert_eq!(members, vec!["c", "b", "a"]);
}

#[test]
fn zrangebyscore_range() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b"), (3.0, "c"), (4.0, "d")]);
   let items = s.zrangebyscore("k", 2.0, 3.0, 0, 0).unwrap();
   let members: Vec<&str> = items.iter().map(|(m, _)| m.as_str()).collect();
   assert_eq!(members, vec!["b", "c"]);
}

#[test]
fn zrangebyscore_with_limit() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b"), (3.0, "c"), (4.0, "d")]);
   let items = s.zrangebyscore("k", 1.0, 4.0, 1, 2).unwrap();
   let members: Vec<&str> = items.iter().map(|(m, _)| m.as_str()).collect();
   assert_eq!(members, vec!["b", "c"]);
}

#[test]
fn zrevrangebyscore_range() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b"), (3.0, "c"), (4.0, "d")]);
   let items = s.zrevrangebyscore("k", 3.0, 1.0, 0, 0).unwrap();
   let members: Vec<&str> = items.iter().map(|(m, _)| m.as_str()).collect();
   assert_eq!(members, vec!["c", "b", "a"]);
}

#[test]
fn zpopmin_pops_lowest() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
   let items = s.zpopmin("k", 2).unwrap();
   assert_eq!(items.len(), 2);
   assert_eq!(items[0].0, "a");
   assert_eq!(items[1].0, "b");
   assert_eq!(s.zcard("k"), Ok(1));
}

#[test]
fn zpopmax_pops_highest() {
   let s = store();
   zadd_simple(&s, "k", &[(1.0, "a"), (2.0, "b"), (3.0, "c")]);
   let items = s.zpopmax("k", 2).unwrap();
   assert_eq!(items.len(), 2);
   assert_eq!(items[0].0, "c");
   assert_eq!(items[1].0, "b");
   assert_eq!(s.zcard("k"), Ok(1));
}

#[test]
fn zpopmin_empty_returns_empty() {
   let s = store();
   assert_eq!(s.zpopmin("k", 1), Ok(vec![]));
}

#[test]
fn zunionstore_combines() {
   let s = store();
   zadd_simple(&s, "a", &[(1.0, "x"), (2.0, "y")]);
   zadd_simple(&s, "b", &[(3.0, "y"), (4.0, "z")]);
   let count = s
      .zunionstore("dst", &["a", "b"], &[], ZAggregate::Sum)
      .unwrap();
   assert_eq!(count, 3);
   assert_eq!(s.zscore("dst", "x"), Ok(Some(1.0)));
   assert_eq!(s.zscore("dst", "y"), Ok(Some(5.0)));
   assert_eq!(s.zscore("dst", "z"), Ok(Some(4.0)));
}

#[test]
fn zinterstore_intersects() {
   let s = store();
   zadd_simple(&s, "a", &[(1.0, "x"), (2.0, "y"), (3.0, "z")]);
   zadd_simple(&s, "b", &[(10.0, "y"), (20.0, "z")]);
   let count = s
      .zinterstore("dst", &["a", "b"], &[], ZAggregate::Sum)
      .unwrap();
   assert_eq!(count, 2);
   assert_eq!(s.zscore("dst", "y"), Ok(Some(12.0)));
   assert_eq!(s.zscore("dst", "z"), Ok(Some(23.0)));
}

#[test]
fn zinterstore_with_weights() {
   let s = store();
   zadd_simple(&s, "a", &[(1.0, "x")]);
   zadd_simple(&s, "b", &[(2.0, "x")]);
   let count = s
      .zinterstore("dst", &["a", "b"], &[2.0, 3.0], ZAggregate::Sum)
      .unwrap();
   assert_eq!(count, 1);
   assert_eq!(s.zscore("dst", "x"), Ok(Some(8.0)));
}

#[test]
fn zunionstore_aggregate_min() {
   let s = store();
   zadd_simple(&s, "a", &[(5.0, "x")]);
   zadd_simple(&s, "b", &[(3.0, "x")]);
   s.zunionstore("dst", &["a", "b"], &[], ZAggregate::Min)
      .unwrap();
   assert_eq!(s.zscore("dst", "x"), Ok(Some(3.0)));
}

#[test]
fn zunionstore_aggregate_max() {
   let s = store();
   zadd_simple(&s, "a", &[(5.0, "x")]);
   zadd_simple(&s, "b", &[(3.0, "x")]);
   s.zunionstore("dst", &["a", "b"], &[], ZAggregate::Max)
      .unwrap();
   assert_eq!(s.zscore("dst", "x"), Ok(Some(5.0)));
}

#[test]
fn zadd_wrong_type() {
   let s = store();
   set_str(&s, "k", "val");
   let m = vec![(1.0, "a")];
   assert_eq!(s.zadd("k", &m, ZAddOptions::default()), Err("WRONGTYPE"));
}

#[test]
fn zrem_wrong_type() {
   let s = store();
   set_str(&s, "k", "val");
   assert_eq!(s.zrem("k", &["a"]), Err("WRONGTYPE"));
}

#[test]
fn zscore_wrong_type() {
   let s = store();
   set_str(&s, "k", "val");
   assert_eq!(s.zscore("k", "a"), Err("WRONGTYPE"));
}

#[test]
fn zcard_wrong_type() {
   let s = store();
   set_str(&s, "k", "val");
   assert_eq!(s.zcard("k"), Err("WRONGTYPE"));
}

#[test]
fn zrange_bad_option_returns_syntax_error_before_wrongtype() {
   let s = store();
   set_str(&s, "strk", "val");
   zadd_simple(&s, "zk", &[(1.0, "a"), (2.0, "b")]);
   let run = |parts: &[&str]| {
      let mut out = Vec::new();
      fyro_db::commands::execute(parts, &s, &mut out);
      String::from_utf8(out).unwrap()
   };

   assert_eq!(
      run(&["ZRANGE", "strk", "0", "1", "BADOPT"]),
      "-ERR syntax error\r\n"
   );
   assert_eq!(
      run(&["ZRANGE", "strk", "bad", "1", "BADOPT"]),
      "-ERR syntax error\r\n"
   );
   assert_eq!(
      run(&["ZRANGE", "missing", "0", "1", "BADOPT"]),
      "-ERR syntax error\r\n"
   );
   assert_eq!(
      run(&["ZRANGE", "zk", "0", "1", "BADOPT"]),
      "-ERR syntax error\r\n"
   );
   assert_eq!(
      run(&["ZRANGE", "strk", "0", "1", "WITHSCORES", "BADOPT"]),
      "-ERR syntax error\r\n"
   );
   assert_eq!(
      run(&["ZRANGE", "strk", "0", "1", "WITHSCORES"]),
      "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
   );
   assert_eq!(
      run(&["ZRANGE", "zk", "0", "1", "WITHSCORES"]),
      "*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n"
   );
}

fn reply(s: &std::sync::Arc<fyro_db::storage::store::Store>, command: &str) -> String {
   let parts: Vec<&str> = command.split(' ').collect();
   let mut out = Vec::new();
   fyro_db::commands::execute(&parts, s, &mut out);
   String::from_utf8(out).unwrap()
}

#[test]
fn an_exclusive_score_bound_leaves_out_scores_of_any_size() {
   let s = store();
   reply(
      &s,
      "ZADD t 1766390000123 a 1766390000124 b 1766390000125 c -5 d 1e300 e inf f",
   );
   for (range, count) in [
      ("(1766390000123 (1766390000125", 1),
      ("1766390000123 (1766390000125", 2),
      ("(1766390000123 1766390000125", 2),
      ("(-5 (1e300", 3),
      ("(1e300 +inf", 1),
      ("(1e300 (inf", 0),
      ("(inf +inf", 0),
      ("-inf (-inf", 0),
      ("-inf (-5", 0),
   ] {
      assert_eq!(
         reply(&s, &format!("ZCOUNT t {range}")),
         format!(":{count}\r\n"),
         "{range}"
      );
   }
   for bad in ["x 1", "1 x", "(x 1", "nan 1", "( 1"] {
      for command in ["ZCOUNT", "ZRANGEBYSCORE", "ZREMRANGEBYSCORE"] {
         let got = reply(&s, &format!("{command} t {bad}"));
         assert_eq!(got, "-ERR min or max is not a float\r\n", "{command} {bad}");
      }
   }
   assert_eq!(
      reply(&s, "ZREMRANGEBYSCORE t -inf (1766390000124"),
      ":2\r\n"
   );
   assert_eq!(reply(&s, "ZREMRANGEBYSCORE t (1766390000125 inf"), ":2\r\n");
   assert_eq!(s.zcard("t").unwrap(), 2);
   assert_eq!(reply(&s, "ZREMRANGEBYSCORE t 0 inf"), ":2\r\n");
   assert_eq!(reply(&s, "EXISTS t"), ":0\r\n");

   let mut add = String::from("ZADD rank");
   for i in 0..20 {
      add.push_str(&format!(" {i} m{i}"));
   }
   assert_eq!(reply(&s, &add), ":20\r\n");
   assert_eq!(reply(&s, "ZREMRANGEBYSCORE rank 5 9"), ":5\r\n");

   let expected = (0..20)
      .filter(|i| !(5..10).contains(i))
      .fold(String::from("*15\r\n"), |mut response, i| {
         let member = format!("m{i}");
         response.push_str(&format!("${}\r\n{member}\r\n", member.len()));
         response
      });
   assert_eq!(reply(&s, "ZRANGE rank 0 -1"), expected);
}

#[test]
fn lex_bounds_tell_the_signs_from_members_of_the_same_name() {
   let s = store();
   let fill = "ZADD l 0 a 0 b 0 c 0 + 0 - 0 aa";
   reply(&s, fill);
   for (range, count) in [
      ("- +", 6),
      ("+ -", 0),
      ("- -", 0),
      ("+ +", 0),
      ("- [+", 1),
      ("- (+", 0),
      ("(+ +", 5),
      ("[a (b", 2),
      ("(a [b", 2),
   ] {
      reply(&s, fill);
      let want = format!(":{count}\r\n");
      assert_eq!(reply(&s, &format!("ZLEXCOUNT l {range}")), want, "{range}");
      assert_eq!(
         reply(&s, &format!("ZREMRANGEBYLEX l {range}")),
         want,
         "{range}"
      );
   }
   assert!(reply(&s, "ZREMRANGEBYLEX l a b").starts_with("-ERR min or max not valid"));
}

#[test]
fn a_negative_limit_has_no_end_and_zero_gives_nothing() {
   let s = store();
   reply(&s, "ZADD z 1 a 2 b 3 c");
   let all = "*2\r\n$1\r\nb\r\n$1\r\nc\r\n";
   assert_eq!(reply(&s, "ZRANGEBYSCORE z 1 3 LIMIT 1 -1"), all);
   assert_eq!(reply(&s, "ZRANGEBYSCORE z 1 3 LIMIT 0 0"), "*0\r\n");
   assert_eq!(reply(&s, "ZRANGEBYSCORE z 1 3 LIMIT -1 2"), "*0\r\n");
   assert_eq!(reply(&s, "ZRANGEBYLEX z - + LIMIT 0 0"), "*0\r\n");
}
