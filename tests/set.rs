mod common;
use common::*;

#[test]
fn integer_set_preserves_canonical_string_semantics() {
   let s = store();
   assert_eq!(s.sadd("ints", &["1", "2", "-3", "01"]), Ok(4));
   assert_eq!(s.sismember("ints", "1"), Ok(true));
   assert_eq!(s.sismember("ints", "01"), Ok(true));
   assert_eq!(s.sismember("ints", "+1"), Ok(false));
   let mut members = s.smembers("ints").unwrap();
   members.sort();
   assert_eq!(members, vec!["-3", "01", "1", "2"]);
}

#[test]
fn sadd_creates_set() {
   let s = store();
   assert_eq!(s.sadd("k", &["a", "b", "c"]), Ok(3));
   assert_eq!(s.scard("k"), Ok(3));
}

#[test]
fn sadd_ignores_duplicates() {
   let s = store();
   assert_eq!(s.sadd("k", &["a", "b"]), Ok(2));
   assert_eq!(s.sadd("k", &["b", "c"]), Ok(1));
   assert_eq!(s.scard("k"), Ok(3));
}

#[test]
fn srem_removes_members() {
   let s = store();
   s.sadd("k", &["a", "b", "c"]).unwrap();
   assert_eq!(s.srem("k", &["a", "c"]), Ok(2));
   assert_eq!(s.scard("k"), Ok(1));
}

#[test]
fn srem_missing_members_returns_zero() {
   let s = store();
   s.sadd("k", &["a"]).unwrap();
   assert_eq!(s.srem("k", &["z"]), Ok(0));
}

#[test]
fn srem_missing_key_returns_zero() {
   let s = store();
   assert_eq!(s.srem("k", &["a"]), Ok(0));
}

#[test]
fn sismember_true() {
   let s = store();
   s.sadd("k", &["a", "b"]).unwrap();
   assert_eq!(s.sismember("k", "a"), Ok(true));
}

#[test]
fn sismember_false() {
   let s = store();
   s.sadd("k", &["a"]).unwrap();
   assert_eq!(s.sismember("k", "z"), Ok(false));
}

#[test]
fn sismember_missing_key() {
   let s = store();
   assert_eq!(s.sismember("k", "a"), Ok(false));
}

#[test]
fn smismember_mixed() {
   let s = store();
   s.sadd("k", &["a", "b"]).unwrap();
   assert_eq!(
      s.smismember("k", &["a", "z", "b"]),
      Ok(vec![true, false, true])
   );
}

#[test]
fn smismember_to_buf_matches_smismember() {
   let s = store();
   s.sadd("k", &["a", "b"]).unwrap();
   let mut out = Vec::new();
   s.smismember_to_buf("k", &["a", "z", "b"], &mut out)
      .unwrap();
   assert_eq!(out, b"*3\r\n:1\r\n:0\r\n:1\r\n");

   let mut out = Vec::new();
   s.smismember_to_buf("nope", &["a", "b"], &mut out).unwrap();
   assert_eq!(out, b"*2\r\n:0\r\n:0\r\n");
}

#[test]
fn smismember_to_buf_wrongtype_errors_without_leaking_bytes() {
   let s = store();
   s.set_string("strk", "x", 0);
   let mut out = Vec::new();
   assert_eq!(
      s.smismember_to_buf("strk", &["a"], &mut out),
      Err("WRONGTYPE")
   );
   assert!(out.is_empty());
}

#[test]
fn smembers_returns_all() {
   let s = store();
   s.sadd("k", &["a", "b", "c"]).unwrap();
   let mut members = s.smembers("k").unwrap();
   members.sort();
   assert_eq!(members, vec!["a", "b", "c"]);
}

#[test]
fn smembers_missing_key_empty() {
   let s = store();
   assert_eq!(s.smembers("k"), Ok(vec![]));
}

#[test]
fn scard_empty() {
   let s = store();
   assert_eq!(s.scard("k"), Ok(0));
}

#[test]
fn spop_removes_member() {
   let s = store();
   s.sadd("k", &["a"]).unwrap();
   let popped = s.spop("k", 1).unwrap();
   assert_eq!(popped, vec!["a"]);
   assert_eq!(s.scard("k"), Ok(0));
}

#[test]
fn spop_empty_returns_empty() {
   let s = store();
   assert_eq!(s.spop("k", 1), Ok(vec![]));
}

#[test]
fn srandmember_returns_member() {
   let s = store();
   s.sadd("k", &["a", "b", "c"]).unwrap();
   let r = s.srandmember("k", 1).unwrap();
   assert_eq!(r.len(), 1);
   assert!(["a", "b", "c"].contains(&r[0].as_str()));
}

#[test]
fn srandmember_negative_allows_duplicates() {
   let s = store();
   s.sadd("k", &["a"]).unwrap();
   let r = s.srandmember("k", -5).unwrap();
   assert_eq!(r.len(), 5);
   assert!(r.iter().all(|m| m == "a"));
}

#[test]
fn smove_moves_member() {
   let s = store();
   s.sadd("src", &["a", "b"]).unwrap();
   assert_eq!(s.smove("src", "dst", "a"), Ok(true));
   assert_eq!(s.sismember("src", "a"), Ok(false));
   assert_eq!(s.sismember("dst", "a"), Ok(true));
}

#[test]
fn smove_nonexistent_member_returns_false() {
   let s = store();
   s.sadd("src", &["a"]).unwrap();
   assert_eq!(s.smove("src", "dst", "z"), Ok(false));
}

#[test]
fn sunion_combines_sets() {
   let s = store();
   s.sadd("a", &["1", "2"]).unwrap();
   s.sadd("b", &["2", "3"]).unwrap();
   let mut result = s.sunion(&["a", "b"]).unwrap();
   result.sort();
   assert_eq!(result, vec!["1", "2", "3"]);
}

#[test]
fn sinter_finds_common() {
   let s = store();
   s.sadd("a", &["1", "2", "3"]).unwrap();
   s.sadd("b", &["2", "3", "4"]).unwrap();
   let mut result = s.sinter(&["a", "b"]).unwrap();
   result.sort();
   assert_eq!(result, vec!["2", "3"]);
}

#[test]
fn sinter_empty_on_disjoint() {
   let s = store();
   s.sadd("a", &["1", "2"]).unwrap();
   s.sadd("b", &["3", "4"]).unwrap();
   assert_eq!(s.sinter(&["a", "b"]), Ok(vec![]));
}

#[test]
fn sdiff_subtracts() {
   let s = store();
   s.sadd("a", &["1", "2", "3"]).unwrap();
   s.sadd("b", &["2", "4"]).unwrap();
   let mut result = s.sdiff(&["a", "b"]).unwrap();
   result.sort();
   assert_eq!(result, vec!["1", "3"]);
}

#[test]
fn sunionstore_stores_result() {
   let s = store();
   s.sadd("a", &["1", "2"]).unwrap();
   s.sadd("b", &["3"]).unwrap();
   assert_eq!(s.sunionstore("dst", &["a", "b"]), Ok(3));
   assert_eq!(s.scard("dst"), Ok(3));
}

#[test]
fn sinterstore_stores_result() {
   let s = store();
   s.sadd("a", &["1", "2"]).unwrap();
   s.sadd("b", &["2", "3"]).unwrap();
   assert_eq!(s.sinterstore("dst", &["a", "b"]), Ok(1));
}

#[test]
fn sdiffstore_stores_result() {
   let s = store();
   s.sadd("a", &["1", "2", "3"]).unwrap();
   s.sadd("b", &["2"]).unwrap();
   assert_eq!(s.sdiffstore("dst", &["a", "b"]), Ok(2));
}

#[test]
fn sintercard_with_limit() {
   let s = store();
   s.sadd("a", &["1", "2", "3"]).unwrap();
   s.sadd("b", &["1", "2", "3"]).unwrap();
   assert_eq!(s.sintercard(&["a", "b"], 2), Ok(2));
}

#[test]
fn sintercard_without_limit() {
   let s = store();
   s.sadd("a", &["1", "2", "3"]).unwrap();
   s.sadd("b", &["1", "2", "3"]).unwrap();
   assert_eq!(s.sintercard(&["a", "b"], 0), Ok(3));
}

#[test]
fn sadd_wrong_type() {
   let s = store();
   set_str(&s, "k", "val");
   assert_eq!(s.sadd("k", &["a"]), Err("WRONGTYPE"));
}

#[test]
fn srem_wrong_type() {
   let s = store();
   set_str(&s, "k", "val");
   assert_eq!(s.srem("k", &["a"]), Err("WRONGTYPE"));
}

#[test]
fn sismember_wrong_type() {
   let s = store();
   set_str(&s, "k", "val");
   assert_eq!(s.sismember("k", "a"), Err("WRONGTYPE"));
}

#[test]
fn intset_insert_orders_produce_identical_members_and_scard() {
   let s = store();
   let n = 3_000usize;
   let mut expected: Vec<String> = (0..n).map(|i| i.to_string()).collect();
   expected.sort();

   for i in 0..n {
      assert_eq!(s.sadd("asc", &[&i.to_string()]), Ok(1));
   }
   for i in (0..n).rev() {
      assert_eq!(s.sadd("desc", &[&i.to_string()]), Ok(1));
   }
   let mut perm: Vec<usize> = (0..n).collect();
   let mut seed = 0x9e37_79b9_7f4a_7c15u64;
   for i in (1..perm.len()).rev() {
      seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
      perm.swap(i, (seed as usize) % (i + 1));
   }
   for &i in &perm {
      assert_eq!(s.sadd("rand", &[&i.to_string()]), Ok(1));
   }
   for i in 0..(n / 2) {
      assert_eq!(s.sadd("mixed", &[&(i * 2).to_string()]), Ok(1));
   }
   for i in (0..(n / 2)).rev() {
      assert_eq!(s.sadd("mixed", &[&(i * 2 + 1).to_string()]), Ok(1));
   }

   for key in ["asc", "desc", "rand", "mixed"] {
      assert_eq!(s.scard(key), Ok(n));
      let mut got = s.smembers(key).unwrap();
      got.sort();
      assert_eq!(got, expected, "mismatch for {key}");
   }
}

#[test]
fn intset_60k_snapshot_roundtrip_spop_srandmember_sscan() {
   let path = format!("/tmp/fyrodb_test_intset60k_{}.rdb", std::process::id());
   let _ = std::fs::remove_file(&path);
   let s = store();
   let members: Vec<String> = (0..60_000).map(|i| i.to_string()).collect();
   let refs: Vec<&str> = members.iter().map(String::as_str).collect();
   for chunk in refs.chunks(500) {
      assert_eq!(s.sadd("bigints", chunk), Ok(chunk.len()));
   }
   assert_eq!(s.scard("bigints"), Ok(60_000));

   fyro_db::storage::rdb::save(&s, &path).unwrap();
   let loaded = store();
   assert_eq!(fyro_db::storage::rdb::load(&loaded, &path).unwrap(), 1);
   let _ = std::fs::remove_file(&path);

   assert_eq!(loaded.scard("bigints"), Ok(60_000));
   assert_eq!(loaded.sismember("bigints", "0"), Ok(true));
   assert_eq!(loaded.sismember("bigints", "59999"), Ok(true));
   assert_eq!(loaded.sismember("bigints", "60000"), Ok(false));

   let rand_pos = loaded.srandmember("bigints", 10).unwrap();
   assert_eq!(rand_pos.len(), 10);
   for m in &rand_pos {
      assert_eq!(loaded.sismember("bigints", m), Ok(true));
   }
   let rand_neg = loaded.srandmember("bigints", -10).unwrap();
   assert_eq!(rand_neg.len(), 10);

   let mut out = Vec::new();
   fyro_db::commands::execute(
      &["SSCAN", "bigints", "0", "MATCH", "5999*"],
      &loaded,
      &mut out,
   );
   let resp = String::from_utf8_lossy(&out);
   assert!(resp.starts_with("*2\r\n$1\r\n0\r\n*11\r\n"), "{resp}");
   assert!(resp.contains("\r\n5999\r\n"), "missing 5999");
   for i in 59990..60000 {
      assert!(resp.contains(&format!("\r\n{i}\r\n")), "missing {i}");
   }
   out.clear();
   fyro_db::commands::execute(
      &["SSCAN", "bigints", "0", "COUNT", "70000"],
      &loaded,
      &mut out,
   );
   let full = String::from_utf8_lossy(&out);
   assert!(full.starts_with("*2\r\n$1\r\n0\r\n*60000\r\n"));

   let popped = loaded.spop("bigints", 5).unwrap();
   assert_eq!(popped.len(), 5);
   assert_eq!(loaded.scard("bigints"), Ok(59_995));
   for p in &popped {
      assert_eq!(loaded.sismember("bigints", p), Ok(false));
   }
   assert_eq!(loaded.srem("bigints", &["30000"]), Ok(1));
   assert_eq!(loaded.scard("bigints"), Ok(59_994));
}

#[test]
fn spop_integer_and_small_text_sets_are_random() {
   let s = store();
   let ints: Vec<String> = (0..100).map(|i| i.to_string()).collect();
   let int_refs: Vec<&str> = ints.iter().map(String::as_str).collect();
   let mut popped_ints = std::collections::HashSet::new();
   for _ in 0..40 {
      s.sadd("ints", &int_refs).unwrap();
      let mut out = s.spop("ints", 1).unwrap();
      assert_eq!(out.len(), 1);
      popped_ints.insert(out.pop().unwrap());
   }
   assert!(
      popped_ints.len() > 1,
      "integer set SPOP returned the same member every time: {popped_ints:?}"
   );

   let texts: Vec<String> = (0..100).map(|i| format!("m{i:02}")).collect();
   let text_refs: Vec<&str> = texts.iter().map(String::as_str).collect();
   let mut popped_texts = std::collections::HashSet::new();
   for _ in 0..40 {
      s.sadd("texts", &text_refs).unwrap();
      let mut out = s.spop("texts", 1).unwrap();
      assert_eq!(out.len(), 1);
      popped_texts.insert(out.pop().unwrap());
   }
   assert!(
      popped_texts.len() > 1,
      "small text set SPOP returned the same member every time: {popped_texts:?}"
   );

   // Popping a batch from a fresh small set also preserves sorted invariants and randomness.
   let mut first_batches = std::collections::HashSet::new();
   for i in 0..20 {
      let key = format!("batch_{i}");
      s.sadd(&key, &text_refs).unwrap();
      let batch = s.spop(&key, 5).unwrap();
      assert_eq!(batch.len(), 5);
      for m in &batch {
         assert_eq!(s.sismember(&key, m), Ok(false));
      }
      assert_eq!(s.scard(&key), Ok(95));
      first_batches.insert(batch);
   }
   assert!(first_batches.len() > 1);
}

#[test]
fn union_store_reads_all_sources_before_replacing_destination() {
   let s = store();
   s.sadd("a", &["1", "2", "x"]).unwrap();
   s.sadd("b", &["2", "3", "x"]).unwrap();
   set_str(&s, "str", "text");
   assert_eq!(s.sunionstore("a", &["a", "str"]), Err("WRONGTYPE"));
   assert_eq!(s.scard("a"), Ok(3));
   assert_eq!(s.sunionstore("a", &["a", "b", "a"]), Ok(4));
   assert_eq!(s.sunionstore("a", &["missing"]), Ok(0));
   assert!(!s.exists("a"));
}
