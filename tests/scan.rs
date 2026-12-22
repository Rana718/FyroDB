mod common;
use common::*;

#[test]
fn scan_empty_store() {
   let s = store();
   let (cursor, keys) = s.scan(0, None, 10);
   assert_eq!(cursor, 0);
   assert!(keys.is_empty());
}

#[test]
fn scan_returns_all_keys_cursor_zero_at_end() {
   let s = store();
   for i in 0..5 {
      set_str(&s, &format!("k{}", i), "v");
   }
   let (cursor, keys) = s.scan(0, None, 10);
   assert_eq!(cursor, 0);
   assert_eq!(keys.len(), 5);
}

#[test]
fn scan_paginates_with_count() {
   let s = store();
   for i in 0..10 {
      set_str(&s, &format!("k{:02}", i), "v");
   }

   let mut all = vec![];
   let mut cursor = 0;
   loop {
      let (next, keys) = s.scan(cursor, None, 3);
      all.extend(keys);
      cursor = next;
      if cursor == 0 {
         break;
      }
   }
   all.sort();
   assert_eq!(all.len(), 10);
   assert_eq!(all[0], "k00");
}

#[test]
fn scan_match_pattern() {
   let s = store();
   set_str(&s, "user:1", "a");
   set_str(&s, "user:2", "b");
   set_str(&s, "post:1", "c");

   // Use a large enough count to get all keys in one pass
   let (_, keys) = s.scan(0, Some("user:*"), 100);
   assert_eq!(keys.len(), 2);
   assert!(keys.iter().all(|k| k.starts_with("user:")));
}

#[test]
fn scan_returns_all_keys_unsorted() {
   let s = store();
   set_str(&s, "b", "2");
   set_str(&s, "a", "1");
   set_str(&s, "c", "3");
   let (_, mut keys) = s.scan(0, None, 10);
   keys.sort();
   assert_eq!(keys, vec!["a", "b", "c"]);
}

#[test]
fn test_hscan_sscan_zscan_framing() {
   let s = store();
   let mut out = Vec::new();

   // Empty key scans must produce cursor "0" and empty array "*2\r\n$1\r\n0\r\n*0\r\n"
   fyro_db::commands::execute(&["HSCAN", "empty_hash", "0"], &s, &mut out);
   assert_eq!(out, b"*2\r\n$1\r\n0\r\n*0\r\n");

   out.clear();
   fyro_db::commands::execute(&["SSCAN", "empty_set", "0"], &s, &mut out);
   assert_eq!(out, b"*2\r\n$1\r\n0\r\n*0\r\n");

   out.clear();
   fyro_db::commands::execute(&["ZSCAN", "empty_zset", "0"], &s, &mut out);
   assert_eq!(out, b"*2\r\n$1\r\n0\r\n*0\r\n");

   s.hset("h1", &[("f1", "v1"), ("f2", "v2")]).unwrap();
   out.clear();
   fyro_db::commands::execute(&["HSCAN", "h1", "0"], &s, &mut out);
   assert!(out.starts_with(b"*2\r\n$1\r\n0\r\n*4\r\n"));

   s.sadd("s1", &["item1", "item2"]).unwrap();
   out.clear();
   fyro_db::commands::execute(&["SSCAN", "s1", "0"], &s, &mut out);
   assert!(out.starts_with(b"*2\r\n$1\r\n0\r\n*2\r\n"));

   out.clear();
   fyro_db::commands::execute(&["ZADD", "z1", "10", "m1", "20", "m2"], &s, &mut out);
   out.clear();
   fyro_db::commands::execute(&["ZSCAN", "z1", "0"], &s, &mut out);
   assert!(out.starts_with(b"*2\r\n$1\r\n0\r\n*4\r\n"));
}

#[test]
fn test_hscan_sscan_zscan_match_pattern() {
   let s = store();
   let mut out = Vec::new();

   // HSCAN with MATCH
   s.hset(
      "user:profile",
      &[("name", "Alice"), ("age", "30"), ("nickname", "Ali")],
   )
   .unwrap();
   fyro_db::commands::execute(&["HSCAN", "user:profile", "0", "MATCH", "n*"], &s, &mut out);
   let resp = String::from_utf8_lossy(&out);
   assert!(resp.contains("name"));
   assert!(resp.contains("nickname"));
   assert!(!resp.contains("age"));

   // SSCAN with MATCH
   out.clear();
   s.sadd("tags", &["rust", "ruby", "python", "golang"])
      .unwrap();
   fyro_db::commands::execute(&["SSCAN", "tags", "0", "MATCH", "r*"], &s, &mut out);
   let resp = String::from_utf8_lossy(&out);
   assert!(resp.contains("rust"));
   assert!(resp.contains("ruby"));
   assert!(!resp.contains("python"));
   assert!(!resp.contains("golang"));

   // ZSCAN with MATCH
   out.clear();
   fyro_db::commands::execute(
      &[
         "ZADD",
         "leaderboard",
         "100",
         "team_alpha",
         "200",
         "team_beta",
         "300",
         "solo_gamma",
      ],
      &s,
      &mut out,
   );
   out.clear();
   fyro_db::commands::execute(
      &["ZSCAN", "leaderboard", "0", "MATCH", "team_*"],
      &s,
      &mut out,
   );
   let resp = String::from_utf8_lossy(&out);
   assert!(resp.contains("team_alpha"));
   assert!(resp.contains("team_beta"));
   assert!(!resp.contains("solo_gamma"));
}

#[test]
fn test_scan_expired_keys_skipped() {
   let s = store();
   // Insert live key and expired key (deadline in past)
   s.set_string("live_key", "valid", 0);
   s.set_string("expired_key", "stale", 1); // expired long ago

   let (_, keys) = s.scan(0, None, 100);
   assert!(keys.contains(&"live_key".to_string()));
   assert!(!keys.contains(&"expired_key".to_string()));
}

#[test]
fn test_match_character_classes_across_keys_and_scans() {
   let s = store();
   let mut out = Vec::new();
   for k in [
      "apple", "banana", "cherry", "date", "-dash", "[bracket", "a-b",
   ] {
      s.set_string(k, "1", 0);
   }

   let run_keys = |pat: &str| -> Vec<String> {
      let mut out = Vec::new();
      fyro_db::commands::execute(&["KEYS", pat], &s, &mut out);
      let text = String::from_utf8(out).unwrap();
      let mut items: Vec<String> = text
         .split("\r\n")
         .skip(1)
         .enumerate()
         .filter(|(i, _)| i % 2 == 1)
         .map(|(_, v)| v.to_string())
         .collect();
      items.sort();
      items
   };

   assert_eq!(run_keys("[ab]*"), vec!["a-b", "apple", "banana"]);
   assert_eq!(
      run_keys("[^ab]*"),
      vec!["-dash", "[bracket", "cherry", "date"]
   );
   assert_eq!(run_keys("[a-c]*"), vec!["a-b", "apple", "banana", "cherry"]);
   assert_eq!(run_keys("[c-a]*"), vec!["a-b", "apple", "banana", "cherry"]);
   assert_eq!(run_keys("[!ab]*"), vec!["a-b", "apple", "banana"]);
   assert_eq!(run_keys("[-a]*"), vec!["-dash", "a-b", "apple"]);
   assert_eq!(run_keys(r"\[*"), vec!["[bracket"]);
   assert_eq!(run_keys("*[ye]"), vec!["apple", "cherry", "date"]);
   assert_eq!(run_keys("[]a]*"), Vec::<String>::new());

   out.clear();
   fyro_db::commands::execute(
      &["SCAN", "0", "MATCH", "[ab]*", "COUNT", "100"],
      &s,
      &mut out,
   );
   let scan_resp = String::from_utf8_lossy(&out);
   assert!(scan_resp.contains("apple"));
   assert!(scan_resp.contains("banana"));
   assert!(!scan_resp.contains("cherry"));

   s.hset("hm", &[("a1", "1"), ("b2", "2"), ("c3", "3")])
      .unwrap();
   out.clear();
   fyro_db::commands::execute(&["HSCAN", "hm", "0", "MATCH", "[ab]*"], &s, &mut out);
   let h_resp = String::from_utf8_lossy(&out);
   assert!(h_resp.contains("a1") && h_resp.contains("b2") && !h_resp.contains("c3"));

   s.sadd("sm", &["alpha", "beta", "gamma"]).unwrap();
   out.clear();
   fyro_db::commands::execute(&["SSCAN", "sm", "0", "MATCH", "[^ab]*"], &s, &mut out);
   let s_resp = String::from_utf8_lossy(&out);
   assert!(s_resp.contains("gamma") && !s_resp.contains("alpha") && !s_resp.contains("beta"));

   s.sadd("is", &["10", "20", "35"]).unwrap();
   out.clear();
   fyro_db::commands::execute(&["SSCAN", "is", "0", "MATCH", "[1-2]*"], &s, &mut out);
   let is_resp = String::from_utf8_lossy(&out);
   assert!(is_resp.contains("10") && is_resp.contains("20") && !is_resp.contains("35"));

   fyro_db::commands::execute(
      &["ZADD", "zm", "1", "a1", "2", "b1", "3", "d1"],
      &s,
      &mut out,
   );
   out.clear();
   fyro_db::commands::execute(&["ZSCAN", "zm", "0", "MATCH", "[a-c]*"], &s, &mut out);
   let z_resp = String::from_utf8_lossy(&out);
   assert!(z_resp.contains("a1") && z_resp.contains("b1") && !z_resp.contains("d1"));
}

#[test]
fn test_hscan_missing_key_ignores_bad_count_like_valkey() {
   let s = store();
   let run = |parts: &[&str]| {
      let mut out = Vec::new();
      fyro_db::commands::execute(parts, &s, &mut out);
      String::from_utf8(out).unwrap()
   };

   assert_eq!(
      run(&["HSCAN", "missing", "0", "COUNT", "notanint"]),
      "*2\r\n$1\r\n0\r\n*0\r\n"
   );
   assert_eq!(
      run(&["HSCAN", "missing", "0", "COUNT", "-1"]),
      "*2\r\n$1\r\n0\r\n*0\r\n"
   );
   assert_eq!(
      run(&["HSCAN", "missing", "0", "BADOPT", "x"]),
      "*2\r\n$1\r\n0\r\n*0\r\n"
   );

   s.set_string("expired_h", "v", 1);
   assert_eq!(
      run(&["HSCAN", "expired_h", "0", "COUNT", "bad"]),
      "*2\r\n$1\r\n0\r\n*0\r\n"
   );

   s.set_string("strk", "v", 0);
   assert_eq!(
      run(&["HSCAN", "strk", "0", "COUNT", "bad"]),
      "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
   );
   assert!(run(&["HSCAN", "missing", "badcur"]).starts_with("-ERR "));

   s.hset("hk", &[("f", "1")]).unwrap();
   assert!(run(&["HSCAN", "hk", "0", "COUNT", "bad"]).starts_with("-ERR "));
}

#[test]
fn a_pattern_that_matches_nothing_does_bounded_work_and_still_ends() {
   let s = store();
   for i in 0..5_000 {
      s.set_string(&format!("key:{i}"), "v", 0);
   }
   s.set_string("needle", "v", 0);
   let (mut cursor, mut calls, mut found) = (0, 0, Vec::new());
   loop {
      let (next, keys) = s.scan(cursor, Some("need*"), 10);
      found.extend(keys);
      calls += 1;
      cursor = next;
      if cursor == 0 {
         break;
      }
      assert!(calls < 2_000, "the scan does not end");
   }
   assert_eq!(found, ["needle"]);
   assert!(calls > 5, "one call walked the keyspace: {calls}");
}
