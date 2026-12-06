//! Paged collection scans, random members and index-backed result pages.

use fyro_db::storage::store::Store;
use std::collections::BTreeSet;
use std::sync::Arc;

fn run(store: &Arc<Store>, parts: &[&str]) -> String {
   let mut out = Vec::new();
   fyro_db::commands::execute(parts, store, &mut out);
   String::from_utf8(out).unwrap()
}

fn store() -> Arc<Store> {
   Arc::new(Store::with_config(4, usize::MAX))
}

/// Cursor and bulk strings of a scan reply.
fn page(reply: &str) -> (String, Vec<String>) {
   let mut bulks = reply
      .split("\r\n")
      .skip(1)
      .filter(|l| !l.starts_with(['$', '*']));
   let cursor = bulks.next().unwrap().to_string();
   (
      cursor,
      bulks
         .filter(|l| !l.is_empty())
         .map(str::to_string)
         .collect(),
   )
}

fn scan_all(store: &Arc<Store>, command: &str, key: &str, extra: &[&str]) -> (Vec<String>, usize) {
   let (mut cursor, mut all, mut calls) = ("0".to_string(), Vec::new(), 0);
   loop {
      let mut parts = vec![command, key, &cursor];
      parts.extend(extra);
      let (next, items) = page(&run(store, &parts));
      all.extend(items);
      calls += 1;
      if next == "0" {
         return (all, calls);
      }
      cursor = next;
   }
}

#[test]
fn large_collections_are_scanned_in_pages() {
   let s = store();
   let names: Vec<String> = (0..5000).map(|i| format!("m{i}")).collect();
   for chunk in names.chunks(500) {
      let mut sadd = vec!["SADD", "set"];
      let mut hset = vec!["HSET", "hash"];
      let mut zadd = vec!["ZADD", "zset"];
      for n in chunk {
         sadd.push(n);
         hset.extend([n.as_str(), "v"]);
         zadd.extend(["1", n.as_str()]);
      }
      run(&s, &sadd);
      run(&s, &hset);
      run(&s, &zadd);
   }
   run(&s, &["HSET", "vol", "a", "1", "b", "2"]);
   for n in &names {
      run(&s, &["HSET", "vol", n, "v"]);
   }
   run(&s, &["HPEXPIRE", "vol", "1", "FIELDS", "1", "m7"]);
   std::thread::sleep(std::time::Duration::from_millis(5));
   let want: BTreeSet<&str> = names.iter().map(String::as_str).collect();
   for (command, key, width) in [
      ("SSCAN", "set", 1),
      ("HSCAN", "hash", 2),
      ("ZSCAN", "zset", 2),
   ] {
      let (items, calls) = scan_all(&s, command, key, &["COUNT", "100"]);
      assert_eq!(
         items.len(),
         5000 * width,
         "{command} yields each element once"
      );
      let got: BTreeSet<&str> = items.iter().step_by(width).map(String::as_str).collect();
      assert_eq!(got, want, "{command}");
      assert!(calls >= 50, "{command} took {calls} calls");
      let (some, _) = scan_all(&s, command, key, &["MATCH", "m12?", "COUNT", "300"]);
      assert_eq!(some.len(), 10 * width, "{command} MATCH");
   }
   let (items, _) = scan_all(&s, "HSCAN", "vol", &[]);
   let got: BTreeSet<&str> = items.iter().step_by(2).map(String::as_str).collect();
   assert_eq!(got.len(), 5001, "every live field and not the expired one");
   assert!(!got.contains("m7"));
   for (reply, what) in [
      (run(&s, &["HSCAN", "hash", "0", "COUNT"]), "missing value"),
      (
         run(&s, &["SSCAN", "set", "0", "NOPE", "1"]),
         "unknown option",
      ),
      (run(&s, &["ZSCAN", "zset", "x"]), "bad cursor"),
   ] {
      assert!(reply.starts_with("-ERR"), "{what}: {reply}");
   }
   // A cursor from before the table was rebuilt still finishes.
   let (cursor, _) = page(&run(&s, &["SSCAN", "set", "0", "COUNT", "10"]));
   for i in 0..20_000 {
      run(&s, &["SADD", "set", &format!("grow{i}")]);
   }
   let (next, rest) = page(&run(&s, &["SSCAN", "set", &cursor, "COUNT", "10"]));
   assert_eq!((next.as_str(), rest.len()), ("0", 25_000));
}

#[test]
fn random_members_are_distinct_and_cover_the_set() {
   let s = store();
   for i in 0..3000 {
      run(&s, &["SADD", "set", &format!("m{i}")]);
      run(&s, &["HSET", "hash", &format!("f{i}"), "v"]);
   }
   let bulks = |reply: String| -> Vec<String> {
      let lines = reply.split("\r\n").filter(|l| !l.is_empty());
      lines
         .filter(|l| !l.starts_with(['$', '*']))
         .map(str::to_string)
         .collect()
   };
   for (command, key) in [("SRANDMEMBER", "set"), ("HRANDFIELD", "hash")] {
      for count in ["1", "10", "999", "2500", "3000", "9999"] {
         let got = bulks(run(&s, &[command, key, count]));
         let want = count.parse::<usize>().unwrap().min(3000);
         assert_eq!(
            got.iter().collect::<BTreeSet<_>>().len(),
            want,
            "{command} {count}"
         );
         assert_eq!(got.len(), want);
      }
      assert_eq!(bulks(run(&s, &[command, key, "-50"])).len(), 50);
      let single: BTreeSet<_> = (0..200).map(|_| run(&s, &[command, key])).collect();
      assert!(single.len() > 100, "{command} must not repeat one element");
   }
   let mut seen = BTreeSet::new();
   while let Some(m) = bulks(run(&s, &["SPOP", "set", "7"])).first().cloned() {
      assert!(seen.insert(m));
   }
   assert_eq!(run(&s, &["SCARD", "set"]), ":0\r\n");
}

#[test]
fn replies_are_whole_for_missing_lists_and_sortable_fields() {
   let s = store();
   assert_eq!(run(&s, &["LINDEX", "missing", "0"]), "$-1\r\n");
   run(&s, &["RPUSH", "l", "a"]);
   assert_eq!(run(&s, &["LINDEX", "l", "5"]), "$-1\r\n");
   assert_eq!(run(&s, &["LINDEX", "l", "-1"]), "$1\r\na\r\n");
   for command in ["ZUNIONSTORE", "ZINTERSTORE"] {
      assert!(run(&s, &[command, "d", "0", "a"]).starts_with("-ERR at least 1"));
   }
   run(&s, &["ZADD", "za", "1", "x", "2", "y"]);
   run(&s, &["ZADD", "zb", "10", "y", "5", "w"]);
   let both = "*2\r\n$1\r\ny\r\n$2\r\n12\r\n";
   assert_eq!(run(&s, &["ZINTER", "2", "za", "zb", "WITHSCORES"]), both);
   let all = run(&s, &["ZUNION", "2", "za", "zb", "WITHSCORES"]);
   assert!(
      all.starts_with("*6\r\n$1\r\nx\r\n") && all.ends_with(&both[4..]),
      "{all}"
   );
   run(
      &s,
      &[
         "FT.CREATE",
         "i",
         "ON",
         "HASH",
         "SCHEMA",
         "n",
         "NUMERIC",
         "SORTABLE",
      ],
   );
   let info = run(&s, &["FT.INFO", "i"]);
   assert!(
      info.contains("*8\r\n$10\r\nidentifier\r\n$1\r\nn\r\n"),
      "{info}"
   );
}

#[test]
fn search_pages_stay_whole_after_documents_change() {
   let s = store();
   run(
      &s,
      &[
         "FT.CREATE",
         "i",
         "ON",
         "HASH",
         "PREFIX",
         "1",
         "d:",
         "SCHEMA",
         "n",
         "NUMERIC",
         "g",
         "TAG",
      ],
   );
   for i in 0..500 {
      run(
         &s,
         &[
            "HSET",
            &format!("d:{i:03}"),
            "n",
            &((i * 7919) % 500).to_string(),
            "g",
            &format!("t{}", i % 5),
         ],
      );
   }
   run(&s, &["FT.SEARCH", "i", "*", "NOCONTENT"]);
   for i in 0..400 {
      run(
         &s,
         &[
            "HSET",
            &format!("d:{i:03}"),
            "n",
            &((i * 7919) % 500).to_string(),
         ],
      );
   }
   run(&s, &["HSET", "d:none", "g", "t1"]);
   let keys = |parts: &[&str]| -> Vec<String> {
      let reply = run(&s, parts);
      let lines = reply.split("\r\n").skip(2);
      lines
         .filter(|l| l.starts_with("d:"))
         .map(str::to_string)
         .collect()
   };
   let mut seen = BTreeSet::new();
   for offset in (0..501).step_by(50) {
      for k in keys(&[
         "FT.SEARCH",
         "i",
         "*",
         "NOCONTENT",
         "LIMIT",
         &offset.to_string(),
         "50",
      ]) {
         assert!(seen.insert(k));
      }
   }
   assert_eq!(seen.len(), 501, "every page is full");
   let value = |k: &String| -> i64 {
      let reply = run(&s, &["HGET", k, "n"]);
      reply
         .split("\r\n")
         .nth(1)
         .and_then(|v| v.parse().ok())
         .unwrap_or(-1)
   };
   for (query, dir, total) in [
      ("*", "ASC", 501),
      ("*", "DESC", 501),
      ("@g:{t1}", "ASC", 101),
      ("@n:[100 300]", "DESC", 201),
   ] {
      let all = keys(&[
         "FT.SEARCH",
         "i",
         query,
         "SORTBY",
         "n",
         dir,
         "NOCONTENT",
         "LIMIT",
         "0",
         "999",
      ]);
      assert_eq!(all.len(), total, "{query}");
      let mut values: Vec<i64> = all.iter().map(value).collect();
      if dir == "DESC" {
         values.reverse();
      }
      assert!(values.is_sorted(), "{query} {dir}");
      let part = keys(&[
         "FT.SEARCH",
         "i",
         query,
         "SORTBY",
         "n",
         dir,
         "NOCONTENT",
         "LIMIT",
         "30",
         "20",
      ]);
      assert_eq!(part, all[30..50], "{query} {dir}");
   }
}
