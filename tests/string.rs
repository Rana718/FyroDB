mod common;
use common::*;
use foldhash::{HashMap, HashMapExt};
use fyro_db::storage::value::StoreValue;

#[test]
fn set_and_get() {
   let s = store();
   set_str(&s, "k", "hello");
   assert_eq!(s.get("k"), Some("hello".into()));
}

#[test]
fn get_missing_key_returns_none() {
   let s = store();
   assert_eq!(s.get("nope"), None);
}

#[test]
fn get_expired_key_returns_none_and_removes() {
   let s = store();
   set_expired(&s, "k", "v");
   std::thread::sleep(std::time::Duration::from_millis(5));
   assert_eq!(s.get("k"), None);
   assert_eq!(s.dbsize(), 0);
}

#[test]
fn set_overwrites_existing_key() {
   let s = store();
   set_str(&s, "k", "old");
   set_str(&s, "k", "new");
   assert_eq!(s.get("k"), Some("new".into()));
}

#[test]
fn getdel_returns_value_and_removes() {
   let s = store();
   set_str(&s, "k", "v");
   assert_eq!(s.getdel("k"), Some("v".into()));
   assert_eq!(s.get("k"), None);
}

#[test]
fn getdel_missing_returns_none() {
   let s = store();
   assert_eq!(s.getdel("nope"), None);
}

#[test]
fn getset_returns_old_sets_new() {
   let s = store();
   set_str(&s, "k", "old");
   assert_eq!(s.getset("k", "new"), Some("old".into()));
   assert_eq!(s.get("k"), Some("new".into()));
}

#[test]
fn getset_on_missing_returns_none() {
   let s = store();
   assert_eq!(s.getset("k", "v"), None);
   assert_eq!(s.get("k"), Some("v".into()));
}

#[test]
fn setnx_sets_when_absent() {
   let s = store();
   assert!(s.setnx("k", "v"));
   assert_eq!(s.get("k"), Some("v".into()));
}

#[test]
fn setnx_does_not_overwrite() {
   let s = store();
   set_str(&s, "k", "original");
   assert!(!s.setnx("k", "new"));
   assert_eq!(s.get("k"), Some("original".into()));
}

#[test]
fn concurrent_increments_do_not_lose_updates() {
   let s = store();
   let workers = 8;
   let increments = 1_000;
   let mut threads = Vec::new();
   for _ in 0..workers {
      let s = std::sync::Arc::clone(&s);
      threads.push(std::thread::spawn(move || {
         for _ in 0..increments {
            s.incr("counter").unwrap();
         }
      }));
   }
   for thread in threads {
      thread.join().unwrap();
   }
   assert_eq!(s.get("counter"), Some((workers * increments).to_string()));
}

#[test]
fn integer_overflow_returns_an_error() {
   let s = store();
   set_str(&s, "counter", &i64::MAX.to_string());
   assert_eq!(
      s.incr("counter"),
      Err("increment or decrement would overflow")
   );
   assert_eq!(s.get("counter"), Some(i64::MAX.to_string()));
}

#[test]
fn append_to_existing() {
   let s = store();
   set_str(&s, "k", "hello");
   assert_eq!(s.append("k", " world"), Ok(11));
   assert_eq!(s.get("k"), Some("hello world".into()));
}

#[test]
fn append_to_missing_creates_key() {
   let s = store();
   assert_eq!(s.append("k", "hi"), Ok(2));
   assert_eq!(s.get("k"), Some("hi".into()));
}

#[test]
fn append_wrong_type_errors() {
   let s = store();
   s.set("k", StoreValue::hash(HashMap::new()));
   assert!(s.append("k", "x").is_err());
}

#[test]
fn strlen_existing() {
   let s = store();
   set_str(&s, "k", "hello");
   assert_eq!(s.strlen("k"), Ok(5));
}

#[test]
fn strlen_missing_returns_zero() {
   let s = store();
   assert_eq!(s.strlen("nope"), Ok(0));
}

#[test]
fn getrange_positive_indices() {
   let s = store();
   set_str(&s, "k", "hello world");
   assert_eq!(s.getrange("k", 0, 4), "hello");
   assert_eq!(s.getrange("k", 6, 10), "world");
}

#[test]
fn getrange_negative_indices() {
   let s = store();
   set_str(&s, "k", "hello");
   assert_eq!(s.getrange("k", -3, -1), "llo");
}

#[test]
fn getrange_out_of_bounds_clamps() {
   let s = store();
   set_str(&s, "k", "hi");
   assert_eq!(s.getrange("k", 0, 100), "hi");
}

#[test]
fn getrange_missing_key_empty() {
   let s = store();
   assert_eq!(s.getrange("nope", 0, 5), "");
}

#[test]
fn setrange_overwrites_in_place() {
   let s = store();
   set_str(&s, "k", "hello world");
   assert_eq!(s.setrange("k", 6, "Redis"), Ok(11));
   assert_eq!(s.get("k"), Some("hello Redis".into()));
}

#[test]
fn setrange_pads_with_nulls_on_new_key() {
   let s = store();
   let len = s.setrange("k", 3, "hi").unwrap();
   assert_eq!(len, 5);
   let v = s.get("k").unwrap();
   assert_eq!(&v[3..], "hi");
}

#[test]
fn incr_creates_key_at_one() {
   let s = store();
   assert_eq!(s.incr("k"), Ok(1));
}

#[test]
fn incr_increments_existing() {
   let s = store();
   set_str(&s, "k", "10");
   assert_eq!(s.incr("k"), Ok(11));
}

#[test]
fn decr_decrements() {
   let s = store();
   set_str(&s, "k", "5");
   assert_eq!(s.decr("k"), Ok(4));
}

#[test]
fn incrby_adds_delta() {
   let s = store();
   set_str(&s, "k", "10");
   assert_eq!(s.incrby("k", 5), Ok(15));
   assert_eq!(s.incrby("k", -3), Ok(12));
}

#[test]
fn decrby_subtracts_delta() {
   let s = store();
   set_str(&s, "k", "10");
   assert_eq!(s.decrby("k", 4), Ok(6));
}

#[test]
fn incr_errors_on_non_integer() {
   let s = store();
   set_str(&s, "k", "notanumber");
   assert!(s.incr("k").is_err());
}

#[test]
fn incr_errors_on_wrong_type() {
   let s = store();
   s.set("k", StoreValue::hash(HashMap::new()));
   assert!(s.incr("k").is_err());
}

#[test]
fn incrbyfloat_basic() {
   let s = store();
   set_str(&s, "k", "10.5");
   let r = s.incrbyfloat("k", 0.1).unwrap();
   assert!((r - 10.6).abs() < 1e-9);
}

#[test]
fn incrbyfloat_creates_key() {
   let s = store();
   let r = s.incrbyfloat("k", 3.125).unwrap();
   assert!((r - 3.125).abs() < 1e-9);
}

#[test]
fn incrbyfloat_errors_on_non_float() {
   let s = store();
   set_str(&s, "k", "abc");
   assert!(s.incrbyfloat("k", 1.0).is_err());
}

#[test]
fn incrbyfloat_rejects_nan_infinity_and_overflow() {
   let s = store();
   assert!(s.incrbyfloat("missing", f64::NAN).is_err());
   assert!(s.incrbyfloat("missing", f64::INFINITY).is_err());
   assert!(!s.exists("missing"));

   set_str(&s, "k", "1e308");
   assert!(s.incrbyfloat("k", 1e308).is_err());
   assert_eq!(s.get("k"), Some("1e308".into()));

   set_expired(&s, "exp", "notfloat");
   std::thread::sleep(std::time::Duration::from_millis(5));
   assert_eq!(s.incrbyfloat("exp", 2.5), Ok(2.5));

   set_str(&s, "bad", "nan");
   assert!(s.incrbyfloat("bad", 1.0).is_err());
   set_str(&s, "infk", "inf");
   assert!(s.incrbyfloat("infk", -1.0).is_err());

   let mut out = Vec::new();
   fyro_db::commands::string::incrbyfloat(&["INCRBYFLOAT", "k2", "nan"], &s, &mut out);
   assert!(
      out.starts_with(b"-ERR"),
      "unexpected: {:?}",
      String::from_utf8_lossy(&out)
   );
   out.clear();
   fyro_db::commands::string::incrbyfloat(&["INCRBYFLOAT", "k2", "inf"], &s, &mut out);
   assert!(
      out.starts_with(b"-ERR"),
      "unexpected: {:?}",
      String::from_utf8_lossy(&out)
   );
}

// Atomicity of writes to a key that does not exist yet

fn race<R: Send>(threads: usize, f: impl Fn(usize) -> R + Sync) -> Vec<R> {
   let barrier = std::sync::Barrier::new(threads);
   std::thread::scope(|scope| {
      let handles: Vec<_> = (0..threads)
         .map(|i| {
            let (f, barrier) = (&f, &barrier);
            scope.spawn(move || {
               barrier.wait();
               f(i)
            })
         })
         .collect();
      handles.into_iter().map(|h| h.join().unwrap()).collect()
   })
}

#[test]
fn set_nx_and_setnx_have_exactly_one_winner() {
   for round in 0..300 {
      let s = std::sync::Arc::new(store());
      let wins = race(4, |i| {
         if round % 2 == 0 {
            return s.setnx("lock", i.to_string()) as usize;
         }
         let mut out = Vec::new();
         let owner = i.to_string();
         fyro_db::commands::execute(&["SET", "lock", &owner, "NX", "PX", "60000"], &s, &mut out);
         (out == b"+OK\r\n") as usize
      });
      assert_eq!(wins.iter().sum::<usize>(), 1, "round {round}");
   }
}

#[test]
fn concurrent_appends_to_a_new_key_lose_nothing() {
   for _ in 0..300 {
      let s = std::sync::Arc::new(store());
      race(4, |_| s.append("k", "ab").unwrap());
      assert_eq!(s.strlen("k"), Ok(8));
      race(4, |_| s.incrbyfloat("f", 0.5).unwrap());
      assert_eq!(s.get("f").as_deref(), Some("2"));
   }
}

#[test]
fn set_options_keep_their_replies_and_count_ttls() {
   let s = std::sync::Arc::new(store());
   let run = |parts: &[&str]| {
      let mut out = Vec::new();
      fyro_db::commands::execute(parts, &s, &mut out);
      String::from_utf8(out).unwrap()
   };
   assert_eq!(run(&["SET", "k", "1", "XX"]), "$-1\r\n");
   assert_eq!(run(&["SET", "k", "1", "NX", "EX", "100"]), "+OK\r\n");
   assert!(
      s.has_ttl_keys(),
      "a conditional SET with a TTL must be expirable"
   );
   assert_eq!(run(&["SET", "k", "2", "NX"]), "$-1\r\n");
   assert_eq!(run(&["SET", "k", "2", "NX", "GET"]), "$1\r\n1\r\n");
   assert_eq!(run(&["SET", "k", "3", "GET"]), "$1\r\n1\r\n");
   assert!(!s.has_ttl_keys());
   assert_eq!(run(&["SET", "k", "4", "XX"]), "+OK\r\n");
   assert_eq!(run(&["SET", "new", "x", "GET"]), "$-1\r\n");
   assert_eq!(run(&["SET", "k", "5", "NX", "XX"]), "-ERR syntax error\r\n");
   assert_eq!(run(&["MSETNX", "a", "1", "k", "2"]), ":0\r\n");
   assert!(!s.exists("a"));
   assert_eq!(run(&["MSETNX", "a", "1", "b", "2"]), ":1\r\n");
}

#[test]
fn setrange_is_binary_safe_and_never_half_applies() {
   let s = store();
   assert_eq!(s.setrange("k", 2, [0xff, 0xfe]), Ok(4));
   assert_eq!(s.setrange("k", 0, "é"), Ok(4));
   assert_eq!(s.setrange("k", 1, "x"), Ok(4));
   assert_eq!(s.setrange("k", 10, ""), Ok(4));
   assert_eq!(s.setrange("none", 10, ""), Ok(0));
   assert!(!s.exists("none"));
   let mut out = Vec::new();
   s.get_to_buf("k", &mut out);
   assert_eq!(out, b"$4\r\n\xc3x\xff\xfe\r\n");
}

#[test]
fn getrange_wrong_type_returns_wrongtype() {
   let s = store();
   let run = |parts: &[&str]| {
      let mut out = Vec::new();
      fyro_db::commands::execute(parts, &s, &mut out);
      String::from_utf8(out).unwrap()
   };
   s.rpush("l", &["a"]).unwrap();
   assert_eq!(
      run(&["GETRANGE", "l", "0", "1"]),
      "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
   );
   assert_eq!(
      run(&["SUBSTR", "l", "0", "1"]),
      "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
   );
   assert_eq!(
      run(&["GETRANGE", "l", "bad", "1"]),
      "-ERR value is not an integer\r\n"
   );
   assert_eq!(run(&["GETRANGE", "missing", "0", "1"]), "$0\r\n\r\n");
}

#[test]
fn lcs_handles_long_matches_and_unequal_inputs() {
   let s = store();
   let long = "x".repeat(65536);
   set_str(&s, "a", &long);
   set_str(&s, "b", &long);
   assert_eq!(s.lcs_len("a", "b"), Ok(long.len()));
   assert_eq!(s.lcs("a", "b"), Ok(long));
   set_str(&s, "a", "abcdef");
   set_str(&s, "b", "azbdcef");
   assert_eq!(s.lcs_len("a", "b"), Ok(5));
   assert_eq!(s.lcs_len("b", "a"), Ok(5));
   assert_eq!(s.lcs("a", "b").unwrap().len(), 5);
}
