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

mod set_ifeq_keepttl_exat {
   use super::*;

   fn runner(
      s: &std::sync::Arc<fyro_db::storage::store::Store>,
   ) -> impl Fn(&[&str]) -> String + '_ {
      move |parts: &[&str]| {
         let mut out = Vec::new();
         fyro_db::commands::execute(parts, s, &mut out);
         String::from_utf8(out).unwrap()
      }
   }

   const OK: &str = "+OK\r\n";
   const NIL: &str = "$-1\r\n";
   const SYNTAX: &str = "-ERR syntax error\r\n";
   const WRONGTYPE: &str = "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
   const BAD_EXPIRE: &str = "-ERR invalid expire time in 'set' command\r\n";

   #[test]
   fn ifeq_sets_only_on_exact_match_and_never_creates() {
      let s = std::sync::Arc::new(store());
      let run = runner(&s);
      assert_eq!(run(&["SET", "k", "R", "EX", "300", "NX"]), OK);
      assert_eq!(run(&["SET", "k", "S", "EX", "86400", "IFEQ", "R"]), OK);
      assert_eq!(run(&["GET", "k"]), "$1\r\nS\r\n");
      assert_eq!(run(&["SET", "k", "T", "IFEQ", "R"]), NIL);
      assert_eq!(run(&["GET", "k"]), "$1\r\nS\r\n");
      assert_eq!(run(&["SET", "missing", "x", "IFEQ", "y"]), NIL);
      assert_eq!(run(&["EXISTS", "missing"]), ":0\r\n");
      assert!(!s.exists("missing"));
   }

   #[test]
   fn ifeq_with_get_returns_old_value_match_or_not() {
      let s = std::sync::Arc::new(store());
      let run = runner(&s);
      run(&["SET", "k", "7"]);
      assert_eq!(
         run(&["SET", "k", "8", "IFEQ", "nope", "GET"]),
         "$1\r\n7\r\n"
      );
      assert_eq!(run(&["GET", "k"]), "$1\r\n7\r\n");
      assert_eq!(run(&["SET", "k", "8", "IFEQ", "7", "GET"]), "$1\r\n7\r\n");
      assert_eq!(run(&["GET", "k"]), "$1\r\n8\r\n");
      assert_eq!(run(&["SET", "miss", "1", "IFEQ", "x", "GET"]), NIL);
      assert_eq!(run(&["SET", "k", "9", "GET", "IFEQ", "8"]), "$1\r\n8\r\n");
   }

   #[test]
   fn ifne_sets_only_when_the_live_string_differs() {
      let s = store();
      let run = runner(&s);
      assert_eq!(run(&["SET", "k", "old"]), OK);
      assert_eq!(run(&["SET", "k", "new", "iFnE", "old"]), NIL);
      assert_eq!(run(&["GET", "k"]), "$3\r\nold\r\n");
      assert_eq!(run(&["SET", "k", "new", "IFNE", "new"]), OK);
      assert_eq!(run(&["GET", "k"]), "$3\r\nnew\r\n");
   }

   #[test]
   fn ifne_creates_missing_and_expired_keys_even_if_new_value_matches() {
      let s = store();
      let run = runner(&s);
      s.set(
         "expired",
         StoreValue {
            expires_ms: 1,
            ..StoreValue::string_str("v")
         },
      );
      for key in ["missing", "expired"] {
         assert_eq!(run(&["SET", key, "v", "IFNE", "v", "KEEPTTL"]), OK);
         assert_eq!(run(&["GET", key]), "$1\r\nv\r\n");
         assert_eq!(run(&["PTTL", key]), ":-1\r\n");
      }
   }

   #[test]
   fn ifne_with_get_returns_the_previous_live_string() {
      let s = store();
      let run = runner(&s);
      assert_eq!(run(&["SET", "k", "old", "GET", "IFNE", "old"]), NIL);
      assert_eq!(
         run(&["SET", "k", "new", "IFNE", "old", "GET"]),
         "$3\r\nold\r\n"
      );
      assert_eq!(run(&["GET", "k"]), "$3\r\nold\r\n");
      assert_eq!(
         run(&["SET", "k", "new", "GET", "IFNE", "new"]),
         "$3\r\nold\r\n"
      );
      assert_eq!(run(&["GET", "k"]), "$3\r\nnew\r\n");
   }

   #[test]
   fn ifne_compares_raw_bytes_and_accepts_an_empty_operand() {
      use fyro_db::commands::{args::Blobs, execute};

      let s = store();
      let run = runner(&s);
      let mut blobs = Blobs::begin();
      let original = blobs.add(b"\xff\0old").unwrap();
      let different = blobs.add(b"\xff\0new").unwrap();
      assert_eq!(run(&["SET", "k", original]), OK);
      assert_eq!(run(&["SET", "k", different, "IFNE", original]), NIL);
      assert_eq!(run(&["SET", "k", different, "IFNE", ""]), OK);
      let mut out = Vec::new();
      execute(&["GET", "k"], &s, &mut out);
      assert_eq!(out, b"$5\r\n\xff\0new\r\n");
   }

   #[test]
   fn ifne_rejects_non_string_keys() {
      let s = store();
      let run = runner(&s);
      assert_eq!(run(&["HSET", "k", "f", "v"]), ":1\r\n");
      assert_eq!(run(&["SET", "k", "new", "IFNE", "old"]), WRONGTYPE);
      assert_eq!(run(&["SET", "k", "new", "IFNE", "old", "GET"]), WRONGTYPE);
      assert_eq!(run(&["HGET", "k", "f"]), "$1\r\nv\r\n");
   }

   #[test]
   fn ifne_accepts_keepttl_and_does_not_change_expiry_when_denied() {
      let s = store();
      let run = runner(&s);
      assert_eq!(run(&["SET", "k", "old", "PXAT", "4102444800000"]), OK);
      assert_eq!(run(&["SET", "k", "new", "IFNE", "old", "PX", "1"]), NIL);
      assert_eq!(run(&["PEXPIRETIME", "k"]), ":4102444800000\r\n");
      assert_eq!(run(&["SET", "k", "new", "KEEPTTL", "IFNE", "new"]), OK);
      assert_eq!(run(&["PEXPIRETIME", "k"]), ":4102444800000\r\n");
      assert_eq!(run(&["SET", "k", "new", "IFNE", "old"]), OK);
      assert_eq!(run(&["PEXPIRETIME", "k"]), ":-1\r\n");
   }

   #[test]
   fn ifne_cannot_be_repeated_or_combined_with_other_conditions() {
      let s = store();
      let run = runner(&s);
      // A flag-looking argument is consumed as the comparison value.
      assert_eq!(run(&["SET", "k", "old", "IFNE", "NX"]), OK);
      for opts in [
         &["IFNE"][..],
         &["IFNE", "old", "IFNE", "old"],
         &["IFNE", "old", "IFEQ", "old"],
         &["IFEQ", "old", "IFNE", "old"],
         &["IFNE", "old", "NX"],
         &["NX", "IFNE", "old"],
         &["IFNE", "old", "XX"],
         &["XX", "IFNE", "old"],
      ] {
         let mut cmd = vec!["SET", "k", "new"];
         cmd.extend_from_slice(opts);
         assert_eq!(run(&cmd), SYNTAX, "{opts:?}");
      }
      assert_eq!(run(&["GET", "k"]), "$3\r\nold\r\n");
   }

   #[test]
   fn ifeq_compares_bytes_including_empty_and_get_lookalike() {
      let s = std::sync::Arc::new(store());
      let run = runner(&s);
      run(&["SET", "e", ""]);
      assert_eq!(run(&["SET", "e", "x", "IFEQ", ""]), OK);
      assert_eq!(run(&["GET", "e"]), "$1\r\nx\r\n");
      run(&["SET", "g", "get"]);
      assert_eq!(run(&["SET", "g", "y", "IFEQ", "get"]), OK);
      assert_eq!(run(&["GET", "g"]), "$1\r\ny\r\n");
   }

   #[test]
   fn ifeq_on_non_string_is_wrongtype_but_nx_xx_follow_valkey() {
      let s = std::sync::Arc::new(store());
      let run = runner(&s);
      run(&["HSET", "h", "f", "1"]);
      assert_eq!(run(&["SET", "h", "1", "IFEQ", "1"]), WRONGTYPE);
      assert_eq!(run(&["SET", "h", "1", "IFEQ", "1", "GET"]), WRONGTYPE);
      assert_eq!(run(&["SET", "h", "1", "NX", "GET"]), WRONGTYPE);
      assert_eq!(run(&["SET", "h", "1", "NX"]), NIL);
      assert_eq!(run(&["SET", "h", "1", "XX"]), OK);
      assert_eq!(run(&["TYPE", "h"]), "+string\r\n");
   }

   #[test]
   fn exclusion_rules_are_syntax_errors() {
      let s = std::sync::Arc::new(store());
      let run = runner(&s);
      run(&["SET", "a", "1"]);
      for opts in [
         &["IFEQ", "1", "NX"][..],
         &["NX", "IFEQ", "1"],
         &["IFEQ", "1", "XX"],
         &["XX", "IFEQ", "1"],
         &["IFEQ", "1", "IFEQ", "1"],
         &["IFEQ"],
         &["KEEPTTL", "EX", "5"],
         &["EX", "5", "KEEPTTL"],
         &["KEEPTTL", "PXAT", "4102444800000"],
         &["PXAT", "4102444800000", "KEEPTTL"],
         &["EX", "5", "PX", "5"],
         &["PX", "5", "EX", "5"],
         &["EXAT", "100", "PXAT", "100"],
         &["PXAT", "100", "EXAT", "100"],
         &["EX"],
         &["PXAT"],
         &["EX", "5", "EX"],
         &["NX", "XX"],
         &["BOGUS"],
      ] {
         let mut cmd = vec!["SET", "a", "2"];
         cmd.extend_from_slice(opts);
         assert_eq!(run(&cmd), SYNTAX, "{opts:?}");
      }
      assert_eq!(run(&["GET", "a"]), "$1\r\n1\r\n");
      // Repeating GET, NX, XX or KEEPTTL is fine.
      assert_eq!(run(&["SET", "a", "2", "GET", "GET"]), "$1\r\n1\r\n");
      assert_eq!(run(&["SET", "a", "3", "KEEPTTL", "KEEPTTL"]), OK);
      assert_eq!(run(&["SET", "a", "4", "nx", "NX"]), NIL);
   }

   #[test]
   fn repeated_expiry_options_use_the_last_value() {
      let s = std::sync::Arc::new(store());
      let run = runner(&s);
      for (first, first_value, last, last_value, query, min, max) in [
         ("EX", "10", "ex", "600", "PTTL", 590_000, 600_000),
         ("PX", "10", "px", "600000", "PTTL", 590_000, 600_000),
         (
            "EXAT",
            "1",
            "exat",
            "4102444800",
            "PEXPIRETIME",
            4_102_444_800_000,
            4_102_444_800_000,
         ),
         (
            "PXAT",
            "1",
            "pxat",
            "4102444800123",
            "PEXPIRETIME",
            4_102_444_800_123,
            4_102_444_800_123,
         ),
      ] {
         assert_eq!(
            run(&["SET", "k", "v", first, first_value, last, last_value]),
            OK,
            "{first}"
         );
         let expiry: i64 = run(&[query, "k"])
            .trim_start_matches(':')
            .trim()
            .parse()
            .unwrap();
         assert!((min..=max).contains(&expiry), "{first}: {query} = {expiry}");
      }
   }

   #[test]
   fn keepttl_keeps_deadline_and_missing_key_gets_none() {
      let s = std::sync::Arc::new(store());
      let run = runner(&s);
      run(&["SET", "a", "1", "EX", "100"]);
      assert_eq!(run(&["SET", "a", "2", "KEEPTTL"]), OK);
      assert!(matches!(
         run(&["TTL", "a"]).as_str(),
         ":100\r\n" | ":99\r\n"
      ));
      assert_eq!(run(&["SET", "a", "3"]), OK);
      assert_eq!(run(&["TTL", "a"]), ":-1\r\n");
      assert_eq!(run(&["SET", "b", "1", "KEEPTTL"]), OK);
      assert_eq!(run(&["TTL", "b"]), ":-1\r\n");
      run(&["SET", "c", "1", "EX", "100"]);
      assert_eq!(run(&["SET", "c", "2", "IFEQ", "1", "KEEPTTL"]), OK);
      assert!(matches!(
         run(&["TTL", "c"]).as_str(),
         ":100\r\n" | ":99\r\n"
      ));
      assert!(s.has_ttl_keys());
   }

   #[test]
   fn exat_pxat_are_absolute_and_validated() {
      let s = std::sync::Arc::new(store());
      let run = runner(&s);
      assert_eq!(run(&["SET", "a", "1", "EXAT", "4102444800"]), OK);
      let ttl: i64 = run(&["TTL", "a"])
         .trim_start_matches(':')
         .trim()
         .parse()
         .unwrap();
      assert!(ttl > 1_000_000_000);
      assert_eq!(run(&["SET", "a", "1", "PXAT", "4102444800000"]), OK);
      assert!(s.has_ttl_keys());
      assert_eq!(run(&["SET", "a", "1", "EXAT", "1"]), OK);
      assert_eq!(run(&["EXISTS", "a"]), ":0\r\n");
      assert_eq!(run(&["SET", "a", "1", "PXAT", "1"]), OK);
      assert_eq!(run(&["EXISTS", "a"]), ":0\r\n");
      for (opt, v) in [
         ("EXAT", "0"),
         ("EXAT", "-1"),
         ("PXAT", "0"),
         ("EX", "0"),
         ("EX", "-5"),
         ("PX", "0"),
         ("EX", "9223372036854775807"),
      ] {
         assert_eq!(run(&["SET", "a", "1", opt, v]), BAD_EXPIRE, "{opt} {v}");
      }
      assert_eq!(
         run(&["SET", "a", "1", "EXAT", "abc"]),
         "-ERR value is not an integer\r\n"
      );
   }

   #[test]
   fn delifeq_compares_and_deletes_atomically() {
      let s = std::sync::Arc::new(store());
      let run = runner(&s);
      run(&["SET", "d", "tok", "EX", "100"]);
      assert!(s.has_ttl_keys());
      assert_eq!(run(&["DELIFEQ", "d", "other"]), ":0\r\n");
      assert_eq!(run(&["EXISTS", "d"]), ":1\r\n");
      assert_eq!(run(&["DELIFEQ", "d", "tok"]), ":1\r\n");
      assert_eq!(run(&["EXISTS", "d"]), ":0\r\n");
      assert!(
         !s.has_ttl_keys(),
         "deleting a volatile key must release its TTL count"
      );
      assert_eq!(run(&["DELIFEQ", "d", "tok"]), ":0\r\n");
      assert_eq!(run(&["DELIFEQ", "never", "x"]), ":0\r\n");
      run(&["HSET", "h", "f", "1"]);
      assert_eq!(run(&["DELIFEQ", "h", "f"]), WRONGTYPE);
      assert_eq!(run(&["EXISTS", "h"]), ":1\r\n");
      assert!(run(&["DELIFEQ", "d"]).starts_with("-ERR wrong number of arguments"));
      assert!(run(&["DELIFEQ", "d", "a", "b"]).starts_with("-ERR wrong number of arguments"));
      run(&["SET", "e", ""]);
      assert_eq!(run(&["DELIFEQ", "e", ""]), ":1\r\n");
   }

   #[test]
   fn delifeq_is_a_write_and_frees_memory() {
      assert!(fyro_db::cluster::is_write_command(b"DELIFEQ"));
      assert!(fyro_db::cluster::is_write_command(b"delifeq"));
      assert!(!fyro_db::storage::capacity::is_denyoom_command(b"DELIFEQ"));
   }

   #[test]
   fn concurrent_ifeq_settle_has_exactly_one_winner() {
      for _ in 0..200 {
         let s = std::sync::Arc::new(store());
         s.set_if(
            "k",
            b"R",
            0,
            false,
            false,
            fyro_db::storage::string::SetCond::Always,
         )
         .unwrap();
         let wins: usize = (0..8)
            .map(|i| {
               let s = s.clone();
               std::thread::spawn(move || {
                  let v = format!("S{i}");
                  s.set_if(
                     "k",
                     v.as_bytes(),
                     0,
                     false,
                     false,
                     fyro_db::storage::string::SetCond::IfEq(b"R"),
                  )
                  .unwrap()
                  .0 as usize
               })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|h| h.join().unwrap())
            .sum();
         assert_eq!(wins, 1);
      }
   }

   #[test]
   fn concurrent_delifeq_has_exactly_one_winner() {
      for _ in 0..200 {
         let s = std::sync::Arc::new(store());
         s.set_if(
            "k",
            b"R",
            0,
            false,
            false,
            fyro_db::storage::string::SetCond::Always,
         )
         .unwrap();
         let wins: usize = (0..8)
            .map(|_| {
               let s = s.clone();
               std::thread::spawn(move || s.delifeq("k", b"R").unwrap() as usize)
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|h| h.join().unwrap())
            .sum();
         assert_eq!(wins, 1);
      }
   }
}
