mod common;
use common::*;
use std::time::Duration;

#[test]
fn del_existing_key() {
   let s = store();
   set_str(&s, "k", "v");
   assert!(s.del("k"));
   assert_eq!(s.get("k"), None);
}

#[test]
fn del_missing_key_returns_false() {
   let s = store();
   assert!(!s.del("nope"));
}

#[test]
fn exists_true_for_live_key() {
   let s = store();
   set_str(&s, "k", "v");
   assert!(s.exists("k"));
}

#[test]
fn exists_false_for_missing_key() {
   let s = store();
   assert!(!s.exists("nope"));
}

#[test]
fn exists_false_for_expired_key() {
   let s = store();
   set_expired(&s, "k", "v");
   std::thread::sleep(Duration::from_millis(5));
   assert!(!s.exists("k"));
}

#[test]
fn expire_sets_ttl() {
   let s = store();
   set_str(&s, "k", "v");
   assert!(s.expire("k", Duration::from_secs(100)));
   let ttl = s.ttl("k").unwrap();
   assert!(ttl.as_secs() > 90 && ttl.as_secs() <= 100);
}

#[test]
fn expire_returns_false_on_missing_key() {
   let s = store();
   assert!(!s.expire("nope", Duration::from_secs(10)));
}

#[test]
fn ttl_none_for_persistent_key() {
   let s = store();
   set_str(&s, "k", "v");
   assert_eq!(s.ttl("k"), None);
}

#[test]
fn pttl_returns_millis() {
   let s = store();
   set_str(&s, "k", "v");
   s.expire("k", Duration::from_secs(10));
   let pttl = s.pttl("k").unwrap();
   assert!(pttl.as_millis() > 9000 && pttl.as_millis() <= 10000);
}

#[test]
fn persist_removes_expiry() {
   let s = store();
   set_str(&s, "k", "v");
   s.expire("k", Duration::from_secs(100));
   assert!(s.persist("k"));
   assert_eq!(s.ttl("k"), None);
}

#[test]
fn persist_returns_false_when_no_expiry() {
   let s = store();
   set_str(&s, "k", "v");
   assert!(!s.persist("k")); // already persistent
}

#[test]
fn rename_moves_key() {
   let s = store();
   set_str(&s, "old", "v");
   assert!(s.rename("old", "new"));
   assert_eq!(s.get("new"), Some("v".into()));
   assert_eq!(s.get("old"), None);
}

#[test]
fn rename_missing_key_returns_false() {
   let s = store();
   assert!(!s.rename("nope", "new"));
}

#[test]
fn renamenx_only_renames_if_dst_absent() {
   let s = store();
   set_str(&s, "src", "v");
   set_str(&s, "dst", "existing");
   assert!(!s.renamenx("src", "dst"));
   assert!(s.renamenx("src", "new"));
}

#[test]
fn copy_to_new_key() {
   let s = store();
   set_str(&s, "src", "v");
   assert!(s.copy("src", "dst", false));
   assert_eq!(s.get("dst"), Some("v".into()));
   assert_eq!(s.get("src"), Some("v".into()));
}

#[test]
fn copy_no_replace_when_dst_exists() {
   let s = store();
   set_str(&s, "src", "new");
   set_str(&s, "dst", "old");
   assert!(!s.copy("src", "dst", false));
   assert_eq!(s.get("dst"), Some("old".into()));
}

#[test]
fn copy_with_replace_overwrites() {
   let s = store();
   set_str(&s, "src", "new");
   set_str(&s, "dst", "old");
   assert!(s.copy("src", "dst", true));
   assert_eq!(s.get("dst"), Some("new".into()));
}

#[test]
fn randomkey_returns_some_when_keys_exist() {
   let s = store();
   set_str(&s, "a", "1");
   assert!(s.randomkey().is_some());
}

#[test]
fn randomkey_returns_none_on_empty_store() {
   let s = store();
   assert_eq!(s.randomkey(), None);
}

#[test]
fn keys_matching_wildcard() {
   let s = store();
   set_str(&s, "user:1", "a");
   set_str(&s, "user:2", "b");
   set_str(&s, "post:1", "c");
   let mut keys = s.keys_matching("user:*");
   keys.sort();
   assert_eq!(keys, vec!["user:1", "user:2"]);
}

#[test]
fn keys_matching_question_mark() {
   let s = store();
   set_str(&s, "key1", "a");
   set_str(&s, "key2", "b");
   set_str(&s, "key10", "c");
   let mut keys = s.keys_matching("key?");
   keys.sort();
   assert_eq!(keys, vec!["key1", "key2"]);
}

#[test]
fn keys_matching_all() {
   let s = store();
   set_str(&s, "a", "1");
   set_str(&s, "b", "2");
   assert_eq!(s.keys_matching("*").len(), 2);
}

#[test]
fn copy_keeps_expiry_scanning_active_after_persisting_source() {
   let s = store();
   set_expiring(&s, "src", "v", 60);
   assert!(s.copy("src", "dst", false));
   assert!(s.persist("src"));
   assert!(s.has_ttl_keys());
   assert!(s.persist("dst"));
   assert!(!s.has_ttl_keys());
}

mod expire_cond {
   use super::*;
   use fyro_db::storage::keys::ExpireCond;

   fn cond(opts: &[&str]) -> ExpireCond {
      ExpireCond::parse(opts).unwrap()
   }

   fn deadline_in(secs: u64) -> u64 {
      fyro_db::storage::value::now_ms() + secs * 1000
   }

   #[test]
   fn parse_accepts_case_insensitive_and_valid_pairs() {
      assert!(cond(&[]).is_none());
      assert!(cond(&["nx"]).nx);
      let c = cond(&["Xx", "gT"]);
      assert!(c.xx && c.gt);
      assert!(cond(&["XX", "LT"]).lt);
   }

   #[test]
   fn parse_rejects_incompatible_and_unknown() {
      for opts in [&["NX", "XX"][..], &["NX", "GT"], &["NX", "LT"]] {
         assert_eq!(
            ExpireCond::parse(opts).unwrap_err(),
            "NX and XX, GT or LT options at the same time are not compatible"
         );
      }
      assert_eq!(
         ExpireCond::parse(&["GT", "LT"]).unwrap_err(),
         "GT and LT options at the same time are not compatible"
      );
      assert_eq!(
         ExpireCond::parse(&["NOPE"]).unwrap_err(),
         "Unsupported option NOPE"
      );
   }

   #[test]
   fn nx_sets_only_without_expiry() {
      let s = store();
      set_str(&s, "k", "v");
      assert!(s.expire_ms_bytes_if(b"k", deadline_in(100), cond(&["NX"])));
      let first = s.ttl("k").unwrap();
      assert!(!s.expire_ms_bytes_if(b"k", deadline_in(500), cond(&["NX"])));
      assert!(s.ttl("k").unwrap() <= first);
   }

   #[test]
   fn xx_sets_only_with_expiry() {
      let s = store();
      set_str(&s, "k", "v");
      assert!(!s.expire_ms_bytes_if(b"k", deadline_in(100), cond(&["XX"])));
      assert_eq!(s.ttl("k"), None);
      assert!(s.expire("k", Duration::from_secs(50)));
      assert!(s.expire_ms_bytes_if(b"k", deadline_in(100), cond(&["XX"])));
      assert!(s.ttl("k").unwrap().as_secs() > 90);
   }

   #[test]
   fn gt_never_applies_to_persistent_key() {
      let s = store();
      set_str(&s, "k", "v");
      assert!(!s.expire_ms_bytes_if(b"k", deadline_in(100), cond(&["GT"])));
      assert_eq!(s.ttl("k"), None);
   }

   #[test]
   fn gt_extends_only_forward() {
      let s = store();
      set_str(&s, "k", "v");
      s.expire("k", Duration::from_secs(100));
      assert!(!s.expire_ms_bytes_if(b"k", deadline_in(50), cond(&["GT"])));
      assert!(s.ttl("k").unwrap().as_secs() > 90);
      assert!(s.expire_ms_bytes_if(b"k", deadline_in(500), cond(&["GT"])));
      assert!(s.ttl("k").unwrap().as_secs() > 400);
   }

   #[test]
   fn lt_always_applies_to_persistent_key_and_shrinks_only() {
      let s = store();
      set_str(&s, "k", "v");
      assert!(s.expire_ms_bytes_if(b"k", deadline_in(100), cond(&["LT"])));
      assert!(!s.expire_ms_bytes_if(b"k", deadline_in(500), cond(&["LT"])));
      assert!(s.expire_ms_bytes_if(b"k", deadline_in(10), cond(&["LT"])));
      assert!(s.ttl("k").unwrap().as_secs() <= 10);
   }

   #[test]
   fn xx_with_gt_needs_an_expiry_and_a_later_deadline() {
      let s = store();
      set_str(&s, "k", "v");
      assert!(!s.expire_ms_bytes_if(b"k", deadline_in(100), cond(&["XX", "GT"])));
      s.expire("k", Duration::from_secs(100));
      assert!(!s.expire_ms_bytes_if(b"k", deadline_in(10), cond(&["XX", "GT"])));
      assert!(s.expire_ms_bytes_if(b"k", deadline_in(300), cond(&["XX", "GT"])));
   }

   #[test]
   fn missing_or_expired_key_is_zero() {
      let s = store();
      assert!(!s.expire_ms_bytes_if(b"nope", deadline_in(10), cond(&["NX"])));
      assert!(!s.expire_ms_bytes_if(b"nope", deadline_in(10), cond(&["LT"])));
      set_expired(&s, "gone", "v");
      std::thread::sleep(Duration::from_millis(5));
      assert!(!s.expire_ms_bytes_if(b"gone", deadline_in(10), cond(&["NX"])));
   }

   #[test]
   fn satisfied_condition_with_past_deadline_deletes() {
      let s = store();
      set_str(&s, "k", "v");
      assert!(s.expire_ms_bytes_if(b"k", 1, cond(&["NX"])));
      assert!(!s.exists("k"));
      set_str(&s, "j", "v");
      s.expire("j", Duration::from_secs(100));
      assert!(!s.expire_ms_bytes_if(b"j", 1, cond(&["NX"])));
      assert!(s.exists("j"));
   }

   #[test]
   fn works_on_non_string_values() {
      let s = store();
      s.hset("h", &[("a", "1")]).unwrap();
      assert!(s.expire_ms_bytes_if(b"h", deadline_in(60), cond(&["NX"])));
      assert!(!s.expire_ms_bytes_if(b"h", deadline_in(120), cond(&["NX"])));
      assert!(s.ttl("h").is_some());
   }

   #[test]
   fn concurrent_nx_has_exactly_one_winner() {
      let s = store();
      set_str(&s, "k", "v");
      let wins: usize = (0..16)
         .map(|i| {
            let s = s.clone();
            std::thread::spawn(move || {
               s.expire_ms_bytes_if(b"k", deadline_in(100 + i), cond(&["NX"])) as usize
            })
         })
         .collect::<Vec<_>>()
         .into_iter()
         .map(|h| h.join().unwrap())
         .sum();
      assert_eq!(wins, 1);
   }

   #[test]
   fn past_and_future_nx_cannot_both_succeed() {
      use std::{sync::Barrier, thread};

      let s = store();
      let start = Barrier::new(2);
      let finish = Barrier::new(2);
      let nx = cond(&["NX"]);
      let mut past_wins = vec![false; 4096];
      let mut future_wins = vec![false; past_wins.len()];
      let future = deadline_in(120);
      thread::scope(|scope| {
         scope.spawn(|| {
            for won in &mut past_wins {
               start.wait();
               *won = s.expire_ms_bytes_if(b"k", 1, nx);
               finish.wait();
            }
         });
         for won in &mut future_wins {
            set_str(&s, "k", "v");
            start.wait();
            *won = s.expire_ms_bytes_if(b"k", future, nx);
            finish.wait();
         }
      });
      for (round, (past, future)) in past_wins.into_iter().zip(future_wins).enumerate() {
         assert_ne!(past, future, "round {round}: past={past}, future={future}");
      }
   }
}
