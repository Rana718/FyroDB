mod common;
use common::*;

#[test]
fn dbsize_empty() {
   let s = store();
   assert_eq!(s.dbsize(), 0);
}

#[test]
fn dbsize_counts_keys() {
   let s = store();
   set_str(&s, "a", "1");
   set_str(&s, "b", "2");
   assert_eq!(s.dbsize(), 2);
}

#[test]
fn flush_clears_all_keys() {
   let s = store();
   set_str(&s, "a", "1");
   set_str(&s, "b", "2");
   s.flush();
   assert_eq!(s.dbsize(), 0);
}

#[test]
fn type_of_string_key() {
   let s = store();
   set_str(&s, "k", "v");
   assert_eq!(s.type_of("k"), "string");
}

#[test]
fn type_of_hash_key() {
   let s = store();
   s.hset("k", &[("f", "v")]).unwrap();
   assert_eq!(s.type_of("k"), "hash");
}

#[test]
fn type_of_missing_key() {
   let s = store();
   assert_eq!(s.type_of("nope"), "none");
}

#[test]
fn type_of_expired_key_returns_none() {
   let s = store();
   set_expired(&s, "k", "v");
   std::thread::sleep(std::time::Duration::from_millis(5));
   assert_eq!(s.type_of("k"), "none");
}

#[test]
fn client_counter_increments_and_decrements() {
   let s = store();
   assert_eq!(s.connected_clients(), 0);
   s.client_connected();
   s.client_connected();
   assert_eq!(s.connected_clients(), 2);
   s.client_disconnected();
   assert_eq!(s.connected_clients(), 1);
}

#[test]
fn cleanup_expired_removes_stale_keys() {
   let s = store();
   set_str(&s, "live", "v");
   set_expired(&s, "dead", "v");
   std::thread::sleep(std::time::Duration::from_millis(5));
   s.cleanup_expired();
   assert_eq!(s.dbsize(), 1);
   assert!(s.exists("live"));
}

mod maxmemory {
   use fyro_db::storage::store::Store;

   fn config(s: &Store, parts: &[&str]) -> String {
      let mut out = Vec::new();
      fyro_db::commands::connection::config_cmd(parts, s, &mut out);
      String::from_utf8(out).unwrap()
   }

   #[test]
   fn config_get_and_set_maxmemory() {
      let s = Store::new();
      assert_eq!(
         config(&s, &["CONFIG", "GET", "maxmemory"]),
         "*2\r\n$9\r\nmaxmemory\r\n$1\r\n0\r\n"
      );
      assert_eq!(
         config(&s, &["CONFIG", "SET", "maxmemory", "100mb"]),
         "+OK\r\n"
      );
      assert_eq!(s.maxmemory(), 100 * 1024 * 1024);
      assert_eq!(
         config(&s, &["config", "get", "MAXMEMORY*"]),
         "*4\r\n$9\r\nmaxmemory\r\n$9\r\n104857600\r\n$16\r\nmaxmemory-policy\r\n$10\r\nnoeviction\r\n"
      );
      assert_eq!(config(&s, &["CONFIG", "GET", "nothing"]), "*0\r\n");
   }

   #[test]
   fn bad_values_are_refused_and_change_nothing() {
      let s = Store::new();
      s.set_maxmemory(5000);
      for bad in ["abc", "-1", "1.5mb", "1tb", ""] {
         assert!(
            config(&s, &["CONFIG", "SET", "maxmemory", bad]).starts_with("-ERR CONFIG SET failed"),
            "{bad}"
         );
      }
      assert_eq!(s.maxmemory(), 5000);
      assert!(
         config(&s, &["CONFIG", "SET", "maxmemory-policy", "allkeys-lru"])
            .starts_with("-ERR CONFIG SET failed")
      );
      // One bad pair applies none of the others.
      assert!(
         config(
            &s,
            &["CONFIG", "SET", "maxmemory", "9000", "maxmemory", "zzz"]
         )
         .starts_with("-ERR")
      );
      assert_eq!(s.maxmemory(), 5000);
      assert_eq!(
         config(&s, &["CONFIG", "SET", "maxmemory-policy", "noeviction"]),
         "+OK\r\n"
      );
      assert_eq!(
         config(&s, &["CONFIG", "SET", "appendonly", "no"]),
         "+OK\r\n"
      );
   }

   #[test]
   fn pressure_follows_the_limit() {
      let s = Store::new();
      assert!(!s.at_key_capacity());
      s.set_maxmemory(1);
      assert!(
         s.memory_pressure(),
         "one byte is below any live process footprint"
      );
      assert!(s.at_key_capacity());
      s.set_maxmemory(0);
      assert!(!s.memory_pressure());
      s.set_maxmemory(usize::MAX / 2);
      assert!(!s.at_key_capacity());
   }

   #[test]
   fn info_reports_maxmemory() {
      let s = Store::new();
      s.set_maxmemory(2048);
      let info = s.info();
      assert!(info.contains("maxmemory:2048\r\n"));
      assert!(info.contains("maxmemory_policy:noeviction\r\n"));
      assert!(info.contains("memory_pressure:"));
   }
}
