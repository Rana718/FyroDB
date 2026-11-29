//! Watches must survive other connections adding and dropping theirs.

use fyro_db::storage::store::Store;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

#[test]
fn a_watch_is_never_lost_to_another_client() {
   let store = Arc::new(Store::with_config(4, 10_000));
   let stop = AtomicBool::new(false);
   std::thread::scope(|scope| {
      for t in 0..3 {
         let (store, stop) = (&store, &stop);
         scope.spawn(move || {
            let mut i = 0u64;
            while !stop.load(Ordering::Relaxed) {
               drop(store.watch_key(&format!("other:{t}:{}", i % 50)));
               i += 1;
            }
         });
      }
      let until = Instant::now() + Duration::from_millis(400);
      let mut lost = 0;
      while Instant::now() < until {
         let watched = store.watch_key("k");
         std::thread::yield_now();
         store.set("k", fyro_db::storage::value::StoreValue::string_str("v"));
         lost += !watched.changed() as u32;
      }
      stop.store(true, Ordering::Relaxed);
      assert_eq!(lost, 0);
   });
   let last = store.watch_key("k");
   assert!(!last.changed());
   store.set("k", fyro_db::storage::value::StoreValue::string_str("w"));
   assert!(last.changed());
}
