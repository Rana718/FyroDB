// Temporary repro: concurrent INCR lost updates at the lib level.
use fyro_db::storage::store::Store;
use std::sync::{Arc, Barrier};

#[test]
fn incr_concurrent_lost_updates_repro() {
   for round in 0..300 {
      let store = Arc::new(Store::with_config_workers(4, usize::MAX, 12));
      store.del("ctr");
      let n = 100;
      let barrier = Arc::new(Barrier::new(2));
      let mut handles = Vec::new();
      for _ in 0..2 {
         let s = Arc::clone(&store);
         let b = Arc::clone(&barrier);
         handles.push(std::thread::spawn(move || {
            b.wait();
            for _ in 0..n {
               s.incr_bytes(b"ctr").unwrap();
            }
         }));
      }
      for h in handles {
         h.join().unwrap();
      }
      let final_val = store.get("ctr").unwrap();
      assert!(
         final_val == "200",
         "round {round}: lost updates! final={final_val}"
      )
   }
}

#[test]
fn concurrent_first_collection_writes_preserve_members_and_replies() {
   let store = Store::with_config_workers(4, usize::MAX, 8);
   let start = Barrier::new(8);
   std::thread::scope(|scope| {
      for i in 0..8 {
         let (store, start) = (&store, &start);
         scope.spawn(move || {
            let field = i.to_string();
            for round in 0..64 {
               let mut replies = Vec::new();
               start.wait();
               let h = store.hset(&format!("h{round}"), &[(&field, "v")]);
               store
                  .sadd_added_flags_into(&format!("s{round}"), &[&field, &field], &mut replies)
                  .unwrap();
               store
                  .zadd_added_flags_into(
                     &format!("z{round}"),
                     &[(1., &field), (2., &field)],
                     &mut replies,
                  )
                  .unwrap();
               store.zincrby(&format!("inc{round}"), 1., "v").unwrap();
               assert_eq!(h, Ok(1));
               assert_eq!(replies, b":1\r\n:0\r\n:1\r\n:0\r\n");
            }
         });
      }
   });
   for round in 0..64 {
      assert_eq!(store.hlen(&format!("h{round}")), Ok(8));
      assert_eq!(store.scard(&format!("s{round}")), Ok(8));
      assert_eq!(store.zcard(&format!("z{round}")), Ok(8));
      assert_eq!(store.zscore(&format!("inc{round}"), "v"), Ok(Some(8.)));
   }
}
