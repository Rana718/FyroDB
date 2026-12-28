//! A WITHCURSOR query refused because the cursor table is full must not build its rows first.

mod counting_alloc;

use counting_alloc::measured;
use fyro_db::storage::store::Store;
use std::sync::Arc;

fn run(store: &Arc<Store>, parts: &[&str]) -> String {
   let mut out = Vec::new();
   fyro_db::commands::execute(parts, store, &mut out);
   String::from_utf8(out).unwrap()
}

#[test]
fn a_full_cursor_table_refuses_before_building_rows() {
   let store = Arc::new(Store::with_config(2, usize::MAX));
   run(
      &store,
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
      ],
   );
   for i in 0..3_000 {
      run(&store, &["HSET", &format!("d:{i}"), "n", &i.to_string()]);
   }
   let query = [
      "FT.AGGREGATE",
      "i",
      "*",
      "LOAD",
      "1",
      "@n",
      "WITHCURSOR",
      "COUNT",
      "1",
   ];
   for _ in 0..1024 {
      let reply = run(&store, &query);
      assert!(reply.starts_with("*2\r\n"), "{reply}");
   }
   let (reply, bytes) = measured(|| run(&store, &query));
   assert!(reply.starts_with("-ERR Too many cursors"), "{reply}");
   assert!(
      bytes < 16 * 1024,
      "a refused query allocated {bytes} bytes before refusing"
   );
}
