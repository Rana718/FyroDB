//! A WITHCURSOR query refused because the cursor table is full must not build its rows first.

use fyro_db::storage::store::Store;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;

struct Counted;
thread_local! {
   static ACTIVE: Cell<bool> = const { Cell::new(false) };
   static BYTES: Cell<usize> = const { Cell::new(0) };
}
fn record(bytes: usize) {
   if ACTIVE.try_with(Cell::get).unwrap_or(false) {
      let _ = BYTES.try_with(|total| total.set(total.get().saturating_add(bytes)));
   }
}
unsafe impl GlobalAlloc for Counted {
   unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
      record(layout.size());
      unsafe { System.alloc(layout) }
   }
   unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
      record(layout.size());
      unsafe { System.alloc_zeroed(layout) }
   }
   unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
      unsafe { System.dealloc(ptr, layout) }
   }
   unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, bytes: usize) -> *mut u8 {
      record(bytes);
      unsafe { System.realloc(ptr, layout, bytes) }
   }
}
#[global_allocator]
static ALLOCATOR: Counted = Counted;

fn run(store: &Arc<Store>, parts: &[&str]) -> String {
   let mut out = Vec::new();
   fyro_db::commands::execute(parts, store, &mut out);
   String::from_utf8(out).unwrap()
}

fn measured<R>(f: impl FnOnce() -> R) -> (R, usize) {
   BYTES.with(|b| b.set(0));
   ACTIVE.with(|a| a.set(true));
   let result = f();
   ACTIVE.with(|a| a.set(false));
   (result, BYTES.with(Cell::get))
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

/// Concurrent queries racing for the last slots: exactly the free slots are granted, and
/// every refused query is refused before it builds rows.
#[test]
fn concurrent_queries_at_the_cap_reserve_before_allocating() {
   const FREE: usize = 2;
   const THREADS: usize = 8;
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
   for _ in 0..(1024 - FREE) {
      let reply = run(&store, &query);
      assert!(reply.starts_with("*2\r\n"), "{reply}");
   }
   let barrier = Arc::new(std::sync::Barrier::new(THREADS));
   let handles: Vec<_> = (0..THREADS)
      .map(|_| {
         let (store, barrier) = (Arc::clone(&store), Arc::clone(&barrier));
         std::thread::spawn(move || {
            barrier.wait();
            let (reply, bytes) = measured(|| run(&store, &query));
            (reply, bytes)
         })
      })
      .collect();
   let results: Vec<(String, usize)> = handles.into_iter().map(|h| h.join().unwrap()).collect();
   let granted = results
      .iter()
      .filter(|(r, _)| r.starts_with("*2\r\n"))
      .count();
   assert_eq!(granted, FREE, "granted cursors: {results:?}");
   for (reply, bytes) in results.iter().filter(|(r, _)| !r.starts_with("*2\r\n")) {
      assert!(reply.starts_with("-ERR Too many cursors"), "{reply}");
      assert!(
         *bytes < 16 * 1024,
         "a refused concurrent query allocated {bytes} bytes before refusing"
      );
   }
   // The table is still exactly full, so one more is refused.
   let reply = run(&store, &query);
   assert!(reply.starts_with("-ERR Too many cursors"), "{reply}");
}
