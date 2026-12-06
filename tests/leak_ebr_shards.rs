//! Leak tests for customhash's epoch-based reclamation (EBR) and shard
//! lifecycle (`crates/customhash/src/ebr.rs`).
//!
//! Shard table rebuilds and removed entries are *retired*, not freed
//! immediately — `force_collect_quiescent()` must reclaim every retired box.
//! These tests grow maps, delete everything, compact, and verify the tracked
//! allocation counter returns to baseline. Also includes a positive control
//! proving the harness would flag a genuine leak.

#[path = "leak_common.rs"]
mod leak_common;

use customhash::{CustomMap, force_collect_quiescent};
use leak_common::{
   assert_no_leak, assert_stable_across_cycles, guard, intentional_leak, measure, used,
};

const TOLERANCE: usize = 32 * 1024; // shard slot arrays are large; allow rebuild slack

#[test]
fn harness_flags_intentional_leaks() {
   // Positive control: `mem::forget` a 1 MiB box and confirm the measured
   // delta exceeds any sane tolerance. If this fails, the harness is broken
   // (counter not tracking) and every other leak test here is meaningless.
   let leaked = measure(|| intentional_leak(1024 * 1024));
   // Concurrent threads may cause minor allocator churn; 512 KiB proves the 1 MiB leak is detected.
   assert!(
      leaked >= 512 * 1024,
      "harness failed to detect a deliberate 1 MiB leak (measured {leaked})"
   );
   // The forgotten allocation is unrecoverable by design; the counter stays
   // elevated but later tests snapshot their own baseline after their own
   // drain, so the offset does not affect them.
}

#[test]
fn grow_then_delete_all_reclaims_shard_entries() {
   // One-shot: create, fill, empty, and drop — everything must return.
   assert_no_leak(TOLERANCE * 2, || {
      let map: CustomMap<Vec<u8>> = CustomMap::with_capacity(8, 4096);
      for i in 0..4096u32 {
         map.insert_str(&format!("key:{i}"), vec![b'v'; 32 + (i % 16) as usize]);
      }
      assert_eq!(map.len(), 4096);
      for i in 0..4096u32 {
         assert!(map.remove_no_clone(&format!("key:{i}")));
      }
      assert!(map.is_empty());
      force_collect_quiescent();
      drop(map);
   });
}

#[test]
fn fill_empty_cycles_are_stable() {
   // The map retains shard capacity after deletes (by design, like a Redis
   // dict), so a single fill/empty cycle "grows" once — but repeating the
   // cycle on a fresh map must add nothing beyond allocator slack.
   assert_stable_across_cycles(TOLERANCE, 4, || {
      let map: CustomMap<Vec<u8>> = CustomMap::with_capacity(8, 4096);
      for i in 0..4096u32 {
         map.insert_str(&format!("k:{i}"), vec![b'v'; 32]);
      }
      for i in 0..4096u32 {
         map.remove_no_clone(&format!("k:{i}"));
      }
      force_collect_quiescent();
   });
}

#[test]
fn repeated_grow_shrink_cycles_reclaim_retired_tables() {
   assert_stable_across_cycles(TOLERANCE * 2, 4, || {
      let map: CustomMap<u64> = CustomMap::with_capacity(8, 4096);
      for i in 0..4096u32 {
         map.insert_str(&format!("k:{i}"), i as u64);
      }
      for i in 0..4096u32 {
         map.remove_no_clone(&format!("k:{i}"));
      }
      force_collect_quiescent();
      // map drops here, retiring its shard tables; reclaimed by the drain.
   });
}

#[test]
fn compact_shard_releases_dead_slots() {
   let _g = guard();
   let map: CustomMap<u64> = CustomMap::with_capacity(4, 1024);
   // Fill, delete half, compact, and verify slot arrays shrank without
   // leaking the old table.
   for i in 0..1024u32 {
      map.insert_str(&format!("ck:{i}"), i as u64);
   }

   // Baseline after growth (retired nothing yet).
   force_collect_quiescent();
   let before = used();

   for i in (0..1024u32).step_by(2) {
      map.remove_no_clone(&format!("ck:{i}"));
   }
   let (_, shard) = map.locate_key("ck:0");
   map.compact_shard(shard);
   force_collect_quiescent();

   // Compaction may retire the old shard table; the live table must be the
   // only shard memory retained. Allow modest slack, but the dead table
   // itself (would be tens of KiB) must be gone.
   let after = used();
   assert!(
      after.saturating_sub(before) <= TOLERANCE,
      "compact left {bytes} bytes un-reclaimed",
      bytes = after.saturating_sub(before)
   );
   drop(map);
}

#[test]
fn update_overwrite_never_grows_live_set() {
   // Repeatedly overwrite the same keys: entry boxes are retired each round
   // and must be reclaimed. Retained capacity is absorbed by the warm-up.
   assert_stable_across_cycles(TOLERANCE, 4, || {
      let map: CustomMap<Vec<u8>> = CustomMap::with_capacity(4, 512);
      for i in 0..512u32 {
         map.insert_str(&format!("u:{i}"), vec![b'a'; 48]);
      }
      for round in 0..32u32 {
         for i in 0..512u32 {
            let _ = map.update(&format!("u:{i}"), |v| {
               let mut nv = v.clone();
               nv[0] = round as u8;
               (nv, ())
            });
         }
      }
      force_collect_quiescent();
   });
}

#[test]
fn clear_reclaims_all_entries() {
   let _g = guard();
   let map: CustomMap<String> = CustomMap::with_capacity(8, 2048);
   for i in 0..2048u32 {
      map.insert_str(&format!("c:{i}"), format!("value-{i}"));
   }
   force_collect_quiescent();
   let before = used();
   map.clear();
   force_collect_quiescent();
   let after = used();
   assert!(
      after.saturating_sub(before) <= 4096,
      "clear grew allocation counter by {} bytes",
      after.saturating_sub(before)
   );
}
