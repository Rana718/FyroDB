//! Leak tests for `SmallStr` heap/free paths (`src/storage/value/small_str.rs`).
//!
//! `SmallStr` keeps <= 23 bytes inline and spills to a manual heap box above
//! that, freeing via `unsafe { Box::from_raw }` in its `Drop`. These tests
//! cycle inline→heap→shrink→drop and verify the tracked allocation counter
//! returns to baseline — any missed `Drop` free path shows up immediately.

#[path = "leak_common.rs"]
mod leak_common;

mod common;

use fyro_db::storage::value::SmallStr;
use leak_common::{assert_no_leak, drain, guard, used};

const TOLERANCE: usize = 4096; // 4 KiB slack for allocator/counter noise

/// Build a SmallStr of exactly `n` bytes, alternating inline (<=23) and
/// heap (>23) representations.
fn make_str(n: usize, seed: u8) -> SmallStr {
   let s: Vec<u8> = (0..n)
      .map(|i| (seed as usize).wrapping_add(i) as u8 | 1)
      .collect();
   // ASCII-only so `as_str` stays valid everywhere.
   let s: Vec<u8> = s.iter().map(|b| 33 + (b % 90)).collect();
   SmallStr::from_slice(&s)
}

#[test]
fn drop_returns_heap_allocations() {
   assert_no_leak(TOLERANCE, || {
      for round in 0..64u8 {
         // Heap-sized (>23 bytes) strings must all be freed on drop.
         let strs: Vec<SmallStr> = (0..256).map(|i| make_str(24 + (i % 64), round)).collect();
         assert!(strs.iter().all(|s| s.len() > 23));
         // Touch them so the heap pointer is actually dereferenced.
         let total: usize = strs.iter().map(|s| s.len()).sum();
         assert!(total > 0);
         drop(strs);
      }
   });
}

#[test]
fn inline_strings_never_touch_the_heap_counter() {
   let _g = guard();
   drain();
   let before_vec = used();
   // Preallocate the Vec so we only measure SmallStr heap spills, not the container.
   let mut strs = Vec::with_capacity(2048);
   let before = used();

   // 23 bytes is the largest inline representation; none of these may
   // allocate. If they did, used_memory would grow without a matching free.
   for i in 0..2048 {
      strs.push(make_str(23, i as u8));
   }
   let during = used();
   assert_eq!(
      during, before,
      "inline SmallStr allocated heap bytes: {} -> {}",
      before, during
   );
   drop(strs);
   drain();
   assert!(
      used().saturating_sub(before_vec) <= TOLERANCE,
      "drop(strs) left {} bytes above baseline",
      used().saturating_sub(before_vec)
   );
}

#[test]
fn shrink_to_inline_frees_heap_box() {
   assert_no_leak(TOLERANCE, || {
      for _ in 0..256 {
         let mut s = make_str(128, 7); // heap-backed
         s.overwrite_str("short"); // should shrink back to inline
         assert!(s.len() <= 23);
         drop(s);
      }
   });
}

#[test]
fn grow_via_push_str_keeps_accounting_balanced() {
   assert_no_leak(TOLERANCE, || {
      for i in 0..256u32 {
         let mut s = make_str(4, i as u8);
         // push_str repeatedly crosses the inline->heap spill threshold.
         for j in 0..32 {
            s.push_str(&"x".repeat((j % 9) + 1));
         }
         assert!(s.len() > 23);
         // overwrite_bytes back down: heap box is released or reallocated.
         s.overwrite_bytes(&[b'y'; 8]);
         drop(s);
         let _ = i;
      }
   });
}

#[test]
fn into_string_and_into_bytes_transfer_ownership() {
   assert_no_leak(TOLERANCE, || {
      for i in 0..512u32 {
         let big = make_str(96 + (i % 32) as usize, i as u8);
         let owned = big.into_string(); // consumes; frees SmallStr box
         assert!(!owned.is_empty());
         let bytes = owned.into_bytes();
         assert!(!bytes.is_empty());
      }
   });
}

#[test]
fn store_roundtrip_set_delete_small_and_large_values() {
   use common::store;
   use fyro_db::storage::value::StoreValue;

   // The store's shard capacity is retained after the delete storm (by
   // design); stability across repeats is the leak-relevant assertion.
   leak_common::assert_stable_across_cycles(16 * 1024, 2, || {
      let store = store();
      for i in 0..2048u32 {
         let k = format!("str:{i}");
         // Alternate small (inline) and large (heap) values.
         let val = if i % 2 == 0 {
            format!("v{i}")
         } else {
            format!("large-value-{}", "z".repeat(120 + (i % 64) as usize))
         };
         store.set(&k, StoreValue::string(val));
      }
      for i in 0..2048u32 {
         assert!(store.del(&format!("str:{i}")));
      }
   });
}
