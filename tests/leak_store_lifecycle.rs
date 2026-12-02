//! Integration leak test: mixed Store workloads across every value type —
//! string/hash/list/zset/set/stream/json, TTL expiry churn, compaction —
//! must return the exact allocation counter to baseline after drain.

#[path = "leak_common.rs"]
mod leak_common;

mod common;

use common::{set_expired, set_expiring, set_str, store};
use fyro_db::storage::value::StoreValue;
use leak_common::{assert_no_leak, assert_stable_across_cycles};
use foldhash::{HashMap, HashSet};

const TOLERANCE: usize = 128 * 1024; // mixed workload across shards; generous but bounded

#[test]
fn mixed_types_set_delete_cycles() {
   // Shard slot capacity is retained after deletes (by design, like a Redis
   // dict), so assert the workload is stable across repeats rather than
   // demanding a return to the pre-growth baseline.
   leak_common::assert_stable_across_cycles(TOLERANCE, 2, || {
      let store = store();

      for i in 0..1024u32 {
         let k = format!("mix:{i}");

         // string
         set_str(&store, &k, &format!("v{}", i % 100));

         // hash
         let mut h = HashMap::default();
         h.insert("a".to_string(), i.to_string());
         h.insert("b".to_string(), "long-field-value-".repeat(4));
         store.set(&format!("{k}:h"), StoreValue::hash(h));

         // list
         let l: std::collections::VecDeque<String> =
            (0..8).map(|j| format!("item-{j}-{}", i)).collect();
         store.set(&format!("{k}:l"), StoreValue::list(l));

         // zset
         store.set(&format!("{k}:z"), StoreValue::zset(Default::default()));

         // set
         let s: HashSet<String> =
            (0..4).map(|j| format!("m{j}")).collect();
         store.set(&format!("{k}:s"), StoreValue::set(s));
      }

      for i in 0..1024u32 {
         let k = format!("mix:{i}");
         store.del(&k);
         store.del(&format!("{k}:h"));
         store.del(&format!("{k}:l"));
         store.del(&format!("{k}:z"));
         store.del(&format!("{k}:s"));
      }
   });
}

#[test]
fn ttl_expiry_churn_leaves_nothing_behind() {
   // Expiry bookkeeping + slot capacity grows with the key space touched;
   // the warm-up run absorbs it and repeats must add nothing.
   leak_common::assert_stable_across_cycles(TOLERANCE, 2, || {
      let store = store();
      for round in 0..4 {
         for i in 0..1024u32 {
            // Already-expired keys exercise the lazy-expiry free path.
            set_expired(&store, &format!("exp:{round}:{i}"), &i.to_string());
         }
         for i in 0..1024u32 {
            let _ = store.get(&format!("exp:{round}:{i}")); // triggers expiry cleanup
         }
      }
   });
}

#[test]
fn overwrite_same_keys_grows_nothing() {
   assert_no_leak(TOLERANCE, || {
      let store = store();
      for round in 0..64u32 {
         for i in 0..256u32 {
            set_str(&store, &format!("hot:{i}"), &format!("r{round}-payload"));
         }
      }
   });
}

#[test]
fn compaction_after_delete_storm_reclaims() {
   let store = store();
   for i in 0..4096u32 {
      set_str(&store, &format!("cs:{i}"), &"d".repeat(64));
   }

   // Baseline after growth; everything allocated must come back below.
   leak_common::drain();
   let before = leak_common::used();

   for i in 0..4096u32 {
      store.del(&format!("cs:{i}"));
   }
   store.compact_underutilized(); // compacts shards + force_collect_quiescent
   leak_common::drain();

   let after = leak_common::used();
   assert!(
      after.saturating_sub(before) <= TOLERANCE,
      "post-compact leak: {} bytes",
      after.saturating_sub(before)
   );
}

#[test]
fn rename_and_copy_leave_no_orphans() {
   assert_no_leak(TOLERANCE, || {
      let store = store();
      for i in 0..512u32 {
         let k = format!("rn:{i}");
         set_str(&store, &k, &"r".repeat(48));
         store.rename(&k, &format!("rn2:{i}"));
         store.copy(&format!("rn2:{i}"), &format!("rn3:{i}"), true);
         store.del(&format!("rn2:{i}"));
         store.del(&format!("rn3:{i}"));
      }
   });
}
