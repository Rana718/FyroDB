//! Leak tests for search index hooks (`src/search/hooks.rs`) and cluster
//! replication bookkeeping (`MutationLog`, codec buffers, replica mutation
//! application in `src/cluster/replication.rs`).
//!
//! The HookObserver is attached to the store's map by `with_config_workers`,
//! so every set/del under a matching prefix writes into the search index;
//! deleting a doc must release its postings. Cluster-side, mutation log
//! wraparound and codec round-trips must recycle their buffers.

#[path = "leak_common.rs"]
mod leak_common;

mod common;

use common::set_str;
use fyro_db::cluster::{
   MutationKind, MutationLog, MutationRecord, decode_replication_message,
   encode_replication_message,
};
use fyro_db::search::{FieldDef, FieldType, IndexDef, StorageKind};
use leak_common::assert_no_leak;
use std::sync::atomic::AtomicU64;

const TOLERANCE: usize = 128 * 1024;

fn text_index(name: &str, prefix: &str) -> IndexDef {
   IndexDef {
      name: name.to_string(),
      prefixes: vec![prefix.to_string()],
      storage: StorageKind::Hash,
      fields: vec![FieldDef {
         name: "title".to_string(),
         alias: None,
         field_type: FieldType::Text,
         sortable: false,
         no_index: false,
         separator: ',',
         vector: None,
      }],
      created_at_ms: fyro_db::storage::value::now_ms(),
      num_docs: AtomicU64::new(0),
   }
}

#[test]
fn indexed_docs_release_postings_on_delete() {
   assert_no_leak(TOLERANCE, || {
      let store = common::store();
      store
         .search_state()
         .create(text_index("idx", "doc:"))
         .unwrap();

      // Every set goes through the HookObserver into the postings map.
      for i in 0..1024u32 {
         let k = format!("doc:{i}");
         let json = format!(r#"{{"title":"alpha beta gamma {} title words"}}"#, i % 16);
         store.set(&k, store_value_json(&json));
      }
      for i in 0..1024u32 {
         assert!(store.del(&format!("doc:{i}")));
      }
      store.search_state().drop_index("idx").unwrap();
   });
}

#[test]
fn index_create_drop_cycles_leak_nothing() {
   assert_no_leak(TOLERANCE, || {
      let store = common::store();
      for round in 0..64 {
         let name = format!("idx{round}");
         store
            .search_state()
            .create(text_index(&name, &format!("p{round}:")))
            .unwrap();
         for i in 0..16u32 {
            set_str(&store, &format!("p{round}:{i}"), "hello world");
         }
         store.search_state().drop_index(&name).unwrap();
      }
   });
}

#[test]
fn repeated_set_updates_index_in_place() {
   assert_no_leak(TOLERANCE, || {
      let store = common::store();
      store
         .search_state()
         .create(text_index("idx", "hot:"))
         .unwrap();
      for round in 0..64u32 {
         for i in 0..64u32 {
            let json = format!(r#"{{"title":"term{round} doc {i}"}}"#);
            store.set(&format!("hot:{i}"), store_value_json(&json));
         }
      }
      for i in 0..64u32 {
         store.del(&format!("hot:{i}"));
      }
      store.search_state().drop_index("idx").unwrap();
   });
}

/// Build a string StoreValue holding a JSON document payload.
fn store_value_json(s: &str) -> fyro_db::storage::value::StoreValue {
   fyro_db::storage::value::StoreValue::json_str(s)
}

#[test]
fn mutation_log_wraparound_reclaims_old_records() {
   use fyro_db::storage::rdb::encode_single_value;
   use fyro_db::storage::value::StoreValue;

   let cap = 32;
   let mut log = MutationLog::new(cap);
   // Offsets must be strictly sequential starting at the log's first
   // expected offset (1); anything else is an OffsetRegression.
   for i in 1..=4096u32 {
      let key = format!("ml:{i}");
      let value = encode_single_value(&StoreValue::string("v".repeat(64))).unwrap();
      log.append(MutationRecord {
         offset: i as u64,
         slot: fyro_db::cluster::hash_slot(key.as_bytes()),
         kind: MutationKind::Set,
         key: key.into_bytes(),
         value,
         expire_at_ms: None,
      })
      .unwrap();
   }
   // Ring buffer: only the last `cap` records survive; earlier values must
   // have been dropped, not accumulated.
   assert!(log.len() <= cap);
   drop(log);
}

#[test]
fn replication_entry_codec_roundtrips_recycle_buffers() {
   use fyro_db::cluster::{MutationRecord, ReplicationMessage};
   use fyro_db::storage::rdb::encode_single_value;
   use fyro_db::storage::value::StoreValue;

   assert_no_leak(TOLERANCE, || {
      for round in 0..512u32 {
         let key = format!("codec:{round}");
         let value = encode_single_value(&StoreValue::string("x".repeat(128))).unwrap();
         let record = MutationRecord {
            offset: round as u64,
            slot: fyro_db::cluster::hash_slot(key.as_bytes()),
            kind: MutationKind::Set,
            key: key.into_bytes(),
            value,
            expire_at_ms: None,
         };
         let message = ReplicationMessage::Entry(std::sync::Arc::new(record));
         let bytes = encode_replication_message(&message).unwrap();
         assert_eq!(decode_replication_message(&bytes).unwrap(), message);
         drop(bytes);
         drop(message);
      }
   });
}

#[test]
fn replica_mutation_churn_leaks_nothing() {
   use fyro_db::storage::rdb::encode_single_value;
   use fyro_db::storage::value::StoreValue;

   assert_no_leak(TOLERANCE, || {
      let store = common::store();
      // Apply replica-style mutations repeatedly: each applies a set to the
      // live map and each delete must free the value.
      for round in 0..256u32 {
         let key = format!("rep:{round}");
         let value = encode_single_value(&StoreValue::string("y".repeat(96))).unwrap();
         store
            .apply_replica_mutation(&MutationRecord {
               offset: round as u64,
               slot: fyro_db::cluster::hash_slot(key.as_bytes()),
               kind: MutationKind::Set,
               key: key.into_bytes(),
               value,
               expire_at_ms: None,
            })
            .unwrap();
      }
      for round in 0..256u32 {
         let key = format!("rep:{round}");
         store
            .apply_replica_mutation(&MutationRecord {
               offset: 1000 + round as u64,
               slot: fyro_db::cluster::hash_slot(key.as_bytes()),
               kind: MutationKind::Delete,
               key: key.into_bytes(),
               value: Vec::new(),
               expire_at_ms: None,
            })
            .unwrap();
      }
   });
}

// Keep `common` referenced even if only one test path uses it directly.
#[allow(unused_imports)]
use common as _common;
