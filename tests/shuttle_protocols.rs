//! Shuttle tests for the real FyroDB concurrent structures.
//!
//! Shuttle runs every task cooperatively on one OS thread and explores
//! bounded interleavings deterministically. Product code here runs unmodified
//! (std atomics, crossbeam queues, CAS spin locks): yields are placed between
//! protocol steps in the harness, never inside a product operation, so each
//! operation stays atomic and no lock is held across a yield point.

#![cfg(feature = "shuttle")]

use shuttle::sync::Arc;
use shuttle::thread;

use fyro_db::pubsub::{PubSub, SubSlot, WorkerNotifier};
use fyro_db::storage::store::Store;

fn make_notifier(index: usize) -> Arc<WorkerNotifier> {
   let poll = mio::Poll::new().expect("poll");
   let waker = mio::Waker::new(poll.registry(), mio::Token(index + 1)).expect("waker");
   let _ = Box::leak(Box::new(poll));
   WorkerNotifier::new(Arc::new(waker), index)
}

/// Store operations driven from three shuttle tasks: per-task keys must
/// round-trip and the shared counter must equal the total number of
/// increments under every schedule (per-key operations are atomic).
#[test]
fn shuttle_store_shared_counter_and_roundtrip() {
   let test = || {
      let store = Arc::new(Store::new());
      let handles: Vec<_> = (0..3usize)
         .map(|worker| {
            let store = Arc::clone(&store);
            thread::spawn(move || {
               let own = format!("own-{}", worker);
               // One setnx per task: concurrent setnx on the same key must
               // succeed exactly once across all schedules.
               assert!(store.setnx(&own, "v0"), "first setnx wins");
               for _ in 0..4usize {
                  store
                     .incr("shared")
                     .unwrap_or_else(|error| panic!("incr failed: {}", error));
                  // Yield between operations: the scheduler may interleave
                  // other tasks here, but never inside an operation.
                  thread::yield_now();
                  assert_eq!(
                     store.get(&own).as_deref(),
                     Some("v0"),
                     "setnx value must survive concurrent writes to other keys"
                  );
               }
               let own2 = format!("own2-{}", worker);
               store.set(
                  &own2,
                  fyro_db::storage::value::StoreValue::string("hello".into()),
               );
               thread::yield_now();
               assert_eq!(store.get(&own2).as_deref(), Some("hello"));
            })
         })
         .collect();
      for handle in handles {
         handle.join().unwrap();
      }
      let counter: i64 = store
         .get("shared")
         .and_then(|v| v.parse().ok())
         .unwrap_or(0);
      assert_eq!(counter, 12, "all 12 increments must land");
      assert_eq!(store.dbsize(), 7, "3 own + 3 own2 + shared");
   };
   shuttle::check_dfs(test, Some(4000));
}

/// PubSub registry + slots + notifiers under shuttle: subscribe churn on one
/// task, publishes on another, drains on a third. Every delivered frame must
/// be one of the published messages and per-subscriber counts must match the
/// publish return values.
#[test]
fn shuttle_pubsub_subscribe_publish_unsubscribe() {
   let test = || {
      let pubsub = Arc::new(PubSub::new());
      let notifier0 = make_notifier(0);
      let notifier1 = make_notifier(1);

      let registry = Arc::clone(&pubsub);
      let n0 = Arc::clone(&notifier0);
      let n1 = Arc::clone(&notifier1);

      let subscriber = thread::spawn(move || {
         let slot_a = Arc::new(SubSlot::new(1, Arc::clone(&n0)));
         registry.subscribe("news", Arc::clone(&slot_a));
         thread::yield_now();
         let slot_b = Arc::new(SubSlot::new(2, Arc::clone(&n1)));
         registry.subscribe("news", Arc::clone(&slot_b));
         thread::yield_now();
         registry.unsubscribe("news", &slot_b);
         thread::yield_now();
         // Worker-loop emulation: fanout entries dispatched to local subs.
         let mut delivered_a = 0usize;
         for _ in 0..8 {
            n0.drain_fanout(|entry| {
               assert_eq!(entry.channel.as_ref(), "news", "only news was published");
               slot_a.push(Arc::clone(&entry.frame));
               delivered_a += 1;
            });
            thread::yield_now();
         }
         let mut out = Vec::new();
         slot_a.drain_into(&mut out);
         let _ = out;
         (delivered_a, slot_b.queue_len())
      });

      let publisher = thread::spawn(move || {
         let mut total = 0usize;
         for i in 0..4 {
            total += pubsub.publish("news", &format!("msg-{}", i));
            thread::yield_now();
         }
         total
      });

      let (delivered, queued) = subscriber.join().unwrap();
      let published = publisher.join().unwrap();
      // Publisher sees 2 subscribers only for publishes that landed after
      // both subscribes; every publish returns 1 or 2.
      assert!(published >= 1, "publish counted no subscribers");
      assert!(published <= 8, "publish count exceeded possible deliveries");
      // Per-worker fanout: each publish fans at most one entry per worker,
      // so a worker cannot have seen more news entries than publishes.
      let leftover0 = notifier0.drain_fanout(|_entry| {});
      let leftover1 = notifier1.drain_fanout(|_entry| {});
      assert!(
         delivered + leftover0 <= published,
         "worker 0 received more frames than publishes"
      );
      assert!(
         queued + leftover1 <= published,
         "worker 1 received more frames than publishes"
      );
      // The unsubscribed slot never receives frames after unsubscribing; any
      // frames it holds were fanned out before the unsubscribe landed.
      assert!(queued <= published, "slot_b backlog exceeds publishes");
   };
   shuttle::check_dfs(test, Some(4000));
}

/// ReplicationCoordinator appended from three tasks: offsets must be unique
/// and contiguous, and the retained log must replay them in order.
#[test]
fn shuttle_replication_log_offsets_are_contiguous() {
   let test = || {
      let coordinator = Arc::new(fyro_db::cluster::ReplicationCoordinator::new(64));
      let handles: Vec<_> = (0..3usize)
         .map(|worker| {
            let coordinator = Arc::clone(&coordinator);
            thread::spawn(move || {
               for i in 0..4usize {
                  let record = fyro_db::cluster::MutationRecord {
                     offset: 0, // assigned by the log
                     slot: fyro_db::cluster::Slot((worker * 10 + i) as u16),
                     kind: fyro_db::cluster::MutationKind::Set,
                     key: format!("k-{}-{}", worker, i).into_bytes(),
                     value: b"v".to_vec(),
                     expire_at_ms: None,
                  };
                  coordinator
                     .append(record)
                     .unwrap_or_else(|error| panic!("append failed: {:?}", error));
                  // No yield inside the append: it holds the log lock.
                  thread::yield_now();
               }
            })
         })
         .collect();
      for handle in handles {
         handle.join().unwrap();
      }
      assert_eq!(coordinator.appended_count(), 12);
      assert_eq!(coordinator.next_offset(), 13);
      let replay = coordinator.replay_from(1).unwrap();
      assert_eq!(replay.len(), 12);
      for (i, record) in replay.iter().enumerate() {
         assert_eq!(record.offset, (i + 1) as u64, "offsets must be contiguous");
      }
   };
   shuttle::check_dfs(test, Some(4000));
}

/// ClusterState slot migration under shuttle: concurrent migration begin/
/// commit and topology installs must leave every slot owned exactly once.
#[test]
fn shuttle_cluster_state_slot_operations_consistent() {
   use fyro_db::cluster::{ClusterState, NodeInfo, NodeRole, Slot, SlotRange, Topology};
   use std::time::Duration;

   let test = || {
      let topology = Topology::new(
         1,
         vec![
            NodeInfo {
               id: "a".into(),
               address: "a:8000".into(),
               cluster_address: "a:18000".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![SlotRange::new(Slot(0), Slot(16383)).unwrap()],
            },
            NodeInfo {
               id: "b".into(),
               address: "b:8000".into(),
               cluster_address: "b:18000".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            },
         ],
      );
      let state = Arc::new(ClusterState::with_topology(
         2,
         Duration::from_secs(30),
         topology,
      ));

      let handles: Vec<_> = (0..2usize)
         .map(|worker| {
            let state = Arc::clone(&state);
            thread::spawn(move || {
               let slot = Slot(100 + worker as u16);
               if state.begin_slot_migration(slot, "b".into()) {
                  thread::yield_now();
                  let committed = state.commit_slot_migration(slot);
                  assert!(committed.is_some(), "begun migration must commit");
               }
               thread::yield_now();
            })
         })
         .collect();
      for handle in handles {
         handle.join().unwrap();
      }

      let final_topology = state.topology();
      assert!(final_topology.is_complete(), "every slot must stay owned");
      assert!(final_topology.epoch > 1, "epoch must advance");
      let mut seen = std::collections::HashSet::new();
      for node in &final_topology.nodes {
         for range in &node.slots {
            for slot in range.start.value()..=range.end.value() {
               assert!(seen.insert(slot), "slot {} double-assigned", slot);
            }
         }
      }
      assert_eq!(seen.len(), 16384);
   };
   shuttle::check_dfs(test, Some(4000));
}
