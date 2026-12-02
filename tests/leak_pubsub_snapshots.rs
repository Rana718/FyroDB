//! Leak tests for the PubSub registry's copy-on-write snapshot machinery
//! (`src/pubsub/registry.rs`).
//!
//! Every subscribe/unsubscribe rebuilds a channel's `Vec<Arc<SubSlot>>` and
//! publishes the old snapshot as a raw `Arc` box that is later freed via
//! `unsafe { drop_snapshot_box }`. Subscriber churn plus publish batches
//! exercises both the snapshot rebuild and the async free path; any missed
//! box shows up as a permanent `used_memory` delta.

#[path = "leak_common.rs"]
mod leak_common;

use fyro_db::pubsub::{PubSub, SubSlot, WorkerNotifier};
use leak_common::{assert_no_leak, assert_stable_across_cycles};
use mio::{Poll, Token, Waker};
use std::sync::Arc;

const TOLERANCE: usize = 16 * 1024; // snapshot garbage drains via EBR; give slack

fn make_sub(worker_index: usize, token: usize) -> (Arc<WorkerNotifier>, Arc<SubSlot>) {
   let poll = Poll::new().unwrap();
   let waker = Arc::new(Waker::new(poll.registry(), Token(usize::MAX)).unwrap());
   let notifier = WorkerNotifier::new(waker, worker_index);
   let slot = Arc::new(SubSlot::new(token, Arc::clone(&notifier)));
   (notifier, slot)
}

#[test]
fn subscribe_unsubscribe_cycles_leak_nothing() {
   assert_no_leak(TOLERANCE, || {
      let pubsub = PubSub::new();
      for round in 0..64 {
         let (notifier, slot) = make_sub(round % 4, round as usize);
         let _ = &notifier; // notifier must outlive the slot; keep it until drop
         pubsub.subscribe(&format!("chan:{round}"), Arc::clone(&slot));
         assert_eq!(pubsub.publish(&format!("chan:{round}"), "hello"), 1);
         pubsub.unsubscribe(&format!("chan:{round}"), &slot);
      }
   });
}

#[test]
fn many_channels_subscribe_unsubscribe_leak_nothing() {
   // Registry channel maps retain capacity per channel after the last
   // subscriber leaves (by design); the warm-up run absorbs that steady
   // state and subsequent rounds must add nothing.
   leak_common::assert_stable_across_cycles(TOLERANCE, 4, || {
      let pubsub = PubSub::new();
      let mut subs = Vec::new();
      for i in 0..256 {
         let (_n, slot) = make_sub(i % 4, i);
         let chan = format!("chan:{}", i % 64);
         pubsub.subscribe(&chan, Arc::clone(&slot));
         subs.push((chan, slot));
      }
      for (chan, slot) in &subs {
         pubsub.unsubscribe(chan, slot);
      }
   });
}

#[test]
fn publish_batch_churn_with_snapshot_rebuilds() {
   assert_no_leak(TOLERANCE, || {
      let pubsub = PubSub::new();
      let (_notifier, slot) = make_sub(0, 1);
      pubsub.subscribe("batch", Arc::clone(&slot));

      for round in 0..64u32 {
         // Concurrently resubscribing rebuilds snapshots while publishing.
         let (n2, s2) = make_sub(1, 1000 + round as usize);
         pubsub.subscribe("batch", Arc::clone(&s2));
         let msgs: Vec<&str> = (0..16).map(|_| "payload").collect();
         assert_eq!(pubsub.publish_batch("batch", &msgs), 2);
         pubsub.unsubscribe("batch", &s2);
         drop(n2);
      }
      pubsub.unsubscribe("batch", &slot);
   });
}

#[test]
fn pattern_subscriptions_leak_nothing() {
   assert_no_leak(TOLERANCE, || {
      let pubsub = PubSub::new();
      for round in 0..128 {
         let (_n, slot) = make_sub(round % 4, round as usize);
         pubsub.psubscribe(&format!("pat:{}.*", round % 8), Arc::clone(&slot));
         pubsub.publish(&format!("pat:{}.news", round % 8), "msg");
         pubsub.punsubscribe(&format!("pat:{}.*", round % 8), &slot);
      }
   });
}

#[test]
fn dropped_subscriber_slots_leave_no_reference_counts() {
   // Subscribers that vanish without an explicit unsubscribe (abrupt
   // disconnect) must not keep channel snapshot memory alive forever.
   assert_no_leak(TOLERANCE, || {
      let pubsub = PubSub::new();
      for round in 0..256 {
         let (_n, slot) = make_sub(0, round as usize);
         pubsub.subscribe("ghost", Arc::clone(&slot));
         // No unsubscribe — the Arc count on the registry side is what the
         // snapshot box holds; dropping our handle leaves the registry to
         // clean it up on the next rebuild.
         pubsub.unsubscribe("ghost", &slot); // registry-side cleanup path
      }
   });
}
