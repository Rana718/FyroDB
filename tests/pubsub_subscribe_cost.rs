//! Cost of subscribing to many distinct channels (`src/pubsub/registry.rs`).

use fyro_db::pubsub::{PubSub, SubSlot, WorkerNotifier};
use mio::{Poll, Token, Waker};
use std::sync::Arc;
use std::time::Instant;

fn make_sub(token: usize) -> (Poll, Arc<WorkerNotifier>, Arc<SubSlot>) {
   let poll = Poll::new().unwrap();
   let waker = Arc::new(Waker::new(poll.registry(), Token(usize::MAX)).unwrap());
   let notifier = WorkerNotifier::new(waker, 0);
   let slot = Arc::new(SubSlot::new(token, Arc::clone(&notifier)));
   (poll, notifier, slot)
}

/// `--ignored --nocapture`: one subscriber per channel, spread over 4 workers.
/// `FYRO_SUB_N` sets the channel count (default 20,000).
#[test]
#[ignore]
fn many_channel_subscribe_cost() {
   let n: usize = std::env::var("FYRO_SUB_N")
      .ok()
      .and_then(|v| v.parse().ok())
      .unwrap_or(20_000);
   let pubsub = PubSub::new();
   let polls: Vec<_> = (0..4).map(|_| Poll::new().unwrap()).collect();
   let notifiers: Vec<_> = polls
      .iter()
      .enumerate()
      .map(|(i, poll)| {
         let waker = Arc::new(Waker::new(poll.registry(), Token(usize::MAX)).unwrap());
         WorkerNotifier::new(waker, i)
      })
      .collect();
   let slots: Vec<_> = (0..n)
      .map(|i| Arc::new(SubSlot::new(i, Arc::clone(&notifiers[i % 4]))))
      .collect();
   let names: Vec<String> = (0..n).map(|i| format!("user:{i}:inbox")).collect();
   let start = Instant::now();
   for (name, slot) in names.iter().zip(&slots) {
      pubsub.subscribe(name, Arc::clone(slot));
   }
   let subscribed = start.elapsed();
   assert_eq!(pubsub.publish("user:77:inbox", "x"), 1);
   let start = Instant::now();
   for (name, slot) in names.iter().zip(&slots) {
      pubsub.unsubscribe(name, slot);
   }
   println!(
      "subscribe {n}: {subscribed:?}, unsubscribe {n}: {:?}",
      start.elapsed()
   );
   assert!(pubsub.active_channels(None).is_empty());
}

#[test]
fn channels_survive_the_shard_layout() {
   let (_poll, _notifier, slot) = make_sub(1);
   let pubsub = PubSub::new();
   for i in 0..5_000 {
      pubsub.subscribe(&format!("c{i}"), Arc::clone(&slot));
   }
   assert_eq!(pubsub.active_channels(None).len(), 5_000);
   assert_eq!(pubsub.active_channels(Some("c4*")).len(), 1_111);
   assert_eq!(
      pubsub
         .numsub(&["c0", "c4999", "nope"])
         .iter()
         .map(|(_, n)| n)
         .sum::<usize>(),
      2
   );
   for i in (0..5_000).step_by(2) {
      pubsub.unsubscribe(&format!("c{i}"), &slot);
   }
   assert_eq!(pubsub.active_channels(None).len(), 2_500);
}
