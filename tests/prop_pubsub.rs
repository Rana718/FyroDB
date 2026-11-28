//! Property tests for pub/sub: RESP frame encoders, registry fan-out
//! semantics, subscriber slots and the worker notifier re-arm protocol.

use fyro_db::pubsub::{PubSub, SubSlot, WorkerNotifier};
use fyro_db::utils::util::glob_match_bytes;
use mio::{Poll, Token};
use proptest::prelude::*;
use std::collections::HashMap;
use std::sync::Arc;

/// Reference RESP bulk encoding.
fn ref_bulk(out: &mut Vec<u8>, b: &[u8]) {
   out.push(b'$');
   out.extend_from_slice(b.len().to_string().as_bytes());
   out.extend_from_slice(b"\r\n");
   out.extend_from_slice(b);
   out.extend_from_slice(b"\r\n");
}

fn ref_message(channel: &str, message: &str) -> Vec<u8> {
   let mut out = b"*3\r\n$7\r\nmessage\r\n".to_vec();
   ref_bulk(&mut out, channel.as_bytes());
   ref_bulk(&mut out, message.as_bytes());
   out
}

fn ref_pmessage(pattern: &str, channel: &str, message: &str) -> Vec<u8> {
   let mut out = b"*4\r\n$8\r\npmessage\r\n".to_vec();
   ref_bulk(&mut out, pattern.as_bytes());
   ref_bulk(&mut out, channel.as_bytes());
   ref_bulk(&mut out, message.as_bytes());
   out
}

/// Reference * ? glob (documented FyroDB semantics: no [class] support).
fn ref_glob(pattern: &str, input: &str) -> bool {
   glob_match_bytes(pattern.as_bytes(), input.as_bytes())
}

fn make_notifier(index: usize) -> Arc<WorkerNotifier> {
   let poll = Poll::new().expect("poll");
   let waker = mio::Waker::new(poll.registry(), Token(index + 1)).expect("waker");
   let _ = Box::leak(Box::new(poll)); // keep the registry alive for the waker
   WorkerNotifier::new(Arc::new(waker), index)
}

fn make_slot(token: usize, worker: usize) -> (Arc<SubSlot>, Arc<WorkerNotifier>) {
   let notifier = make_notifier(worker);
   let slot = Arc::new(SubSlot::new(token, Arc::clone(&notifier)));
   (slot, notifier)
}

/// Emulate the worker loop step: fanout entries land on the worker queue and
/// the worker pushes the frame into every local subscriber of the channel.
fn run_worker_fanout(
   notifier: &Arc<WorkerNotifier>,
   exact: &HashMap<String, Vec<usize>>,
   slots: &HashMap<usize, (Arc<SubSlot>, usize)>,
) {
   notifier.drain_fanout(|entry| {
      if let Some(tokens) = exact.get(entry.channel.as_ref()) {
         for token in tokens {
            if let Some((slot, worker)) = slots.get(token) {
               if *worker == notifier.worker_index() {
                  slot.push(Arc::clone(&entry.frame));
               }
            }
         }
      }
   });
}

/// Drain a subscriber queue into its individual frames (all frames are
/// message/pmessage pushes starting with a known multibulk header).
fn drain_frames(slot: &Arc<SubSlot>) -> Vec<Vec<u8>> {
   let mut out = Vec::new();
   slot.drain_into(&mut out);
   split_frames(&out)
}

fn split_frames(bytes: &[u8]) -> Vec<Vec<u8>> {
   const MARKERS: [&[u8]; 2] = [b"*3\r\n$7\r\nmessage\r\n", b"*4\r\n$8\r\npmessage\r\n"];
   let mut frames = Vec::new();
   let mut i = 0;
   let mut current = Vec::new();
   while i < bytes.len() {
      let marker = MARKERS.iter().find(|m| bytes[i..].starts_with(**m));
      if let Some(m) = marker {
         if !current.is_empty() {
            frames.push(std::mem::take(&mut current));
         }
         current.extend_from_slice(m);
         i += m.len();
      } else {
         current.push(bytes[i]);
         i += 1;
      }
   }
   if !current.is_empty() {
      frames.push(current);
   }
   frames
}

#[derive(Debug, Clone, Copy)]
enum Op {
   Subscribe,
   Unsubscribe,
   Psubscribe,
   Punsubscribe,
   Publish,
}

proptest! {
   #![proptest_config(proptest::test_runner::Config::with_cases(256))]

   /// encode_message must be the canonical RESP `message` push frame.
   #[test]
   fn encode_message_is_canonical(channel in "[a-zA-Z0-9_.-]{0,40}", message in ".*{0,60}") {
      prop_assert_eq!(
         fyro_db::pubsub::frame::encode_message(&channel, &message).to_vec(),
         ref_message(&channel, &message)
      );
   }

   /// encode_pmessage must be the canonical RESP `pmessage` push frame.
   #[test]
   fn encode_pmessage_is_canonical(
      pattern in "[a-zA-Z*?]*{0,30}",
      channel in "[a-zA-Z0-9_.-]{0,40}",
      message in ".*{0,60}",
   ) {
      prop_assert_eq!(
         fyro_db::pubsub::frame::encode_pmessage(&pattern, &channel, &message).to_vec(),
         ref_pmessage(&pattern, &channel, &message)
      );
   }

   /// encode_batch(empty) is empty; a batch is the concatenation of the
   /// per-message frames; the batch cache returns identical bytes.
   #[test]
   fn encode_batch_is_concatenation(channel in "[a-z]{0,10}", messages in proptest::collection::vec(".*{0,50}", 0..=6)) {
      let refs: Vec<&str> = messages.iter().map(|m| m.as_str()).collect();
      let batch = fyro_db::pubsub::frame::encode_batch(&channel, &refs).to_vec();
      let expected: Vec<u8> = refs.iter().map(|m| ref_message(&channel, m)).collect::<Vec<_>>().concat();
      prop_assert_eq!(batch.clone(), expected.clone());

      let again = fyro_db::pubsub::frame::encode_batch(&channel, &refs).to_vec();
      prop_assert_eq!(batch, again);
   }

   /// encode_sub_reply is `*3\r\n<kind><channel>:<count>\r\n`.
   #[test]
   fn encode_sub_reply_is_canonical(
      kind in proptest::sample::select(vec!["subscribe", "unsubscribe", "psubscribe", "punsubscribe"]),
      channel in "[a-z]{0,20}",
      count in 0usize..=200000,
   ) {
      let out = fyro_db::pubsub::encode_sub_reply(kind, &channel, count);
      let mut expected = b"*3\r\n".to_vec();
      ref_bulk(&mut expected, kind.as_bytes());
      ref_bulk(&mut expected, channel.as_bytes());
      expected.push(b':');
      expected.extend_from_slice(count.to_string().as_bytes());
      expected.extend_from_slice(b"\r\n");
      prop_assert_eq!(out, expected);
   }

   /// Registry fan-out model: exact subscribers receive one message frame per
   /// publish, pattern subscribers one pmessage per matching pattern, and the
   /// publish return value is exactly the delivery count.
   #[test]
   fn registry_fanout_matches_model(
      ops in proptest::collection::vec(
         (
            proptest::strategy::Union::new(vec![
               proptest::strategy::Just(Op::Subscribe),
               proptest::strategy::Just(Op::Unsubscribe),
               proptest::strategy::Just(Op::Psubscribe),
               proptest::strategy::Just(Op::Punsubscribe),
               proptest::strategy::Just(Op::Publish),
            ]),
            proptest::sample::select(vec!["news".to_string(), "news.sports".to_string(), "weather".to_string()]),
            proptest::num::usize::ANY,
         ),
         0..=24,
      ),
      message in ".*{0,40}",
   ) {
      let pubsub = PubSub::new();
      // Model state.
      let mut exact: HashMap<String, Vec<usize>> = HashMap::new();
      let mut patterns: Vec<(String, usize)> = Vec::new();
      // One notifier per worker index, shared by its subscribers (as in production).
      let mut notifiers: HashMap<usize, Arc<WorkerNotifier>> = HashMap::new();
      let mut slots: HashMap<usize, (Arc<SubSlot>, usize)> = HashMap::new();
      // Expected queue contents per token.
      let mut expected_queue: HashMap<usize, Vec<Vec<u8>>> = HashMap::new();

      for (op, channel, raw) in ops {
         let token = raw % 6 + 1;
         match op {
            Op::Subscribe | Op::Psubscribe => {
               // A connection owns one SubSlot for its lifetime; reuse the
               // token's slot instead of minting a fresh one per subscribe.
               let (slot, worker) = slots
                  .entry(token)
                  .or_insert_with(|| {
                     let notifier = notifiers
                        .entry(token % 3)
                        .or_insert_with(|| make_notifier(token % 3));
                     (Arc::new(SubSlot::new(token, Arc::clone(notifier))), token % 3)
                  })
                  .clone();
               let _ = worker;
               if matches!(op, Op::Subscribe) {
                  pubsub.subscribe(&channel, slot);
                  exact.entry(channel.clone()).or_default().push(token);
               } else {
                  pubsub.psubscribe(&channel, slot);
                  patterns.push((channel.clone(), token));
               }
            }
            Op::Unsubscribe | Op::Punsubscribe => {
               if let Some((slot, _worker)) = slots.get(&token) {
                  if matches!(op, Op::Unsubscribe) {
                     pubsub.unsubscribe(&channel, slot);
                     if let Some(list) = exact.get_mut(&channel) {
                        list.retain(|t| *t != token);
                     }
                  } else {
                     pubsub.punsubscribe(&channel, slot);
                     patterns.retain(|(p, t)| !(p == &channel && t == &token));
                  }
               }
            }
            Op::Publish => {
               let expected_exact = exact.get(&channel).cloned().unwrap_or_default();
               let matching_patterns: Vec<&(String, usize)> = patterns
                  .iter()
                  .filter(|(p, _)| ref_glob(p, &channel))
                  .collect();
               let delivered = pubsub.publish(&channel, &message);
               prop_assert_eq!(
                  delivered,
                  expected_exact.len() + matching_patterns.len(),
                  "publish {} <- {}",
                  channel,
                  message
               );
               for token in &expected_exact {
                  expected_queue
                     .entry(*token)
                     .or_default()
                     .push(ref_message(&channel, &message));
               }
               for (pattern, token) in &matching_patterns {
                  expected_queue
                     .entry(*token)
                     .or_default()
                     .push(ref_pmessage(pattern, &channel, &message));
               }
               // Run the worker dispatch step, then every token's queue must
               // match the model.
               for notifier in notifiers.values() {
                  run_worker_fanout(notifier, &exact, &slots);
               }
               for (token, expected_frames) in &expected_queue {
                  if let Some((slot, _worker)) = slots.get(token) {
                     let got = drain_frames(slot);
                     prop_assert_eq!(got.len(), expected_frames.len(), "token {}", token);
                     // Delivery order between direct pattern pushes and
                     // worker-dispatched exact frames is not an invariant
                     // (the worker runs asynchronously), so compare as
                     // multisets.
                     let mut sorted_got: Vec<&Vec<u8>> = got.iter().collect();
                     sorted_got.sort();
                     let mut sorted_expected: Vec<&Vec<u8>> = expected_frames.iter().collect();
                     sorted_expected.sort();
                     for (i, frame) in sorted_got.iter().enumerate() {
                        prop_assert_eq!(
                           (*frame).clone(),
                           sorted_expected[i].clone(),
                           "token {} frame {}",
                           token,
                           i
                        );
                     }
                     // Restore drained frames so the next publish check sees
                     // the full queue history again.
                     for frame in got {
                        slot.push(Arc::from(frame));
                     }
                  }
               }
            }
         }
      }

      // Final consistency: numsub, numpat and active_channels match the model.
      let channels: Vec<&str> = ["news", "news.sports", "weather"].to_vec();
      for channel in &channels {
         let expected = exact.get(*channel).cloned().unwrap_or_default().len();
         let got = pubsub.numsub(&[channel]);
         prop_assert_eq!(got.len(), 1usize, "numsub {}", channel);
         prop_assert_eq!(got[0].1, expected, "numsub {} count", channel);
      }
      prop_assert_eq!(pubsub.numpat(), patterns.len());
      for channel in &channels {
         let active = pubsub.active_channels(Some(channel));
         let has_subs = !exact.get(*channel).cloned().unwrap_or_default().is_empty();
         prop_assert_eq!(has_subs, !active.is_empty(), "active {}", channel);
      }
   }

   /// publish_batch delivers the batched frame to every exact subscriber;
   /// the return value is the per-message delivery count (max, not sum).
   #[test]
   fn publish_batch_reaches_every_subscriber(
      channel in "[a-z]{1,12}",
      messages in proptest::collection::vec(".*{0,30}", 1..=5),
      subscriber_count in 1usize..=4usize,
   ) {
      let pubsub = PubSub::new();
      let notifier = make_notifier(0);
      let mut slots = Vec::new();
      for token in 1..=subscriber_count {
         let slot = Arc::new(SubSlot::new(token, Arc::clone(&notifier)));
         pubsub.subscribe(&channel, Arc::clone(&slot));
         slots.push(slot);
      }
      let refs: Vec<&str> = messages.iter().map(|m| m.as_str()).collect();
      let delivered = pubsub.publish_batch(&channel, &refs);
      prop_assert_eq!(delivered, subscriber_count, "per-message delivery count");

      // Worker dispatch: every local subscriber of the channel gets the frame.
      notifier.drain_fanout(|entry| {
         for slot in &slots {
            slot.push(Arc::clone(&entry.frame));
         }
      });

      let expected_bytes: Vec<u8> = refs
         .iter()
         .map(|m| ref_message(&channel, m))
         .collect::<Vec<_>>()
         .concat();
      for (i, slot) in slots.iter().enumerate() {
         let mut out = Vec::new();
         slot.drain_into(&mut out);
         prop_assert_eq!(out, expected_bytes.clone(), "subscriber {}", i);
      }
   }

   /// With an active pattern subscriber, publish_batch degrades to
   /// per-message publishes and pattern subscribers receive pmessage frames.
   #[test]
   fn publish_batch_degrades_with_patterns(
      pattern in "n*",
      channel in proptest::sample::select(vec!["news".to_string(), "nope".to_string()]),
      messages in proptest::collection::vec(".*{0,20}", 1..=4),
   ) {
      let pubsub = PubSub::new();
      let (pattern_slot, _notifier) = make_slot(1, 0);
      pubsub.psubscribe(&pattern, Arc::clone(&pattern_slot));
      let (exact_slot, _notifier2) = make_slot(2, 1);
      pubsub.subscribe(&channel, Arc::clone(&exact_slot));

      let refs: Vec<&str> = messages.iter().map(|m| m.as_str()).collect();
      let delivered = pubsub.publish_batch(&channel, &refs);
      let matches = ref_glob(&pattern, &channel);
      prop_assert_eq!(delivered, 1 + usize::from(matches), "max per-message deliveries");

      let pattern_frames = drain_frames(&pattern_slot);
      if matches {
         prop_assert_eq!(pattern_frames.len(), refs.len());
         for (i, frame) in pattern_frames.iter().enumerate() {
            prop_assert_eq!(
               frame.clone(),
               ref_pmessage(&pattern, &channel, &refs[i]),
               "pmessage {}",
               i
            );
         }
      } else {
         prop_assert!(pattern_frames.is_empty());
      }
   }

   /// drain_into_limit stops at the byte bound and keeps the remainder queued;
   /// everything is recoverable afterwards.
   #[test]
   fn drain_limit_partial_behavior(
      frames in proptest::collection::vec(".*{0,30}", 1..=8),
      limit_factor in 1usize..=40usize,
   ) {
      let (slot, _notifier) = make_slot(7, 0);
      let encoded: Vec<Vec<u8>> = frames.iter().map(|m| ref_message("ch", m)).collect();
      for frame in &encoded {
         slot.push(Arc::from(frame.as_slice()));
      }
      prop_assert_eq!(slot.queue_len(), encoded.len());

      let cap = encoded.iter().map(|f| f.len()).max().unwrap();
      let limit = cap.max(1).min(limit_factor * 10);
      let mut out = Vec::new();
      slot.drain_into_limit(&mut out, limit);
      prop_assert!(out.len() <= limit + cap, "drained {} with limit {}", out.len(), limit);
      prop_assert!(out.len() >= limit.min(cap), "must drain up to the limit");

      let mut rest = Vec::new();
      slot.drain_into(&mut rest);
      prop_assert_eq!(slot.queue_len(), 0usize);
      let expected_total: usize = encoded.iter().map(|f| f.len()).sum();
      prop_assert_eq!(out.len() + rest.len(), expected_total);
      let mut all = out;
      all.extend_from_slice(&rest);
      let recovered = split_frames(&all);
      let expected_frames: Vec<Vec<u8>> = encoded;
      prop_assert_eq!(recovered.len(), expected_frames.len());
      for (i, (got, want)) in recovered.iter().zip(expected_frames.iter()).enumerate() {
         prop_assert_eq!(got.clone(), want.clone(), "frame {}", i);
      }
   }
}

/// notify/complete/drains use a re-arm flag; single-threaded cycles must not
/// lose events and must re-arm for the next round.
#[test]
fn worker_notifier_rearm_protocol() {
   let notifier = make_notifier(0);

   notifier.notify(1);
   notifier.notify(2);
   let mut tokens = Vec::new();
   notifier.drain_pending_into(&mut tokens);
   assert_eq!(tokens, vec![1, 2]);

   notifier.notify(3);
   tokens.clear();
   notifier.drain_pending_into(&mut tokens);
   assert_eq!(tokens, vec![3]);

   notifier.complete(fyro_db::pubsub::Completion::Reply {
      token: 9,
      uid: 42,
      bytes: b"+OK\r\n".to_vec(),
   });
   let mut completions = Vec::new();
   notifier.drain_completions(&mut completions);
   assert_eq!(completions.len(), 1);

   // Fan-out entries pushed during the drain callback must be drained in the
   // same pass (the re-arm protocol keeps the loop alive).
   let channel: Arc<str> = Arc::from("ch");
   notifier.notify_fanout(fyro_db::pubsub::FanEntry {
      channel: Arc::clone(&channel),
      frame: Arc::from(&b"frame-1"[..]),
   });
   let mut frames_seen = Vec::new();
   let seen_in_drain = notifier.drain_fanout(|entry| {
      frames_seen.push(entry.frame.to_vec());
      if frames_seen.len() == 1 {
         notifier.notify_fanout(fyro_db::pubsub::FanEntry {
            channel: Arc::clone(&channel),
            frame: Arc::from(&b"frame-2"[..]),
         });
      }
   });
   assert_eq!(seen_in_drain, 2, "callback-pushed entry arrives in the same drain");
   assert_eq!(frames_seen, vec![b"frame-1".to_vec(), b"frame-2".to_vec()]);
   let second = notifier.drain_fanout(|_entry| {});
   assert_eq!(second, 0, "queue must be empty after the re-arm drain");
}

/// SubSlot push/notify/drain cycle keeps notify_pending coherent: after a
/// full drain, new pushes notify again.
#[test]
fn subslot_push_drain_cycle() {
   let notifier = make_notifier(1);
   let slot = Arc::new(SubSlot::new(5, Arc::clone(&notifier)));
   let frame: Arc<[u8]> = Arc::from(&b"$3\r\nabc\r\n"[..]);

   slot.push(frame.clone());
   slot.push(frame.clone());
   assert_eq!(slot.queue_len(), 2);
   assert!(slot.has_pending());

   let mut tokens = Vec::new();
   notifier.drain_pending_into(&mut tokens);
   assert!(tokens.contains(&5), "subscriber notify reached the worker");

   let mut out = Vec::new();
   slot.drain_into(&mut out);
   assert_eq!(out.len(), 18);
   assert_eq!(slot.queue_len(), 0);
   assert!(!slot.has_pending());

   slot.push(frame);
   let mut tokens2 = Vec::new();
   notifier.drain_pending_into(&mut tokens2);
   assert!(tokens2.contains(&5), "post-drain push must notify again");
}

/// The registry's glob supports only `*` and `?`; document the exact current
/// behavior so a Redis-compat decision is visible in the report.
#[test]
fn glob_classes_are_treated_literally() {
   // Current behavior: [class] patterns are matched literally, so a Redis
   // PSUBSCRIBE pattern like `n[12]ws` never matches `news`.
   assert!(!glob_match_bytes(b"n[12]ws", b"news"));
   assert!(glob_match_bytes(b"n[12]ws", b"n[12]ws"));
   assert!(glob_match_bytes(b"h?llo", b"hallo"));
   assert!(glob_match_bytes(b"h*llo", b"heello"));
   assert!(glob_match_bytes(b"*", b"anything"));
   assert!(glob_match_bytes(b"news.*", b"news.sports"));
   assert!(!glob_match_bytes(b"news.*", b"other"));
   assert!(glob_match_bytes(b"pattern", b"pattern"));
   assert!(!glob_match_bytes(b"pattern", b"patterns"));
   assert!(glob_match_bytes(b"pat*", b"patterns"));
   assert!(glob_match_bytes(b"*", b""));
   assert!(!glob_match_bytes(b"?", b""));
}

/// The pattern index buckets by first byte; wildcard-first patterns are
/// checked on every publish.
#[test]
fn pattern_bucket_dispatch() {
   let pubsub = PubSub::new();
   let (s1, _n1) = make_slot(1, 0);
   let (s2, _n2) = make_slot(2, 1);
   pubsub.psubscribe("w*", Arc::clone(&s1));
   pubsub.psubscribe("*x", Arc::clone(&s2));
   assert_eq!(pubsub.numpat(), 2);

   assert_eq!(pubsub.publish("weather", "m"), 1, "w* matches weather");
   assert_eq!(pubsub.publish("box", "m"), 1, "*x matches box");
   assert_eq!(pubsub.publish("sun", "m"), 0);

   pubsub.punsubscribe("*x", &s2);
   assert_eq!(pubsub.numpat(), 1);
   assert_eq!(pubsub.publish("box", "m"), 0);
}
