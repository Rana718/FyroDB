use fyro_db::handler::pubsub_cmds::pubsub_info;
use fyro_db::pubsub::frame::{encode_batch, encode_message, encode_pmessage};
use fyro_db::pubsub::{PubSub, SubSlot, WorkerNotifier, encode_sub_reply};
use mio::{Poll, Token, Waker};
use std::sync::Arc;

fn make_notifier(poll: &Poll, worker_index: usize) -> Arc<WorkerNotifier> {
   let waker = Arc::new(Waker::new(poll.registry(), Token(usize::MAX)).unwrap());
   WorkerNotifier::new(waker, worker_index)
}

fn make_slot(notifier: &Arc<WorkerNotifier>, token: usize) -> Arc<SubSlot> {
   Arc::new(SubSlot::new(token, Arc::clone(notifier)))
}

/// A subscriber plus the notifier of the worker it would live on, so tests
/// can observe where publishing routed the frame.
fn make_sub(worker_index: usize, token: usize) -> (Arc<WorkerNotifier>, Arc<SubSlot>) {
   let poll = Poll::new().unwrap();
   let notifier = make_notifier(&poll, worker_index);
   let slot = make_slot(&notifier, token);
   (notifier, slot)
}

#[test]
fn channels_reply_uses_resp_array_and_respects_pattern_filter() {
   let pubsub = PubSub::new();
   let (_, news) = make_sub(1, 1);
   let (_, other) = make_sub(2, 2);
   pubsub.subscribe("news:rust", news);
   pubsub.subscribe("other", other);

   let mut out = Vec::new();
   pubsub_info(&["PUBSUB", "CHANNELS", "news:*"], &pubsub, &mut out);
   assert_eq!(out, b"*1\r\n$9\r\nnews:rust\r\n");

   out.clear();
   pubsub_info(&["PUBSUB", "CHANNELS", "missing:*"], &pubsub, &mut out);
   assert_eq!(out, b"*0\r\n");
}

#[test]
fn numsub_reply_preserves_requested_channels_and_reports_missing_names() {
   let pubsub = PubSub::new();
   let (_, subscriber) = make_sub(1, 1);
   pubsub.subscribe("existing", Arc::clone(&subscriber));
   pubsub.subscribe("existing", subscriber);

   let mut out = Vec::new();
   pubsub_info(
      &["PUBSUB", "NUMSUB", "existing", "missing", "existing"],
      &pubsub,
      &mut out,
   );
   assert_eq!(
      out,
      b"*6\r\n$8\r\nexisting\r\n:1\r\n$7\r\nmissing\r\n:0\r\n$8\r\nexisting\r\n:1\r\n"
   );

   out.clear();
   pubsub_info(&["PUBSUB", "NUMSUB"], &pubsub, &mut out);
   assert_eq!(out, b"*0\r\n");
}

/// Drain every fanned-out frame queued for one worker.
fn fanout_frames(notifier: &Arc<WorkerNotifier>) -> Vec<(String, Vec<u8>)> {
   let mut out = Vec::new();
   notifier.drain_fanout(|entry| out.push((entry.channel.to_string(), entry.frame.to_vec())));
   out
}

fn drain(slot: &SubSlot) -> Vec<u8> {
   let mut buf = Vec::new();
   slot.drain_into(&mut buf);
   buf
}

fn append_expected_bulk(out: &mut Vec<u8>, bytes: &[u8]) {
   out.extend_from_slice(format!("${}\r\n", bytes.len()).as_bytes());
   out.extend_from_slice(bytes);
   out.extend_from_slice(b"\r\n");
}

fn payloads_at_length_boundaries() -> Vec<String> {
   [0, 9, 10, 99, 100]
      .into_iter()
      .map(|len| "x".repeat(len))
      .chain(["é🦀".to_string()])
      .collect()
}

#[test]
fn message_frames_match_resp_bulk_wire_format_at_length_boundaries() {
   for channel in payloads_at_length_boundaries() {
      for message in payloads_at_length_boundaries() {
         let mut expected = b"*3\r\n$7\r\nmessage\r\n".to_vec();
         append_expected_bulk(&mut expected, channel.as_bytes());
         append_expected_bulk(&mut expected, message.as_bytes());
         assert_eq!(encode_message(&channel, &message).as_ref(), expected);
      }
   }
}

#[test]
fn pattern_message_frames_match_resp_bulk_wire_format_at_length_boundaries() {
   let values = payloads_at_length_boundaries();
   for pattern in &values {
      for channel in &values {
         for message in &values {
            let mut expected = b"*4\r\n$8\r\npmessage\r\n".to_vec();
            append_expected_bulk(&mut expected, pattern.as_bytes());
            append_expected_bulk(&mut expected, channel.as_bytes());
            append_expected_bulk(&mut expected, message.as_bytes());
            assert_eq!(
               encode_pmessage(pattern, channel, message).as_ref(),
               expected
            );
         }
      }
   }
}

#[test]
fn variable_length_batch_frames_match_resp_bulk_wire_format() {
   let messages = payloads_at_length_boundaries();
   let messages: Vec<&str> = messages.iter().map(String::as_str).collect();
   let channel = "batch-é";
   let mut expected = Vec::new();
   for message in &messages {
      expected.extend_from_slice(b"*3\r\n$7\r\nmessage\r\n");
      append_expected_bulk(&mut expected, channel.as_bytes());
      append_expected_bulk(&mut expected, message.as_bytes());
   }
   assert_eq!(encode_batch(channel, &messages).as_ref(), expected);
}

#[test]
fn sub_reply_format() {
   let mut out = Vec::new();
   encode_sub_reply("subscribe", "news", 1, &mut out);
   assert_eq!(out, b"*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n");
}

#[test]
fn sub_reply_zero_count() {
   let mut out = Vec::new();
   encode_sub_reply("unsubscribe", "", 0, &mut out);
   assert_eq!(out, b"*3\r\n$11\r\nunsubscribe\r\n$0\r\n\r\n:0\r\n");
}

#[test]
fn sub_reply_counts_preserve_usize_range() {
   let mut counts = vec![0, 9, 10, usize::MAX];
   if usize::BITS > 63 {
      counts.push(i64::MAX as usize);
      counts.push(i64::MAX as usize + 1);
   }

   for count in counts {
      let mut expected = b"*3\r\n$9\r\nsubscribe\r\n$1\r\nx\r\n".to_vec();
      expected.extend_from_slice(format!(":{count}\r\n").as_bytes());
      let mut out = Vec::new();
      encode_sub_reply("subscribe", "x", count, &mut out);
      assert_eq!(out, expected);
   }
}

#[test]
fn publish_delivers_to_subscriber() {
   let pubsub = Arc::new(PubSub::new());
   let (notifier, slot) = make_sub(0, 1);

   pubsub.subscribe("news", Arc::clone(&slot));
   let count = pubsub.publish("news", "hello");
   assert_eq!(count, 1);

   let frames = fanout_frames(&notifier);
   assert_eq!(frames.len(), 1);
   assert_eq!(frames[0].0, "news");
   assert_eq!(
      frames[0].1,
      b"*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$5\r\nhello\r\n".to_vec()
   );
   assert!(drain(&slot).is_empty());
}

#[test]
fn publish_no_subscribers_returns_zero() {
   let pubsub = Arc::new(PubSub::new());
   assert_eq!(pubsub.publish("empty", "msg"), 0);
}

#[test]
fn publish_to_multiple_subscribers() {
   let pubsub = Arc::new(PubSub::new());
   let (n1, s1) = make_sub(0, 1);
   let (n2, s2) = make_sub(1, 2);

   pubsub.subscribe("ch", Arc::clone(&s1));
   pubsub.subscribe("ch", Arc::clone(&s2));

   let count = pubsub.publish("ch", "hi");
   assert_eq!(count, 2);
   assert_eq!(fanout_frames(&n1).len(), 1);
   assert_eq!(fanout_frames(&n2).len(), 1);
   assert!(drain(&s1).is_empty());
   assert!(drain(&s2).is_empty());
}

#[test]
fn subscription_worker_representatives_keep_deduplication_rules() {
   let pubsub = PubSub::new();
   let (first_worker, first_slot) = make_sub(7, 1);
   let (same_index_worker, same_index_slot) = make_sub(7, 2);
   let (overflow_worker, overflow_slot) = make_sub(64, 3);
   let overflow_slot2 = make_slot(&overflow_worker, 4);
   let (other_overflow_worker, other_overflow_slot) = make_sub(64, 5);
   let (low_index_worker, low_index_slot) = make_sub(2, 6);
   let (high_index_worker, high_index_slot) = make_sub(19, 7);

   pubsub.subscribe("ch", Arc::clone(&first_slot));
   pubsub.subscribe("ch", Arc::clone(&first_slot));
   pubsub.subscribe("ch", Arc::clone(&overflow_slot));
   pubsub.subscribe("ch", Arc::clone(&low_index_slot));
   pubsub.subscribe("ch", Arc::clone(&high_index_slot));
   pubsub.subscribe("ch", Arc::clone(&same_index_slot));
   pubsub.subscribe("ch", Arc::clone(&overflow_slot2));
   pubsub.subscribe("ch", Arc::clone(&other_overflow_slot));

   assert_eq!(pubsub.publish("ch", "message"), 7);
   assert_eq!(fanout_frames(&first_worker).len(), 1);
   assert!(fanout_frames(&same_index_worker).is_empty());
   assert_eq!(fanout_frames(&low_index_worker).len(), 1);
   assert_eq!(fanout_frames(&high_index_worker).len(), 1);
   assert_eq!(fanout_frames(&overflow_worker).len(), 1);
   assert_eq!(fanout_frames(&other_overflow_worker).len(), 1);
}

#[test]
fn unsubscribe_replaces_the_worker_index_representative() {
   let pubsub = PubSub::new();
   let (first_worker, first_slot) = make_sub(7, 1);
   let (second_worker, second_slot) = make_sub(7, 2);

   pubsub.subscribe("ch", Arc::clone(&first_slot));
   pubsub.subscribe("ch", Arc::clone(&second_slot));
   assert_eq!(pubsub.publish("ch", "before"), 2);
   assert_eq!(fanout_frames(&first_worker).len(), 1);
   assert!(fanout_frames(&second_worker).is_empty());

   pubsub.unsubscribe("ch", &first_slot);
   assert_eq!(pubsub.publish("ch", "after"), 1);
   assert!(fanout_frames(&first_worker).is_empty());
   assert_eq!(fanout_frames(&second_worker).len(), 1);

   pubsub.subscribe("ch", Arc::clone(&first_slot));
   assert_eq!(pubsub.publish("ch", "resubscribed"), 2);
   assert!(fanout_frames(&first_worker).is_empty());
   assert_eq!(fanout_frames(&second_worker).len(), 1);

   pubsub.unsubscribe("ch", &second_slot);
   assert_eq!(pubsub.publish("ch", "replaced"), 1);
   assert_eq!(fanout_frames(&first_worker).len(), 1);
   assert!(fanout_frames(&second_worker).is_empty());
}

#[test]
fn subscribers_on_one_worker_share_a_single_entry() {
   let pubsub = Arc::new(PubSub::new());
   let (notifier, first) = make_sub(3, 1);

   // Nine subs on one worker cross the 8-per-worker grouping threshold.
   pubsub.subscribe("ch", Arc::clone(&first));
   for token in 2..=9 {
      let poll = Poll::new().unwrap();
      let extra = make_notifier(&poll, 3);
      let slot = make_slot(&extra, token);
      pubsub.subscribe("ch", slot);
   }

   assert_eq!(pubsub.publish("ch", "hi"), 9);
   assert_eq!(fanout_frames(&notifier).len(), 1);
}

#[test]
fn fanout_below_threshold_stays_per_subscriber() {
   let pubsub = Arc::new(PubSub::new());
   let (notifier, first) = make_sub(3, 1);

   pubsub.subscribe("ch", Arc::clone(&first));
   for token in 2..=8 {
      let poll = Poll::new().unwrap();
      let extra = make_notifier(&poll, 3);
      let slot = make_slot(&extra, token);
      pubsub.subscribe("ch", slot);
   }

   assert_eq!(pubsub.publish("ch", "hi"), 8);
   assert_eq!(fanout_frames(&notifier).len(), 1);
   assert!(drain(&first).is_empty());
}

#[test]
fn unsubscribe_stops_delivery() {
   let pubsub = Arc::new(PubSub::new());
   let (notifier, slot) = make_sub(0, 1);

   pubsub.subscribe("ch", Arc::clone(&slot));
   pubsub.unsubscribe("ch", &slot);

   let count = pubsub.publish("ch", "msg");
   assert_eq!(count, 0);
   assert!(fanout_frames(&notifier).is_empty());
   assert!(drain(&slot).is_empty());
}

#[test]
fn publish_to_different_channel_not_delivered() {
   let pubsub = Arc::new(PubSub::new());
   let (notifier, slot) = make_sub(0, 1);

   pubsub.subscribe("sports", Arc::clone(&slot));
   pubsub.publish("news", "breaking");

   assert!(fanout_frames(&notifier).is_empty());
   assert!(drain(&slot).is_empty());
}

#[test]
fn message_content_identical_across_subscribers() {
   let pubsub = Arc::new(PubSub::new());
   let (_, s1) = make_sub(0, 1);
   let (_, s2) = make_sub(1, 2);

   pubsub.subscribe("ch", Arc::clone(&s1));
   pubsub.subscribe("ch", Arc::clone(&s2));
   pubsub.publish("ch", "payload");

   assert_eq!(drain(&s1), drain(&s2));
}

#[test]
fn psubscribe_wildcard_delivers() {
   let pubsub = Arc::new(PubSub::new());
   let (_, slot) = make_sub(0, 1);

   pubsub.psubscribe("news.*", Arc::clone(&slot));
   let count = pubsub.publish("news.sports", "goal");
   assert_eq!(count, 1);

   let frames = fanout_frames(slot.notifier());
   assert_eq!(frames.len(), 1);
   assert_eq!(frames[0].0, "news.*");
   assert_eq!(
      frames[0].1,
      b"*4\r\n$8\r\npmessage\r\n$6\r\nnews.*\r\n$11\r\nnews.sports\r\n$4\r\ngoal\r\n"
   );
}

#[test]
fn psubscribe_no_match_not_delivered() {
   let pubsub = Arc::new(PubSub::new());
   let (_, slot) = make_sub(0, 1);

   pubsub.psubscribe("sports.*", Arc::clone(&slot));
   pubsub.publish("news.world", "update");

   assert!(drain(&slot).is_empty());
}

#[test]
fn punsubscribe_stops_pattern_delivery() {
   let pubsub = Arc::new(PubSub::new());
   let (_, slot) = make_sub(0, 1);

   pubsub.psubscribe("ch.*", Arc::clone(&slot));
   pubsub.punsubscribe("ch.*", &slot);
   let count = pubsub.publish("ch.anything", "msg");
   assert_eq!(count, 0);
}

#[test]
fn pattern_and_exact_both_delivered() {
   let pubsub = Arc::new(PubSub::new());
   let (_, exact) = make_sub(0, 1);
   let (_, pattern) = make_sub(1, 2);

   pubsub.subscribe("ch", Arc::clone(&exact));
   pubsub.psubscribe("c*", Arc::clone(&pattern));

   let count = pubsub.publish("ch", "msg");
   assert_eq!(count, 2);
   assert!(!fanout_frames(exact.notifier()).is_empty());
   assert!(drain(&exact).is_empty());
   let frames = fanout_frames(pattern.notifier());
   assert_eq!(frames.len(), 1);
   assert_eq!(
      frames[0].1,
      b"*4\r\n$8\r\npmessage\r\n$2\r\nc*\r\n$2\r\nch\r\n$3\r\nmsg\r\n"
   );
}

#[test]
fn active_channels_lists_subscribed() {
   let pubsub = Arc::new(PubSub::new());
   let (_, slot) = make_sub(0, 1);

   pubsub.subscribe("alpha", Arc::clone(&slot));
   pubsub.subscribe("beta", Arc::clone(&slot));

   let mut channels = pubsub.active_channels(None);
   channels.sort();
   assert_eq!(channels, vec!["alpha".to_string(), "beta".to_string()]);
}

#[test]
fn active_channels_with_pattern_filter() {
   let pubsub = Arc::new(PubSub::new());
   let (_, slot) = make_sub(0, 1);

   pubsub.subscribe("news.sports", Arc::clone(&slot));
   pubsub.subscribe("news.tech", Arc::clone(&slot));
   pubsub.subscribe("weather", Arc::clone(&slot));

   let mut channels = pubsub.active_channels(Some("news.*"));
   channels.sort();
   assert_eq!(
      channels,
      vec!["news.sports".to_string(), "news.tech".to_string()]
   );
}

#[test]
fn active_channels_empty_after_unsubscribe() {
   let pubsub = Arc::new(PubSub::new());
   let (_, slot) = make_sub(0, 1);

   pubsub.subscribe("ch", Arc::clone(&slot));
   pubsub.unsubscribe("ch", &slot);
   assert!(pubsub.active_channels(None).is_empty());
}

#[test]
fn numsub_counts_correctly() {
   let pubsub = Arc::new(PubSub::new());
   let (_, s1) = make_sub(0, 1);
   let (_, s2) = make_sub(1, 2);

   pubsub.subscribe("ch", Arc::clone(&s1));
   pubsub.subscribe("ch", Arc::clone(&s2));

   let result = pubsub.numsub(&["ch", "missing"]);
   assert_eq!(result, vec![("ch", 2), ("missing", 0)]);
}

#[test]
fn numpat_counts_pattern_subscriptions() {
   let pubsub = Arc::new(PubSub::new());
   let (_, s1) = make_sub(0, 1);
   let (_, s2) = make_sub(1, 2);

   pubsub.psubscribe("a*", Arc::clone(&s1));
   pubsub.psubscribe("b*", Arc::clone(&s2));
   assert_eq!(pubsub.numpat(), 2);

   pubsub.punsubscribe("a*", &s1);
   assert_eq!(pubsub.numpat(), 1);
}

#[test]
fn drain_twice_second_is_empty() {
   let pubsub = Arc::new(PubSub::new());
   let (_, slot) = make_sub(0, 1);

   pubsub.subscribe("ch", Arc::clone(&slot));
   pubsub.publish("ch", "msg");

   assert!(!fanout_frames(slot.notifier()).is_empty());
   assert!(fanout_frames(slot.notifier()).is_empty());
}

#[test]
fn local_map_tracks_registered_subscribers() {
   let poll = Poll::new().unwrap();
   let notifier = make_notifier(&poll, 0);

   notifier.register_local("ch", 7);
   notifier.register_local("ch", 7); // duplicate register is idempotent
   notifier.register_local("ch", 9);
   notifier.register_local("other", 7);

   assert_eq!(notifier.local_subscribers("ch"), Some(vec![7, 9]));
   assert_eq!(notifier.local_subscribers("other"), Some(vec![7]));
   assert_eq!(notifier.local_subscribers("missing"), None);

   notifier.unregister_local("ch", 7);
   assert_eq!(notifier.local_subscribers("ch"), Some(vec![9]));
   notifier.unregister_local("ch", 9);
   // The channel key disappears with its last subscriber.
   assert_eq!(notifier.local_subscribers("ch"), None);
}

#[test]
fn local_map_tracks_many_channels_through_removal_and_reinsert() {
   let poll = Poll::new().unwrap();
   let notifier = make_notifier(&poll, 0);
   let channels: Vec<_> = (0..512).map(|i| format!("local:{i}")).collect();

   for (token, channel) in channels.iter().enumerate() {
      notifier.register_local(channel, token);
   }
   for (token, channel) in channels.iter().enumerate() {
      assert_eq!(notifier.local_subscribers(channel), Some(vec![token]));
   }

   for (token, channel) in channels.iter().enumerate().step_by(2) {
      notifier.unregister_local(channel, token);
   }
   for (token, channel) in channels.iter().enumerate() {
      let expected = (token % 2 != 0).then_some(vec![token]);
      assert_eq!(notifier.local_subscribers(channel), expected);
   }

   for (token, channel) in channels.iter().step_by(2).enumerate() {
      let token = token * 2;
      notifier.register_local(channel, token + channels.len());
      assert_eq!(
         notifier.local_subscribers(channel),
         Some(vec![token + channels.len()])
      );
   }
}

#[test]
fn concurrent_local_registrations_preserve_all_channels() {
   const WORKERS: usize = 4;
   const CHANNELS_PER_WORKER: usize = 128;
   let poll = Poll::new().unwrap();
   let notifier = make_notifier(&poll, 0);

   std::thread::scope(|scope| {
      for worker in 0..WORKERS {
         let notifier = Arc::clone(&notifier);
         scope.spawn(move || {
            for index in 0..CHANNELS_PER_WORKER {
               let channel = format!("concurrent:{worker}:{index}");
               notifier.register_local(&channel, worker * CHANNELS_PER_WORKER + index);
            }
         });
      }
   });

   for worker in 0..WORKERS {
      for index in 0..CHANNELS_PER_WORKER {
         let channel = format!("concurrent:{worker}:{index}");
         let token = worker * CHANNELS_PER_WORKER + index;
         assert_eq!(notifier.local_subscribers(&channel), Some(vec![token]));
      }
   }
}

#[test]
fn concurrent_push_and_drain_never_wraps_queue_length() {
   let (_, slot) = make_sub(0, 1);
   let producers = 4;
   let per_producer = 25_000;

   std::thread::scope(|scope| {
      for _ in 0..producers {
         let slot = Arc::clone(&slot);
         scope.spawn(move || {
            for _ in 0..per_producer {
               slot.push(Arc::from(&b"x"[..]));
            }
         });
      }

      let slot = Arc::clone(&slot);
      scope.spawn(move || {
         let mut out = Vec::new();
         while slot.queue_len() != 0 {
            slot.drain_into_limit(&mut out, 4096, false);
            out.clear();
            assert!(slot.queue_len() <= producers * per_producer);
            std::hint::spin_loop();
         }
      });
   });

   let mut out = Vec::new();
   slot.drain_into(&mut out);
   assert_eq!(slot.queue_len(), 0);
}

#[test]
fn multiple_publishes_queue_in_order() {
   let pubsub = Arc::new(PubSub::new());
   let (_, slot) = make_sub(0, 1);

   pubsub.subscribe("ch", Arc::clone(&slot));
   pubsub.publish("ch", "first");
   pubsub.publish("ch", "second");
   pubsub.publish("ch", "third");

   let frames = fanout_frames(slot.notifier());
   assert_eq!(frames.len(), 3);
   let combined: Vec<u8> = frames.iter().flat_map(|(_, f)| f.iter().copied()).collect();
   let s = std::str::from_utf8(&combined).unwrap();
   assert!(s.find("first").unwrap() < s.find("second").unwrap());
   assert!(s.find("second").unwrap() < s.find("third").unwrap());
}

/// Full worker-loop path: SUBSCRIBE over TCP, PUBLISH, delivery on the
/// subscriber socket.
#[test]
fn end_to_end_delivery_through_worker_loop() {
   use std::io::{BufRead, BufReader, Write};
   use std::net::TcpStream;
   use std::time::Duration;

   let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
   let port = probe.local_addr().unwrap().port();
   drop(probe);

   let store = Arc::new(fyro_db::storage::store::Store::with_config(2, 64));
   let pubsub = Arc::new(PubSub::new());
   let mut worker_handles: Vec<std::thread::JoinHandle<()>> = Vec::new();
   for idx in 0..2 {
      let store = Arc::clone(&store);
      let pubsub = Arc::clone(&pubsub);
      worker_handles.push(
         std::thread::Builder::new()
            .name(format!("test-worker-{idx}"))
            .stack_size(512 * 1024)
            .spawn(move || {
               fyro_db::worker::run_worker(&store, &pubsub, port, "127.0.0.1", None, idx)
            })
            .unwrap(),
      );
   }
   // Wait for the listeners to come up.
   std::thread::sleep(Duration::from_millis(500));

   let mut sub = TcpStream::connect(("127.0.0.1", port)).unwrap();
   sub.set_nodelay(true).unwrap();
   sub.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
   let mut sub_r = BufReader::new(sub.try_clone().unwrap());
   sub.write_all(b"*2\r\n$9\r\nSUBSCRIBE\r\n$2\r\nc1\r\n")
      .unwrap();
   // Confirmation: *3\r\n$9\r\nsubscribe\r\n$2\r\nc1\r\n:1\r\n
   for _ in 0..6 {
      let mut line = String::new();
      sub_r.read_line(&mut line).unwrap();
      if line.starts_with(':') {
         break;
      }
   }

   let mut publisher = TcpStream::connect(("127.0.0.1", port)).unwrap();
   publisher.set_nodelay(true).unwrap();
   publisher
      .set_read_timeout(Some(Duration::from_secs(5)))
      .unwrap();
   let mut pub_r = BufReader::new(publisher.try_clone().unwrap());
   publisher
      .write_all(b"*3\r\n$7\r\nPUBLISH\r\n$2\r\nc1\r\n$5\r\nhello\r\n")
      .unwrap();
   let mut reply = String::new();
   pub_r.read_line(&mut reply).unwrap();
   assert_eq!(reply.trim_end(), ":1", "publish must report one subscriber");

   // Delivery frame: *3\r\n$7\r\nmessage\r\n$2\r\nc1\r\n$5\r\nhello\r\n —
   // seven lines, the payload trailing its length header.
   let mut delivered = String::new();
   for _ in 0..7 {
      let mut line = String::new();
      sub_r.read_line(&mut line).unwrap();
      delivered.push_str(&line);
      if line.starts_with("hello") {
         break;
      }
   }
   assert!(delivered.contains("message"));
   assert!(delivered.contains("c1"));
   assert!(delivered.contains("hello"));

   // Unsubscribe, publish again: no further delivery.
   sub.write_all(b"*2\r\n$11\r\nUNSUBSCRIBE\r\n$2\r\nc1\r\n")
      .unwrap();
   let mut line = String::new();
   for _ in 0..6 {
      sub_r.read_line(&mut line).unwrap();
      if line.starts_with(':') {
         break;
      }
   }
   publisher
      .write_all(b"*3\r\n$7\r\nPUBLISH\r\n$2\r\nc1\r\n$5\r\nagain\r\n")
      .unwrap();
   let mut reply = String::new();
   pub_r.read_line(&mut reply).unwrap();
   assert_eq!(reply.trim_end(), ":0");

   sub.set_read_timeout(Some(Duration::from_millis(300)))
      .unwrap();
   let mut unexpected = String::new();
   match sub_r.read_line(&mut unexpected) {
      Ok(0) | Err(_) => {}
      Ok(_) => panic!("delivery after unsubscribe: {unexpected:?}"),
   }

   // High fan-out on few workers takes the grouped path: 30 subscribers
   // across 2 workers is 15 per worker, past the grouping threshold.
   let mut subs = Vec::new();
   for _ in 0..30 {
      let mut c = TcpStream::connect(("127.0.0.1", port)).unwrap();
      c.set_nodelay(true).unwrap();
      c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
      let mut r = BufReader::new(c.try_clone().unwrap());
      c.write_all(b"*2\r\n$9\r\nSUBSCRIBE\r\n$2\r\nc2\r\n")
         .unwrap();
      for _ in 0..6 {
         let mut line = String::new();
         r.read_line(&mut line).unwrap();
         if line.starts_with(':') {
            break;
         }
      }
      subs.push((c, r));
   }
   publisher
      .write_all(b"*3\r\n$7\r\nPUBLISH\r\n$2\r\nc2\r\n$5\r\nburst\r\n")
      .unwrap();
   let mut reply = String::new();
   pub_r.read_line(&mut reply).unwrap();
   assert_eq!(reply.trim_end(), ":30");

   for (c, r) in &mut subs {
      let mut delivered = String::new();
      for _ in 0..7 {
         let mut line = String::new();
         r.read_line(&mut line).unwrap();
         delivered.push_str(&line);
         if line.starts_with("burst") {
            break;
         }
      }
      assert!(
         delivered.contains("message") && delivered.contains("burst"),
         "grouped delivery missing: {delivered:?}"
      );
      let _ = c;
   }

   // Idle workers block in poll() forever; process exit reclaims them.
   fyro_db::worker::initiate_shutdown();
}

#[test]
fn numpat_counts_unique_patterns_and_duplicate_subscribes_are_idempotent() {
   let pubsub = PubSub::new();
   let (_, first) = make_sub(0, 1);
   let (_, second) = make_sub(1, 2);
   pubsub.psubscribe("same.*", Arc::clone(&first));
   pubsub.psubscribe("same.*", Arc::clone(&second));
   pubsub.psubscribe("same.*", Arc::clone(&second));
   assert_eq!(pubsub.numpat(), 1);
   assert_eq!(pubsub.publish("same.topic", "payload"), 2);
   assert_eq!(fanout_frames(first.notifier()).len(), 1);
   assert_eq!(fanout_frames(second.notifier()).len(), 1);
   pubsub.punsubscribe("same.*", &first);
   assert_eq!(pubsub.numpat(), 1);
   pubsub.punsubscribe("same.*", &second);
   assert_eq!(pubsub.numpat(), 0);
   pubsub.subscribe("exact", Arc::clone(&first));
   pubsub.subscribe("exact", Arc::clone(&first));
   assert_eq!(pubsub.numsub(&["exact"]), vec![("exact", 1)]);
}
