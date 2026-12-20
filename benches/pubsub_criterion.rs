//! Pub/sub benchmarks: frame encoding, subscription slots, worker notifier
//! queues, and the channel registry publish/subscribe paths.
//! Run with: cargo bench --bench pubsub

use criterion::{Criterion, Throughput, criterion_group, criterion_main};
use fyro_db::pubsub::frame::{encode_batch, encode_message, encode_pmessage, encode_sub_reply};
use fyro_db::pubsub::registry::PubSub;
use fyro_db::pubsub::slot::{SubSlot, WorkerNotifier};
use mio::{Poll, Token, Waker};
use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

macro_rules! group {
   ($c:expr, $name:expr) => {{
      let mut g = $c.benchmark_group($name);
      g.measurement_time(Duration::from_secs(2));
      g.warm_up_time(Duration::from_millis(500));
      g.sample_size(30);
      g
   }};
}

fn make_waker(token: usize) -> (Poll, Arc<mio::Waker>) {
   let poll = Poll::new().expect("poll");
   let waker = Arc::new(Waker::new(poll.registry(), Token(token)).expect("waker"));
   (poll, waker)
}

fn bench_frames(c: &mut Criterion) {
   let mut g = group!(c, "pubsub_frame");
   let msg16 = "0123456789abcdef";
   let msg1k = "x".repeat(1024);

   g.throughput(Throughput::Bytes((msg16.len() + 16) as u64));
   g.bench_function("encode_message_16b", |b| {
      b.iter(|| black_box(encode_message("channel", msg16)))
   });
   g.throughput(Throughput::Bytes(1024));
   g.bench_function("encode_message_1kb", |b| {
      b.iter(|| black_box(encode_message("channel", &msg1k)))
   });
   let batch: Vec<&str> = (0..16).map(|_| msg16).collect();
   g.throughput(Throughput::Elements(16));
   g.bench_function("encode_batch_16x16b", |b| {
      b.iter(|| black_box(encode_batch("channel", &batch)))
   });
   g.bench_function("encode_pmessage", |b| {
      b.iter(|| black_box(encode_pmessage("news.*", "news.tech", msg16)))
   });
   let mut out = Vec::with_capacity(4096);
   g.bench_function("encode_sub_reply", |b| {
      b.iter(|| {
         out.clear();
         encode_sub_reply("subscribe", "channel", 1, &mut out);
         black_box(out.as_slice());
      })
   });
   g.finish();
}

fn bench_slot(c: &mut Criterion) {
   let (_poll, waker) = make_waker(0);
   let notifier = WorkerNotifier::new(waker, 0);
   let slot = SubSlot::new(1, Arc::clone(&notifier));
   let frame = encode_message("channel", "0123456789abcdef");
   let mut out = Vec::with_capacity(4096);

   let mut g = group!(c, "pubsub_slot");

   g.throughput(Throughput::Elements(1));
   g.bench_function("slot_push_16b", |b| {
      b.iter(|| {
         slot.push(Arc::clone(&frame));
         black_box(slot.queue_len())
      })
   });
   g.bench_function("slot_push_drain_1", |b| {
      b.iter(|| {
         slot.push(Arc::clone(&frame));
         out.clear();
         slot.drain_into(&mut out);
         black_box(out.as_slice());
      })
   });
   g.bench_function("slot_push_drain_limit_1", |b| {
      b.iter(|| {
         slot.push(Arc::clone(&frame));
         out.clear();
         slot.drain_into_limit(&mut out, 4096);
         black_box(out.as_slice());
      })
   });
   g.bench_function("slot_has_pending", |b| {
      b.iter(|| black_box(slot.has_pending()))
   });
   g.bench_function("slot_queue_len", |b| b.iter(|| black_box(slot.queue_len())));

   g.bench_function("notifier_notify_drain", |b| {
      b.iter(|| {
         notifier.notify(42);
         let mut pending = Vec::new();
         notifier.drain_pending_into(&mut pending);
         black_box(pending.len())
      })
   });
   g.bench_function("notifier_fanout_drain", |b| {
      b.iter(|| {
         notifier.notify_fanout(fyro_db::pubsub::slot::FanEntry::new(
            Arc::from("channel"),
            Arc::clone(&frame),
            0,
            false,
         ));
         let mut n = 0usize;
         black_box(notifier.drain_fanout(|_| n += 1));
         black_box(n)
      })
   });
   g.bench_function("notifier_local_sub_ops", |b| {
      b.iter(|| {
         notifier.register_local("chan:bench", 1);
         let subs = notifier.local_subscribers("chan:bench");
         notifier.unregister_local("chan:bench", 1);
         black_box(subs)
      })
   });
   for token in 0..128 {
      notifier.register_local(&format!("chan:existing:{token}"), token);
   }
   g.bench_function("notifier_local_sub_ops_128", |b| {
      b.iter(|| {
         notifier.register_local("chan:bench-high", 128);
         let subs = notifier.local_subscribers("chan:bench-high");
         notifier.unregister_local("chan:bench-high", 128);
         black_box(subs)
      })
   });
   g.finish();
}

fn bench_local_subscriptions(c: &mut Criterion) {
   let mut g = group!(c, "pubsub_local_subscriptions");
   g.throughput(Throughput::Elements(1));

   for size in [8, 128] {
      let (_poll, waker) = make_waker(size);
      let notifier = WorkerNotifier::new(waker, 0);
      let names: Vec<_> = (0..size)
         .map(|index| format!("chan:existing:{index}"))
         .collect();
      for (token, name) in names.iter().enumerate() {
         notifier.register_local(name, token);
      }
      let name = &names[0];
      g.bench_function(format!("register_existing_{size}"), |b| {
         b.iter(|| {
            notifier.register_local(name, 0);
            black_box(notifier.local_subscribers(name));
         })
      });
   }

   for size in [1, 8, 9, 16, 63, 64, 65, 128, 1024] {
      let (_poll, waker) = make_waker(size);
      let notifier = WorkerNotifier::new(waker, 0);
      let names: Vec<_> = (0..size)
         .map(|index| format!("chan:existing:{index}"))
         .collect();
      for (token, name) in names.iter().enumerate() {
         notifier.register_local(name, token);
      }
      let name = &names[0];
      g.bench_function(format!("update_one_of_{size}"), |b| {
         b.iter(|| {
            notifier.unregister_local(name, 0);
            notifier.register_local(name, 0);
         })
      });
   }
   g.finish();
}

fn time_publish_batches(
   iterations: u64,
   notifiers: &[Arc<WorkerNotifier>],
   mut publish: impl FnMut() -> usize,
) -> Duration {
   let mut elapsed = Duration::ZERO;
   let mut remaining = iterations;
   while remaining > 0 {
      let count = remaining.min(64);
      let start = Instant::now();
      for _ in 0..count {
         black_box(publish());
      }
      elapsed += start.elapsed();
      for notifier in notifiers {
         assert_eq!(notifier.drain_fanout(|_| {}), count as usize);
      }
      remaining -= count;
   }
   elapsed
}

fn bench_registry(c: &mut Criterion) {
   let registry = PubSub::new();
   let mut polls = Vec::with_capacity(3);
   let notifiers: Vec<Arc<WorkerNotifier>> = (0..3)
      .map(|worker| {
         let (poll, waker) = make_waker(worker);
         polls.push(poll);
         WorkerNotifier::new(waker, worker)
      })
      .collect();
   let subs: Vec<Arc<SubSlot>> = notifiers
      .iter()
      .enumerate()
      .map(|(token, notifier)| Arc::new(SubSlot::new(token, Arc::clone(notifier))))
      .collect();
   registry.subscribe("chan:one", Arc::clone(&subs[0]));
   registry.subscribe("chan:two", Arc::clone(&subs[1]));
   registry.subscribe("chan:two", Arc::clone(&subs[2]));
   registry.psubscribe("news.*", Arc::clone(&subs[0]));

   let mut g = group!(c, "pubsub_registry");

   g.throughput(Throughput::Elements(1));
   g.bench_function("publish_only_1_sub", |b| {
      b.iter_custom(|iterations| {
         time_publish_batches(iterations, &notifiers[..1], || {
            registry.publish("chan:one", "0123456789abcdef")
         })
      })
   });
   g.bench_function("publish_only_2_subs", |b| {
      b.iter_custom(|iterations| {
         time_publish_batches(iterations, &notifiers[1..3], || {
            registry.publish("chan:two", "0123456789abcdef")
         })
      })
   });
   g.bench_function("publish_miss_channel", |b| {
      b.iter(|| black_box(registry.publish("nobody:listening", "msg")))
   });
   let batch: Vec<&str> = (0..8).map(|_| "0123456789abcdef").collect();
   g.throughput(Throughput::Elements(8));
   g.bench_function("publish_only_batch_8", |b| {
      b.iter_custom(|iterations| {
         time_publish_batches(iterations, &notifiers[1..3], || {
            registry.publish_batch("chan:two", &batch)
         })
      })
   });

   g.throughput(Throughput::Elements(1));
   let (cycle_poll, cycle_waker) = make_waker(usize::MAX - 1);
   let cycle_notifier = WorkerNotifier::new(cycle_waker, usize::MAX - 1);
   let cycle_slot = Arc::new(SubSlot::new(999, Arc::clone(&cycle_notifier)));
   g.bench_function("subscribe_unsubscribe_cycle", |b| {
      b.iter(|| {
         registry.subscribe("chan:cyc", Arc::clone(&cycle_slot));
         registry.unsubscribe("chan:cyc", &cycle_slot);
      })
   });
   g.bench_function("psubscribe_unsubscribe_cycle", |b| {
      b.iter(|| {
         registry.psubscribe("tmp.*", Arc::clone(&cycle_slot));
         registry.punsubscribe("tmp.*", &cycle_slot);
      })
   });
   // pattern publish walks every registered pattern
   g.bench_function("publish_only_pmatch", |b| {
      b.iter_custom(|iterations| {
         time_publish_batches(iterations, &notifiers[..1], || {
            registry.publish("news.tech", "0123456789abcdef")
         })
      })
   });
   black_box((&polls, &cycle_poll));
   g.finish();
}

criterion_group!(
   benches,
   bench_frames,
   bench_slot,
   bench_local_subscriptions,
   bench_registry
);
criterion_main!(benches);
