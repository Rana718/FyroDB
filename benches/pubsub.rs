//! Pub/sub benchmarks: frame encoding, subscription slots, worker notifier
//! queues, and the channel registry publish/subscribe paths.
//! Run with: cargo bench --bench pubsub

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use fyro_db::pubsub::frame::{
    encode_batch, encode_message, encode_pmessage, encode_sub_reply,
};
use fyro_db::pubsub::registry::PubSub;
use fyro_db::pubsub::slot::{SubSlot, WorkerNotifier};
use std::hint::black_box;
use std::sync::Arc;
use mio::{Poll, Token, Waker};
use std::time::Duration;

macro_rules! group {
    ($c:expr, $name:expr) => {{
        let mut g = $c.benchmark_group($name);
        g.measurement_time(Duration::from_secs(2));
        g.warm_up_time(Duration::from_millis(500));
        g.sample_size(30);
        g
    }};
}

fn make_waker() -> Arc<mio::Waker> {
    let poll = Poll::new().expect("poll");
    Arc::new(Waker::new(poll.registry(), Token(usize::MAX)).expect("waker"))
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
    g.bench_function("encode_sub_reply", |b| {
        b.iter(|| black_box(encode_sub_reply("subscribe", "channel", 1)))
    });
    g.finish();
}

fn bench_slot(c: &mut Criterion) {
    let notifier = WorkerNotifier::new(make_waker(), 0);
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
            black_box(slot.drain_into(&mut out))
        })
    });
    g.bench_function("slot_push_drain_limit_1", |b| {
        b.iter(|| {
            slot.push(Arc::clone(&frame));
            out.clear();
            black_box(slot.drain_into_limit(&mut out, 4096))
        })
    });
    g.bench_function("slot_has_pending", |b| b.iter(|| black_box(slot.has_pending())));
    g.bench_function("slot_queue_len", |b| b.iter(|| black_box(slot.queue_len())));

    g.bench_function("notifier_notify_drain", |b| {
        b.iter(|| {
            notifier.notify(42);
            let mut pending = Vec::new();
            black_box(notifier.drain_pending_into(&mut pending));
            black_box(pending.len())
        })
    });
    g.bench_function("notifier_fanout_drain", |b| {
        b.iter(|| {
            notifier.notify_fanout(fyro_db::pubsub::slot::FanEntry {
                channel: Arc::from("channel"),
                frame: Arc::clone(&frame),
            });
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
    g.finish();
}

fn bench_registry(c: &mut Criterion) {
    let registry = PubSub::new();
    let slots: Vec<SubSlot> = Vec::new(); // placeholder; Arc slots created below
    let _ = slots.len();
    let subs: Vec<Arc<SubSlot>> = (0..16)
        .map(|t| Arc::new(SubSlot::new(t, Arc::clone(&WorkerNotifier::new(make_waker(), 0)))))
        .collect();
    for (n, s) in subs.iter().enumerate() {
        registry.subscribe(&format!("chan:{:02}", n % 8), Arc::clone(s));
    }
    registry.psubscribe("news.*", Arc::clone(&subs[0]));

    let mut g = group!(c, "pubsub_registry");

    g.throughput(Throughput::Elements(1));
    g.bench_function("publish_1_sub", |b| {
        b.iter(|| black_box(registry.publish("chan:00", "0123456789abcdef")))
    });
    g.bench_function("publish_2_subs", |b| {
        b.iter(|| black_box(registry.publish("chan:00", "0123456789abcdef")))
    });
    g.bench_function("publish_miss_channel", |b| {
        b.iter(|| black_box(registry.publish("nobody:listening", "msg")))
    });
    let batch: Vec<&str> = (0..8).map(|_| "0123456789abcdef").collect();
    g.throughput(Throughput::Elements(8));
    g.bench_function("publish_batch_8", |b| {
        b.iter(|| black_box(registry.publish_batch("chan:00", &batch)))
    });

    g.bench_function("subscribe_unsubscribe_cycle", |b| {
        b.iter_batched(
            || (),
            |()| {
                let s = Arc::new(SubSlot::new(999, Arc::clone(&WorkerNotifier::new(make_waker(), 0))));
                registry.subscribe("chan:cyc", Arc::clone(&s));
                registry.unsubscribe("chan:cyc", &s);
            },
            BatchSize::PerIteration,
        )
    });
    g.bench_function("psubscribe_unsubscribe_cycle", |b| {
        b.iter_batched(
            || (),
            |()| {
                let s = Arc::new(SubSlot::new(998, Arc::clone(&WorkerNotifier::new(make_waker(), 0))));
                registry.psubscribe("tmp.*", Arc::clone(&s));
                registry.punsubscribe("tmp.*", &s);
            },
            BatchSize::PerIteration,
        )
    });
    // pattern publish walks every registered pattern
    g.bench_function("publish_pmatch", |b| {
        b.iter(|| black_box(registry.publish("news.tech", "0123456789abcdef")))
    });
    g.finish();
}

criterion_group!(benches, bench_frames, bench_slot, bench_registry);
criterion_main!(benches);
