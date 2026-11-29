//! Hot-key contention benchmark: 8 threads SAME key pe operations.
//! Ye worst case hai — teen locking strategies ka asli test.
//! MT max 8 threads (production target).

use criterion::{criterion_group, criterion_main, Criterion};
use maps_bench::hot_map::{AtomicCounter, HotCounter, RwLockCounter, SeqlockCounter};
use parking_lot::RwLock;
use std::hint::black_box;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

const THREADS: usize = 8;
const OPS_PER_THREAD: usize = 100_000;
const TOTAL_OPS: u64 = (THREADS * OPS_PER_THREAD) as u64;

macro_rules! hot_bench {
   ($c:expr, $gname:expr, $make:expr) => {{
      let mut g = $c.benchmark_group($gname);
      g.throughput(criterion::Throughput::Elements(TOTAL_OPS));
      g.sample_size(10);

      // Pure INCR storm — 8 threads × 100k incr on SAME counter
      g.bench_function("incr_storm", |b| {
         let counter = $make();
         b.iter(|| {
            std::thread::scope(|s| {
               for _ in 0..THREADS {
                  let counter = &counter;
                  s.spawn(move || {
                     for _ in 0..OPS_PER_THREAD {
                        black_box(counter.incr(1));
                     }
                  });
               }
            });
         })
      });

      // Pure GET — 8 threads × 100k reads on SAME counter
      g.bench_function("get_storm", |b| {
         let counter = $make();
         counter.set(TOTAL_OPS);
         b.iter(|| {
            std::thread::scope(|s| {
               for _ in 0..THREADS {
                  let counter = &counter;
                  s.spawn(move || {
                     for _ in 0..OPS_PER_THREAD {
                        black_box(counter.get());
                     }
                  });
               }
            });
         })
      });

      // Mixed 50/50 — read/write on same counter
      g.bench_function("mixed_50_50", |b| {
         let counter = $make();
         counter.set(TOTAL_OPS);
         b.iter(|| {
            std::thread::scope(|s| {
               for t in 0..THREADS {
                  let counter = &counter;
                  s.spawn(move || {
                     for i in 0..OPS_PER_THREAD {
                        if i % 2 == 0 {
                           black_box(counter.incr(1));
                        } else {
                           black_box(counter.get());
                        }
                     }
                  });
               }
            });
         })
      });

      // Mixed 90/10 — realistic Redis-like workload
      g.bench_function("mixed_90_10", |b| {
         let counter = $make();
         counter.set(TOTAL_OPS);
         b.iter(|| {
            std::thread::scope(|s| {
               for t in 0..THREADS {
                  let counter = &counter;
                  s.spawn(move || {
                     for i in 0..OPS_PER_THREAD {
                        if i % 10 == 0 {
                           black_box(counter.incr(1));
                        } else {
                           black_box(counter.get());
                        }
                     }
                  });
               }
            });
         })
      });

      g.finish();
   }};
}

fn bench_hot_contention(c: &mut Criterion) {
   hot_bench!(c, "H1_rwlock_hotkey", || {
      Arc::new(RwLockCounter(RwLock::new(0)))
   });
   hot_bench!(c, "H2_seqlock_hotkey", || {
      Arc::new(SeqlockCounter {
         state: AtomicU64::new(0),
         value: AtomicU64::new(0),
      })
   });
   hot_bench!(c, "H3_atomic_hotkey", || {
      Arc::new(AtomicCounter(AtomicU64::new(0)))
   });
}

criterion_group!(benches, bench_hot_contention);
criterion_main!(benches);
