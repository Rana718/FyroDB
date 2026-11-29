//! Cache-level impact benchmark: L1 vs L2 vs L3 vs RAM on OptimisticMap (SIMD).
//! Keyspace size change hota hai, OPS FIXED rehte hain (200k) — spawn overhead
//! small-N numbers ko pollute na kare. Throughput = ops/s (not elements).

use criterion::{criterion_group, criterion_main, Criterion};
use maps_bench::slabmap::OptimisticMap;
use std::hint::black_box;
use std::sync::Arc;

const THREADS: usize = 8;
const TOTAL_OPS: u64 = 200_000;
const OPS_PER_THREAD: u64 = TOTAL_OPS / THREADS as u64;

/// MT @ 8 threads, fixed TOTAL_OPS, keyspace = n (cache tier drives locality)
macro_rules! cache_tier_bench {
   ($c:expr, $gname:expr, $n:expr) => {{
      let n = $n as u64;
      let mut g = $c.benchmark_group($gname);
      g.throughput(criterion::Throughput::Elements(TOTAL_OPS));
      g.sample_size(10);

      // Optimistic mixed 95% get @ 8 threads (prefilled)
      g.bench_function("opti_mixed95", |b| {
         let m = Arc::new(OptimisticMap::new());
         for k in 1..=n {
            m.insert(k, k ^ 0x5f5f);
         }
         b.iter(|| {
            std::thread::scope(|s| {
               for t in 0..THREADS {
                  let m = Arc::clone(&m);
                  s.spawn(move || {
                     let mut rng_state = (9000 + t as u64) | 1;
                     for _ in 0..OPS_PER_THREAD {
                        rng_state = rng_state
                           .wrapping_mul(6364136223846793005)
                           .wrapping_add(1442695040888963407);
                        let roll = (rng_state >> 33) % 100;
                        let idx = ((rng_state >> 33) as u64) % n + 1;
                        if roll < 95 {
                           black_box(m.get(&idx));
                        } else {
                           black_box(m.remove(&idx));
                           black_box(m.insert(idx, idx ^ 0x5f5f));
                        }
                     }
                  });
               }
            });
         })
      });

      // Optimistic get-only @ 8 threads (pure reads — maximum speed)
      g.bench_function("opti_get_only", |b| {
         let m = Arc::new(OptimisticMap::new());
         for k in 1..=n {
            m.insert(k, k ^ 0x5f5f);
         }
         b.iter(|| {
            std::thread::scope(|s| {
               for t in 0..THREADS {
                  let m = Arc::clone(&m);
                  s.spawn(move || {
                     let mut rng_state = (9000 + t as u64) | 1;
                     for _ in 0..OPS_PER_THREAD {
                        rng_state = rng_state
                           .wrapping_mul(6364136223846793005)
                           .wrapping_add(1442695040888963407);
                        let idx = ((rng_state >> 33) as u64) % n + 1;
                        black_box(m.get(&idx));
                     }
                  });
               }
            });
         })
      });

      g.finish();
   }};
}

fn bench_cache_tiers(c: &mut Criterion) {
   // L1/L2 TIER: 8k entries × ~40B = ~320KB → hot in L1+L2 per core
   cache_tier_bench!(c, "T1_L1_8k_entries", 8_000);

   // L2 TIER: 30k entries × ~40B = ~1.2MB → fits in L2 cache
   cache_tier_bench!(c, "T2_L2_30k_entries", 30_000);

   // L3 TIER: 100k entries × ~40B = ~4MB → L3 only
   cache_tier_bench!(c, "T3_L3_100k_entries", 100_000);

   // RAM TIER: 1M entries × ~40B = ~40MB → RAM only (realistic max)
   cache_tier_bench!(c, "T4_RAM_1M_entries", 1_000_000);
}

criterion_group!(benches, bench_cache_tiers);
criterion_main!(benches);
