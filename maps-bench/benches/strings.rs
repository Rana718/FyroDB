//! String-key benchmarks — customhash ka ghar ka maidan (FyroDB keys
//! strings hain). Har key-variant (short / prefix-heavy / random-hex) ke
//! liye SAME key stream dono maps ko (same PRNG seed). MT max 8 threads
//! (production target = 8 cores; upar ka number misleading hota).

use criterion::{criterion_group, criterion_main, BatchSize, Criterion, Throughput};
use maps_bench::{key_string, Rng};
use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;

const N: u64 = 100_000;
const VALUE: fn(u64) -> u64 = |k| k ^ 0x5f5f;

/// Key generators — 3 realistic string-key shapes.
fn short_key(i: u64) -> String {
   format!("k{i}") // ~7 bytes: CompactKey inline (customhash) / 8-byte inline (bbtree)
}
fn prefix_key(i: u64) -> String {
   format!("tenant:2024:account:profile:data:{i:012}") // 40 bytes, 28-byte shared prefix
}
fn rand_hex_key(i: u64) -> String {
   let mut rng = Rng::new(i ^ 0xB00_B5);
   let mut s = String::with_capacity(24);
   for _ in 0..24 {
      s.push(['0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'a', 'b', 'c', 'd', 'e', 'f']
         [(rng.next() >> 33) as usize % 16] as char);
   }
   s // 24 bytes, no shared prefix
}

macro_rules! str_benches {
   ($c:expr, $group:expr, $keygen:expr) => {{
      let keys: Vec<String> = (1..=N).map($keygen).collect();
      let shuffled_keys: Vec<String> = {
         let mut k = keys.clone();
         let mut rng = Rng::new(0xCAFE);
         for i in (1..k.len()).rev() {
            let j = (rng.next() as usize) % (i + 1);
            k.swap(i, j);
         }
         k
      };
      let miss: Vec<String> = (N + 1..=2 * N).map($keygen).collect();

      let mut g = $c.benchmark_group($group);
      g.throughput(Throughput::Elements(N));
      g.sample_size(10);

      // ---- insert (fresh keys, fresh map per iteration) ----
      g.bench_function("insert/customhash_str", |b| {
         b.iter(|| {
            let m = customhash::CustomMap::<u64>::new();
            for k in &shuffled_keys {
               let _ = m.insert(k.clone(), VALUE(1));
            }
            black_box(&m);
         })
      });
      g.bench_function("insert/bbtree_sync", |b| {
         b.iter(|| {
            let m = bbtree::BBTreeMap::new();
            for k in &shuffled_keys {
               let _ = m.insert(k.clone(), VALUE(1));
            }
            black_box(&m);
         })
      });
      g.bench_function("insert/bbtree_unsync", |b| {
         b.iter(|| {
            let mut m = bbtree::unsync::BBTreeMap::new();
            for k in &shuffled_keys {
               let _ = m.insert(k.clone(), VALUE(1));
            }
            black_box(&m);
         })
      });
      g.bench_function("insert/std_hash_str", |b| {
         b.iter(|| {
            let mut m = HashMap::new();
            for k in &shuffled_keys {
               let _ = m.insert(k.clone(), VALUE(1));
            }
            black_box(&m);
         })
      });

      // ---- get hit (prefilled; keys precomputed) ----
      let m = customhash::CustomMap::<u64>::new();
      for k in &shuffled_keys {
         let _ = m.insert(k.clone(), VALUE(0));
      }
      g.bench_function("get_hit/customhash_str", |b| {
         b.iter(|| {
            for k in &keys {
               black_box(m.get(k));
            }
         })
      });
      drop(m);

      let m = bbtree::BBTreeMap::new();
      for k in &shuffled_keys {
         let _ = m.insert(k.clone(), VALUE(0));
      }
      g.bench_function("get_hit/bbtree_sync", |b| {
         b.iter(|| {
            for k in &keys {
               black_box(m.get_copied(k));
            }
         })
      });
      drop(m);

      let mut m = bbtree::unsync::BBTreeMap::new();
      for k in &shuffled_keys {
         let _ = m.insert(k.clone(), VALUE(0));
      }
      g.bench_function("get_hit/bbtree_unsync", |b| {
         b.iter(|| {
            for k in &keys {
               black_box(m.get(k.as_str()));
            }
         })
      });

      let mut m = HashMap::new();
      for k in &shuffled_keys {
         let _ = m.insert(k.clone(), VALUE(0));
      }
      g.bench_function("get_hit/std_hash_str", |b| {
         b.iter(|| {
            for k in &keys {
               black_box(m.get(k));
            }
         })
      });

      // ---- get miss ----
      let m = customhash::CustomMap::<u64>::new();
      for k in &shuffled_keys {
         let _ = m.insert(k.clone(), VALUE(0));
      }
      g.bench_function("get_miss/customhash_str", |b| {
         b.iter(|| {
            for k in &miss {
               black_box(m.get(k));
            }
         })
      });
      drop(m);

      let m = bbtree::BBTreeMap::new();
      for k in &shuffled_keys {
         let _ = m.insert(k.clone(), VALUE(0));
      }
      g.bench_function("get_miss/bbtree_sync", |b| {
         b.iter(|| {
            for k in &miss {
               black_box(m.get_copied(k));
            }
         })
      });
      drop(m);

      let mut m = HashMap::new();
      for k in &shuffled_keys {
         let _ = m.insert(k.clone(), VALUE(0));
      }
      g.bench_function("get_miss/std_hash_str", |b| {
         b.iter(|| {
            for k in &miss {
               black_box(m.get(k));
            }
         })
      });

      // ---- remove (prefilled per iteration) ----
      g.bench_function("remove/customhash_str", |b| {
         b.iter_batched(
            || {
               let m = customhash::CustomMap::<u64>::new();
               for k in &keys {
                  let _ = m.insert(k.clone(), VALUE(0));
               }
               m
            },
            |m| {
               for k in &keys {
                  black_box(m.remove(k));
               }
               black_box(&m);
            },
            BatchSize::LargeInput,
         )
      });
      g.bench_function("remove/bbtree_sync", |b| {
         b.iter_batched(
            || {
               let m = bbtree::BBTreeMap::new();
               for k in &keys {
                  let _ = m.insert(k.clone(), VALUE(0));
               }
               m
            },
            |m| {
               for k in &keys {
                  black_box(m.remove(k));
               }
               black_box(&m);
            },
            BatchSize::LargeInput,
         )
      });
      g.bench_function("remove/bbtree_unsync", |b| {
         b.iter_batched(
            || {
               let mut m = bbtree::unsync::BBTreeMap::new();
               for k in &keys {
                  let _ = m.insert(k.clone(), VALUE(0));
               }
               m
            },
            |mut m| {
               for k in &keys {
                  black_box(m.remove(k.as_str()));
               }
               black_box(&m);
            },
            BatchSize::LargeInput,
         )
      });
      g.bench_function("remove/std_hash_str", |b| {
         b.iter_batched(
            || {
               let mut m = HashMap::new();
               for k in &keys {
                  let _ = m.insert(k.clone(), VALUE(0));
               }
               m
            },
            |mut m| {
               for k in &keys {
                  black_box(m.remove(k));
               }
               black_box(&m);
            },
            BatchSize::LargeInput,
         )
      });
      g.finish();
   }};
}

/// MT (max 8 threads — production target): prefix keys (hardest case),
/// 200k ops shared across threads, chunked key ranges.
macro_rules! mt_insert_str_benches {
   ($c:expr, $group:expr, $threads:expr) => {{
      let keys: Vec<String> = (1..=200_000u64).map(prefix_key).collect();
      let chunk = 200_000u64 / $threads as u64;
      let mut g = $c.benchmark_group($group);
      g.throughput(Throughput::Elements(200_000));
      g.sample_size(10);

      g.bench_function("insert/customhash_str", |b| {
         b.iter(|| {
            let m = Arc::new(customhash::CustomMap::<u64>::new());
            std::thread::scope(|s| {
               for t in 0..$threads {
                  let m = Arc::clone(&m);
                  let keys = &keys;
                  s.spawn(move || {
                     let base = t as u64 * chunk;
                     for k in &keys[base as usize..(base + chunk) as usize] {
                        let _ = m.insert(k.clone(), VALUE(1));
                     }
                  });
               }
            });
            black_box(&m);
         })
      });
      g.bench_function("insert/bbtree_sync", |b| {
         b.iter(|| {
            let m = Arc::new(bbtree::BBTreeMap::new());
            std::thread::scope(|s| {
               for t in 0..$threads {
                  let m = Arc::clone(&m);
                  let keys = &keys;
                  s.spawn(move || {
                     let base = t as u64 * chunk;
                     for k in &keys[base as usize..(base + chunk) as usize] {
                        let _ = m.insert(k.clone(), VALUE(1));
                     }
                  });
               }
            });
            black_box(&m);
         })
      });
      g.bench_function("insert/dashmap_str", |b| {
         b.iter(|| {
            let m = Arc::new(dashmap::DashMap::new());
            std::thread::scope(|s| {
               for t in 0..$threads {
                  let m = Arc::clone(&m);
                  let keys = &keys;
                  s.spawn(move || {
                     let base = t as u64 * chunk;
                     for k in &keys[base as usize..(base + chunk) as usize] {
                        let _ = m.insert(k.clone(), VALUE(1));
                     }
                  });
               }
            });
            black_box(&m);
         })
      });
      g.finish();
   }};
}

macro_rules! mt_mixed_str_benches {
   ($c:expr, $group:expr, $threads:expr) => {{
      let keys: Vec<String> = (1..=200_000u64).map(prefix_key).collect();
      let mut g = $c.benchmark_group($group);
      g.throughput(Throughput::Elements(200_000));
      g.sample_size(10);

      g.bench_function("mixed95/customhash_str", |b| {
         let m = Arc::new(customhash::CustomMap::<u64>::new());
         for k in &keys {
            let _ = m.insert(k.clone(), VALUE(0));
         }
         b.iter(|| {
            std::thread::scope(|s| {
               for t in 0..$threads {
                  let m = Arc::clone(&m);
                  let keys = &keys;
                  s.spawn(move || {
                     let mut rng = Rng::new(5000 + t as u64);
                     for _ in 0..200_000 / $threads as u64 {
                        let roll = (rng.next() >> 33) % 100;
                        let idx = (rng.next() as usize) % keys.len();
                        if roll < 95 {
                           black_box(m.get(&keys[idx]));
                        } else {
                           black_box(m.remove(&keys[idx]));
                        }
                     }
                  });
               }
            });
         })
      });

      g.bench_function("mixed95/bbtree_sync", |b| {
         let m = Arc::new(bbtree::BBTreeMap::new());
         for k in &keys {
            let _ = m.insert(k.clone(), VALUE(0));
         }
         b.iter(|| {
            std::thread::scope(|s| {
               for t in 0..$threads {
                  let m = Arc::clone(&m);
                  let keys = &keys;
                  s.spawn(move || {
                     let mut rng = Rng::new(5000 + t as u64);
                     for _ in 0..200_000 / $threads as u64 {
                        let roll = (rng.next() >> 33) % 100;
                        let idx = (rng.next() as usize) % keys.len();
                        if roll < 95 {
                           black_box(m.get_copied(&keys[idx]));
                        } else {
                           black_box(m.remove(&keys[idx]));
                        }
                     }
                  });
               }
            });
         })
      });

      g.bench_function("mixed95/dashmap_str", |b| {
         let m = Arc::new(dashmap::DashMap::new());
         for k in &keys {
            let _ = m.insert(k.clone(), VALUE(0));
         }
         b.iter(|| {
            std::thread::scope(|s| {
               for t in 0..$threads {
                  let m = Arc::clone(&m);
                  let keys = &keys;
                  s.spawn(move || {
                     let mut rng = Rng::new(5000 + t as u64);
                     for _ in 0..200_000 / $threads as u64 {
                        let roll = (rng.next() >> 33) % 100;
                        let idx = (rng.next() as usize) % keys.len();
                        if roll < 95 {
                           black_box(m.get(&keys[idx]));
                        } else {
                           black_box(m.remove(&keys[idx]));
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

macro_rules! mt_remove_str_benches {
   ($c:expr, $group:expr, $threads:expr) => {{
      let keys: Vec<String> = (1..=200_000u64).map(prefix_key).collect();
      let chunk = 200_000u64 / $threads as u64;
      let mut g = $c.benchmark_group($group);
      g.throughput(Throughput::Elements(200_000));
      g.sample_size(10);

      g.bench_function("remove/customhash_str", |b| {
         b.iter_batched(
            || {
               let m = Arc::new(customhash::CustomMap::<u64>::new());
               for k in &keys {
                  let _ = m.insert(k.clone(), VALUE(0));
               }
               m
            },
            |m| {
               std::thread::scope(|s| {
                  for t in 0..$threads {
                     let m = Arc::clone(&m);
                     let keys = &keys;
                     s.spawn(move || {
                        let base = t as u64 * chunk;
                        for k in &keys[base as usize..(base + chunk) as usize] {
                           black_box(m.remove(k));
                        }
                     });
                  }
               });
               black_box(&m);
            },
            BatchSize::LargeInput,
         )
      });
      g.bench_function("remove/bbtree_sync", |b| {
         b.iter_batched(
            || {
               let m = Arc::new(bbtree::BBTreeMap::new());
               for k in &keys {
                  let _ = m.insert(k.clone(), VALUE(0));
               }
               m
            },
            |m| {
               std::thread::scope(|s| {
                  for t in 0..$threads {
                     let m = Arc::clone(&m);
                     let keys = &keys;
                     s.spawn(move || {
                        let base = t as u64 * chunk;
                        for k in &keys[base as usize..(base + chunk) as usize] {
                           black_box(m.remove(k));
                        }
                     });
                  }
               });
               black_box(&m);
            },
            BatchSize::LargeInput,
         )
      });
      g.bench_function("remove/dashmap_str", |b| {
         b.iter_batched(
            || {
               let m = Arc::new(dashmap::DashMap::new());
               for k in &keys {
                  let _ = m.insert(k.clone(), VALUE(0));
               }
               m
            },
            |m| {
               std::thread::scope(|s| {
                  for t in 0..$threads {
                     let m = Arc::clone(&m);
                     let keys = &keys;
                     s.spawn(move || {
                        let base = t as u64 * chunk;
                        for k in &keys[base as usize..(base + chunk) as usize] {
                           black_box(m.remove(k));
                        }
                     });
                  }
               });
               black_box(&m);
            },
            BatchSize::LargeInput,
         )
      });
      g.finish();
   }};
}

fn bench_strings(c: &mut Criterion) {
   str_benches!(c, "S1_str_short", |i: u64| short_key(i));
   str_benches!(c, "S2_str_prefix", |i: u64| prefix_key(i));
   str_benches!(c, "S3_str_randhex", |i: u64| rand_hex_key(i));

   mt_insert_str_benches!(c, "M1_strprefix_insert_t4", 4usize);
   mt_insert_str_benches!(c, "M1_strprefix_insert_t8", 8usize);
   mt_mixed_str_benches!(c, "M2_strprefix_mixed_t8", 8usize);
   mt_remove_str_benches!(c, "M3_strprefix_remove_t8", 8usize);
}

criterion_group!(benches, bench_strings);
criterion_main!(benches);
