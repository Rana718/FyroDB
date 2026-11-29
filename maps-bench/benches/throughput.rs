//! Fair throughput benchmarks: every map sees the identical key stream
//! (same PRNG seed, same shuffles), same value type (u64), same operation
//! mixes. customhash is string-keyed by design, so it gets the identical
//! key space as numeric strings; std HashMap gets BOTH key encodings as
//! calibration anchors so the string-key overhead is quantified, not hidden.

use criterion::{criterion_group, criterion_main, BatchSize, Criterion, Throughput};
use maps_bench::{key_string, key_strings, shuffled, Rng, N_SINGLE};
use std::collections::{BTreeMap, HashMap};
use std::hint::black_box;
use std::sync::Arc;

const VALUE: fn(u64) -> u64 = |k| k ^ 0x5f5f;

// ---------------- single-threaded ----------------

fn bench_insert_sequential(c: &mut Criterion) {
   let mut g = c.benchmark_group("01_insert_seq_100k");
   g.throughput(Throughput::Elements(N_SINGLE));
   g.sample_size(10);
   g.bench_function("customhash_str", |b| {
      b.iter(|| {
         let m = customhash::CustomMap::<u64>::new();
         for k in 1..=N_SINGLE {
            let _ = m.insert(key_string(k), VALUE(k));
         }
         black_box(&m);
      })
   });
   g.bench_function("bbtree_sync", |b| {
      b.iter(|| {
         let m = bbtree::BBTreeMap::new();
         for k in 1..=N_SINGLE {
            let _ = m.insert(k, VALUE(k));
         }
         black_box(&m);
      })
   });
   g.bench_function("bbtree_unsync", |b| {
      b.iter(|| {
         let mut m = bbtree::unsync::BBTreeMap::new();
         for k in 1..=N_SINGLE {
            let _ = m.insert(k, VALUE(k));
         }
         black_box(&m);
      })
   });
   g.bench_function("std_btree", |b| {
      b.iter(|| {
         let mut m = BTreeMap::new();
         for k in 1..=N_SINGLE {
            let _ = m.insert(k, VALUE(k));
         }
         black_box(&m);
      })
   });
   g.bench_function("std_hash_u64", |b| {
      b.iter(|| {
         let mut m = HashMap::new();
         for k in 1..=N_SINGLE {
            let _ = m.insert(k, VALUE(k));
         }
         black_box(&m);
      })
   });
   g.bench_function("std_hash_str", |b| {
      b.iter(|| {
         let mut m = HashMap::new();
         for k in 1..=N_SINGLE {
            let _ = m.insert(key_string(k), VALUE(k));
         }
         black_box(&m);
      })
   });
   g.finish();
}

fn bench_insert_shuffled(c: &mut Criterion) {
   let keys = shuffled(N_SINGLE);
   let mut g = c.benchmark_group("02_insert_rand_100k");
   g.throughput(Throughput::Elements(N_SINGLE));
   g.sample_size(10);
   g.bench_function("customhash_str", |b| {
      b.iter(|| {
         let m = customhash::CustomMap::<u64>::new();
         for &k in &keys {
            let _ = m.insert(key_string(k), VALUE(k));
         }
         black_box(&m);
      })
   });
   g.bench_function("bbtree_sync", |b| {
      b.iter(|| {
         let m = bbtree::BBTreeMap::new();
         for &k in &keys {
            let _ = m.insert(k, VALUE(k));
         }
         black_box(&m);
      })
   });
   g.bench_function("bbtree_unsync", |b| {
      b.iter(|| {
         let mut m = bbtree::unsync::BBTreeMap::new();
         for &k in &keys {
            let _ = m.insert(k, VALUE(k));
         }
         black_box(&m);
      })
   });
   g.bench_function("std_btree", |b| {
      b.iter(|| {
         let mut m = BTreeMap::new();
         for &k in &keys {
            let _ = m.insert(k, VALUE(k));
         }
         black_box(&m);
      })
   });
   g.bench_function("std_hash_u64", |b| {
      b.iter(|| {
         let mut m = HashMap::new();
         for &k in &keys {
            let _ = m.insert(k, VALUE(k));
         }
         black_box(&m);
      })
   });
   g.bench_function("std_hash_str", |b| {
      b.iter(|| {
         let mut m = HashMap::new();
         for &k in &keys {
            let _ = m.insert(key_string(k), VALUE(k));
         }
         black_box(&m);
      })
   });
   g.finish();
}

fn bench_get_hit(c: &mut Criterion) {
   let keys = shuffled(N_SINGLE);
   let str_keys = key_strings(N_SINGLE);
   let mut g = c.benchmark_group("03_get_hit_100k");
   g.throughput(Throughput::Elements(N_SINGLE));
   g.sample_size(10);

   // customhash: keys precomputed so the pure lookup cost is isolated.
   let m = customhash::CustomMap::<u64>::new();
   for &k in &keys {
      let _ = m.insert(key_string(k), VALUE(k));
   }
   g.bench_function("customhash_str", |b| {
      b.iter(|| {
         for k in &str_keys {
            black_box(m.get(k));
         }
      })
   });

   let m = bbtree::BBTreeMap::new();
   for &k in &keys {
      let _ = m.insert(k, VALUE(k));
   }
   g.bench_function("bbtree_sync", |b| {
      b.iter(|| {
         for &k in &keys {
            black_box(m.get_copied(&k));
         }
      })
   });

   let mut m = bbtree::unsync::BBTreeMap::new();
   for &k in &keys {
      let _ = m.insert(k, VALUE(k));
   }
   g.bench_function("bbtree_unsync", |b| {
      b.iter(|| {
         for &k in &keys {
            black_box(m.get(&k));
         }
      })
   });

   let mut m = BTreeMap::new();
   for &k in &keys {
      let _ = m.insert(k, VALUE(k));
   }
   g.bench_function("std_btree", |b| {
      b.iter(|| {
         for &k in &keys {
            black_box(m.get(&k));
         }
      })
   });

   let mut m = HashMap::new();
   for &k in &keys {
      let _ = m.insert(k, VALUE(k));
   }
   g.bench_function("std_hash_u64", |b| {
      b.iter(|| {
         for &k in &keys {
            black_box(m.get(&k));
         }
      })
   });

   let mut m = HashMap::new();
   for k in &str_keys {
      let _ = m.insert(k.clone(), VALUE(0));
   }
   g.bench_function("std_hash_str", |b| {
      b.iter(|| {
         for k in &str_keys {
            black_box(m.get(k));
         }
      })
   });
   g.finish();
}

fn bench_get_miss(c: &mut Criterion) {
   let keys = shuffled(N_SINGLE);
   let str_keys = key_strings(N_SINGLE);
   let mut g = c.benchmark_group("04_get_miss_100k");
   g.throughput(Throughput::Elements(N_SINGLE));
   g.sample_size(10);
   let miss: Vec<u64> = (N_SINGLE + 1..=2 * N_SINGLE).collect();

   let m = customhash::CustomMap::<u64>::new();
   for &k in &keys {
      let _ = m.insert(key_string(k), VALUE(k));
   }
   g.bench_function("customhash_str", |b| {
      b.iter(|| {
         for &k in &miss {
            black_box(m.get(key_string(k).as_str()));
         }
      })
   });

   let m = bbtree::BBTreeMap::new();
   for &k in &keys {
      let _ = m.insert(k, VALUE(k));
   }
   g.bench_function("bbtree_sync", |b| {
      b.iter(|| {
         for &k in &miss {
            black_box(m.get_copied(&k));
         }
      })
   });

   let mut m = bbtree::unsync::BBTreeMap::new();
   for &k in &keys {
      let _ = m.insert(k, VALUE(k));
   }
   g.bench_function("bbtree_unsync", |b| {
      b.iter(|| {
         for &k in &miss {
            black_box(m.get(&k));
         }
      })
   });

   let mut m = BTreeMap::new();
   for &k in &keys {
      let _ = m.insert(k, VALUE(k));
   }
   g.bench_function("std_btree", |b| {
      b.iter(|| {
         for &k in &miss {
            black_box(m.get(&k));
         }
      })
   });

   let mut m = HashMap::new();
   for &k in &keys {
      let _ = m.insert(k, VALUE(k));
   }
   g.bench_function("std_hash_u64", |b| {
      b.iter(|| {
         for &k in &miss {
            black_box(m.get(&k));
         }
      })
   });

   let mut m = HashMap::new();
   for &k in &keys {
      let _ = m.insert(key_string(k), VALUE(k));
   }
   g.bench_function("std_hash_str", |b| {
      b.iter(|| {
         for &k in &miss {
            black_box(m.get(key_string(k).as_str()));
         }
      })
   });
   g.finish();
}

fn bench_remove(c: &mut Criterion) {
   let keys = shuffled(N_SINGLE);
   let mut g = c.benchmark_group("05_remove_100k");
   g.throughput(Throughput::Elements(N_SINGLE));
   g.sample_size(10);
   // Pre-fill inside setup for every iteration (remove mutates the map).
   g.bench_function("customhash_str", |b| {
      b.iter_batched(
         || {
            let m = customhash::CustomMap::<u64>::new();
            for &k in &keys {
               let _ = m.insert(key_string(k), VALUE(k));
            }
            m
         },
         |m| {
            for &k in &keys {
               black_box(m.remove(key_string(k).as_str()));
            }
            black_box(&m);
         },
         BatchSize::LargeInput,
      )
   });
   g.bench_function("bbtree_sync", |b| {
      b.iter_batched(
         || {
            let m = bbtree::BBTreeMap::new();
            for &k in &keys {
               let _ = m.insert(k, VALUE(k));
            }
            m
         },
         |m| {
            for &k in &keys {
               black_box(m.remove(&k));
            }
            black_box(&m);
         },
         BatchSize::LargeInput,
      )
   });
   g.bench_function("bbtree_unsync", |b| {
      b.iter_batched(
         || {
            let mut m = bbtree::unsync::BBTreeMap::new();
            for &k in &keys {
               let _ = m.insert(k, VALUE(k));
            }
            m
         },
         |mut m| {
            for &k in &keys {
               black_box(m.remove(&k));
            }
            black_box(&m);
         },
         BatchSize::LargeInput,
      )
   });
   g.bench_function("std_btree", |b| {
      b.iter_batched(
         || {
            let mut m = BTreeMap::new();
            for &k in &keys {
               let _ = m.insert(k, VALUE(k));
            }
            m
         },
         |mut m| {
            for &k in &keys {
               black_box(m.remove(&k));
            }
            black_box(&m);
         },
         BatchSize::LargeInput,
      )
   });
   g.bench_function("std_hash_u64", |b| {
      b.iter_batched(
         || {
            let mut m = HashMap::new();
            for &k in &keys {
               let _ = m.insert(k, VALUE(k));
            }
            m
         },
         |mut m| {
            for &k in &keys {
               black_box(m.remove(&k));
            }
            black_box(&m);
         },
         BatchSize::LargeInput,
      )
   });
   g.bench_function("std_hash_str", |b| {
      b.iter_batched(
         || {
            let mut m = HashMap::new();
            for &k in &keys {
               let _ = m.insert(key_string(k), VALUE(k));
            }
            m
         },
         |mut m| {
            for &k in &keys {
               black_box(m.remove(key_string(k).as_str()));
            }
            black_box(&m);
         },
         BatchSize::LargeInput,
      )
   });
   g.finish();
}

fn bench_mixed_single(c: &mut Criterion) {
   let keys = shuffled(N_SINGLE);
   let mut g = c.benchmark_group("06_mixed_90get_100k");
   g.throughput(Throughput::Elements(N_SINGLE));
   g.sample_size(10);
   let mut rng = Rng::new(42);
   // Deterministic mixed op schedule: 90% get-hit, 5% insert, 5% remove.
   let schedule: Vec<(u8, u64)> = keys
      .iter()
      .enumerate()
      .map(|(i, &k)| {
         let roll = (rng.next() >> 33) % 100;
         if roll < 90 {
            (0, k) // get
         } else if roll < 95 {
            (1, N_SINGLE + (i as u64) + 1) // insert fresh
         } else {
            (2, N_SINGLE / 2 + (i as u64)) // remove existing half
         }
      })
      .collect();

   macro_rules! mixed_bench {
      ($g:expr, $name:expr, $fill:expr, $get:expr, $ins:expr, $rem:expr) => {
         $g.bench_function($name, |b| {
            let mut map = $fill;
            b.iter(|| {
               for &(op, k) in &schedule {
                  match op {
                     0 => {
                        let _ = $get(&map, k);
                     }
                     1 => {
                        let _ = $ins(&mut map, k);
                     }
                     _ => {
                        let _ = $rem(&mut map, k);
                     }
                  }
               }
               black_box(&map);
            })
         });
      };
   }

   let cm_fill = || {
      let m = customhash::CustomMap::<u64>::new();
      for &k in &keys {
         let _ = m.insert(key_string(k), VALUE(k));
      }
      m
   };
   mixed_bench!(
      g,
      "customhash_str",
      cm_fill(),
      |m: &customhash::CustomMap<u64>, k: u64| black_box(m.get(key_string(k).as_str())),
      |m: &mut customhash::CustomMap<u64>, k: u64| black_box(m.insert(key_string(k), VALUE(k))),
      |m: &mut customhash::CustomMap<u64>, k: u64| black_box(m.remove(key_string(k).as_str()))
   );

   let bt_fill = || {
      let m = bbtree::BBTreeMap::new();
      for &k in &keys {
         let _ = m.insert(k, VALUE(k));
      }
      m
   };
   mixed_bench!(
      g,
      "bbtree_sync",
      bt_fill(),
      |m: &bbtree::BBTreeMap<u64, u64>, k: u64| black_box(m.get_copied(&k)),
      |m: &bbtree::BBTreeMap<u64, u64>, k: u64| black_box(m.insert(k, VALUE(k))),
      |m: &bbtree::BBTreeMap<u64, u64>, k: u64| black_box(m.remove(&k))
   );

   let bu_fill = || {
      let mut m = bbtree::unsync::BBTreeMap::new();
      for &k in &keys {
         let _ = m.insert(k, VALUE(k));
      }
      m
   };
   mixed_bench!(
      g,
      "bbtree_unsync",
      bu_fill(),
      |m: &bbtree::unsync::BBTreeMap<u64, u64>, k: u64| black_box(m.get(&k).copied()),
      |m: &mut bbtree::unsync::BBTreeMap<u64, u64>, k: u64| black_box(m.insert(k, VALUE(k))),
      |m: &mut bbtree::unsync::BBTreeMap<u64, u64>, k: u64| black_box(m.remove(&k))
   );

   let sh_fill = || {
      let mut m = HashMap::new();
      for &k in &keys {
         let _ = m.insert(k, VALUE(k));
      }
      m
   };
   mixed_bench!(
      g,
      "std_hash_u64",
      sh_fill(),
      |m: &HashMap<u64, u64>, k: u64| black_box(m.get(&k).copied()),
      |m: &mut HashMap<u64, u64>, k: u64| black_box(m.insert(k, VALUE(k))),
      |m: &mut HashMap<u64, u64>, k: u64| black_box(m.remove(&k))
   );
   g.finish();
}

// ---------------- multi-threaded ----------------

fn bench_mt(c: &mut Criterion) {
   for threads in [4usize, 8] {
      bench_mt_insert(c, threads);
   }
   bench_mt_mixed(c, 8);
   bench_mt_remove(c, 8);
}

fn bench_mt_insert(c: &mut Criterion, threads: usize) {
   let mut g = c.benchmark_group(format!("07_mt_insert_t{threads}"));
   g.throughput(Throughput::Elements(200_000));
   g.sample_size(10);
   let chunk = 200_000 / threads as u64;

   g.bench_function("customhash_str", |b| {
      b.iter(|| {
         let m = Arc::new(customhash::CustomMap::<u64>::new());
         std::thread::scope(|s| {
            for t in 0..threads {
               let m = Arc::clone(&m);
               s.spawn(move || {
                  let base = t as u64 * chunk + 1;
                  for k in base..base + chunk {
                     let _ = m.insert(key_string(k), VALUE(k));
                  }
               });
            }
         });
         black_box(&m);
      })
   });
   g.bench_function("bbtree_sync", |b| {
      b.iter(|| {
         let m = Arc::new(bbtree::BBTreeMap::new());
         std::thread::scope(|s| {
            for t in 0..threads {
               let m = Arc::clone(&m);
               s.spawn(move || {
                  let base = t as u64 * chunk + 1;
                  for k in base..base + chunk {
                     let _ = m.insert(k, VALUE(k));
                  }
               });
            }
         });
         black_box(&m);
      })
   });
   g.bench_function("dashmap", |b| {
      b.iter(|| {
         let m = Arc::new(dashmap::DashMap::new());
         std::thread::scope(|s| {
            for t in 0..threads {
               let m = Arc::clone(&m);
               s.spawn(move || {
                  let base = t as u64 * chunk + 1;
                  for k in base..base + chunk {
                     let _ = m.insert(k, VALUE(k));
                  }
               });
            }
         });
         black_box(&m);
      })
   });
   g.finish();
}

fn bench_mt_mixed(c: &mut Criterion, threads: usize) {
   let mut g = c.benchmark_group("08_mt_mixed_95get_t8");
   g.throughput(Throughput::Elements(200_000));
   g.sample_size(10);
   let prefilled = 200_000;

   g.bench_function("customhash_str", |b| {
      let m = Arc::new(customhash::CustomMap::<u64>::new());
      let keys = key_strings(prefilled);
      for k in &keys {
         let _ = m.insert(k.clone(), 7);
      }
      b.iter(|| {
         std::thread::scope(|s| {
            for t in 0..threads {
               let m = Arc::clone(&m);
               let keys = &keys;
               s.spawn(move || {
                  let mut rng = Rng::new(1000 + t as u64);
                  for i in 0..200_000 / threads as u64 {
                     let roll = (rng.next() >> 33) % 100;
                     if roll < 95 {
                        let idx = (rng.next() as usize) % prefilled as usize;
                        black_box(m.get(&keys[idx]));
                     } else {
                        let _ = m.insert(key_string(prefilled + t as u64 * 1_000_000 + i), 9);
                     }
                  }
               });
            }
         });
      })
   });
   g.bench_function("bbtree_sync", |b| {
      let m = Arc::new(bbtree::BBTreeMap::new());
      for k in 1..=prefilled {
         let _ = m.insert(k, 7);
      }
      b.iter(|| {
         std::thread::scope(|s| {
            for t in 0..threads {
               let m = Arc::clone(&m);
               s.spawn(move || {
                  let mut rng = Rng::new(1000 + t as u64);
                  for i in 0..200_000 / threads as u64 {
                     let roll = (rng.next() >> 33) % 100;
                     if roll < 95 {
                        let idx = (rng.next() as u64) % prefilled + 1;
                        black_box(m.get_copied(&idx));
                     } else {
                        let _ = m.insert(prefilled + t as u64 * 1_000_000 + i, 9);
                     }
                  }
               });
            }
         });
      })
   });
   g.bench_function("dashmap", |b| {
      let m = Arc::new(dashmap::DashMap::new());
      for k in 1..=prefilled {
         let _ = m.insert(k, 7);
      }
      b.iter(|| {
         std::thread::scope(|s| {
            for t in 0..threads {
               let m = Arc::clone(&m);
               s.spawn(move || {
                  let mut rng = Rng::new(1000 + t as u64);
                  for i in 0..200_000 / threads as u64 {
                     let roll = (rng.next() >> 33) % 100;
                     if roll < 95 {
                        let idx = (rng.next() as u64) % prefilled + 1;
                        black_box(m.get(&idx));
                     } else {
                        let _ = m.insert(prefilled + t as u64 * 1_000_000 + i, 9);
                     }
                  }
               });
            }
         });
      })
   });
   g.finish();
}

fn bench_mt_remove(c: &mut Criterion, threads: usize) {
   let mut g = c.benchmark_group("09_mt_remove_t8");
   g.throughput(Throughput::Elements(200_000));
   g.sample_size(10);
   let chunk = 200_000 / threads as u64;

   g.bench_function("customhash_str", |b| {
      b.iter_batched(
         || {
            let m = Arc::new(customhash::CustomMap::<u64>::new());
            for k in 1..=200_000 {
               let _ = m.insert(key_string(k), VALUE(k));
            }
            m
         },
         |m| {
            std::thread::scope(|s| {
               for t in 0..threads {
                  let m = Arc::clone(&m);
                  s.spawn(move || {
                     let base = t as u64 * chunk + 1;
                     for k in base..base + chunk {
                        black_box(m.remove(key_string(k).as_str()));
                     }
                  });
               }
            });
            black_box(&m);
         },
         BatchSize::LargeInput,
      )
   });
   g.bench_function("bbtree_sync", |b| {
      b.iter_batched(
         || {
            let m = Arc::new(bbtree::BBTreeMap::new());
            for k in 1..=200_000 {
               let _ = m.insert(k, VALUE(k));
            }
            m
         },
         |m| {
            std::thread::scope(|s| {
               for t in 0..threads {
                  let m = Arc::clone(&m);
                  s.spawn(move || {
                     let base = t as u64 * chunk + 1;
                     for k in base..base + chunk {
                        black_box(m.remove(&k));
                     }
                  });
               }
            });
            black_box(&m);
         },
         BatchSize::LargeInput,
      )
   });
   g.bench_function("dashmap", |b| {
      b.iter_batched(
         || {
            let m = Arc::new(dashmap::DashMap::new());
            for k in 1..=200_000 {
               let _ = m.insert(k, VALUE(k));
            }
            m
         },
         |m| {
            std::thread::scope(|s| {
               for t in 0..threads {
                  let m = Arc::clone(&m);
                  s.spawn(move || {
                     let base = t as u64 * chunk + 1;
                     for k in base..base + chunk {
                        black_box(m.remove(&k));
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
}

criterion_group!(
   benches,
   bench_insert_sequential,
   bench_insert_shuffled,
   bench_get_hit,
   bench_get_miss,
   bench_remove,
   bench_mixed_single,
   bench_mt
);
criterion_main!(benches);
