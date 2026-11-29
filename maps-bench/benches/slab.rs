//! SlabMap 2.0 vs bbtree vs customhash vs dashmap vs std — direct fight.
//! Same key streams (fairness), MT max 8 threads (production target).

use criterion::{criterion_group, criterion_main, BatchSize, Criterion, Throughput};
use maps_bench::slabmap::{SlabStrMap, SlabU64Map};
use maps_bench::{key_string, shuffled, Rng};
use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;

const N: u64 = 100_000;
const MT_N: u64 = 200_000;
const VALUE: fn(u64) -> u64 = |k| k ^ 0x5f5f;

macro_rules! u64_group {
   ($c:expr, $gname:expr, $prefill:expr) => {{
      let keys = shuffled(N);
      let miss: Vec<u64> = (N + 1..=2 * N).collect();
      let mut g = $c.benchmark_group($gname);
      g.throughput(Throughput::Elements(N));
      g.sample_size(10);

      // SlabMap
      if $prefill {
         let m = SlabU64Map::new();
         for &k in &keys {
            m.insert(k, VALUE(k));
         }
         g.bench_function("slab_get", |b| {
            b.iter(|| {
               for &k in &keys {
                  black_box(m.get(&k));
               }
            })
         });
         g.bench_function("slab_miss", |b| {
            b.iter(|| {
               for &k in &miss {
                  black_box(m.get(&k));
               }
            })
         });
         drop(m);
      }
      g.bench_function("slab_insert", |b| {
         b.iter(|| {
            let m = SlabU64Map::new();
            for &k in &keys {
               m.insert(k, VALUE(k));
            }
            black_box(&m);
         })
      });
      g.bench_function("slab_remove", |b| {
         b.iter_batched(
            || {
               let m = SlabU64Map::new();
               for &k in &keys {
                  m.insert(k, VALUE(k));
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

      // bbtree
      if $prefill {
         let m = bbtree::BBTreeMap::new();
         for &k in &keys {
            let _ = m.insert(k, VALUE(k));
         }
         g.bench_function("bbtree_get", |b| {
            b.iter(|| {
               for &k in &keys {
                  black_box(m.get_copied(&k));
               }
            })
         });
         g.bench_function("bbtree_miss", |b| {
            b.iter(|| {
               for &k in &miss {
                  black_box(m.get_copied(&k));
               }
            })
         });
         drop(m);
      }
      g.bench_function("bbtree_insert", |b| {
         b.iter(|| {
            let m = bbtree::BBTreeMap::new();
            for &k in &keys {
               let _ = m.insert(k, VALUE(k));
            }
            black_box(&m);
         })
      });
      g.bench_function("bbtree_remove", |b| {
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

      // customhash
      if $prefill {
         let m = customhash::CustomMap::<u64>::new();
         for &k in &keys {
            let _ = m.insert(key_string(k), VALUE(k));
         }
         g.bench_function("customhash_get", |b| {
            b.iter(|| {
               for &k in &keys {
                  black_box(m.get(key_string(k).as_str()));
               }
            })
         });
         g.bench_function("customhash_miss", |b| {
            b.iter(|| {
               for &k in &miss {
                  black_box(m.get(key_string(k).as_str()));
               }
            })
         });
         drop(m);
      }
      g.bench_function("customhash_insert", |b| {
         b.iter(|| {
            let m = customhash::CustomMap::<u64>::new();
            for &k in &keys {
               let _ = m.insert(key_string(k), VALUE(k));
            }
            black_box(&m);
         })
      });
      g.bench_function("customhash_remove", |b| {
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

      // dashmap
      if $prefill {
         let m = dashmap::DashMap::new();
         for &k in &keys {
            let _ = m.insert(k, VALUE(k));
         }
         g.bench_function("dashmap_get", |b| {
            b.iter(|| {
               for &k in &keys {
                  black_box(m.get(&k));
               }
            })
         });
         drop(m);
      }
      g.bench_function("dashmap_insert", |b| {
         b.iter(|| {
            let m = dashmap::DashMap::new();
            for &k in &keys {
               let _ = m.insert(k, VALUE(k));
            }
            black_box(&m);
         })
      });
      g.bench_function("dashmap_remove", |b| {
         b.iter_batched(
            || {
               let m = dashmap::DashMap::new();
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
      g.finish();
   }};
}

macro_rules! mt_u64_group {
   ($c:expr, $gname:expr, $threads:expr) => {{
      let chunk = MT_N / $threads as u64;
      let mut g = $c.benchmark_group($gname);
      g.throughput(Throughput::Elements(MT_N));
      g.sample_size(10);

      g.bench_function("slab_insert", |b| {
         b.iter(|| {
            let m = Arc::new(SlabU64Map::new());
            std::thread::scope(|s| {
               for t in 0..$threads {
                  let m = Arc::clone(&m);
                  s.spawn(move || {
                     let base = t as u64 * chunk + 1;
                     for k in base..base + chunk {
                        m.insert(k, VALUE(k));
                     }
                  });
               }
            });
            black_box(&m);
         })
      });
      g.bench_function("bbtree_insert", |b| {
         b.iter(|| {
            let m = Arc::new(bbtree::BBTreeMap::new());
            std::thread::scope(|s| {
               for t in 0..$threads {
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
      g.bench_function("dashmap_insert", |b| {
         b.iter(|| {
            let m = Arc::new(dashmap::DashMap::new());
            std::thread::scope(|s| {
               for t in 0..$threads {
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

      // mixed 95% get on prefilled maps
      g.bench_function("slab_mixed95", |b| {
         let m = Arc::new(SlabU64Map::new());
         for k in 1..=MT_N {
            m.insert(k, VALUE(k));
         }
         b.iter(|| {
            std::thread::scope(|s| {
               for t in 0..$threads {
                  let m = Arc::clone(&m);
                  s.spawn(move || {
                     let mut rng = Rng::new(9000 + t as u64);
                     for _ in 0..MT_N / $threads as u64 {
                        let roll = (rng.next() >> 33) % 100;
                        let idx = (rng.next() as u64) % MT_N + 1;
                        if roll < 95 {
                           black_box(m.get(&idx));
                        } else {
                           black_box(m.remove(&idx));
                        }
                     }
                  });
               }
            });
         })
      });
      g.bench_function("bbtree_mixed95", |b| {
         let m = Arc::new(bbtree::BBTreeMap::new());
         for k in 1..=MT_N {
            let _ = m.insert(k, VALUE(k));
         }
         b.iter(|| {
            std::thread::scope(|s| {
               for t in 0..$threads {
                  let m = Arc::clone(&m);
                  s.spawn(move || {
                     let mut rng = Rng::new(9000 + t as u64);
                     for _ in 0..MT_N / $threads as u64 {
                        let roll = (rng.next() >> 33) % 100;
                        let idx = (rng.next() as u64) % MT_N + 1;
                        if roll < 95 {
                           black_box(m.get_copied(&idx));
                        } else {
                           black_box(m.remove(&idx));
                        }
                     }
                  });
               }
            });
         })
      });
      g.bench_function("dashmap_mixed95", |b| {
         let m = Arc::new(dashmap::DashMap::new());
         for k in 1..=MT_N {
            let _ = m.insert(k, VALUE(k));
         }
         b.iter(|| {
            std::thread::scope(|s| {
               for t in 0..$threads {
                  let m = Arc::clone(&m);
                  s.spawn(move || {
                     let mut rng = Rng::new(9000 + t as u64);
                     for _ in 0..MT_N / $threads as u64 {
                        let roll = (rng.next() >> 33) % 100;
                        let idx = (rng.next() as u64) % MT_N + 1;
                        if roll < 95 {
                           black_box(m.get(&idx));
                        } else {
                           black_box(m.remove(&idx));
                        }
                     }
                  });
               }
            });
         })
      });

      // remove storm (prefilled)
      g.bench_function("slab_remove", |b| {
         b.iter_batched(
            || {
               let m = Arc::new(SlabU64Map::new());
               for k in 1..=MT_N {
                  m.insert(k, VALUE(k));
               }
               m
            },
            |m| {
               std::thread::scope(|s| {
                  for t in 0..$threads {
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
      g.bench_function("bbtree_remove", |b| {
         b.iter_batched(
            || {
               let m = Arc::new(bbtree::BBTreeMap::new());
               for k in 1..=MT_N {
                  let _ = m.insert(k, VALUE(k));
               }
               m
            },
            |m| {
               std::thread::scope(|s| {
                  for t in 0..$threads {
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
      g.bench_function("dashmap_remove", |b| {
         b.iter_batched(
            || {
               let m = Arc::new(dashmap::DashMap::new());
               for k in 1..=MT_N {
                  let _ = m.insert(k, VALUE(k));
               }
               m
            },
            |m| {
               std::thread::scope(|s| {
                  for t in 0..$threads {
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
   }};
}

fn bench_slab_u64(c: &mut Criterion) {
   u64_group!(c, "U1_slab_insert_get_remove", true);
   u64_group!(c, "U2_slab_insert_only", false);
   mt_u64_group!(c, "U3_slab_mt_t4", 4usize);
   mt_u64_group!(c, "U4_slab_mt_t8", 8usize);
}

/// MT string benches (prefix keys, t8) — slab_str vs customhash vs bbtree
fn bench_slab_str_mt(c: &mut Criterion) {
   let keys: Vec<String> = (1..=200_000u64)
      .map(|i| format!("tenant:2024:account:profile:data:{i:012}"))
      .collect();
   let chunk = 200_000usize / 8;
   let mut g = c.benchmark_group("S4_slab_strprefix_mt_t8");
   g.throughput(Throughput::Elements(200_000));
   g.sample_size(10);

   // insert
   g.bench_function("slab_str_insert", |b| {
      b.iter(|| {
         let m = Arc::new(SlabStrMap::new());
         std::thread::scope(|s| {
            for t in 0..8 {
               let m = Arc::clone(&m);
               let keys = &keys;
               s.spawn(move || {
                  let base = t * chunk;
                  for k in &keys[base..base + chunk] {
                     m.insert_str(k, 1);
                  }
               });
            }
         });
         black_box(&m);
      })
   });
   g.bench_function("customhash_str_insert", |b| {
      b.iter(|| {
         let m = Arc::new(customhash::CustomMap::<u64>::new());
         std::thread::scope(|s| {
            for t in 0..8 {
               let m = Arc::clone(&m);
               let keys = &keys;
               s.spawn(move || {
                  let base = t * chunk;
                  for k in &keys[base..base + chunk] {
                     let _ = m.insert(k.clone(), 1);
                  }
               });
            }
         });
         black_box(&m);
      })
   });
   g.bench_function("bbtree_str_insert", |b| {
      b.iter(|| {
         let m = Arc::new(bbtree::BBTreeMap::new());
         std::thread::scope(|s| {
            for t in 0..8 {
               let m = Arc::clone(&m);
               let keys = &keys;
               s.spawn(move || {
                  let base = t * chunk;
                  for k in &keys[base..base + chunk] {
                     let _ = m.insert(k.clone(), 1);
                  }
               });
            }
         });
         black_box(&m);
      })
   });

   // mixed 95% get
   g.bench_function("slab_str_mixed95", |b| {
      let m = Arc::new(SlabStrMap::new());
      for k in &keys {
         m.insert_str(k, 1);
      }
      b.iter(|| {
         std::thread::scope(|s| {
            for t in 0..8 {
               let m = Arc::clone(&m);
               let keys = &keys;
               s.spawn(move || {
                  let mut rng = Rng::new(7000 + t);
                  for _ in 0..200_000 / 8 {
                     let roll = (rng.next() >> 33) % 100;
                     let idx = (rng.next() as usize) % keys.len();
                     if roll < 95 {
                        black_box(m.get_str(&keys[idx]));
                     } else {
                        black_box(m.remove_str(&keys[idx]));
                     }
                  }
               });
            }
         });
      })
   });
   g.bench_function("customhash_str_mixed95", |b| {
      let m = Arc::new(customhash::CustomMap::<u64>::new());
      for k in &keys {
         let _ = m.insert(k.clone(), 1);
      }
      b.iter(|| {
         std::thread::scope(|s| {
            for t in 0..8 {
               let m = Arc::clone(&m);
               let keys = &keys;
               s.spawn(move || {
                  let mut rng = Rng::new(7000 + t);
                  for _ in 0..200_000 / 8 {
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
   g.bench_function("bbtree_str_mixed95", |b| {
      let m = Arc::new(bbtree::BBTreeMap::new());
      for k in &keys {
         let _ = m.insert(k.clone(), 1);
      }
      b.iter(|| {
         std::thread::scope(|s| {
            for t in 0..8 {
               let m = Arc::clone(&m);
               let keys = &keys;
               s.spawn(move || {
                  let mut rng = Rng::new(7000 + t);
                  for _ in 0..200_000 / 8 {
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
   g.finish();
}

fn bench_optimistic(c: &mut Criterion) {
   use maps_bench::slabmap::OptimisticMap;
   let keys = shuffled(N);
   let miss: Vec<u64> = (N + 1..=2 * N).collect();
   let mut g = c.benchmark_group("U5_optimistic");
   g.throughput(Throughput::Elements(N));
   g.sample_size(10);

   // get hit (prefilled)
   let m = OptimisticMap::new();
   for &k in &keys {
      m.insert(k, VALUE(k));
   }
   g.bench_function("opti_get", |b| {
      b.iter(|| {
         for &k in &keys {
            black_box(m.get(&k));
         }
      })
   });
   g.bench_function("opti_miss", |b| {
      b.iter(|| {
         for &k in &miss {
            black_box(m.get(&k));
         }
      })
   });
   // insert (fresh per iter)
   g.bench_function("opti_insert", |b| {
      b.iter(|| {
         let m = OptimisticMap::new();
         for &k in &keys {
            m.insert(k, VALUE(k));
         }
         black_box(&m);
      })
   });
   // remove (prefilled per iter)
   g.bench_function("opti_remove", |b| {
      b.iter_batched(
         || {
            let m = OptimisticMap::new();
            for &k in &keys {
               m.insert(k, VALUE(k));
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
   g.finish();

   // MT optimistic (t8)
   for threads in [4usize, 8] {
      let chunk = MT_N / threads as u64;
      let mut g = c.benchmark_group(format!("U6_optimistic_mt_t{threads}"));
      g.throughput(Throughput::Elements(MT_N));
      g.sample_size(10);

      g.bench_function("opti_insert", |b| {
         b.iter(|| {
            let m = Arc::new(OptimisticMap::new());
            std::thread::scope(|s| {
               for t in 0..threads {
                  let m = Arc::clone(&m);
                  s.spawn(move || {
                     let base = t as u64 * chunk + 1;
                     for k in base..base + chunk {
                        m.insert(k, VALUE(k));
                     }
                  });
               }
            });
            black_box(&m);
         })
      });

      g.bench_function("opti_mixed95", |b| {
         let m = Arc::new(OptimisticMap::new());
         for k in 1..=MT_N {
            m.insert(k, VALUE(k));
         }
         b.iter(|| {
            std::thread::scope(|s| {
               for t in 0..threads {
                  let m = Arc::clone(&m);
                  s.spawn(move || {
                     let mut rng = Rng::new(9000 + t as u64);
                     for _ in 0..MT_N / threads as u64 {
                        let roll = (rng.next() >> 33) % 100;
                        let idx = (rng.next() as u64) % MT_N + 1;
                        if roll < 95 {
                           black_box(m.get(&idx));
                        } else {
                           black_box(m.remove(&idx));
                        }
                     }
                  });
               }
            });
         })
      });

      g.bench_function("opti_remove", |b| {
         b.iter_batched(
            || {
               let m = Arc::new(OptimisticMap::new());
               for k in 1..=MT_N {
                  m.insert(k, VALUE(k));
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
}

criterion_group!(benches, bench_slab_u64, bench_slab_str_mt, bench_optimistic);
criterion_main!(benches);
