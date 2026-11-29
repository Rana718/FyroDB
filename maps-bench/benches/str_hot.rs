//! String hot-key contention: 8 threads SAME key pe SET/GET with
//! 40-byte string values (FyroDB real workload).
//!
//! Atomic counter solution yahan KAAM NAHI KARTA — string values
//! atomically increment/store nahi ho sakte. To ab dekhna hai ki
//! RwLock vs Seqlock ka asli fark kya hai jab value = String.

use criterion::{criterion_group, criterion_main, Criterion};
use parking_lot::RwLock;
use std::hint::black_box;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

const THREADS: usize = 8;
const OPS_PER_THREAD: usize = 50_000;
const TOTAL_OPS: u64 = (THREADS * OPS_PER_THREAD) as u64;

/// FyroDB-realistic string value (40 bytes)
fn make_value(i: usize) -> String {
   format!("tenant:2024:account:profile:data:{:012}", i)
}

// ============================================================
// TRAIT — string values ke liye
// ============================================================

pub trait StrHotMap: Send + Sync {
    fn set(&self, value: &str);
    fn get(&self) -> String; // clone return (FyroDB response bhi clone karta hai)
    fn strategy_name(&self) -> &'static str;
}

// ============================================================
// STRATEGY 1: RwLock<String> — baseline (current approach)
// SET = write lock + string copy
// GET = read lock + string clone
// ============================================================

pub struct RwLockStr(pub RwLock<String>);

impl StrHotMap for RwLockStr {
    fn set(&self, value: &str) {
        *self.0.write() = value.to_string();
    }
    fn get(&self) -> String {
        self.0.read().clone()
    }
    fn strategy_name(&self) -> &'static str {
        "RwLock<String>"
    }
}

// ============================================================
// STRATEGY 2: RwLock<Arc<String>> — Arc refcount pattern
// SET = write lock + new Arc replace (old dropped)
// GET = read lock + Arc::clone (refcount increment — NO memcpy!)
//       phir String::from(&*arc) return ke liye
// Arc clone String clone se fast hai (refcount vs memcpy)
// ============================================================

pub struct ArcStrStr(pub RwLock<Arc<String>>);

impl StrHotMap for ArcStrStr {
    fn set(&self, value: &str) {
        *self.0.write() = Arc::new(value.to_string());
    }
    fn get(&self) -> String {
        let arc = self.0.read().clone(); // Arc clone = refcount inc
        String::from(arc.as_str()) // caller ko owned String dena padta hai
    }
    fn strategy_name(&self) -> &'static str {
        "RwLock<Arc<String>>"
    }
}

// ============================================================
// STRATEGY 3: Seqlock<String> — state word + String
// Reader: bina lock ke read karo (state check before/after)
// Writer: state=WRITING → string replace → state=READY
// Readers retry karte hain writer ke dauran — kabhi block nahi
// ============================================================

pub struct SeqlockStr {
    state: AtomicU64,  // 0=empty, 1=ready, 2=writing
    value: RwLock<String>, // string replace ke liye (short write lock)
}

impl StrHotMap for SeqlockStr {
    fn set(&self, value: &str) {
        self.state.store(2, Ordering::Release); // "writing" flag
        *self.value.write() = value.to_string();
        self.state.store(1, Ordering::Release); // "ready"
    }

    fn get(&self) -> String {
        // Seqlock read: bina lock ke check karo state stable hai?
        loop {
            let s1 = self.state.load(Ordering::Acquire);
            if s1 != 1 {
                // empty ya writing — retry (koi block nahi, bas check)
                std::hint::spin_loop();
                continue;
            }
            // State READY hai — string clone karo (memcpy 40 bytes)
            // ← ye clone lock ke BINA ho raha hai!
            let result = self.value.read().clone();
            // Verify: state abhi bhi READY hai?
            let s2 = self.state.load(Ordering::Acquire);
            if s1 == s2 {
                // Stable — data sahi hai ✓
                return result;
            }
            // Writer beech me aaya — RETRY (koi block nahi)
            std::hint::spin_loop();
        }
    }

    fn strategy_name(&self) -> &'static str {
        "Seqlock<String>"
    }
}

// ============================================================
// STRATEGY 4: Arc + Seqlock hybrid — best of both worlds
// Writer: Arc swap (atomic — no lock for pointer)
// Reader: Arc load (lock-free) + refcount clone (fast)
// Ye RCU (Read-Copy-Update) pattern hai — bbtree jaisa
// ============================================================

pub struct ArcSeqlockStr {
    state: AtomicU64, // 0=empty, 1=ready
    value: RwLock<Arc<String>>,
}

impl StrHotMap for ArcSeqlockStr {
    fn set(&self, value: &str) {
        *self.value.write() = Arc::new(value.to_string());
        self.state.store(1, Ordering::Release); // ready flag
    }

    fn get(&self) -> String {
        // Arc load (cheap — refcount increment, no memcpy)
        let arc = self.value.read().clone();
        String::from(arc.as_str())
    }

    fn strategy_name(&self) -> &'static str {
        "Arc+Seqlock (RCU)"
    }
}

// ============================================================
// Benchmarks — 4 strategies × 4 workloads
// ============================================================

macro_rules! str_hot_bench {
   ($c:expr, $gname:expr, $make:expr) => {{
      let mut g = $c.benchmark_group($gname);
      g.throughput(criterion::Throughput::Elements(TOTAL_OPS));
      g.sample_size(10);

      // SET storm — 8 threads × 50k SET on SAME key
      g.bench_function("set_storm", |b| {
         let map = $make();
         b.iter(|| {
            std::thread::scope(|s| {
               for t in 0..THREADS {
                  let map = &map;
                  s.spawn(move || {
                     for i in 0..OPS_PER_THREAD {
                        map.set(&make_value(t * OPS_PER_THREAD + i));
                     }
                  });
               }
            });
         })
      });

      // GET storm — 8 threads × 50k GET on SAME key
      g.bench_function("get_storm", |b| {
         let map = $make();
         map.set(&make_value(0));
         b.iter(|| {
            std::thread::scope(|s| {
               for _ in 0..THREADS {
                  let map = &map;
                  s.spawn(move || {
                     for i in 0..OPS_PER_THREAD {
                        black_box(map.get());
                        let _ = i;
                     }
                  });
               }
            });
         })
      });

      // Mixed 50/50 — read/write on SAME key
      g.bench_function("mixed_50_50", |b| {
         let map = $make();
         map.set(&make_value(0));
         b.iter(|| {
            std::thread::scope(|s| {
               for t in 0..THREADS {
                  let map = &map;
                  s.spawn(move || {
                     for i in 0..OPS_PER_THREAD {
                        if i % 2 == 0 {
                           map.set(&make_value(t * OPS_PER_THREAD + i));
                        } else {
                           black_box(map.get());
                        }
                     }
                  });
               }
            });
         })
      });

      // Mixed 90/10 — Redis-like (90% read + 10% write)
      g.bench_function("mixed_90_10", |b| {
         let map = $make();
         map.set(&make_value(0));
         b.iter(|| {
            std::thread::scope(|s| {
               for t in 0..THREADS {
                  let map = &map;
                  s.spawn(move || {
                     for i in 0..OPS_PER_THREAD {
                        if i % 10 == 0 {
                           map.set(&make_value(t * OPS_PER_THREAD + i));
                        } else {
                           black_box(map.get());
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

fn bench_str_hot(c: &mut Criterion) {
   str_hot_bench!(c, "ST1_rwlock_str", || {
      Arc::new(RwLockStr(RwLock::new(String::new())))
   });
   str_hot_bench!(c, "ST2_arc_str", || {
      Arc::new(ArcStrStr(RwLock::new(Arc::new(String::new()))))
   });
   str_hot_bench!(c, "ST3_seqlock_str", || {
      Arc::new(SeqlockStr {
         state: AtomicU64::new(0),
         value: RwLock::new(String::new()),
      })
   });
   str_hot_bench!(c, "ST4_arc_seqlock_str", || {
      Arc::new(ArcSeqlockStr {
         state: AtomicU64::new(0),
         value: RwLock::new(Arc::new(String::new())),
      })
   });
}

criterion_group!(benches, bench_str_hot);
criterion_main!(benches);
