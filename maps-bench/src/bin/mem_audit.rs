//! dhat-based memory allocation audit: bbtree vs customhash (and std /
//! dashmap baselines). Each map inserts the same number of entries with the
//! same value type under the same dhat global allocator; live bytes
//! (curr_bytes delta) and total allocated bytes (total_bytes delta) are
//! reported per entry.

use dhat::{HeapStats, Profiler};
use maps_bench::{key_string, MEM_ENTRIES};
use std::collections::{BTreeMap, HashMap};

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

const N: u64 = MEM_ENTRIES;

/// Full memory snapshot: dhat sees the Rust-GlobalAlloc side; rust-zmalloc's
/// striped counter sees the mimalloc-FFI side (customhash allocates entries
/// and slot tables through rust_zmalloc::alloc_raw, invisible to dhat).
#[derive(Clone, Copy)]
struct Mem {
   dhat_live: usize,
   zmalloc_used: usize,
}

fn mem_snapshot() -> Mem {
   Mem {
      dhat_live: HeapStats::get().curr_bytes,
      zmalloc_used: rust_zmalloc::used_memory(),
   }
}

impl Mem {
   fn live(&self) -> usize {
      self.dhat_live + self.zmalloc_used
   }
}

fn report(
   name: &str,
   before: &Mem,
   built: &Mem,
   entries: u64,
   after_teardown: &Mem,
   dhat_total_delta: u64,
) {
   let live = built.live().saturating_sub(before.live());
   let remaining_live = after_teardown.live().saturating_sub(before.live());
   let per_entry = live / (entries as usize);
   println!(
      "{name:<34} entries={entries:>8}  live={live:>12} B  ({per_entry:>5} B/entry)  dhat_total_alloc={dhat_total_delta:>14} B  post_teardown_live={remaining_live:>10} B"
   );
}

fn main() {
   let _profiler = Profiler::builder().build();
   println!(
      "memory audit: {} entries per map, value=u64; live = dhat(GlobalAlloc side) + rust-zmalloc(mimalloc FFI side)\n",
      N
   );
   let _base = mem_snapshot();

   // 0. SlabMap 2.0 (u64 keys) — dhat fully dekh sakta hai (GlobalAlloc)
   {
      let before = mem_snapshot();
      let map = maps_bench::slabmap::SlabU64Map::new();
      for k in 1..=N {
         map.insert(k, k ^ 0x5f5f);
      }
      let probe = (1..=1000).all(|k| map.get(&(k * 977 % N.max(1) + 1)).is_some());
      let built = mem_snapshot();
      drop(map);
      let torn = mem_snapshot();
      report("SlabMap 2.0 (u64 keys)", &before, &built, N, &torn, 0);
      assert!(probe, "slab probe lookups failed");
   }

   // 1. bbtree::BBTreeMap (concurrent, u64 keys)
   {
      let before = mem_snapshot();
      let map = bbtree::BBTreeMap::new();
      for k in 1..=N {
         let _ = map.insert(k, k ^ 0x5f5f);
      }
      // Spot-check correctness so the measurement is of a real populated map.
      let probe = (1..=1000)
         .all(|k| map.get_copied(&(k * 977 % N.max(1) + 1)).is_some());
      let built_total = HeapStats::get().total_bytes.saturating_sub(before.dhat_live as u64);
      let built = mem_snapshot();
      drop(map);
      let torn = mem_snapshot();
      report("bbtree::BBTreeMap (u64 keys)", &before, &built, N, &torn, built_total);
      assert!(probe, "bbtree probe lookups failed");
   }

   // 2. customhash::CustomMap<u64> (concurrent, string keys, default shards)
   {
      let before = mem_snapshot();
      let map = customhash::CustomMap::<u64>::new();
      for k in 1..=N {
         let _ = map.insert(key_string(k), k ^ 0x5f5f);
      }
      let probe = (1..=1000).all(|k| {
         map.get(key_string(k * 977 % N.max(1) + 1).as_str()).is_some()
      });
      let built_total = HeapStats::get().total_bytes.saturating_sub(before.dhat_live as u64);
      let built = mem_snapshot();
      drop(map);
      customhash::force_collect_quiescent();
      let torn = mem_snapshot();
      report("customhash::CustomMap (default)", &before, &built, N, &torn, built_total);
      assert!(probe, "customhash probe lookups failed");
   }

   // 3. customhash::CustomMap<u64> pre-sized
   {
      let before = mem_snapshot();
      let map = customhash::CustomMap::<u64>::with_capacity(128, N as usize);
      for k in 1..=N {
         let _ = map.insert(key_string(k), k ^ 0x5f5f);
      }
      let built_total = HeapStats::get().total_bytes.saturating_sub(before.dhat_live as u64);
      let built = mem_snapshot();
      drop(map);
      customhash::force_collect_quiescent();
      let torn = mem_snapshot();
      report("customhash::CustomMap (presized)", &before, &built, N, &torn, built_total);
   }

   // 4. std::collections::HashMap<u64, u64> (baseline)
   {
      let before = mem_snapshot();
      let mut map = HashMap::new();
      for k in 1..=N {
         map.insert(k, k ^ 0x5f5f);
      }
      let built_total = HeapStats::get().total_bytes.saturating_sub(before.dhat_live as u64);
      let built = mem_snapshot();
      drop(map);
      let torn = mem_snapshot();
      report("std HashMap<u64,u64> (baseline)", &before, &built, N, &torn, built_total);
   }

   // 5. std::collections::HashMap<String, u64> (baseline: same string keys)
   {
      let before = mem_snapshot();
      let mut map = HashMap::new();
      for k in 1..=N {
         map.insert(key_string(k), k ^ 0x5f5f);
      }
      let built_total = HeapStats::get().total_bytes.saturating_sub(before.dhat_live as u64);
      let built = mem_snapshot();
      drop(map);
      let torn = mem_snapshot();
      report("std HashMap<String,u64> (baseline)", &before, &built, N, &torn, built_total);
   }

   // 6. std::collections::BTreeMap<u64, u64> (baseline)
   {
      let before = mem_snapshot();
      let mut map = BTreeMap::new();
      for k in 1..=N {
         map.insert(k, k ^ 0x5f5f);
      }
      let built_total = HeapStats::get().total_bytes.saturating_sub(before.dhat_live as u64);
      let built = mem_snapshot();
      drop(map);
      let torn = mem_snapshot();
      report("std BTreeMap<u64,u64> (baseline)", &before, &built, N, &torn, built_total);
   }

   // 7. dashmap::DashMap<u64, u64> (concurrent baseline)
   {
      let before = mem_snapshot();
      let map = dashmap::DashMap::new();
      for k in 1..=N {
         map.insert(k, k ^ 0x5f5f);
      }
      let built_total = HeapStats::get().total_bytes.saturating_sub(before.dhat_live as u64);
      let built = mem_snapshot();
      drop(map);
      let torn = mem_snapshot();
      report("dashmap::DashMap (baseline)", &before, &built, N, &torn, built_total);
   }
}
