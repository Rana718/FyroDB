//! bbtree vs customhash on string keys — bbtree ke InlineKey limitation ka
//! focused probe: prefix-heavy long keys (8-byte inline truncation hit).

use maps_bench::Rng;
use std::collections::HashMap;
use std::time::Instant;

const N: u64 = 200_000;

/// Prefix-heavy keys: 28-byte common prefix + unique suffix (total ~40 chars).
fn prefix_key(i: u64) -> String {
   format!("tenant:2024:account:profile:data:{i:012}")
}
/// Suffix-heavy keys: unique prefix, shared suffix (bbtree ke 8-byte inline
/// view me har key pehle hi distinct).
fn suffix_key(i: u64) -> String {
   format!("{i:012}:tenant:2024:account:profile")
}

fn run(label: &str, keygen: fn(u64) -> String) {
   let keys: Vec<String> = (1..=N).map(keygen).collect();

   // customhash
   let t = Instant::now();
   let m = customhash::CustomMap::<u64>::new();
   for k in &keys {
      let _ = m.insert(k.clone(), 7);
   }
   let ch_insert = t.elapsed();
   let t = Instant::now();
   let mut hits = 0usize;
   for k in &keys {
      if m.get(k).is_some() {
         hits += 1;
      }
   }
   let ch_get = t.elapsed();
   let t = Instant::now();
   for (i, k) in keys.iter().enumerate() {
      if i % 2 == 0 {
         let _ = m.remove(k.as_str());
      }
   }
   let ch_remove = t.elapsed();
   assert_eq!(hits, N as usize, "customhash lost entries");

   // bbtree (String keys)
   let t = Instant::now();
   let mut m = bbtree::unsync::BBTreeMap::new();
   for k in &keys {
      let _ = m.insert(k.clone(), 7);
   }
   let bt_insert = t.elapsed();
   let t = Instant::now();
   let mut hits = 0usize;
   for k in &keys {
      if m.get(k.as_str()).is_some() {
         hits += 1;
      }
   }
   let bt_get = t.elapsed();
   let t = Instant::now();
   for (i, k) in keys.iter().enumerate() {
      if i % 2 == 0 {
         let _ = m.remove(k.as_str());
      }
   }
   let bt_remove = t.elapsed();
   assert_eq!(hits, N as usize, "bbtree lost entries");

   // std HashMap<String> baseline
   let t = Instant::now();
   let mut m = HashMap::new();
   for k in &keys {
      let _ = m.insert(k.clone(), 7);
   }
   let hs_insert = t.elapsed();
   let t = Instant::now();
   for k in &keys {
      if m.get(k).is_some() {
         hits += 1;
      }
   }
   let hs_get = t.elapsed();

   println!(
      "{label}:\n  insert  customhash={:?}  bbtree={:?}  std_hash={:?}\n  get     customhash={:?}  bbtree={:?}  std_hash={:?}\n  remove  customhash={:?}  bbtree={:?}",
      ch_insert, bt_insert, hs_insert, ch_get, bt_get, hs_get, ch_remove, bt_remove
   );
}

fn main() {
   println!("N = {N} string entries per map (single-threaded)\n");
   run("SUFFIX-HEAVY keys (unique prefix, bbtree 8-byte view distinct)", suffix_key);
   println!();
   run("PREFIX-HEAVY keys (28-byte common prefix — bbtree inline ties + fallback compare)", prefix_key);
}
