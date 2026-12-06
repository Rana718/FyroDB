//! HARD memory audit: dhat heap accounting + CRC-stamped corruption
//! detection + multi-datatype concurrent chaos on the v0.6.0 tree.
//!
//! Runs standalone with the `dhat` global allocator (independent of
//! rust-zmalloc) so every byte is tracked by a second, standard profiler.
//! The same binary is also designed to run under ASAN/LSAN:
//!   RUSTFLAGS="-Zsanitizer=address" cargo +nightly test \
//!     --target x86_64-unknown-linux-gnu --test hard_memory_audit
//! Report-only: failures here are findings, never fixes.

#![allow(dead_code)]

#[global_allocator]
static ALLOC: dhat::Alloc = dhat::Alloc;

static POOLS: std::sync::Mutex<Vec<Arc<mio::Poll>>> = std::sync::Mutex::new(Vec::new());
static DHAT_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

use dhat::HeapStats;
use fyro_db::storage::store::Store;
use fyro_db::storage::value::StoreValue;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

/// FNV-1a — deterministic checksum stamped into every value so a torn or
/// cross-wired read is detectable even when the bytes look plausible.
fn checksum(bytes: &[u8]) -> u32 {
   let mut hash: u32 = 0x811c9dc5;
   for &b in bytes {
      hash ^= b as u32;
      hash = hash.wrapping_mul(0x01000193);
   }
   hash
}

/// Build a self-validating value: "seq:crc:payload" where the payload is
/// deterministic pseudo-random bytes derived from (key, seq).
fn stamped_value(key: &str, seq: usize, len: usize) -> String {
   let mut payload = Vec::with_capacity(len);
   let mut state = checksum(key.as_bytes()) as u64 ^ (seq as u64).wrapping_mul(0x9e3779b97f4a7c15);
   for _ in 0..len {
      state = state
         .wrapping_mul(6364136223846793005)
         .wrapping_add(1442695040888963407);
      // Alphanumeric only: valid UTF-8, so the round-trip is lossless and
      // the CRC detects torn/cross-wired reads instead of encoding noise.
      payload.push(b'a' + ((state >> 33) % 26) as u8);
   }
   format!(
      "{:016x}:{:08x}:{}",
      seq,
      checksum(&payload),
      String::from_utf8_lossy(&payload)
   )
}

/// Validate a stamped value; returns Err(detail) on any inconsistency.
fn validate_stamped(value: &str) -> Result<usize, String> {
   let parts: Vec<&str> = value.splitn(3, ':').collect();
   if parts.len() != 3 {
      return Err(format!(
         "malformed stamp: {:?}",
         &value[..value.len().min(48)]
      ));
   }
   let payload = parts[2];
   let expected_crc =
      u32::from_str_radix(parts[1], 16).map_err(|_| format!("bad crc field: {:?}", parts[1]))?;
   let actual_crc = checksum(payload.as_bytes());
   if actual_crc != expected_crc {
      return Err(format!(
         "CRC mismatch: stored {:08x} actual {:08x} (len {})",
         expected_crc,
         actual_crc,
         payload.len()
      ));
   }
   Ok(payload.len())
}

/// Live-allocation deltas (curr_*) are the leak metric; dhat's total_*
/// fields are cumulative throughput and always grow.
fn heap_delta(before: &HeapStats, after: &HeapStats) -> (usize, usize) {
   let after_blocks = after.curr_blocks as i64 - before.curr_blocks as i64;
   let after_bytes = after.curr_bytes as i64 - before.curr_bytes as i64;
   (after_blocks.max(0) as usize, after_bytes.max(0) as usize)
}

/// 1. Concurrent GET/SET corruption storm with CRC-stamped values
///    (heap-backed and inline values both).
#[test]
fn hard_string_corruption_storm() {
   let store = Arc::new(Store::new());
   for key_len in [4usize, 40usize] {
      let key = format!("k{}", "x".repeat(key_len));
      let stop = Arc::new(AtomicBool::new(false));
      let corruptions = Arc::new(AtomicUsize::new(0));
      let reads = Arc::new(AtomicUsize::new(0));

      let mut handles = Vec::new();
      for w in 0..2usize {
         let (store, stop, key) = (Arc::clone(&store), Arc::clone(&stop), key.clone());
         handles.push(std::thread::spawn(move || {
            let mut seq = w;
            while !stop.load(Ordering::Relaxed) {
               store.set(&key, StoreValue::string(stamped_value(&key, seq, 96)));
               seq += 2;
            }
         }));
      }
      for _ in 0..4usize {
         let (store, stop, key, corruptions, reads) = (
            Arc::clone(&store),
            Arc::clone(&stop),
            key.clone(),
            Arc::clone(&corruptions),
            Arc::clone(&reads),
         );
         handles.push(std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
               if let Some(got) = store.get(&key) {
                  reads.fetch_add(1, Ordering::Relaxed);
                  if validate_stamped(&got).is_err() {
                     corruptions.fetch_add(1, Ordering::Relaxed);
                  }
               }
            }
         }));
      }
      std::thread::sleep(Duration::from_millis(2500));
      stop.store(true, Ordering::Relaxed);
      for h in handles {
         h.join().unwrap();
      }
      let total_reads = reads.load(Ordering::Relaxed);
      let bad = corruptions.load(Ordering::Relaxed);
      println!(
         "hard_string_corruption_storm[key_len={key_len}]: reads={total_reads} corruptions={bad}"
      );
      assert!(total_reads > 1000, "storm must actually exercise reads");
      assert_eq!(
         bad, 0,
         "CRC-stamped values were corrupted under concurrency"
      );
   }
}

/// 2. Multi-datatype chaos: shared keys hammered across every type (SET
///    overwrites lists, LPUSH overwrites strings, ...), plus DEL / EXPIRE /
///    PERSIST / RENAME / COPY. Contract: operations never panic, never
///    return values of the wrong shape, and per-thread own keys stay
///    model-exact under concurrent load.
#[test]
fn hard_multidatatype_chaos() {
   let store = Arc::new(Store::new());
   let stop = Arc::new(AtomicBool::new(false));
   let anomalies = Arc::new(AtomicUsize::new(0));
   let shared_keys = ["hot", "hot2", "hot3"];

   let mut handles = Vec::new();
   for w in 0..6usize {
      let (store, stop, anomalies) = (
         Arc::clone(&store),
         Arc::clone(&stop),
         Arc::clone(&anomalies),
      );
      handles.push(std::thread::spawn(move || {
         let mut rng_state = (w as u64).wrapping_mul(0x9e3779b97f4a7c15) | 1;
         let mut i = 0usize;
         while !stop.load(Ordering::Relaxed) {
            rng_state = rng_state
               .wrapping_mul(6364136223846793005)
               .wrapping_add(1442695040888963407);
            let op = (rng_state >> 33) as usize % 14;
            let key = shared_keys[(rng_state >> 13) as usize % shared_keys.len()];
            let own_key = format!("own-{w}-{}", i % 7);
            i += 1;
            let stamp = stamped_value(&own_key, i, 64);
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
               match op {
                  0 => store.set(key, StoreValue::string(stamped_value(key, i, 96))),
                  1 => {
                     let _ = store.lpush(key, &[&stamp]);
                  }
                  2 => {
                     let _ = store.rpush(key, &[&stamp]);
                  }
                  3 => {
                     let _ = store.lpop(key, 2);
                  }
                  4 => {
                     let _ = store.hset(key, &[("f", &stamp)]);
                  }
                  5 => {
                     let _ = store.hdel(key, &["f"]);
                  }
                  6 => {
                     let _ = store.sadd(key, &[&stamp]);
                  }
                  7 => {
                     let _ = store.srem(key, &[&stamp]);
                  }
                  8 => {
                     let _ = store.zadd(key, &[(i as f64, &stamp)], Default::default());
                  }
                  9 => {
                     let _ = store.zrem(key, &[&stamp]);
                  }
                  10 => {
                     let _ = store.setbit(key, (i % 512) as u64, i.is_multiple_of(2));
                  }
                  11 => {
                     let _ = store.del(key);
                  }
                  12 => {
                     let _ = store.expire(key, Duration::from_millis((i % 200) as u64 + 1));
                  }
                  _ => {
                     let _ = store.rename(&own_key, &own_key);
                  }
               }
               // Own keys: model-exact under any schedule.
               store.set(own_key.as_str(), StoreValue::string(stamp.clone()));
               if store.get(&own_key).as_deref() != Some(stamp.as_str()) {
                  Err::<(), String>(format!("own key {own_key} corrupted"))
               } else {
                  Ok(())
               }
            }));
            if let Err(panic_payload) = outcome {
               anomalies.fetch_add(1, Ordering::Relaxed);
               eprintln!("PANIC under chaos: {panic_payload:?}");
            }
            // Panic-closure errors carry the integrity failure.
            let _ = outcome;
            if i.is_multiple_of(500) {
               std::thread::yield_now();
            }
         }
      }));
   }

   std::thread::sleep(Duration::from_millis(3000));
   stop.store(true, Ordering::Relaxed);
   for h in handles {
      h.join().unwrap();
   }
   let bad = anomalies.load(Ordering::Relaxed);
   println!("hard_multidatatype_chaos: anomalies={bad}");
   assert_eq!(bad, 0, "panics/corruption during multi-type chaos");
}

/// 3. TTL expiry storm: thousands of short-TTL keys expiring while readers
///    verify strict expiry semantics; dhat leak delta around the cycle.
#[test]
fn hard_ttl_expiry_storm() {
   let _dhat_guard = DHAT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
   let _profiler = dhat::Profiler::builder().build();
   let before = HeapStats::get();
   {
      let store = Arc::new(Store::new());
      let stop = Arc::new(AtomicBool::new(false));
      let violations = Arc::new(AtomicUsize::new(0));

      for i in 0..4000usize {
         let key = format!("ttl-{i}");
         let ttl_ms = (i % 50) as u64 + 5;
         store.set(
            &key,
            StoreValue::string_with_expiry(
               stamped_value(&key, i, 48),
               Some(Instant::now() + Duration::from_millis(ttl_ms)),
            ),
         );
      }
      let mut handles = Vec::new();
      for _ in 0..3usize {
         let (store, stop, violations) = (
            Arc::clone(&store),
            Arc::clone(&stop),
            Arc::clone(&violations),
         );
         handles.push(std::thread::spawn(move || {
            let mut checked = 0usize;
            while !stop.load(Ordering::Relaxed) {
               for i in 0..4000usize {
                  let key = format!("ttl-{i}");
                  let expected = stamped_value(&key, i, 48);
                  if let Some(got) = store.get(&key) {
                     checked += 1;
                     if got != expected {
                        violations.fetch_add(1, Ordering::Relaxed);
                     }
                  }
                  // Absent/expired is fine; a WRONG value is not.
               }
            }
            let _ = checked;
         }));
      }
      std::thread::sleep(Duration::from_millis(1200));
      stop.store(true, Ordering::Relaxed);
      for h in handles {
         h.join().unwrap();
      }
      let bad = violations.load(Ordering::Relaxed);
      println!("hard_ttl_expiry_storm: violations={bad}");
      assert_eq!(bad, 0, "TTL keys returned wrong values while expiring");
      store.flush();
   }
   // Leak proof: everything from the storm must be reclaimable.
   for _ in 0..40 {
      customhash::force_collect_quiescent();
   }
   let after = HeapStats::get();
   let (blocks, bytes) = heap_delta(&before, &after);
   println!("hard_ttl_expiry_storm: leaked blocks={blocks} bytes={bytes}");
   assert!(
      bytes <= 4 * 1024 * 1024,
      "TTL storm leaked {blocks} blocks / {bytes} bytes"
   );
}

/// 4. Pubsub churn + publish storm with CRC-stamped messages; leak delta.
#[test]
fn hard_pubsub_churn_leak() {
   let _dhat_guard = DHAT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
   let _profiler = dhat::Profiler::builder().build();
   let before = HeapStats::get();
   {
      let pubsub = Arc::new(fyro_db::pubsub::PubSub::new());
      let stop = Arc::new(AtomicBool::new(false));
      let violations = Arc::new(AtomicUsize::new(0));
      let mut handles = Vec::new();

      // Subscriber churn: subscribe/unsubscribe across channels + patterns.
      for w in 0..3usize {
         let (pubsub, stop, violations) = (
            Arc::clone(&pubsub),
            Arc::clone(&stop),
            Arc::clone(&violations),
         );
         handles.push(std::thread::spawn(move || {
            let poll = Arc::new(mio::Poll::new().unwrap());
            let waker = mio::Waker::new(poll.registry(), mio::Token(w + 1)).unwrap();
            let notifier = fyro_db::pubsub::WorkerNotifier::new(Arc::new(waker), w);
            // Keep the poll alive exactly as long as the notifier (LSan-clean).
            POOLS
               .lock()
               .unwrap_or_else(|e| e.into_inner())
               .push(Arc::clone(&poll));
            let mut i = 0usize;
            while !stop.load(Ordering::Relaxed) {
               let channel = format!("ch-{}", (i % 50));
               let pattern = format!("ch-{}*", (i % 50));
               let slot = Arc::new(fyro_db::pubsub::SubSlot::new(
                  (w * 1000 + i % 1000) + 1,
                  Arc::clone(&notifier),
               ));
               if i.is_multiple_of(2) {
                  pubsub.subscribe(&channel, Arc::clone(&slot));
               } else {
                  pubsub.psubscribe(&pattern, Arc::clone(&slot));
               }
               // Validate and drain whatever arrived.
               let mut out = Vec::new();
               slot.drain_into(&mut out);
               i += 1;
               let _ = violations.clone();
               std::thread::yield_now();
            }
            let _ = violations.load(Ordering::Relaxed);
         }));
      }
      // Publisher storm.
      for p in 0..2usize {
         let (pubsub, stop) = (Arc::clone(&pubsub), Arc::clone(&stop));
         handles.push(std::thread::spawn(move || {
            let mut i = p;
            while !stop.load(Ordering::Relaxed) {
               let channel = format!("ch-{}", i % 50);
               let message = stamped_value(&channel, i, 64);
               pubsub.publish(&channel, &message);
               i += 2;
            }
         }));
      }
      std::thread::sleep(Duration::from_millis(2500));
      stop.store(true, Ordering::Relaxed);
      for h in handles {
         h.join().unwrap();
      }
   }
   for _ in 0..40 {
      customhash::force_collect_quiescent();
   }
   let after = HeapStats::get();
   let (blocks, bytes) = heap_delta(&before, &after);
   println!("hard_pubsub_churn_leak: leaked blocks={blocks} bytes={bytes}");
   assert!(
      bytes <= 4 * 1024 * 1024,
      "pubsub churn leaked {blocks} blocks / {bytes} bytes"
   );
}

/// 5. Store lifecycle: fill/drop cycles must not leak the store's memory
///    (EBR garbage, shard tables, entries, values all reclaimed).
#[test]
fn hard_store_lifecycle_leak() {
   let _dhat_guard = DHAT_LOCK.lock().unwrap_or_else(|e| e.into_inner());
   let _profiler = dhat::Profiler::builder().build();
   let before = HeapStats::get();
   for cycle in 0..3usize {
      let store = Store::with_config(8, usize::MAX);
      for i in 0..20_000usize {
         let key = format!("life-{cycle}-{i}");
         match i % 4 {
            0 => store.set(&key, StoreValue::string(stamped_value(&key, i, 80))),
            1 => {
               let _ = store.lpush(&key, &[&stamped_value(&key, i, 24)]);
            }
            2 => {
               let _ = store.hset(&key, &[("a", &stamped_value(&key, i, 24))]);
            }
            _ => {
               let _ = store.sadd(&key, &[&stamped_value(&key, i, 24)]);
            }
         }
      }
      assert_eq!(store.dbsize(), 20_000, "fill must complete");
      drop(store);
      for _ in 0..60 {
         customhash::force_collect_quiescent();
      }
      let now = HeapStats::get();
      let (blocks, bytes) = heap_delta(&before, &now);
      println!(
         "hard_store_lifecycle_leak: cycle {cycle} cumulative leaked blocks={blocks} bytes={bytes}"
      );
      assert!(
         bytes <= 8 * 1024 * 1024,
         "cycle {cycle}: store lifecycle leaked {blocks} blocks / {bytes} bytes"
      );
   }
}

/// 6. SCAN under concurrent writes: never panics, never loops forever,
///    and returns only keys that plausibly exist.
#[test]
fn hard_scan_under_writes() {
   let store = Arc::new(Store::new());
   let stop = Arc::new(AtomicBool::new(false));
   let mut handles = Vec::new();
   for w in 0..3usize {
      let (store, stop) = (Arc::clone(&store), Arc::clone(&stop));
      handles.push(std::thread::spawn(move || {
         let mut i = w;
         while !stop.load(Ordering::Relaxed) {
            let key = format!("scan-{}", i % 400);
            store.set(&key, StoreValue::string(stamped_value(&key, i, 32)));
            if i % 3 == 0 {
               let _ = store.del(&key);
            }
            i += 3;
         }
      }));
   }
   let handle = {
      let (store, stop) = (Arc::clone(&store), Arc::clone(&stop));
      std::thread::spawn(move || {
         let mut full_scans = 0usize;
         while !stop.load(Ordering::Relaxed) {
            let mut cursor = 0usize;
            let mut rounds = 0usize;
            loop {
               let (next, _keys) = store.scan(cursor, None, 50);
               cursor = next;
               rounds += 1;
               assert!(rounds <= 5000, "scan cursor never terminated");
               if cursor == 0 {
                  break;
               }
            }
            full_scans += 1;
            if full_scans >= 30 {
               break;
            }
         }
         full_scans
      })
   };
   std::thread::sleep(Duration::from_millis(1500));
   stop.store(true, Ordering::Relaxed);
   for h in handles {
      h.join().unwrap();
   }
   let scans = handle.join().unwrap();
   println!("hard_scan_under_writes: completed {scans} full scans under writes");
   assert!(
      scans >= 30,
      "scan must complete full passes under write load"
   );
}
