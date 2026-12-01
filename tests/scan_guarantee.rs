//! SCAN, HSCAN, SSCAN and ZSCAN return every element that is present from the first
//! call to the last, whatever else is written meanwhile.

use fyro_db::storage::store::Store;
use fyro_db::storage::value::StoreValue;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

struct Rng(u64);

impl Rng {
   fn new(seed: u64) -> Self {
      Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
   }

   fn below(&mut self, n: usize) -> usize {
      self.0 ^= self.0 << 13;
      self.0 ^= self.0 >> 7;
      self.0 ^= self.0 << 17;
      (self.0 % n as u64) as usize
   }
}

fn run(store: &Arc<Store>, parts: &[&str]) -> String {
   let mut out = Vec::new();
   fyro_db::commands::execute(parts, store, &mut out);
   let reply = String::from_utf8(out).unwrap();
   assert!(!reply.starts_with('-'), "{parts:?}: {reply}");
   reply
}

/// Cursor and elements of a scan reply.
fn page(reply: &str) -> (String, Vec<String>) {
   let mut bulks = reply
      .split("\r\n")
      .skip(1)
      .filter(|l| !l.starts_with(['$', '*']));
   let cursor = bulks.next().unwrap().to_string();
   (
      cursor,
      bulks
         .filter(|l| !l.is_empty())
         .map(str::to_string)
         .collect(),
   )
}

fn set(store: &Arc<Store>, key: &str) {
   store.set(key, StoreValue::string_str("v"));
}

/// Shards whose first table has `first` slots; `None` is the server's default.
fn store(shards: usize, first: Option<usize>) -> Arc<Store> {
   Arc::new(Store::with_shard_capacity(shards, usize::MAX, 4, first))
}

/// Missed stable keys of one SCAN, with `between` run after every page.
fn missed(
   store: &Arc<Store>,
   stable: usize,
   count: usize,
   mut between: impl FnMut(usize),
) -> usize {
   let mut seen = HashSet::new();
   let (mut cursor, mut pages) = (0, 0);
   loop {
      cursor = store.scan_with(cursor, None, count, |k| {
         seen.insert(k.to_string());
      });
      if cursor == 0 {
         break;
      }
      between(pages);
      pages += 1;
      assert!(pages < 5_000_000, "the scan does not end");
   }
   (0..stable)
      .filter(|i| !seen.contains(&format!("stable:{i}")))
      .count()
}

/// Keys that fill a shard to just below its growth, so the writes of a scan grow it.
fn growing(first: Option<usize>, rounds: usize) -> (usize, usize) {
   let (mut lost, mut scans) = (0, 0);
   for round in 0..rounds {
      let mut rng = Rng::new(round as u64 + 1);
      let slots = first.unwrap_or(8192);
      let s = store(1, first);
      let stable = slots / 2;
      for i in 0..stable {
         set(&s, &format!("stable:{i}"));
      }
      let count = [1, 3, 10, 50][round % 4];
      // The growth falls on a different page every round.
      let grow_at = rng.below(stable / count / 2 + 1);
      lost += missed(&s, stable, count, |page| {
         if page == grow_at {
            for i in 0..slots * 2 {
               set(&s, &format!("new:{round}:{i}"));
            }
         }
      });
      scans += 1;
   }
   (lost, scans)
}

#[test]
fn growth_at_the_default_size_loses_no_key() {
   let (lost, scans) = growing(None, 24);
   assert_eq!(lost, 0, "keys lost in {scans} scans");
}

#[test]
fn growth_at_a_first_table_of_1024_loses_no_key() {
   let (lost, scans) = growing(Some(1024), 120);
   assert_eq!(lost, 0, "keys lost in {scans} scans");
}

/// Deleting other keys and compacting shrinks the shard in the middle of the scan.
fn shrinking(first: Option<usize>, rounds: usize) -> (usize, usize) {
   let (mut lost, mut scans) = (0, 0);
   for round in 0..rounds {
      let mut rng = Rng::new(round as u64 + 77);
      let slots = first.unwrap_or(8192);
      let s = store(1, first);
      let stable = slots / 8;
      for i in 0..slots * 3 {
         set(&s, &format!("old:{i}"));
      }
      for i in 0..stable {
         set(&s, &format!("stable:{i}"));
      }
      let count = [5, 20, 100][round % 3];
      let shrink_at = rng.below(slots * 2 / count);
      lost += missed(&s, stable, count, |page| {
         if page == shrink_at {
            for i in 0..slots * 3 {
               s.del(&format!("old:{i}"));
            }
            s.compact_shard(0);
         }
      });
      scans += 1;
   }
   (lost, scans)
}

#[test]
fn a_shrinking_shard_loses_no_key() {
   let default = shrinking(None, 9);
   let small = shrinking(Some(1024), 30);
   assert_eq!(
      (default.0, small.0),
      (0, 0),
      "keys lost in {} and {} scans",
      default.1,
      small.1
   );
}

/// Deletes and inserts of other keys until a shard rebuilds at the size it has.
#[test]
fn a_rebuild_at_the_same_size_loses_no_key() {
   let mut lost = 0;
   for round in 0..60usize {
      let s = store(1, Some(1024));
      let stable = 400;
      for i in 0..stable {
         set(&s, &format!("stable:{i}"));
      }
      let mut n = 0;
      lost += missed(&s, stable, 1 + round % 7, |_| {
         for _ in 0..20 {
            set(&s, &format!("churn:{n}"));
            s.del(&format!("churn:{n}"));
            n += 1;
         }
      });
      assert_eq!(s.map_shard_slot_count(0), 1024);
   }
   assert_eq!(lost, 0);
}

#[test]
fn an_unchanged_keyspace_is_returned_exactly_once() {
   for (shards, first, keys) in [
      (1, Some(8), 5usize),
      (1, Some(64), 42),
      (1, Some(1024), 680),
      (4, Some(1024), 20_000),
      (2, None, 10_000),
      (64, None, 3000),
   ] {
      let s = store(shards, first);
      for i in 0..keys {
         set(&s, &format!("k{i}"));
      }
      // Tombstones stay in the probe chains.
      for i in (0..keys).step_by(3) {
         s.del(&format!("k{i}"));
      }
      for count in [1, 10, 1000] {
         let mut seen: BTreeMap<String, usize> = BTreeMap::new();
         let (mut cursor, mut largest) = (0, 0);
         loop {
            let mut page = 0;
            cursor = s.scan_with(cursor, None, count, |k| {
               *seen.entry(k.to_string()).or_default() += 1;
               page += 1;
            });
            largest = largest.max(page);
            if cursor == 0 {
               break;
            }
         }
         assert_eq!(
            seen.len(),
            keys - keys.div_ceil(3),
            "{shards} shards of {first:?}"
         );
         assert!(seen.values().all(|&n| n == 1), "a key came twice");
         assert!(
            largest < count + 64,
            "a page of {largest} for COUNT {count}"
         );
      }
   }
}

#[test]
fn any_cursor_is_answered_and_an_old_one_starts_its_shard_over() {
   let s = store(4, Some(1024));
   for i in 0..3000 {
      set(&s, &format!("k{i}"));
   }
   let from = |mut cursor: usize| {
      let mut seen = HashSet::new();
      let mut pages = 0;
      loop {
         cursor = s.scan_with(cursor, None, 10, |k| {
            seen.insert(k.to_string());
         });
         pages += 1;
         assert!(pages < 10_000, "cursor {cursor} does not end");
         if cursor == 0 {
            return seen;
         }
      }
   };
   let whole: Vec<_> = (0..4).map(|shard| from(shard << 32)).collect();
   assert_eq!(whole[0].len(), 3000);
   // A slot number of an older server: everything from that shard on comes again.
   for slot in [1, 7, 500, 4095, 4096, 1 << 20, (1 << 32) - 1] {
      for (shard, rest) in whole.iter().enumerate() {
         assert_eq!(
            &from(shard << 32 | slot),
            rest,
            "slot {slot} of shard {shard}"
         );
      }
   }
   let mut rng = Rng::new(5);
   for _ in 0..3000 {
      let high = [0, 1, 3, 4, 5, 511, 1 << 20, u32::MAX as usize][rng.below(8)];
      let flag = (rng.below(2) << 20) | high;
      from(flag << 32 | rng.below(1 << 32));
   }
   for cursor in [
      usize::MAX,
      usize::MAX - 1,
      1 << 31,
      (1 << 32) - 1,
      1 << 52,
      (1 << 53) - 1,
      1 << 63,
   ] {
      from(cursor);
   }
   for text in ["-1", "18446744073709551616", "abc", ""] {
      let mut out = Vec::new();
      fyro_db::commands::execute(&["SCAN", text], &s, &mut out);
      assert!(out.starts_with(b"-"), "{text}");
   }
}

/// Grows, shrinks and rebuilds on other threads while scans run.
fn stress(first: Option<usize>, flush: bool, rounds: usize) {
   const STABLE: usize = 3000;
   let s = store(4, first);
   let refill = |s: &Arc<Store>| (0..STABLE).for_each(|i| set(s, &format!("stable:{i}")));
   refill(&s);
   let stop = AtomicBool::new(false);
   // Odd while the stable keys are missing; a scan counts only within one even value.
   let version = AtomicUsize::new(0);
   let scans = AtomicUsize::new(0);
   std::thread::scope(|scope| {
      for w in 0..2 {
         let (s, stop) = (&s, &stop);
         scope.spawn(move || {
            let mut n = 0;
            while !stop.load(Ordering::Relaxed) {
               for i in 0..6000 {
                  let _guard = s.command_guard(usize::MAX);
                  set(s, &format!("w{w}:{n}:{i}"));
               }
               for i in 0..6000 {
                  let _guard = s.command_guard(usize::MAX);
                  s.del(&format!("w{w}:{n}:{i}"));
                  // Overwrites must not hide a key either.
                  set(s, &format!("stable:{}", i % STABLE));
               }
               (0..4).for_each(|shard| s.compact_shard(shard));
               n += 1;
            }
         });
      }
      if flush {
         let (s, stop, version, scans) = (&s, &stop, &version, &scans);
         scope.spawn(move || {
            while !stop.load(Ordering::Relaxed) {
               // Flush once a scan has finished undisturbed; the other reader is mid-scan.
               let done = scans.load(Ordering::Relaxed);
               while scans.load(Ordering::Relaxed) == done && !stop.load(Ordering::Relaxed) {
                  std::thread::sleep(std::time::Duration::from_millis(2));
               }
               version.fetch_add(1, Ordering::SeqCst);
               // As FLUSHALL does; the server never clears beside a running command.
               let guard = s.atomic_command_guard();
               s.flush();
               drop(guard);
               refill(s);
               version.fetch_add(1, Ordering::SeqCst);
            }
         });
      }
      let readers: Vec<_> = (0..2)
         .map(|r| {
            let (s, version, scans) = (&s, &version, &scans);
            scope.spawn(move || {
               for round in 0..rounds {
                  let before = version.load(Ordering::SeqCst);
                  let lost = missed(s, STABLE, [7, 40, 200][(round + r) % 3], |_| {});
                  let steady = before.is_multiple_of(2) && version.load(Ordering::SeqCst) == before;
                  if steady {
                     scans.fetch_add(1, Ordering::Relaxed);
                     assert_eq!(lost, 0, "a stable key was lost");
                  }
               }
            })
         })
         .collect();
      let failed = readers.into_iter().any(|r| r.join().is_err());
      stop.store(true, Ordering::Relaxed);
      assert!(!failed, "a reader failed");
   });
   assert!(
      scans.load(Ordering::Relaxed) > 0,
      "no scan ran undisturbed by a flush"
   );
}

#[test]
fn concurrent_growth_and_shrinking_lose_no_key() {
   stress(None, false, 25);
   stress(Some(1024), false, 25);
}

#[test]
fn concurrent_flushes_do_not_disturb_the_scans_between_them() {
   stress(None, true, 40);
   stress(Some(1024), true, 40);
}

/// Every stable element of a collection, read page by page with writes in between.
fn collection(kind: &str, count: usize, seed: usize) {
   let s = store(2, None);
   let mut rng = Rng::new(seed as u64);
   let integers = kind == "integer set" && seed.is_multiple_of(2);
   let name = |group: &str, i: usize| match group {
      "stable" if integers => format!("{}", 1_000_000 + i),
      _ => format!("{group}:{i}"),
   };
   let (add, remove, scan) = match kind {
      "hash" | "volatile hash" => ("HSET", "HDEL", "HSCAN"),
      "zset" => ("ZADD", "ZREM", "ZSCAN"),
      _ => ("SADD", "SREM", "SSCAN"),
   };
   let put = |element: &str| match add {
      "HSET" => drop(run(&s, &["HSET", "k", element, "v"])),
      "ZADD" => drop(run(&s, &["ZADD", "k", "1", element])),
      _ => drop(run(&s, &["SADD", "k", element])),
   };
   let stable = 20 + rng.below(1500);
   (0..stable).for_each(|i| put(&name("stable", i)));
   let mut extra = rng.below(1500);
   (0..extra).for_each(|i| put(&name("extra", i)));
   let mut seen = HashSet::new();
   let (mut cursor, mut pages) = ("0".to_string(), 0);
   loop {
      let reply = run(&s, &[scan, "k", &cursor, "COUNT", &count.to_string()]);
      let (next, elements) = page(&reply);
      seen.extend(elements);
      if next == "0" {
         break;
      }
      cursor = next;
      pages += 1;
      match rng.below(8) {
         0 => (0..400).for_each(|i| put(&name("extra", extra + i))),
         1 => (0..extra).for_each(|i| drop(run(&s, &[remove, "k", &name("extra", i)]))),
         2 if add == "HSET" => drop(run(
            &s,
            &["HEXPIRE", "k", "1000", "FIELDS", "1", "stable:1"],
         )),
         3 if add == "HSET" => drop(run(&s, &["HPERSIST", "k", "FIELDS", "1", "stable:1"])),
         4 => (0..2).for_each(|shard| {
            s.defragment_shard_range(shard, 0, usize::MAX);
         }),
         _ => put(&name("extra", extra)),
      }
      if pages % 3 == 0 {
         extra += 400;
      }
   }
   let lost = (0..stable)
      .filter(|&i| !seen.contains(&name("stable", i)))
      .count();
   assert_eq!(
      lost, 0,
      "{kind}, COUNT {count}, seed {seed}: lost of {stable} in {pages} pages"
   );
}

#[test]
fn collection_scans_lose_nothing_through_any_change() {
   for kind in ["hash", "volatile hash", "set", "integer set", "zset"] {
      for seed in 0..40 {
         collection(kind, [1, 10, 100][seed % 3], seed);
      }
   }
}

/// A table at its limit (7/8) has the most displaced elements, and the next one grows it.
#[test]
fn a_collection_that_grows_from_full_loses_nothing() {
   for (kind, add, scan) in [
      ("hash", "HSET", "HSCAN"),
      ("set", "SADD", "SSCAN"),
      ("zset", "ZADD", "ZSCAN"),
   ] {
      for seed in 0..30 {
         let s = store(1, None);
         let mut rng = Rng::new(seed + 9);
         let full = [448, 896, 1792, 3584][seed as usize % 4];
         let put = |element: &str| match add {
            "HSET" => drop(run(&s, &["HSET", "k", element, "v"])),
            "ZADD" => drop(run(&s, &["ZADD", "k", "1", element])),
            _ => drop(run(&s, &["SADD", "k", element])),
         };
         (0..full).for_each(|i| put(&format!("stable:{i}")));
         let (mut cursor, mut seen, mut pages) = ("0".to_string(), HashSet::new(), 0);
         let grow_at = rng.below(full / 10 + 1);
         loop {
            let (next, elements) = page(&run(&s, &[scan, "k", &cursor, "COUNT", "10"]));
            seen.extend(elements);
            if next == "0" {
               break;
            }
            cursor = next;
            if pages == grow_at {
               (0..4).for_each(|i| put(&format!("extra:{i}")));
            }
            pages += 1;
         }
         let lost = (0..full)
            .filter(|i| !seen.contains(&format!("stable:{i}")))
            .count();
         assert_eq!(lost, 0, "{kind} of {full}, seed {seed}");
      }
   }
}

#[test]
fn a_count_of_zero_still_advances() {
   let s = store(1, Some(64));
   (0..20).for_each(|i| set(&s, &format!("stable:{i}")));
   assert_eq!(missed(&s, 20, 0, |_| {}), 0);
}
