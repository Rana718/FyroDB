//! Tracks each volatile hash key's earliest deadline for sweep eviction (readers inspect field TTL).

use crossbeam_utils::CachePadded;
use parking_lot::Mutex;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const SHARDS: usize = 64;

/// Deadlines by key, plus the same pairs ordered by deadline so a tick reads only the due prefix.
#[derive(Default)]
struct Deadlines {
   by_key: HashMap<Arc<str>, u64>,
   by_deadline: BTreeSet<(u64, Arc<str>)>,
}

type ExpiryShard = CachePadded<Mutex<Deadlines>>;

pub struct FieldExpiryIndex {
   shards: Box<[ExpiryShard]>,
   tracked: CachePadded<AtomicUsize>,
   cursor: AtomicUsize,
}

impl Default for FieldExpiryIndex {
   fn default() -> Self {
      Self {
         shards: (0..SHARDS)
            .map(|_| CachePadded::new(Mutex::new(Deadlines::default())))
            .collect::<Vec<_>>()
            .into_boxed_slice(),
         tracked: CachePadded::new(AtomicUsize::new(0)),
         cursor: AtomicUsize::new(0),
      }
   }
}

#[inline]
fn shard_of(key: &str) -> usize {
   let mut h = 0xcbf2_9ce4_8422_2325u64;
   for b in key.as_bytes() {
      h = (h ^ *b as u64).wrapping_mul(0x100_0000_01b3);
   }
   (h as usize) % SHARDS
}

impl FieldExpiryIndex {
   /// Records `key`'s earliest field deadline, or forgets it on `None`.
   pub fn track(&self, key: &str, deadline: Option<u64>) {
      let mut guard = self.shards[shard_of(key)].lock();
      let Deadlines {
         by_key,
         by_deadline,
      } = &mut *guard;
      match deadline {
         Some(at) => match by_key.get_key_value(key) {
            Some((_, &old)) if old == at => {}
            Some((name, &old)) => {
               let name = Arc::clone(name);
               by_deadline.remove(&(old, Arc::clone(&name)));
               by_deadline.insert((at, name));
               if let Some(tracked) = by_key.get_mut(key) {
                  *tracked = at;
               }
            }
            None => {
               let name: Arc<str> = Arc::from(key);
               by_key.insert(Arc::clone(&name), at);
               by_deadline.insert((at, name));
               self.tracked.fetch_add(1, Ordering::Relaxed);
            }
         },
         None => {
            if let Some((name, old)) = by_key.remove_entry(key) {
               by_deadline.remove(&(old, name));
               self.tracked.fetch_sub(1, Ordering::Relaxed);
            }
         }
      }
   }

   #[inline]
   pub fn is_empty(&self) -> bool {
      self.tracked.load(Ordering::Relaxed) == 0
   }

   pub fn len(&self) -> usize {
      self.tracked.load(Ordering::Relaxed)
   }

   /// Up to `budget` keys whose earliest deadline is at or before `now`,
   /// visiting shards round-robin so one hot shard cannot starve the rest.
   pub fn due(&self, now: u64, budget: usize) -> Vec<String> {
      let mut out = Vec::new();
      if self.is_empty() {
         return out;
      }
      let start = self.cursor.fetch_add(1, Ordering::Relaxed);
      for step in 0..SHARDS {
         if out.len() >= budget {
            break;
         }
         let shard = self.shards[(start + step) % SHARDS].lock();
         let room = budget - out.len();
         out.extend(
            shard
               .by_deadline
               .iter()
               .take_while(|(at, _)| *at <= now)
               .take(room)
               .map(|(_, key)| key.to_string()),
         );
      }
      out
   }

   pub fn clear(&self) {
      for shard in self.shards.iter() {
         let mut shard = shard.lock();
         let n = shard.by_key.len();
         shard.by_key.clear();
         shard.by_deadline.clear();
         self.tracked.fetch_sub(n, Ordering::Relaxed);
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   /// `cargo test --release --lib due_tick_cost -- --ignored --nocapture`
   #[test]
   #[ignore]
   fn due_tick_cost() {
      let idx = FieldExpiryIndex::default();
      for i in 0..1_000_000u64 {
         idx.track(&format!("hash:{i}"), Some(10_000_000 + i));
      }
      let start = std::time::Instant::now();
      for _ in 0..100 {
         assert!(idx.due(5, 1024).is_empty());
      }
      println!(
         "tick with nothing due, 1M tracked: {:?} per call",
         start.elapsed() / 100
      );
      let start = std::time::Instant::now();
      let mut got = 0;
      for _ in 0..100 {
         got += idx.due(10_000_000 + 999, 8).len();
      }
      println!(
         "tick with 1000 due, budget 8: {:?} per call ({got} keys)",
         start.elapsed() / 100
      );
   }

   #[test]
   fn due_walks_deadlines_in_order_and_keeps_both_views_in_step() {
      let idx = FieldExpiryIndex::default();
      for i in 0..1000u64 {
         idx.track(&format!("k{i}"), Some(2000 - i));
      }
      for i in (0..1000u64).step_by(2) {
         idx.track(&format!("k{i}"), Some(5000));
      }
      for i in (0..1000u64).step_by(5) {
         idx.track(&format!("k{i}"), None);
      }
      let mut due = idx.due(2000, usize::MAX);
      due.sort();
      let mut want: Vec<String> = (0..1000u64)
         .filter(|i| i % 2 == 1 && i % 5 != 0)
         .map(|i| format!("k{i}"))
         .collect();
      want.sort();
      assert_eq!(due, want);
      assert_eq!(idx.due(2000, 7).len(), 7);
      assert_eq!(idx.len(), 800);
      assert_eq!(idx.due(5000, usize::MAX).len(), 800);
      idx.clear();
      assert!(idx.is_empty() && idx.due(u64::MAX, 10).is_empty());
      for shard in idx.shards.iter() {
         let shard = shard.lock();
         assert!(shard.by_key.is_empty() && shard.by_deadline.is_empty());
      }
   }

   #[test]
   fn due_reports_only_elapsed_keys() {
      let idx = FieldExpiryIndex::default();
      idx.track("a", Some(10));
      idx.track("b", Some(100));
      idx.track("a", Some(5));
      assert_eq!(idx.len(), 2);
      assert_eq!(idx.due(50, 10), vec!["a".to_string()]);
      idx.track("a", None);
      assert!(idx.due(50, 10).is_empty());
      assert_eq!(idx.len(), 1);
   }
}
