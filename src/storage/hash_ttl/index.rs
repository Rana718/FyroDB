//! Tracks each volatile hash key's earliest deadline for sweep eviction (readers inspect field TTL).

use crossbeam_utils::CachePadded;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};

const SHARDS: usize = 64;

type ExpiryShard = CachePadded<Mutex<HashMap<String, u64>>>;

pub struct FieldExpiryIndex {
   shards: Box<[ExpiryShard]>,
   tracked: CachePadded<AtomicUsize>,
   cursor: AtomicUsize,
}

impl Default for FieldExpiryIndex {
   fn default() -> Self {
      Self {
         shards: (0..SHARDS)
            .map(|_| CachePadded::new(Mutex::new(HashMap::new())))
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
      let mut shard = self.shards[shard_of(key)].lock();
      match deadline {
         Some(at) => {
            if let Some(tracked) = shard.get_mut(key) {
               *tracked = at;
            } else {
               shard.insert(key.to_owned(), at);
               self.tracked.fetch_add(1, Ordering::Relaxed);
            }
         }
         None => {
            if shard.remove(key).is_some() {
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
         for (key, &at) in shard.iter() {
            if at <= now {
               out.push(key.clone());
               if out.len() >= budget {
                  break;
               }
            }
         }
      }
      out
   }

   pub fn clear(&self) {
      for shard in self.shards.iter() {
         let mut shard = shard.lock();
         let n = shard.len();
         shard.clear();
         self.tracked.fetch_sub(n, Ordering::Relaxed);
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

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
