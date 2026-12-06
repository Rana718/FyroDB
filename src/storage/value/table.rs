use super::small_str::SmallStr;
use foldhash::fast::RandomState;
use hashbrown::HashTable;
use hashbrown::hash_table::{Entry, Iter};
use std::cell::Cell;
use std::hash::{BuildHasher, Hasher};
use std::sync::atomic::{AtomicU32, Ordering};

const EPOCH_BITS: u32 = 21;
/// Buckets one scan call may visit per requested element.
const VISITS_PER_ELEMENT: usize = 10;

fn next_epoch() -> u32 {
   static NEXT: AtomicU32 = AtomicU32::new(1);
   NEXT.fetch_add(1, Ordering::Relaxed) & ((1 << EPOCH_BITS) - 1)
}

/// A cheap per-thread pseudo-random index below `n` (`n` > 0).
pub fn random_below(n: usize) -> usize {
   thread_local! {
      static STATE: Cell<u64> = Cell::new(RandomState::default().hash_one(0u8) | 1);
   }
   STATE.with(|state| {
      let mut x = state.get();
      x ^= x << 13;
      x ^= x >> 7;
      x ^= x << 17;
      state.set(x);
      ((x as u128 * n as u128) >> 64) as usize
   })
}

/// Keeps `count` random elements of `all`, all of them if there are fewer.
pub fn shuffle_front<T>(all: &mut Vec<T>, count: usize) {
   let kept = count.min(all.len());
   if kept < all.len() {
      for i in 0..kept {
         let j = i + random_below(all.len() - i);
         all.swap(i, j);
      }
      all.truncate(kept);
   }
}

/// Hash table keyed by `SmallStr` with bucket access: random entries in O(1)
/// and resumable scans.
#[derive(Clone)]
pub struct Table<V> {
   raw: HashTable<(SmallStr, V)>,
   hasher: RandomState,
   /// Changes whenever entries may have moved, which ends running scans.
   epoch: u32,
}

#[inline]
fn hash(hasher: &RandomState, key: &[u8]) -> u64 {
   let mut h = hasher.build_hasher();
   h.write(key);
   h.finish()
}

impl<V> Default for Table<V> {
   fn default() -> Self {
      Self::with_capacity(0)
   }
}

impl<V> Table<V> {
   pub fn with_capacity(capacity: usize) -> Self {
      Self {
         raw: HashTable::with_capacity(capacity),
         hasher: RandomState::default(),
         epoch: next_epoch(),
      }
   }

   #[inline]
   pub fn len(&self) -> usize {
      self.raw.len()
   }

   #[inline]
   pub fn is_empty(&self) -> bool {
      self.raw.is_empty()
   }

   #[inline]
   pub fn get(&self, key: &str) -> Option<&V> {
      let h = hash(&self.hasher, key.as_bytes());
      let hit = self.raw.find(h, |(k, _)| k.as_bytes() == key.as_bytes());
      hit.map(|(_, v)| v)
   }

   #[inline]
   pub fn get_mut(&mut self, key: &str) -> Option<&mut V> {
      let h = hash(&self.hasher, key.as_bytes());
      let hit = self
         .raw
         .find_mut(h, |(k, _)| k.as_bytes() == key.as_bytes());
      hit.map(|(_, v)| v)
   }

   #[inline]
   pub fn contains(&self, key: &str) -> bool {
      self.get(key).is_some()
   }

   /// Inserts or replaces; the old value comes back.
   pub fn insert(&mut self, key: SmallStr, value: V) -> Option<V> {
      let hasher = &self.hasher;
      let h = hash(hasher, key.as_bytes());
      let same = |(k, _): &(SmallStr, V)| k.as_bytes() == key.as_bytes();
      if let Some((_, slot)) = self.raw.find_mut(h, same) {
         return Some(std::mem::replace(slot, value));
      }
      if self.raw.len() == self.raw.capacity() {
         self.epoch = next_epoch();
      }
      self
         .raw
         .insert_unique(h, (key, value), |(k, _)| hash(hasher, k.as_bytes()));
      None
   }

   /// Inserts a key known not to be present yet.
   pub fn insert_unique(&mut self, key: SmallStr, value: V) {
      if self.raw.len() == self.raw.capacity() {
         self.epoch = next_epoch();
      }
      let hasher = &self.hasher;
      let h = hash(hasher, key.as_bytes());
      self
         .raw
         .insert_unique(h, (key, value), |(k, _)| hash(hasher, k.as_bytes()));
   }

   /// The value of `key`, or the slot made by `make` and `true`.
   pub fn get_or_insert_with(&mut self, key: &str, make: impl FnOnce() -> V) -> (&mut V, bool) {
      if self.raw.len() == self.raw.capacity() {
         self.epoch = next_epoch();
      }
      let hasher = &self.hasher;
      let h = hash(hasher, key.as_bytes());
      let entry = self.raw.entry(
         h,
         |(k, _)| k.as_bytes() == key.as_bytes(),
         |(k, _)| hash(hasher, k.as_bytes()),
      );
      match entry {
         Entry::Occupied(slot) => (&mut slot.into_mut().1, false),
         Entry::Vacant(slot) => {
            let slot = slot.insert((SmallStr::new(key), make()));
            (&mut slot.into_mut().1, true)
         }
      }
   }

   pub fn remove(&mut self, key: &str) -> Option<V> {
      let h = hash(&self.hasher, key.as_bytes());
      let hit = self
         .raw
         .find_entry(h, |(k, _)| k.as_bytes() == key.as_bytes());
      hit.ok().map(|slot| slot.remove().0.1)
   }

   pub fn reserve(&mut self, additional: usize) {
      if self.raw.capacity() - self.raw.len() < additional {
         self.epoch = next_epoch();
         let hasher = &self.hasher;
         self
            .raw
            .reserve(additional, |(k, _)| hash(hasher, k.as_bytes()));
      }
   }

   pub fn shrink_to_fit(&mut self) {
      self.epoch = next_epoch();
      let hasher = &self.hasher;
      self.raw.shrink_to_fit(|(k, _)| hash(hasher, k.as_bytes()));
   }

   #[inline]
   pub fn iter(&self) -> Iter<'_, (SmallStr, V)> {
      self.raw.iter()
   }

   pub fn drain(&mut self) -> impl Iterator<Item = (SmallStr, V)> {
      std::mem::take(&mut self.raw).into_iter()
   }

   /// First occupied bucket at or after a random one.
   fn random_bucket(&self) -> Option<usize> {
      if self.raw.is_empty() {
         return None;
      }
      let buckets = self.raw.num_buckets();
      // Independent draws are uniform; a sparse table falls back to a walk.
      for _ in 0..64 {
         let i = random_below(buckets);
         if self.raw.get_bucket(i).is_some() {
            return Some(i);
         }
      }
      let start = random_below(buckets);
      (start..buckets)
         .chain(0..start)
         .find(|&i| self.raw.get_bucket(i).is_some())
   }

   pub fn random(&self) -> Option<(&SmallStr, &V)> {
      let (k, v) = self.raw.get_bucket(self.random_bucket()?)?;
      Some((k, v))
   }

   /// `count` distinct random entries, or `None` when that is a large enough
   /// share of the table for the caller to shuffle all of it instead.
   pub fn sample(&self, count: usize) -> Option<Vec<(&SmallStr, &V)>> {
      if count.saturating_mul(3) > self.len() {
         return None;
      }
      let mut picked = Vec::with_capacity(count);
      let mut seen = foldhash::HashSet::default();
      while picked.len() < count {
         let bucket = self.random_bucket()?;
         if seen.insert(bucket) {
            let (k, v) = self.raw.get_bucket(bucket)?;
            picked.push((k, v));
         }
      }
      Some(picked)
   }

   pub fn pop_random(&mut self) -> Option<(SmallStr, V)> {
      let bucket = self.random_bucket()?;
      let slot = self.raw.get_bucket_entry(bucket).ok()?;
      Some(slot.remove().0)
   }

   /// Emits about `count` entries from `cursor` on and returns the next cursor,
   /// 0 when done. If entries moved since, it emits all of them and finishes.
   pub fn scan(&self, cursor: u64, count: usize, mut emit: impl FnMut(&SmallStr, &V)) -> u64 {
      let resumed = cursor >> 32 == self.epoch as u64;
      if cursor != 0 && !resumed {
         self.raw.iter().for_each(|(k, v)| emit(k, v));
         return 0;
      }
      let buckets = self.raw.num_buckets();
      let start = cursor as u32 as usize;
      let visits = count.max(1).saturating_mul(VISITS_PER_ELEMENT).max(1024);
      let mut left = count.max(1);
      for i in start..buckets.min(start.saturating_add(visits)) {
         if let Some((k, v)) = self.raw.get_bucket(i) {
            emit(k, v);
            left -= 1;
            if left == 0 && i + 1 < buckets {
               return (self.epoch as u64) << 32 | (i as u64 + 1);
            }
         }
      }
      match start.saturating_add(visits) {
         next if next < buckets => (self.epoch as u64) << 32 | next as u64,
         _ => 0,
      }
   }
}

impl<V> FromIterator<(SmallStr, V)> for Table<V> {
   fn from_iter<I: IntoIterator<Item = (SmallStr, V)>>(entries: I) -> Self {
      let entries = entries.into_iter();
      let mut table = Self::with_capacity(entries.size_hint().0);
      for (k, v) in entries {
         table.insert(k, v);
      }
      table
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use std::collections::{BTreeMap, BTreeSet};

   fn table(n: usize) -> Table<usize> {
      (0..n)
         .map(|i| (SmallStr::new(&format!("key-{i}")), i))
         .collect()
   }

   #[test]
   fn behaves_like_a_map() {
      let mut t = Table::default();
      let mut model = BTreeMap::new();
      for step in 0..40_000 {
         let key = format!("k{}", random_below(700));
         match random_below(4) {
            0 => assert_eq!(t.insert(SmallStr::new(&key), step), model.insert(key, step)),
            1 => assert_eq!(t.remove(&key), model.remove(&key)),
            2 => {
               let (slot, fresh) = t.get_or_insert_with(&key, || step);
               assert_eq!(fresh, !model.contains_key(&key));
               assert_eq!(*slot, *model.entry(key).or_insert(step));
            }
            _ => assert_eq!(t.get(&key), model.get(&key)),
         }
         assert_eq!(t.len(), model.len());
      }
      t.shrink_to_fit();
      let seen: BTreeMap<_, _> = t.iter().map(|(k, v)| (k.to_string(), *v)).collect();
      assert_eq!(seen, model);
   }

   #[test]
   fn scans_return_everything_that_stays_through_any_change() {
      for count in [1, 10, 333] {
         let mut t = table(3000);
         let mut seen = BTreeSet::new();
         let (mut cursor, mut step) = (0, 0);
         loop {
            cursor = t.scan(cursor, count, |k, _| {
               seen.insert(k.to_string());
            });
            if cursor == 0 {
               break;
            }
            for _ in 0..3 {
               t.remove(&format!("key-{}", 2000 + step % 1000));
               t.insert(SmallStr::new(&format!("new-{step}")), step);
               step += 1;
            }
         }
         for i in 0..2000 {
            assert!(
               seen.contains(&format!("key-{i}")),
               "count {count} lost key-{i}"
            );
         }
      }
      let t = table(5000);
      let (mut cursor, mut total, mut calls) = (0, 0, 0);
      loop {
         let mut page = 0;
         cursor = t.scan(cursor, 100, |_, _| page += 1);
         assert!(page <= 100);
         (total, calls) = (total + page, calls + 1);
         if cursor == 0 {
            break;
         }
      }
      assert_eq!(total, 5000, "an unchanged table yields each entry once");
      assert!(calls >= 50);
   }

   #[test]
   fn random_entries_reach_the_whole_table_and_pops_drain_it() {
      let mut t = table(200);
      let seen: BTreeSet<_> = (0..20_000).map(|_| *t.random().unwrap().1).collect();
      assert_eq!(seen.len(), 200);
      let popped: BTreeSet<_> = std::iter::from_fn(|| t.pop_random().map(|(_, v)| v)).collect();
      assert_eq!(popped.len(), 200);
      assert!(t.random().is_none());
   }
}
