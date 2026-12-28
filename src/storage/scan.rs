use crate::storage::store::Store;
use crate::utils::util::glob_match;

/// Work one call may do whatever its `COUNT`, in slots passed, so a pattern that
/// matches little holds a worker for microseconds and not for the whole keyspace.
const MIN_WORK: usize = 1 << 14;
/// Reading a key costs about as much as passing this many empty slots.
const KEY_WORK: usize = 32;
/// Marks a cursor whose low half is a position of `CustomMap::scan_group`.
const POSITION: usize = 1 << 52;

impl Store {
   pub fn scan(&self, cursor: usize, pattern: Option<&str>, count: usize) -> (usize, Vec<String>) {
      let mut keys = Vec::new();
      let next = self.scan_with(cursor, pattern, count, |k| keys.push(k.to_string()));
      (next, keys)
   }

   /// Calls `emit` for up to `count` live keys and returns the next cursor. A key present
   /// from the first call to the last is emitted, however its shard is rebuilt meanwhile.
   pub fn scan_with(
      &self,
      cursor: usize,
      pattern: Option<&str>,
      count: usize,
      mut emit: impl FnMut(&str),
   ) -> usize {
      let shards = self.data.shard_count();
      // Older servers put a slot number here; such a cursor starts its shard over.
      let (mut shard, mut position) = match cursor & POSITION {
         0 => (cursor >> 32, 0),
         _ => ((cursor & (POSITION - 1)) >> 32, cursor as u64 & 0xFFFF_FFFF),
      };
      let count = count.max(1);
      let mut work = count.saturating_mul(4 * KEY_WORK).max(MIN_WORK);
      let mut found = 0;
      let mut group = Vec::new();
      let _pin = customhash::pin();
      while shard < shards {
         if position == 0 && self.data.shard_live(shard) == 0 {
            shard += 1;
            continue;
         }
         while position < customhash::SCAN_END {
            if found >= count || work == 0 {
               return POSITION | (shard << 32) | position as usize;
            }
            let left = count - found;
            let mut read = 0;
            let (next, slots) =
               self
                  .data
                  .scan_group(shard, position, left, work, &mut group, |k, v| {
                     read += 1;
                     let live = !v.is_expired() && pattern.is_none_or(|p| glob_match(p, k));
                     if live {
                        emit(k);
                        found += 1;
                     }
                     live
                  });
            work = work.saturating_sub(slots + read * KEY_WORK);
            position = next;
         }
         shard += 1;
         position = 0;
      }
      0
   }
}
