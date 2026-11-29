use crate::storage::store::Store;
use crate::utils::util::glob_match;

/// Slots one call may visit, so a pattern that matches little cannot walk
/// the whole keyspace on a worker.
const MIN_VISITS: usize = 1 << 18;

impl Store {
   pub fn scan(&self, cursor: usize, pattern: Option<&str>, count: usize) -> (usize, Vec<String>) {
      let mut keys = Vec::new();
      let next = self.scan_with(cursor, pattern, count, |k| keys.push(k.to_string()));
      (next, keys)
   }

   /// Calls `emit` for up to `count` live keys and returns the next cursor.
   pub fn scan_with(
      &self,
      cursor: usize,
      pattern: Option<&str>,
      count: usize,
      mut emit: impl FnMut(&str),
   ) -> usize {
      let shards = self.data.shard_count();
      let (mut shard, mut slot) = (cursor >> 32, cursor & 0xFFFF_FFFF);
      let mut visits = count.saturating_mul(10).max(MIN_VISITS);
      let mut found = 0;
      let _pin = customhash::pin();
      while shard < shards {
         let slots = self.data.shard_slot_count(shard);
         while slot < slots {
            if found >= count || visits == 0 {
               return (shard << 32) | slot;
            }
            visits -= 1;
            let hit = self.data.peek_slot_with(shard, slot, |k, v| {
               let live = !v.is_expired() && pattern.is_none_or(|p| glob_match(p, k));
               if live {
                  emit(k);
               }
               live
            });
            found += (hit == Some(true)) as usize;
            slot += 1;
         }
         shard += 1;
         slot = 0;
      }
      0
   }
}
