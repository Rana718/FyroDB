use std::sync::atomic::Ordering;

use super::CustomMap;
use super::ebr;
use super::shard::*;

/// Cache-line hint; a no-op on targets without a stable prefetch intrinsic.
#[inline(always)]
fn prefetch(ptr: *const u8) {
   #[cfg(target_arch = "x86_64")]
   unsafe {
      std::arch::x86_64::_mm_prefetch(ptr.cast::<i8>(), std::arch::x86_64::_MM_HINT_T0);
   }
   #[cfg(not(target_arch = "x86_64"))]
   {
      let _ = ptr;
   }
}

/// Buckets a scan takes at once: one cache line of slots.
const GROUP_BITS: u32 = 3;
/// Groups a scan fetches at once, before it needs them.
const AHEAD: u64 = 8;
/// Position of a scan that has finished its shard.
pub const SCAN_END: u64 = 1 << 32;

/// Where a hash comes in a scan: by its group's number with the bits reversed, so that
/// every table size cuts the order into whole groups.
#[inline]
fn scan_position(hash: u32) -> u32 {
   (hash >> GROUP_BITS).reverse_bits() & !0x7 | hash & 0x7
}

/// Sequential walk of one shard with lookahead cacheline prefetching.
#[inline(always)]
fn walk_shard<V: Clone + Send + Sync + 'static>(shard: &Shard<V>, f: &mut impl FnMut(&str, &V)) {
   const LOOKAHEAD: usize = 128;
   const GROUP: usize = 1 << GROUP_BITS;
   /// Slots per key from which most groups are empty.
   const SPARSE: usize = 16;
   // Counts every slot in use before its insert returns, unlike `live`.
   let used = shard.len.load(Ordering::Relaxed);
   if used == 0 {
      return;
   }
   let _guard = ebr::pin();
   let slots = shard.table().slots();
   let sparse = used.saturating_mul(SPARSE) < slots.len();
   let mut index = 0;
   // One loop for both, so that `f` is inlined.
   while index < slots.len() {
      if sparse {
         if index.is_multiple_of(GROUP)
            && let Some(group) = slots.get(index..index + GROUP)
            && TaggedSlot::all_empty(group)
         {
            index += GROUP;
            continue;
         }
      } else if let Some(ahead) = slots.get(index + LOOKAHEAD) {
         let entry = ahead.load(Ordering::Relaxed);
         if !entry.is_null() {
            prefetch(entry.cast::<u8>());
            // EBR-pinned address-of computes field offset without dereferencing.
            let value = unsafe { std::ptr::addr_of!((*entry).value) };
            prefetch(value.cast::<u8>());
         }
      }
      let slot = unsafe { slots.get_unchecked(index) };
      index += 1;
      let p = slot.load(Ordering::Acquire);
      if p.is_null() {
         continue;
      }
      let e = unsafe { &*p };
      if let Some(read) = e.read() {
         f(e.key.as_str(), &read);
      }
   }
}

impl<V: Clone + Send + Sync + 'static> CustomMap<V> {
   pub fn for_each(&self, mut f: impl FnMut(&str, &V)) {
      for shard in &self.shards {
         walk_shard(shard, &mut f);
      }
   }

   /// Iterate a half-open range of shards under an EBR pin per shard.
   /// Disjoint shard ranges may run concurrently on separate threads.
   pub fn for_each_shard_range(&self, from: usize, to: usize, mut f: impl FnMut(&str, &V)) {
      for shard_idx in from..to.min(self.shards.len()) {
         walk_shard(&self.shards[shard_idx], &mut f);
      }
   }

   /// Entry addresses never move (readers stay valid); reclaimed memory goes
   /// to EBR. Returns (next_slot, capacity, rebuilt).
   pub fn defragment_shard_range(
      &self,
      shard_idx: usize,
      start_slot: usize,
      budget: usize,
      mut rebuild: impl FnMut(&mut V),
   ) -> Option<(usize, usize, usize)> {
      let _write_epoch = self.write_epoch();
      let shard = self.shards.get(shard_idx)?;
      let _guard = ebr::pin();
      let t = shard.table();
      let capacity = t.capacity();
      let mut slot = start_slot.min(capacity);
      let mut rebuilt = 0usize;

      while slot < capacity && rebuilt < budget {
         let p = unsafe { t.slots().get_unchecked(slot) }.load(Ordering::Acquire);
         slot += 1;
         if p.is_null() {
            continue;
         }
         let entry = unsafe { &*p };
         if !state_occupied(&entry.state, Ordering::Acquire) {
            continue;
         }
         state_lock(&entry.state);
         if state_occupied(&entry.state, Ordering::Relaxed) {
            self.snap_before_write(entry);
            write_begin(&entry.state);
            rebuild(unsafe { (*entry.value.get()).assume_init_mut() });
            write_end(&entry.state, true);
            rebuilt += 1;
         } else {
            state_unlock(&entry.state);
         }
      }

      Some((slot, capacity, rebuilt))
   }

   pub fn keys(&self) -> Vec<String> {
      let mut out = Vec::new();
      self.for_each(|k, _| out.push(k.to_owned()));
      out
   }

   pub fn retain(&self, mut f: impl FnMut(&str, &V) -> bool) {
      let _write_epoch = self.write_epoch();
      let mut removed = false;
      for shard in &self.shards {
         let _guard = ebr::pin();
         let t = shard.table();
         for slot in t.slots() {
            let p = slot.load(Ordering::Acquire);
            if p.is_null() {
               continue;
            }
            let entry = unsafe { &*p };
            if !state_occupied(&entry.state, Ordering::Acquire) {
               continue;
            }
            state_lock(&entry.state);
            if state_occupied(&entry.state, Ordering::Relaxed)
               && !f(entry.key.as_str(), unsafe {
                  (*entry.value.get()).assume_init_ref()
               })
            {
               if state_occupied(&entry.state, Ordering::Relaxed) {
                  self.snap_before_write(entry);
                  write_begin(&entry.state);
                  unsafe { (*entry.value.get()).assume_init_drop() };
                  write_end(&entry.state, false);
                  shard.live.fetch_sub(1, Ordering::Relaxed);
                  self.removed_one();
                  removed = true;
                  if self.observing.load(Ordering::Relaxed) {
                     self.notify(entry.key.as_str());
                  }
               } else {
                  state_unlock(&entry.state);
               }
            } else {
               state_unlock(&entry.state);
            }
         }
      }
      if removed {}
   }

   pub fn retain_shard(&self, shard_idx: usize, mut f: impl FnMut(&str, &V) -> bool) {
      let _ = self.retain_shard_range(shard_idx, 0, usize::MAX, |key, value| f(key, value));
   }

   pub fn retain_shard_range(
      &self,
      shard_idx: usize,
      start_slot: usize,
      max_slots: usize,
      mut f: impl FnMut(&str, &V) -> bool,
   ) -> Option<(usize, usize)> {
      let _write_epoch = self.write_epoch();
      let shard = self.shards.get(shard_idx)?;
      let _guard = ebr::pin();
      let t = shard.table();
      let capacity = t.capacity();
      let start = start_slot.min(capacity);
      let end = start.saturating_add(max_slots).min(capacity);
      for slot in &t.slots()[start..end] {
         let p = slot.load(Ordering::Acquire);
         if p.is_null() {
            continue;
         }
         let entry = unsafe { &*p };
         if !state_occupied(&entry.state, Ordering::Acquire) {
            continue;
         }
         state_lock(&entry.state);
         if !state_occupied(&entry.state, Ordering::Relaxed)
            || f(entry.key.as_str(), unsafe {
               (*entry.value.get()).assume_init_ref()
            })
         {
            state_unlock(&entry.state);
            continue;
         }
         if state_occupied(&entry.state, Ordering::Relaxed) {
            self.snap_before_write(entry);
            write_begin(&entry.state);
            unsafe { (*entry.value.get()).assume_init_drop() };
            write_end(&entry.state, false);
            shard.live.fetch_sub(1, Ordering::Relaxed);
            self.removed_one();
            if self.observing.load(Ordering::Relaxed) {
               self.notify(entry.key.as_str());
            }
         } else {
            state_unlock(&entry.state);
         }
      }
      Some((end, capacity))
   }

   pub fn expire_shard_range(
      &self,
      shard_idx: usize,
      start_slot: usize,
      max_slots: usize,
      expired: impl Fn(&V) -> Option<bool>,
   ) -> Option<(usize, usize, usize, usize)> {
      let shard = self.shards.get(shard_idx)?;
      let _guard = ebr::pin();
      let t = shard.table();
      let capacity = t.capacity();
      let start = start_slot.min(capacity);
      let end = start.saturating_add(max_slots).min(capacity);
      let (mut removed, mut live) = (0usize, 0usize);
      // Acquire write_epoch lazily only when an entry actually expires.
      let mut write_epoch = None;
      for slot in &t.slots()[start..end] {
         let p = slot.load(Ordering::Acquire);
         if p.is_null() {
            continue;
         }
         let entry = unsafe { &*p };
         if !state_occupied(&entry.state, Ordering::Acquire) {
            continue;
         }
         let Some(read) = entry.read() else {
            continue;
         };
         let expiry = expired(&read);
         drop(read);
         match expiry {
            None => continue,
            Some(false) => {
               live += 1;
               continue;
            }
            Some(true) => {}
         }
         if write_epoch.is_none() {
            write_epoch = Some(self.write_epoch());
         }
         state_lock(&entry.state);
         let still = state_occupied(&entry.state, Ordering::Relaxed)
            && expired(unsafe { (*entry.value.get()).assume_init_ref() }) == Some(true);
         if still {
            self.snap_before_write(entry);
            write_begin(&entry.state);
            unsafe { (*entry.value.get()).assume_init_drop() };
            write_end(&entry.state, false);
            shard.live.fetch_sub(1, Ordering::Relaxed);
            self.removed_one();
            removed += 1;
            if self.observing.load(Ordering::Relaxed) {
               self.notify(entry.key.as_str());
            }
         } else {
            state_unlock(&entry.state);
            live += 1;
         }
      }
      Some((end, capacity, removed, live))
   }

   pub fn compact_shard(&self, shard_idx: usize) {
      self.compact_shard_with(shard_idx, usize::MAX);
   }

   /// `compact_shard`, which `least_dead` removed entries are reason enough for.
   pub fn compact_shard_with(&self, shard_idx: usize, least_dead: usize) {
      let Some(shard) = self.shards.get(shard_idx) else {
         return;
      };

      // Skip compaction if estimated tombstone count is low.
      let live_hint = shard.live.load(Ordering::Relaxed);
      let capacity_hint = shard.mask.load(Ordering::Relaxed) + 1;
      let dead_hint = dead_estimate(shard.len.load(Ordering::Relaxed), live_hint);
      if live_hint == 0 && dead_hint == 0 {
         return;
      }
      if capacity_for(live_hint) >= capacity_hint
         && dead_hint < (capacity_hint / 4).max(16).min(least_dead)
      {
         return;
      }

      let _write_epoch = self.write_epoch();
      let _lock = shard.grow_lock.lock();
      shard.insert_gate.fetch_or(GROWING, Ordering::AcqRel);
      let mut spins: u32 = 0;
      while (shard.insert_gate.load(Ordering::Acquire) & !GROWING) != 0 {
         spins += 1;
         if spins <= 64 {
            std::hint::spin_loop();
         } else {
            std::thread::yield_now();
         }
      }

      let old_ptr = shard.table.load(Ordering::Acquire);
      let old_table = unsafe { &*old_ptr };

      let mut live_count: usize = 0;
      let mut dead_count: usize = 0;
      for slot in old_table.slots() {
         let p = slot.load(Ordering::Acquire);
         if p.is_null() {
            continue;
         }
         if state_occupied(&unsafe { &*p }.state, Ordering::Acquire) {
            live_count += 1;
         } else {
            dead_count += 1;
         }
      }

      let target = capacity_for(live_count);
      if target >= old_table.capacity()
         && dead_count < (old_table.capacity() / 4).max(16).min(least_dead)
      {
         shard.insert_gate.fetch_and(!GROWING, Ordering::Release);
         return;
      }

      // Shrink when sparse, otherwise rebuild at the same capacity to drop
      // tombstones without increasing memory.
      let new_cap = target.min(old_table.capacity());
      shard.rebuild_to(old_ptr, new_cap);
      shard.insert_gate.fetch_and(!GROWING, Ordering::Release);
   }

   pub fn clear(&self) {
      let _write_epoch = self.write_epoch();
      let mut retired = Vec::new();
      let mut entries = 0usize;
      for shard in &self.shards {
         let _lock = shard.grow_lock.lock();
         shard.insert_gate.fetch_or(GROWING, Ordering::AcqRel);
         while (shard.insert_gate.load(Ordering::Acquire) & !GROWING) != 0 {
            std::hint::spin_loop();
         }
         let occupied = shard.len.load(Ordering::Relaxed);
         if occupied == 0 && shard.mask.load(Ordering::Relaxed) == shard.initial_capacity - 1 {
            shard.insert_gate.fetch_and(!GROWING, Ordering::Release);
            continue;
         }
         let new_table = alloc_table(SlotTable::<V>::new(shard.initial_capacity));
         let old_ptr = shard.table.swap(new_table, Ordering::AcqRel);
         let new_slots = unsafe { (*new_table).slots };
         let new_mask = unsafe { (*new_table).mask };
         let new_threshold = unsafe { (*new_table).threshold };
         shard.slots.store(new_slots, Ordering::Release);
         shard.mask.store(new_mask, Ordering::Release);
         shard.threshold.store(new_threshold, Ordering::Release);
         let sf_ptr = shard.fast.load(Ordering::Relaxed);
         if !sf_ptr.is_null() {
            unsafe {
               (*sf_ptr).publish(new_slots, new_mask);
            }
         }
         shard.len.store(0, Ordering::Relaxed);
         if !old_ptr.is_null() {
            retired.push(old_ptr);
            entries = entries.saturating_add(occupied);
         }
         shard.insert_gate.fetch_and(!GROWING, Ordering::Release);
      }
      if !retired.is_empty() {
         // Every replaced table and its entries stay alive until readers of the last table quiesce.
         unsafe {
            ebr::retire_with(move || reclaim_cleared(retired, entries));
         }
      }
      for shard in &self.shards {
         shard.live.store(0, Ordering::Release);
      }
      self.approx.store(0, Ordering::Release);
      if self.observing.load(Ordering::Relaxed)
         && let Some(o) = self.observer.get()
      {
         o.on_clear();
      }
      ebr::force_collect();
   }

   #[inline]
   pub fn shard_count(&self) -> usize {
      self.shards.len()
   }

   #[inline]
   pub fn shard_slot_count(&self, shard: usize) -> usize {
      let _guard = ebr::pin();
      self.shards[shard].table().capacity()
   }

   /// Live keys of one shard, expired ones included.
   pub fn shard_live(&self, shard: usize) -> usize {
      self.shards[shard].live.load(Ordering::Relaxed)
   }

   pub fn shard_layout_matches(&self, capacities: &[usize]) -> bool {
      if capacities.len() != self.shards.len() {
         return false;
      }
      let _guard = ebr::pin();
      self
         .shards
         .iter()
         .zip(capacities)
         .all(|(shard, &capacity)| shard.table().capacity() == capacity)
   }

   pub fn begin_snapshot(&self, sink: crate::SnapSink<V>) -> bool {
      // Before `begin`, so no write slips between the two flags. A refused
      // begin means a snapshot is running and the flag is already set.
      self.snap_active.store(true, Ordering::SeqCst);
      self.snap.begin(sink)
   }

   pub fn end_snapshot(&self) {
      self.snap_active.store(false, Ordering::Release);
      self.snap.end();
   }

   pub fn snapshot_shard(&self, shard_idx: usize, mut visit: impl FnMut(&str, &V)) {
      let Some(shard) = self.shards.get(shard_idx) else {
         return;
      };
      let _guard = ebr::pin();
      let parity = self.snap.parity();
      let t = shard.table();
      for slot in t.slots() {
         let p = slot.load(Ordering::Acquire);
         if p.is_null() {
            continue;
         }
         let e = unsafe { &*p };
         if e.state.load(Ordering::Acquire) & STATE_SNAP == parity {
            continue;
         }
         state_lock(&e.state);
         let st = e.state.load(Ordering::Relaxed);
         if st & STATE_SNAP != parity {
            if st & STATE_OCCUPIED != 0 {
               visit(e.key.as_str(), unsafe {
                  (*e.value.get()).assume_init_ref()
               });
            }
            e.state
               .store((st & !STATE_SNAP) | parity, Ordering::Relaxed);
         }
         state_unlock(&e.state);
      }
   }

   pub fn peek_slot(&self, shard: usize, slot: usize) -> Option<(String, V)> {
      let _guard = ebr::pin();
      let s = &self.shards[shard];
      let t = s.table();
      if slot >= t.capacity {
         return None;
      }
      let p = t.slots()[slot].load(Ordering::Acquire);
      if p.is_null() {
         return None;
      }
      let entry = unsafe { &*p };
      let read = entry.read()?;
      Some((entry.key.as_str().to_owned(), read.clone()))
   }

   /// Visits entries of the first group in use from `position` on, `limit` that `visit` counts.
   /// Returns the next position and the slots passed, about `max_slots`; `found` is scratch space.
   pub fn scan_group(
      &self,
      shard: usize,
      position: u64,
      limit: usize,
      max_slots: usize,
      found: &mut Vec<(u32, usize)>,
      mut visit: impl FnMut(&str, &V) -> bool,
   ) -> (u64, usize) {
      let _guard = ebr::pin();
      let t = self.shards[shard].table();
      let group_slots = 1usize << GROUP_BITS;
      let bits = (t.mask + 1)
         .trailing_zeros()
         .saturating_sub(GROUP_BITS)
         .min(32 - GROUP_BITS);
      let width = 32 - bits;
      let groups = t.slots().as_chunks::<{ 1 << GROUP_BITS }>().0;
      let group_at = |nth: u64| match bits {
         0 => 0,
         _ => (nth as u32).reverse_bits() as usize >> width,
      };
      let mut nth = position >> width;
      let mut group = group_at(nth);
      let mut passed = 0;
      // The order jumps through the table, so the processor cannot see what comes next.
      let line = loop {
         if nth.is_multiple_of(AHEAD) && nth + AHEAD < groups.len() as u64 {
            let first = group_at(nth + AHEAD);
            for i in 0..AHEAD as usize {
               prefetch(
                  groups[first + i * (groups.len() / AHEAD as usize)]
                     .as_ptr()
                     .cast(),
               );
            }
         }
         let line = &groups[group];
         passed += group_slots;
         if !TaggedSlot::all_empty(line) {
            break line;
         }
         // A probe that starts here takes the first empty slot, so nothing did.
         nth += 1;
         if nth == groups.len() as u64 || passed >= max_slots {
            return (nth << width, passed);
         }
         // Counts up in the reversed number: its leading ones carry into the next bit.
         let high = (group as u32) << width;
         let ones = high.leading_ones();
         group = ((high << ones >> ones | 1 << 31 >> ones) >> width) as usize;
      };
      let start = group << GROUP_BITS;
      let slots = t.slots();
      let end = (nth + 1) << width;
      for slot in line {
         let entry = slot.load(Ordering::Relaxed);
         if !entry.is_null() {
            prefetch(entry.cast::<u8>());
         }
      }
      // A slot never empties within a table, so past the group's own slots the first
      // empty one ends every probe that started in it.
      found.clear();
      let mut looked = 0;
      while looked < slots.len() {
         let p = slots[(start + looked) & t.mask].load(Ordering::Acquire);
         looked += 1;
         if p.is_null() {
            if looked > group_slots {
               break;
            }
            continue;
         }
         let state = unsafe { &*p }.state.load(Ordering::Relaxed);
         let hash = stored_hash(state) as u32;
         let at = scan_position(hash);
         let home = hash as usize & t.mask;
         if home >> GROUP_BITS == group && state & STATE_OCCUPIED != 0 && u64::from(at) >= position
         {
            found.push((at, p as usize));
         }
      }
      let all = found.len() <= limit;
      if !all {
         found.sort_unstable();
      }
      let mut counted = 0;
      for (i, &(at, p)) in found.iter().enumerate() {
         // Entries of one position go out together.
         if !all && counted >= limit && found[i - 1].0 != at {
            return (u64::from(at), passed);
         }
         let entry = unsafe { &*(p as *const Entry<V>) };
         if let Some(read) = entry.read() {
            counted += usize::from(visit(entry.key.as_str(), &read));
         }
      }
      (end, passed)
   }

   /// Shows `f` the slot, hash and value of the entries in up to `max_slots` slots from
   /// `start` on, until it returns `false`. Returns the next slot, `None` past the last.
   pub fn visit_slots(
      &self,
      shard: usize,
      start: usize,
      max_slots: usize,
      mut f: impl FnMut(usize, u32, &V) -> bool,
   ) -> Option<usize> {
      let _guard = ebr::pin();
      let slots = self.shards[shard].table().slots();
      let end = start.saturating_add(max_slots).min(slots.len());
      for slot in start..end {
         let p = slots[slot].load(Ordering::Acquire);
         if p.is_null() {
            continue;
         }
         let entry = unsafe { &*p };
         let hash = stored_hash(entry.state.load(Ordering::Relaxed)) as u32;
         if entry.read().is_some_and(|value| !f(slot, hash, &value)) {
            return Some(slot + 1).filter(|&next| next < slots.len());
         }
      }
      Some(end).filter(|&next| next < slots.len())
   }

   /// Removes the entry in `slot` if `f` agrees, then calls `removed` with its key.
   pub fn take_slot_if<R>(
      &self,
      shard: usize,
      slot: usize,
      f: impl FnOnce(u32, &V) -> Option<R>,
      removed: impl FnOnce(&str),
   ) -> Option<R> {
      let _guard = ebr::pin();
      let p = (self.shards[shard].table().slots().get(slot)?).load(Ordering::Acquire);
      if p.is_null() {
         return None;
      }
      let entry = unsafe { &*p };
      let write_epoch = self.write_epoch();
      state_lock(&entry.state);
      let taken = if state_occupied(&entry.state, Ordering::Relaxed) {
         let hash = stored_hash(entry.state.load(Ordering::Relaxed)) as u32;
         f(hash, unsafe { (*entry.value.get()).assume_init_ref() })
      } else {
         None
      };
      if taken.is_none() {
         state_unlock(&entry.state);
         return None;
      }
      self.snap_before_write(entry);
      write_begin(&entry.state);
      unsafe { (*entry.value.get()).assume_init_drop() };
      write_end(&entry.state, false);
      self.bump(shard, false);
      drop(write_epoch);
      self.touched(entry.key.as_str());
      removed(entry.key.as_str());
      taken
   }

   pub fn peek_slot_with<R>(
      &self,
      shard: usize,
      slot: usize,
      f: impl FnOnce(&str, &V) -> R,
   ) -> Option<R> {
      let _guard = ebr::pin();
      let s = &self.shards[shard];
      let t = s.table();
      if slot >= t.capacity {
         return None;
      }
      let p = t.slots()[slot].load(Ordering::Acquire);
      if p.is_null() {
         return None;
      }
      let entry = unsafe { &*p };
      let read = entry.read()?;
      Some(f(entry.key.as_str(), &read))
   }
}

#[cfg(test)]
mod tests {
   use super::super::CustomMap;

   /// Regression: cursor defrag must visit each slot at most once per pass
   /// and honour the budget exactly.
   #[test]
   fn a_walk_visits_every_key_however_full_the_table_is() {
      for (shards, slots) in [(1, 1_024), (1, 4), (64, 1_024)] {
         let map = CustomMap::<usize>::with_initial_capacity(shards, usize::MAX, Some(slots));
         let mut expected = std::collections::BTreeSet::new();
         let check = |expected: &std::collections::BTreeSet<String>| {
            let mut seen = map.keys();
            seen.sort_unstable();
            assert!(seen.iter().eq(expected.iter()), "{} keys", expected.len());
         };
         check(&expected);
         for i in 0..3_000 {
            map.insert(format!("k{i}"), i);
            expected.insert(format!("k{i}"));
            if i < 100 || i % 97 == 0 {
               check(&expected);
            }
         }
         for i in 0..2_990 {
            map.remove(&format!("k{i}"));
            expected.remove(&format!("k{i}"));
         }
         check(&expected);
         (0..shards).for_each(|shard| map.compact_shard(shard));
         check(&expected);
         map.clear();
         check(&std::collections::BTreeSet::new());
         map.insert("again".to_owned(), 1);
         assert_eq!(map.keys(), ["again"]);
      }
   }

   #[test]
   fn cursor_defrag_covers_every_value_within_budget() {
      let map = CustomMap::with_capacity(1, 512);
      for i in 0..200 {
         map.insert(format!("key-{i}"), vec![i; 4]);
      }

      let mut cursor = 0usize;
      let mut total_rebuilt = 0usize;
      let mut passes = 0usize;
      loop {
         let (next, capacity, rebuilt) = map
            .defragment_shard_range(0, cursor, 16, std::vec::Vec::shrink_to_fit)
            .unwrap();
         total_rebuilt += rebuilt;
         assert!(rebuilt <= 16, "budget exceeded: {rebuilt}");
         passes += 1;
         assert!(passes < 1_000, "cursor failed to advance");
         if next >= capacity {
            break;
         }
         assert!(next > cursor);
         cursor = next;
      }

      assert_eq!(total_rebuilt, 200);
      for i in 0..200 {
         assert_eq!(map.get(&format!("key-{i}")), Some(vec![i; 4]));
      }
   }

   #[test]
   fn a_scan_in_steps_of_any_size_visits_every_key_once() {
      for (slots, keys) in [(8, 3), (16, 9), (64, 2), (1_024, 700), (8_192, 40)] {
         let map = CustomMap::with_initial_capacity(1, usize::MAX, Some(slots));
         for i in 0..keys {
            map.insert(format!("key-{i}"), i);
         }
         for (limit, max_slots) in [(1, 1), (3, 100), (10, usize::MAX)] {
            let (mut position, mut seen, mut found) = (0, Vec::new(), Vec::new());
            while position < super::SCAN_END {
               let (next, passed) =
                  map.scan_group(0, position, limit, max_slots, &mut found, |_, &i| {
                     seen.push(i);
                     true
                  });
               assert!(next > position && passed <= max_slots.max(8).saturating_add(7));
               position = next;
            }
            assert_eq!(position, super::SCAN_END);
            seen.sort_unstable();
            assert_eq!(seen, (0..keys).collect::<Vec<_>>(), "{slots} {limit}");
         }
      }
   }

   #[test]
   fn cursor_defrag_reports_no_progress_for_a_missing_shard() {
      let map = CustomMap::<u32>::with_capacity(1, 8);
      assert!(map.defragment_shard_range(9, 0, 4, |_| {}).is_none());
   }
}
