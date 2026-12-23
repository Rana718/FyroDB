use std::alloc::Layout;
use std::cell::UnsafeCell;
use std::ptr;
use std::sync::atomic::{AtomicPtr, AtomicU64, AtomicUsize, Ordering};

use crossbeam_utils::CachePadded;

use super::ebr;
use super::key::CompactKey;

pub const STATE_LOCK: u64 = 1;
pub const STATE_OCCUPIED: u64 = 1 << 1;
pub(crate) const STATE_SEQ_ONE: u64 = 1 << 2;
pub const STATE_SEQ_MASK: u64 = ((1 << 14) - 1) << 2;
const STATE_READER_ONE: u64 = 1 << 16;
const STATE_READER_MASK: u64 = ((1 << 15) - 1) << 16;
pub(crate) const STATE_SNAP: u64 = 1 << 31;
pub(crate) const STATE_HASH_SHIFT: u32 = 32;
pub const STATE_MATCH_MASK: u64 = 0xFFFF_FFFF_0000_0000 | STATE_OCCUPIED | STATE_LOCK;
pub const STATE_HASH_OCCUPIED_MASK: u64 = 0xFFFF_FFFF_0000_0000 | STATE_OCCUPIED;

#[inline(always)]
pub(crate) fn hash_bits(hash: u64) -> u64 {
   (hash as u32 as u64) << STATE_HASH_SHIFT
}

#[inline(always)]
pub(crate) fn stored_hash(state: u64) -> u64 {
   state >> STATE_HASH_SHIFT
}

pub(crate) const LOAD_NUM: usize = 2;
pub(crate) const LOAD_DEN: usize = 3;
// Start shards at 8,192 slots: 1,024 was measured ~10% slower inserts and ~150 MiB higher peak RSS.
pub(crate) const INITIAL_SHARD_CAPACITY: usize = 8_192;
pub(crate) const MAX_INITIAL_SHARD_CAPACITY: usize = 1 << 24;
pub(crate) const GROWING: usize = 1usize << (usize::BITS - 1);

/// Smallest power-of-two capacity holding `live + 1` entries below load factor.
#[inline]
pub(crate) fn capacity_for(live: usize) -> usize {
   ((live + 1) * LOAD_DEN / LOAD_NUM + 1)
      .next_power_of_two()
      .max(8)
}

/// Approximate tombstone count from insertions and live entries.
#[inline]
pub(crate) fn dead_estimate(len: usize, live: usize) -> usize {
   len.saturating_sub(live)
}

// Cache-align Entry to 64 bytes to eliminate split-cache-line fetches.
#[repr(C, align(64))]
pub struct Entry<V> {
   pub key: CompactKey,
   pub state: AtomicU64,
   pub value: UnsafeCell<std::mem::MaybeUninit<V>>,
}

pub struct EntryReadGuard<'a, V> {
   entry: &'a Entry<V>,
}

impl<V> std::ops::Deref for EntryReadGuard<'_, V> {
   type Target = V;

   #[inline(always)]
   fn deref(&self) -> &V {
      unsafe { (*self.entry.value.get()).assume_init_ref() }
   }
}

impl<V> Drop for EntryReadGuard<'_, V> {
   #[inline(always)]
   fn drop(&mut self) {
      // Atomic CAS decrement and last-reader unlock to prevent races
      // with concurrent readers joining under the lock.
      let mut current = self.entry.state.load(Ordering::Acquire);
      loop {
         let readers = current & STATE_READER_MASK;
         let next = if readers == STATE_READER_ONE {
            (current - STATE_READER_ONE) & !STATE_LOCK
         } else {
            current - STATE_READER_ONE
         };
         match self.entry.state.compare_exchange_weak(
            current,
            next,
            Ordering::AcqRel,
            Ordering::Acquire,
         ) {
            Ok(_) => return,
            Err(observed) => current = observed,
         }
      }
   }
}

/// Result of a fused fast slot insert-or-update probe.
#[derive(Debug)]
pub enum InsertFastResult<V> {
   Inserted,
   Updated,
   Fallback(V),
}

/// Result of a fused lookup-or-insert probe.
pub enum FastSet<V> {
   /// The key is present; the caller must overwrite this entry.
   Existing(*mut Entry<V>),
   /// The key was absent and the new value now owns the claimed slot.
   Inserted,
   /// The probe could not complete; the caller must take the general path.
   Retry,
}

pub(crate) unsafe fn drop_raw_entry<V>(ptr: *mut u8) {
   let entry = ptr.cast::<Entry<V>>();
   unsafe {
      std::ptr::drop_in_place(entry);
   }
   unsafe {
      rust_zmalloc::dealloc_raw(ptr, Layout::new::<Entry<V>>());
   }
}

#[inline(always)]
pub(crate) fn alloc_entry_with<V>(
   key: CompactKey,
   state: u64,
   make_value: impl FnOnce() -> V,
) -> *mut Entry<V> {
   let layout = Layout::new::<Entry<V>>();
   let ptr = unsafe { rust_zmalloc::alloc_raw(layout) }.cast::<Entry<V>>();
   if ptr.is_null() {
      std::alloc::handle_alloc_error(layout);
   }
   unsafe {
      std::ptr::addr_of_mut!((*ptr).key).write(key);
      std::ptr::addr_of_mut!((*ptr).state).write(AtomicU64::new(state));
      std::ptr::addr_of_mut!((*ptr).value)
         .cast::<V>()
         .write(make_value());
   }
   ptr
}

pub(crate) fn alloc_entry<V>(key: CompactKey, state: u64, value: V) -> *mut Entry<V> {
   alloc_entry_with(key, state, || value)
}

impl<V> Entry<V> {
   #[inline(always)]
   pub fn read(&self) -> Option<EntryReadGuard<'_, V>> {
      let mut current = self.state.load(Ordering::Relaxed);
      let mut backoff = 1;
      loop {
         if current & STATE_OCCUPIED == 0 {
            return None;
         }
         let readers = current & STATE_READER_MASK;
         if (current & STATE_LOCK != 0 && readers == 0) || readers == STATE_READER_MASK {
            for _ in 0..backoff {
               std::hint::spin_loop();
            }
            if backoff < MAX_SPIN_BACKOFF {
               backoff <<= 1;
            } else {
               std::thread::yield_now();
               backoff = 1;
            }
            current = self.state.load(Ordering::Relaxed);
            continue;
         }
         // Readers share the existing lock bit; writers cannot enter until
         // the final reader releases it. No per-entry allocation is needed.
         let next = (current + STATE_READER_ONE) | STATE_LOCK;
         match self
            .state
            .compare_exchange_weak(current, next, Ordering::Acquire, Ordering::Relaxed)
         {
            Ok(_) => return Some(EntryReadGuard { entry: self }),
            Err(observed) => current = observed,
         }
      }
   }

   /// Lock-free copy of the value, `None` if a writer ran since `state` (unlocked)
   /// was loaded. What it points to may be freed: read only its own bytes.
   #[inline(always)]
   pub fn peek(&self, state: u64) -> Option<std::mem::ManuallyDrop<V>> {
      const {
         assert!(std::mem::align_of::<V>() >= 8 && std::mem::size_of::<V>().is_multiple_of(8));
      }
      let mut copy = std::mem::MaybeUninit::<V>::uninit();
      let from = self.value.get().cast::<AtomicU64>();
      let to = copy.as_mut_ptr().cast::<u64>();
      for i in 0..std::mem::size_of::<V>() / 8 {
         // SAFETY: both sides span `V`; word-sized loads may race with a writer.
         unsafe { to.add(i).write((*from.add(i)).load(Ordering::Relaxed)) };
      }
      std::sync::atomic::fence(Ordering::Acquire);
      // SAFETY: an unchanged state means the words form one committed value.
      (self.state.load(Ordering::Relaxed) == state)
         .then(|| std::mem::ManuallyDrop::new(unsafe { copy.assume_init() }))
   }

   #[cfg(test)]
   #[inline(always)]
   pub(crate) fn new(key: CompactKey, state: u64, value: V) -> Self {
      Self {
         key,
         state: AtomicU64::new(state),
         value: UnsafeCell::new(std::mem::MaybeUninit::new(value)),
      }
   }
}

impl<V> Drop for Entry<V> {
   fn drop(&mut self) {
      if (*self.state.get_mut() & STATE_OCCUPIED) != 0 {
         unsafe { self.value.get_mut().assume_init_drop() };
      }
   }
}

unsafe impl<V: Send> Send for Entry<V> {}
unsafe impl<V: Send + Sync> Sync for Entry<V> {}

#[inline(always)]
pub fn bump_seq(state: u64) -> u64 {
   (state & !STATE_SEQ_MASK) | (state.wrapping_add(STATE_SEQ_ONE) & STATE_SEQ_MASK)
}

#[inline(always)]
pub(crate) fn state_occupied(state: &AtomicU64, order: Ordering) -> bool {
   state.load(order) & STATE_OCCUPIED != 0
}

#[inline(always)]
pub(crate) fn state_set_occupied(state: &AtomicU64, occupied: bool, order: Ordering) {
   if occupied {
      state.fetch_or(STATE_OCCUPIED, order);
   } else {
      state.fetch_and(!STATE_OCCUPIED, order);
   }
}

#[inline(always)]
pub(crate) fn state_lock(state: &AtomicU64) {
   let mut current = state.load(Ordering::Relaxed);
   loop {
      if current & STATE_LOCK != 0 {
         state_lock_slow(state);
         return;
      }
      match state.compare_exchange_weak(
         current,
         current | STATE_LOCK,
         Ordering::Acquire,
         Ordering::Relaxed,
      ) {
         Ok(_) => return,
         Err(observed) => current = observed,
      }
   }
}

const MAX_SPIN_BACKOFF: u32 = 1024;

#[cold]
fn state_lock_slow(state: &AtomicU64) {
   let mut backoff = 1u32;
   loop {
      while state.load(Ordering::Relaxed) & STATE_LOCK != 0 {
         for _ in 0..backoff {
            std::hint::spin_loop();
         }
         if backoff < MAX_SPIN_BACKOFF {
            backoff <<= 1;
         } else {
            std::thread::yield_now();
            backoff = 1;
         }
      }
      let current = state.load(Ordering::Relaxed);
      if current & STATE_LOCK == 0
         && state
            .compare_exchange_weak(
               current,
               current | STATE_LOCK,
               Ordering::Acquire,
               Ordering::Relaxed,
            )
            .is_ok()
      {
         return;
      }
      backoff = 1;
   }
}

#[inline(always)]
pub(crate) fn state_unlock(state: &AtomicU64) {
   state.fetch_and(!STATE_LOCK, Ordering::Release);
}

/// Publishes sequence increment with release barrier.
#[inline(always)]
pub(crate) fn write_begin(state: &AtomicU64) {
   let current = state.load(Ordering::Relaxed);
   state.store(bump_seq(current), Ordering::Relaxed);
   std::sync::atomic::fence(Ordering::Release);
}

/// Publishes occupied flag and releases the lock in one release store.
#[inline(always)]
pub(crate) fn write_end(state: &AtomicU64, occupied: bool) {
   let current = state.load(Ordering::Relaxed);
   let mut next = bump_seq(current) & !STATE_LOCK;
   if occupied {
      next |= STATE_OCCUPIED;
   } else {
      next &= !STATE_OCCUPIED;
   }
   state.store(next, Ordering::Release);
}

#[inline(always)]
pub fn unlock_write(state: &AtomicU64, locked: u64, occupied: bool) {
   let locked = (locked & !STATE_SNAP) | (state.load(Ordering::Relaxed) & STATE_SNAP);
   let next = if occupied {
      bump_seq(locked) & !STATE_LOCK
   } else {
      (bump_seq(locked) & !STATE_LOCK) & !STATE_OCCUPIED
   };
   state.store(next, Ordering::Release);
}

pub(crate) struct SlotTable<V> {
   pub(crate) slots: *mut TaggedSlot<V>,
   pub(crate) capacity: usize,
   pub(crate) mask: usize,
   pub(crate) threshold: usize,
   /// The slot array is mapped from the OS (see `rust_zmalloc::alloc_pages_zeroed`),
   /// so reclaiming a retired table returns its memory at once.
   paged: bool,
}

/// Tag bits stored in upper pointer bits; bit 63 marks presence.
const TAG_FLAG: usize = 1 << 63;
const TAG_BITS: usize = 14;
const TAG_SHIFT: u32 = 49;
const TAG_MAX: usize = (1 << TAG_BITS) - 1;
const TAG_MASK: usize = TAG_MAX << TAG_SHIFT;
const RESERVED_MASK: usize = TAG_MASK | TAG_FLAG;
const PTR_MASK: usize = !RESERVED_MASK;

#[inline(always)]
fn hash_tag(hash: u64) -> usize {
   ((hash >> 18) as usize) & TAG_MAX
}

/// Atomic slot wrapping an entry pointer and hash tag.
#[repr(transparent)]
pub(crate) struct TaggedSlot<V>(AtomicPtr<Entry<V>>);

impl<V> TaggedSlot<V> {
   #[cfg(test)]
   pub(crate) fn null() -> Self {
      Self(AtomicPtr::new(ptr::null_mut()))
   }

   /// Embeds hash tag into upper pointer bits if clear.
   #[inline(always)]
   fn encode(entry: *mut Entry<V>, hash: u64) -> *mut Entry<V> {
      let addr = entry as usize;
      if addr & RESERVED_MASK != 0 {
         return entry;
      }
      (addr | TAG_FLAG | (hash_tag(hash) << TAG_SHIFT)) as *mut Entry<V>
   }

   #[inline(always)]
   fn decode(word: usize) -> *mut Entry<V> {
      if word & TAG_FLAG != 0 {
         (word & PTR_MASK) as *mut Entry<V>
      } else {
         word as *mut Entry<V>
      }
   }

   /// Whether none of `slots` has ever been used.
   #[inline(always)]
   pub(crate) fn all_empty(slots: &[Self]) -> bool {
      let words = slots
         .iter()
         .map(|slot| slot.0.load(Ordering::Relaxed) as usize);
      words.fold(0, |all, word| all | word) == 0
   }

   /// Load the slot's entry pointer, tag stripped and safe to dereference.
   #[inline(always)]
   pub(crate) fn load(&self, order: Ordering) -> *mut Entry<V> {
      Self::decode(self.0.load(order) as usize)
   }

   #[cfg(test)]
   #[inline(always)]
   pub(crate) fn load_if_tag_matches(
      &self,
      hash: u64,
      order: Ordering,
   ) -> Result<*mut Entry<V>, ()> {
      let word = self.0.load(order) as usize;
      if word == 0 {
         return Ok(ptr::null_mut());
      }
      if word & TAG_FLAG != 0 {
         let expected_tag = (hash_tag(hash) << TAG_SHIFT) | TAG_FLAG;
         if (word & RESERVED_MASK) != expected_tag {
            return Err(());
         }
         return Ok((word & PTR_MASK) as *mut Entry<V>);
      }
      Ok(word as *mut Entry<V>)
   }

   #[cfg(test)]
   #[inline(always)]
   pub(crate) fn store(&self, entry: *mut Entry<V>, hash: u64, order: Ordering) {
      self.0.store(Self::encode(entry, hash), order);
   }

   /// Claim an empty slot for `entry`.
   #[inline(always)]
   pub(crate) fn claim(&self, entry: *mut Entry<V>, hash: u64) -> bool {
      self
         .0
         .compare_exchange(
            ptr::null_mut(),
            Self::encode(entry, hash),
            Ordering::Release,
            Ordering::Acquire,
         )
         .is_ok()
   }

   #[cold]
   pub(crate) unsafe fn probe_from_base_wrapped(
      slots: *const TaggedSlot<V>,
      mask: usize,
      base_idx: usize,
      hash: u64,
      max_probes: usize,
   ) -> *mut Entry<V> {
      let expected_hi = (hash_tag(hash) | (1 << TAG_BITS)) as u16;
      let limit = max_probes.min(mask + 1);
      for j in 0..limit {
         let word = unsafe {
            (*slots.add((base_idx + j) & mask))
               .0
               .load(Ordering::Relaxed)
         } as usize;
         if (word >> TAG_SHIFT) as u16 == expected_hi {
            std::sync::atomic::fence(Ordering::Acquire);
            return (word & PTR_MASK) as *mut Entry<V>;
         }
         if word == 0 {
            return ptr::null_mut();
         }
      }
      ptr::null_mut()
   }

   // Probing loads with Relaxed ordering; issues Acquire fence only upon discovering match.
   #[inline(always)]
   pub(crate) unsafe fn probe_from_base(
      base: *const TaggedSlot<V>,
      hash: u64,
      max_probes: usize,
   ) -> *mut Entry<V> {
      let expected_hi = (hash_tag(hash) | (1 << TAG_BITS)) as u16;
      let word0 = unsafe { (*base).0.load(Ordering::Relaxed) } as usize;
      if (word0 >> TAG_SHIFT) as u16 == expected_hi {
         std::sync::atomic::fence(Ordering::Acquire);
         return (word0 & PTR_MASK) as *mut Entry<V>;
      }
      if word0 == 0 {
         return ptr::null_mut();
      }
      let word1 = unsafe { (*base.add(1)).0.load(Ordering::Relaxed) } as usize;
      if (word1 >> TAG_SHIFT) as u16 == expected_hi {
         std::sync::atomic::fence(Ordering::Acquire);
         return (word1 & PTR_MASK) as *mut Entry<V>;
      }
      if word1 == 0 {
         return ptr::null_mut();
      }
      let word2 = unsafe { (*base.add(2)).0.load(Ordering::Relaxed) } as usize;
      if (word2 >> TAG_SHIFT) as u16 == expected_hi {
         std::sync::atomic::fence(Ordering::Acquire);
         return (word2 & PTR_MASK) as *mut Entry<V>;
      }
      if word2 == 0 {
         return ptr::null_mut();
      }
      let word3 = unsafe { (*base.add(3)).0.load(Ordering::Relaxed) } as usize;
      if (word3 >> TAG_SHIFT) as u16 == expected_hi {
         std::sync::atomic::fence(Ordering::Acquire);
         return (word3 & PTR_MASK) as *mut Entry<V>;
      }
      if word3 == 0 {
         return ptr::null_mut();
      }
      for j in 4..max_probes {
         let word = unsafe { (*base.add(j)).0.load(Ordering::Relaxed) } as usize;
         if (word >> TAG_SHIFT) as u16 == expected_hi {
            std::sync::atomic::fence(Ordering::Acquire);
            return (word & PTR_MASK) as *mut Entry<V>;
         }
         if word == 0 {
            return ptr::null_mut();
         }
      }
      ptr::null_mut()
   }

   #[inline(always)]
   pub(crate) unsafe fn probe_entry_matching_str(
      slots: *const TaggedSlot<V>,
      mask: usize,
      hash: u64,
      key: &str,
   ) -> *mut Entry<V> {
      let expected_hi = (hash_tag(hash) | (1 << TAG_BITS)) as u16;
      let expected_hash = (hash as u32 as u64) << STATE_HASH_SHIFT;
      let base_idx = (hash as usize) & mask;
      for offset in 0..16 {
         let slot = unsafe { &*slots.add((base_idx + offset) & mask) };
         let word = slot.0.load(Ordering::Relaxed) as usize;
         if word == 0 {
            return ptr::null_mut();
         }
         if (word >> TAG_SHIFT) as u16 == expected_hi || (word & TAG_FLAG) == 0 {
            std::sync::atomic::fence(Ordering::Acquire);
            let p = if (word & TAG_FLAG) != 0 {
               (word & PTR_MASK) as *mut Entry<V>
            } else {
               word as *mut Entry<V>
            };
            let e = unsafe { &*p };
            let state = e.state.load(Ordering::Relaxed);
            if (state & (0xFFFF_FFFF_0000_0000 | STATE_OCCUPIED))
               == (expected_hash | STATE_OCCUPIED)
               && e.key.eq_str(key)
            {
               return p;
            }
         }
      }
      ptr::null_mut()
   }

   #[inline(always)]
   pub(crate) unsafe fn probe_entry_matching_bytes(
      slots: *const TaggedSlot<V>,
      mask: usize,
      hash: u64,
      key: &[u8],
   ) -> *mut Entry<V> {
      let expected_hi = (hash_tag(hash) | (1 << TAG_BITS)) as u16;
      let expected_hash = (hash as u32 as u64) << STATE_HASH_SHIFT;
      let base_idx = (hash as usize) & mask;
      for offset in 0..16 {
         let slot = unsafe { &*slots.add((base_idx + offset) & mask) };
         let word = slot.0.load(Ordering::Relaxed) as usize;
         if word == 0 {
            return ptr::null_mut();
         }
         if (word >> TAG_SHIFT) as u16 == expected_hi || (word & TAG_FLAG) == 0 {
            std::sync::atomic::fence(Ordering::Acquire);
            let p = if (word & TAG_FLAG) != 0 {
               (word & PTR_MASK) as *mut Entry<V>
            } else {
               word as *mut Entry<V>
            };
            let e = unsafe { &*p };
            let state = e.state.load(Ordering::Relaxed);
            if (state & (0xFFFF_FFFF_0000_0000 | STATE_OCCUPIED))
               == (expected_hash | STATE_OCCUPIED)
               && e.key.eq_bytes(key)
            {
               return p;
            }
         }
      }
      ptr::null_mut()
   }
}

unsafe impl<V: Send> Send for SlotTable<V> {}
unsafe impl<V: Send> Sync for SlotTable<V> {}

impl<V> Drop for SlotTable<V> {
   fn drop(&mut self) {
      if self.slots.is_null() {
         return;
      }
      let layout = Layout::array::<TaggedSlot<V>>(self.capacity)
         .and_then(|layout| layout.align_to(64))
         .expect("slot array layout overflow");
      unsafe {
         rust_zmalloc::dealloc_pages(self.slots.cast(), layout, self.paged);
      }
   }
}

pub(crate) unsafe fn drop_raw_table<V>(ptr: *mut u8) {
   let table = ptr.cast::<SlotTable<V>>();
   unsafe {
      std::ptr::drop_in_place(table);
   }
   unsafe {
      rust_zmalloc::dealloc_raw(ptr, Layout::new::<SlotTable<V>>());
   }
}

struct ClearedTable<V>(SlotTable<V>);

impl<V> Drop for ClearedTable<V> {
   fn drop(&mut self) {
      let slots = self.0.slots();
      for (i, slot) in slots.iter().enumerate() {
         if let Some(ahead) = slots.get(i + 16) {
            let p = ahead.load(Ordering::Relaxed);
            if !p.is_null() {
               super::prefetch_line(p);
            }
         }
         let p = slot.load(Ordering::Relaxed);
         if !p.is_null() {
            unsafe { drop_raw_entry::<V>(p.cast()) };
         }
      }
   }
}

pub(crate) unsafe fn reclaim_cleared<V: Send>(retired: Vec<*mut SlotTable<V>>, entries: usize) {
   const ENTRIES_PER_WORKER: usize = 1 << 20;
   let groups = (entries / ENTRIES_PER_WORKER)
      .clamp(1, 4)
      .min(retired.len());
   let workers = if groups > 1 {
      std::thread::available_parallelism().map_or(1, |n| n.get().min(groups))
   } else {
      1
   };
   let batch = retired.len().div_ceil(workers);
   let mut tables = retired.into_iter().map(|ptr| {
      // The epoch has elapsed. Move ownership out of the raw header before releasing it.
      let table = unsafe { ptr.read() };
      unsafe { rust_zmalloc::dealloc_raw(ptr.cast(), Layout::new::<SlotTable<V>>()) };
      ClearedTable(table)
   });
   if workers == 1 {
      tables.for_each(drop);
      return;
   }
   std::thread::scope(|scope| {
      for _ in 1..workers {
         let group: Vec<_> = tables.by_ref().take(batch).collect();
         // Spawn failure drops the group's owned tables on this thread.
         let _ = std::thread::Builder::new().spawn_scoped(scope, move || drop(group));
      }
      tables.for_each(drop);
   });
}

pub(crate) fn alloc_table<V>(table: SlotTable<V>) -> *mut SlotTable<V> {
   let layout = Layout::new::<SlotTable<V>>();
   let ptr = unsafe { rust_zmalloc::alloc_raw(layout) }.cast::<SlotTable<V>>();
   if ptr.is_null() {
      std::alloc::handle_alloc_error(layout);
   }
   unsafe {
      ptr.write(table);
   }
   ptr
}

impl<V> SlotTable<V> {
   pub(crate) fn new(cap: usize) -> Self {
      let cap = cap.next_power_of_two().max(8);
      let layout = Layout::array::<TaggedSlot<V>>(cap)
         .and_then(|layout| layout.align_to(64))
         .expect("slot array layout overflow");
      let (slots, paged) = unsafe { rust_zmalloc::alloc_pages_zeroed(layout) };
      let slots = slots.cast::<TaggedSlot<V>>();
      if slots.is_null() {
         std::alloc::handle_alloc_error(layout);
      }
      SlotTable {
         slots,
         capacity: cap,
         mask: cap - 1,
         threshold: cap * LOAD_NUM / LOAD_DEN,
         paged,
      }
   }

   #[inline(always)]
   pub(crate) unsafe fn slot(&self, i: usize) -> &TaggedSlot<V> {
      unsafe { &*self.slots.add(i) }
   }

   /// Entries in the table that hold a value (tombstones excluded).
   pub(crate) fn occupied(&self) -> usize {
      self
         .slots()
         .iter()
         .filter(|slot| {
            let p = slot.load(Ordering::Acquire);
            !p.is_null() && state_occupied(&unsafe { &*p }.state, Ordering::Acquire)
         })
         .count()
   }

   #[inline(always)]
   pub(crate) fn slots(&self) -> &[TaggedSlot<V>] {
      unsafe { std::slice::from_raw_parts(self.slots, self.capacity) }
   }

   pub(crate) fn capacity(&self) -> usize {
      self.capacity
   }
}

#[repr(C)]
pub(crate) struct ShardFast<V> {
   packed: AtomicUsize,
   marker: std::marker::PhantomData<fn() -> V>,
}

impl<V> ShardFast<V> {
   fn pack(slots: *mut TaggedSlot<V>, mask: usize) -> usize {
      debug_assert_eq!(slots as usize & 63, 0);
      let shift = mask.trailing_ones() as usize;
      assert!(shift < usize::BITS as usize);
      slots as usize | shift
   }

   pub(crate) fn new(slots: *mut TaggedSlot<V>, mask: usize) -> Self {
      Self {
         packed: AtomicUsize::new(Self::pack(slots, mask)),
         marker: std::marker::PhantomData,
      }
   }

   #[inline(always)]
   pub(crate) fn layout(&self) -> (*mut TaggedSlot<V>, usize) {
      let packed = self.packed.load(Ordering::Acquire);
      (
         (packed & !63) as *mut TaggedSlot<V>,
         (1usize << (packed & 63)) - 1,
      )
   }

   pub(crate) fn publish(&self, slots: *mut TaggedSlot<V>, mask: usize) {
      self
         .packed
         .store(Self::pack(slots, mask), Ordering::Release);
   }
}

/// Read-mostly fields first; the three write counters share one 128B line
/// since they mutate together, avoiding extra line transfers per insert.
#[repr(C, align(128))]
pub(crate) struct Shard<V> {
   pub(crate) table: AtomicPtr<SlotTable<V>>,
   pub(crate) slots: AtomicPtr<TaggedSlot<V>>,
   pub(crate) mask: AtomicUsize,
   pub(crate) threshold: AtomicUsize,
   pub(crate) fast: AtomicPtr<ShardFast<V>>,
   pub(crate) snap: std::sync::Arc<crate::snap::SnapCtl<V>>,
   pub(crate) initial_capacity: usize,
   /// The first table grows to at least this many slots; 0 for no minimum.
   pub(crate) first_growth: usize,
   pub(crate) grow_lock: parking_lot::Mutex<()>,
   pub(crate) counters: CachePadded<ShardCounters>,
}

#[derive(Default)]
pub(crate) struct ShardCounters {
   pub(crate) insert_gate: AtomicUsize,
   pub(crate) len: AtomicUsize,
   pub(crate) live: AtomicUsize,
}

impl<V> std::ops::Deref for Shard<V> {
   type Target = ShardCounters;
   #[inline(always)]
   fn deref(&self) -> &ShardCounters {
      &self.counters
   }
}

pub(crate) struct InsertGuard<'a> {
   gate: &'a AtomicUsize,
}

impl Drop for InsertGuard<'_> {
   #[inline(always)]
   fn drop(&mut self) {
      self.gate.fetch_sub(1, Ordering::Release);
   }
}

impl<V: Clone + Send + Sync + 'static> Shard<V> {
   pub(crate) fn new(
      cap: usize,
      first_growth: usize,
      snap: std::sync::Arc<crate::snap::SnapCtl<V>>,
   ) -> Self {
      let t = SlotTable::new(cap);
      let slots = t.slots;
      let mask = t.mask;
      let threshold = t.threshold;
      let table = alloc_table(t);
      Shard {
         table: AtomicPtr::new(table),
         slots: AtomicPtr::new(slots),
         mask: AtomicUsize::new(mask),
         threshold: AtomicUsize::new(threshold),
         fast: AtomicPtr::new(ptr::null_mut()),
         snap,
         initial_capacity: cap,
         first_growth,
         grow_lock: parking_lot::Mutex::new(()),
         counters: CachePadded::new(ShardCounters::default()),
      }
   }

   #[inline(always)]
   pub(crate) fn table(&self) -> &SlotTable<V> {
      unsafe { &*self.table.load(Ordering::Acquire) }
   }

   #[inline(always)]
   fn enter_insert(&self) -> InsertGuard<'_> {
      let mut spins: u32 = 0;
      loop {
         let gate = self.insert_gate.load(Ordering::Relaxed);
         if gate & GROWING != 0 {
            spins += 1;
            // A rehash holds GROWING for the whole rebuild; yield instead of
            // burning the core once the spin window is spent.
            if spins <= 64 {
               std::hint::spin_loop();
            } else {
               std::thread::yield_now();
            }
            continue;
         }
         let val = self.insert_gate.fetch_add(1, Ordering::Acquire);
         if val & GROWING == 0 {
            return InsertGuard {
               gate: &self.insert_gate,
            };
         }
         self.insert_gate.fetch_sub(1, Ordering::Release);
         while self.insert_gate.load(Ordering::Relaxed) & GROWING != 0 {
            spins += 1;
            if spins <= 64 {
               std::hint::spin_loop();
            } else {
               std::thread::yield_now();
            }
         }
      }
   }

   #[inline(always)]
   pub(crate) fn find(&self, key: &str, hash: u64) -> Option<&Entry<V>> {
      let table = self.table();
      let slots = table.slots;
      let mask = table.mask;
      Self::find_fast(slots, mask, key, hash)
   }

   #[inline(always)]
   unsafe fn check_slot_entry<'a>(
      w: usize,
      expected_hi: u16,
      expected_match: u64,
      key: &str,
   ) -> Option<Option<&'a Entry<V>>> {
      let p = if (w >> TAG_SHIFT) as u16 == expected_hi {
         (w & PTR_MASK) as *mut Entry<V>
      } else if w == 0 {
         return Some(None);
      } else if (w & TAG_FLAG) == 0 {
         w as *mut Entry<V>
      } else {
         return None;
      };
      let e = unsafe { &*p };
      let state = e.state.load(Ordering::Relaxed);
      if (state & STATE_HASH_OCCUPIED_MASK) == expected_match && e.key.eq_str(key) {
         Some(Some(e))
      } else {
         None
      }
   }

   pub(crate) fn find_fast<'a>(
      slots: *mut TaggedSlot<V>,
      mask: usize,
      key: &str,
      hash: u64,
   ) -> Option<&'a Entry<V>> {
      let expected_hi = (hash_tag(hash) | (1 << TAG_BITS)) as u16;
      let expected_match = hash_bits(hash) | STATE_OCCUPIED;
      let base_idx = (hash as usize) & mask;
      if base_idx + 16 > mask + 1 {
         return Self::find_slow(key, mask, slots, base_idx, expected_hi, expected_match);
      }
      let base_ptr = unsafe { slots.add(base_idx) };

      for j in 0..16 {
         let w = unsafe { (*base_ptr.add(j)).0.load(Ordering::Acquire) } as usize;
         if let Some(res) = unsafe { Self::check_slot_entry(w, expected_hi, expected_match, key) } {
            return res;
         }
      }

      Self::find_slow(key, mask, slots, base_idx + 16, expected_hi, expected_match)
   }

   /// Bytes-key variant of `find_fast`.
   pub(crate) fn find_fast_bytes<'a>(
      slots: *mut TaggedSlot<V>,
      mask: usize,
      key: &[u8],
      hash: u64,
   ) -> Option<&'a Entry<V>> {
      let expected_hi = (hash_tag(hash) | (1 << TAG_BITS)) as u16;
      let expected_match = hash_bits(hash) | STATE_OCCUPIED;
      let base_idx = (hash as usize) & mask;
      if base_idx + 16 > mask + 1 {
         return Self::find_slow_bytes(key, mask, slots, base_idx, expected_hi, expected_match);
      }
      let base_ptr = unsafe { slots.add(base_idx) };

      for j in 0..16 {
         let w = unsafe { (*base_ptr.add(j)).0.load(Ordering::Acquire) } as usize;
         if let Some(res) =
            unsafe { Self::check_slot_entry_bytes(w, expected_hi, expected_match, key) }
         {
            return res;
         }
      }

      Self::find_slow_bytes(key, mask, slots, base_idx + 16, expected_hi, expected_match)
   }

   #[cold]
   fn find_slow_bytes<'a>(
      key: &[u8],
      mask: usize,
      slots: *mut TaggedSlot<V>,
      start_idx: usize,
      expected_hi: u16,
      expected_match: u64,
   ) -> Option<&'a Entry<V>> {
      let cap = mask + 1;
      let mut i = start_idx & mask;
      let mut probes = 0;
      while probes < cap {
         let w = unsafe { (*slots.add(i)).0.load(Ordering::Acquire) } as usize;
         if let Some(res) =
            unsafe { Self::check_slot_entry_bytes(w, expected_hi, expected_match, key) }
         {
            return res;
         }
         i = (i + 1) & mask;
         probes += 1;
      }
      None
   }

   #[inline(always)]
   unsafe fn check_slot_entry_bytes<'a>(
      w: usize,
      expected_hi: u16,
      expected_match: u64,
      key: &[u8],
   ) -> Option<Option<&'a Entry<V>>> {
      let p = if (w >> TAG_SHIFT) as u16 == expected_hi {
         (w & PTR_MASK) as *mut Entry<V>
      } else if w == 0 {
         return Some(None);
      } else if (w & TAG_FLAG) == 0 {
         w as *mut Entry<V>
      } else {
         return None;
      };
      let e = unsafe { &*p };
      let state = e.state.load(Ordering::Relaxed);
      if (state & STATE_HASH_OCCUPIED_MASK) == expected_match && e.key.eq_bytes(key) {
         Some(Some(e))
      } else {
         None
      }
   }

   #[cold]
   fn find_slow<'a>(
      key: &str,
      mask: usize,
      slots: *mut TaggedSlot<V>,
      start_idx: usize,
      expected_hi: u16,
      expected_match: u64,
   ) -> Option<&'a Entry<V>> {
      let cap = mask + 1;
      let mut i = start_idx & mask;
      let mut probes = 0;
      while probes < cap {
         let w = unsafe { (*slots.add(i)).0.load(Ordering::Acquire) } as usize;
         if let Some(res) = unsafe { Self::check_slot_entry(w, expected_hi, expected_match, key) } {
            return res;
         }
         i = (i + 1) & mask;
         probes += 1;
      }
      None
   }

   #[inline(always)]
   pub(crate) fn get_pinned_fast(
      slots: *mut TaggedSlot<V>,
      mask: usize,
      key: &str,
      hash: u64,
   ) -> Option<V> {
      let expected_hi = (hash_tag(hash) | (1 << TAG_BITS)) as u16;
      let expected_match = hash_bits(hash) | STATE_OCCUPIED;
      let base_idx = (hash as usize) & mask;
      if base_idx + 16 > mask + 1 {
         return Self::get_pinned_slow(key, mask, slots, base_idx, expected_hi, expected_match);
      }
      let base_ptr = unsafe { slots.add(base_idx) };

      let w0 = unsafe { (*base_ptr).0.load(Ordering::Acquire) } as usize;
      if (w0 >> TAG_SHIFT) as u16 == expected_hi {
         let p = (w0 & PTR_MASK) as *mut Entry<V>;
         let e = unsafe { &*p };
         if (e.state.load(Ordering::Relaxed) & STATE_HASH_OCCUPIED_MASK) == expected_match
            && e.key.eq_str(key)
         {
            return e.read().map(|value| value.clone());
         }
      } else if w0 == 0 {
         return None;
      } else if (w0 & TAG_FLAG) == 0 {
         let p = w0 as *mut Entry<V>;
         let e = unsafe { &*p };
         if (e.state.load(Ordering::Relaxed) & STATE_HASH_OCCUPIED_MASK) == expected_match
            && e.key.eq_str(key)
         {
            return e.read().map(|value| value.clone());
         }
      }

      let w1 = unsafe { (*base_ptr.add(1)).0.load(Ordering::Acquire) } as usize;
      if (w1 >> TAG_SHIFT) as u16 == expected_hi {
         let p = (w1 & PTR_MASK) as *mut Entry<V>;
         let e = unsafe { &*p };
         if (e.state.load(Ordering::Relaxed) & STATE_HASH_OCCUPIED_MASK) == expected_match
            && e.key.eq_str(key)
         {
            return e.read().map(|value| value.clone());
         }
      } else if w1 == 0 {
         return None;
      } else if (w1 & TAG_FLAG) == 0 {
         let p = w1 as *mut Entry<V>;
         let e = unsafe { &*p };
         if (e.state.load(Ordering::Relaxed) & STATE_HASH_OCCUPIED_MASK) == expected_match
            && e.key.eq_str(key)
         {
            return e.read().map(|value| value.clone());
         }
      }

      let w2 = unsafe { (*base_ptr.add(2)).0.load(Ordering::Acquire) } as usize;
      if (w2 >> TAG_SHIFT) as u16 == expected_hi {
         let p = (w2 & PTR_MASK) as *mut Entry<V>;
         let e = unsafe { &*p };
         if (e.state.load(Ordering::Relaxed) & STATE_HASH_OCCUPIED_MASK) == expected_match
            && e.key.eq_str(key)
         {
            return e.read().map(|value| value.clone());
         }
      } else if w2 == 0 {
         return None;
      } else if (w2 & TAG_FLAG) == 0 {
         let p = w2 as *mut Entry<V>;
         let e = unsafe { &*p };
         if (e.state.load(Ordering::Relaxed) & STATE_HASH_OCCUPIED_MASK) == expected_match
            && e.key.eq_str(key)
         {
            return e.read().map(|value| value.clone());
         }
      }

      let w3 = unsafe { (*base_ptr.add(3)).0.load(Ordering::Acquire) } as usize;
      if (w3 >> TAG_SHIFT) as u16 == expected_hi {
         let p = (w3 & PTR_MASK) as *mut Entry<V>;
         let e = unsafe { &*p };
         if (e.state.load(Ordering::Relaxed) & STATE_HASH_OCCUPIED_MASK) == expected_match
            && e.key.eq_str(key)
         {
            return e.read().map(|value| value.clone());
         }
      } else if w3 == 0 {
         return None;
      } else if (w3 & TAG_FLAG) == 0 {
         let p = w3 as *mut Entry<V>;
         let e = unsafe { &*p };
         if (e.state.load(Ordering::Relaxed) & STATE_HASH_OCCUPIED_MASK) == expected_match
            && e.key.eq_str(key)
         {
            return e.read().map(|value| value.clone());
         }
      }

      for j in 4..16 {
         let w = unsafe { (*base_ptr.add(j)).0.load(Ordering::Acquire) } as usize;
         if (w >> TAG_SHIFT) as u16 == expected_hi {
            let p = (w & PTR_MASK) as *mut Entry<V>;
            let e = unsafe { &*p };
            if (e.state.load(Ordering::Relaxed) & STATE_HASH_OCCUPIED_MASK) == expected_match
               && e.key.eq_str(key)
            {
               return e.read().map(|value| value.clone());
            }
         } else if w == 0 {
            return None;
         } else if (w & TAG_FLAG) == 0 {
            let p = w as *mut Entry<V>;
            let e = unsafe { &*p };
            if (e.state.load(Ordering::Relaxed) & STATE_HASH_OCCUPIED_MASK) == expected_match
               && e.key.eq_str(key)
            {
               return e.read().map(|value| value.clone());
            }
         }
      }

      Self::get_pinned_slow(key, mask, slots, base_idx + 16, expected_hi, expected_match)
   }

   #[cold]
   fn get_pinned_slow(
      key: &str,
      mask: usize,
      slots: *mut TaggedSlot<V>,
      start_idx: usize,
      expected_hi: u16,
      expected_match: u64,
   ) -> Option<V> {
      let cap = mask + 1;
      let mut i = start_idx & mask;
      let mut probes = 0;
      while probes < cap {
         let w = unsafe { (*slots.add(i)).0.load(Ordering::Acquire) } as usize;
         if (w >> TAG_SHIFT) as u16 == expected_hi {
            let p = (w & PTR_MASK) as *mut Entry<V>;
            let e = unsafe { &*p };
            if (e.state.load(Ordering::Relaxed) & STATE_HASH_OCCUPIED_MASK) == expected_match
               && e.key.eq_str(key)
            {
               return e.read().map(|value| value.clone());
            }
         } else if w == 0 {
            return None;
         } else if (w & TAG_FLAG) == 0 {
            let p = w as *mut Entry<V>;
            let e = unsafe { &*p };
            if (e.state.load(Ordering::Relaxed) & STATE_HASH_OCCUPIED_MASK) == expected_match
               && e.key.eq_str(key)
            {
               return e.read().map(|value| value.clone());
            }
         }
         i = (i + 1) & mask;
         probes += 1;
      }
      None
   }

   #[inline(always)]
   pub(crate) fn insert_or_update_slot_fast(
      &self,
      hash: u64,
      key: &str,
      value: V,
      _pin: &ebr::Guard,
   ) -> InsertFastResult<V> {
      if self.insert_gate.load(Ordering::Relaxed) & GROWING != 0 {
         return InsertFastResult::Fallback(value);
      }
      let table_ptr = self.table.load(Ordering::Acquire);
      let table = unsafe { &*table_ptr };
      let base = (hash as usize) & table.mask;
      let expected_hi = (hash_tag(hash) | (1 << TAG_BITS)) as u16;
      for offset in 0..16 {
         let slot = unsafe { table.slot((base + offset) & table.mask) };
         let word = slot.0.load(Ordering::Relaxed) as usize;
         if word == 0 {
            let insert_guard = self.enter_insert();
            if self.table.load(Ordering::Acquire) != table_ptr
               || self.len.load(Ordering::Relaxed) >= table.threshold
            {
               return InsertFastResult::Fallback(value);
            }
            let entry = alloc_entry(
               CompactKey::from_str(key),
               self.snap.fresh_state() | hash_bits(hash),
               value,
            );
            if slot.claim(entry, hash) {
               let new_len = self.len.fetch_add(1, Ordering::Relaxed) + 1;
               drop(insert_guard);
               if new_len >= table.threshold {
                  self.grow();
               }
               return InsertFastResult::Inserted;
            }
            let value = unsafe { (*(*entry).value.get()).assume_init_read() };
            unsafe {
               state_set_occupied(&(*entry).state, false, Ordering::Relaxed);
               drop_raw_entry::<V>(entry.cast());
            }
            return InsertFastResult::Fallback(value);
         }
         if (word >> TAG_SHIFT) as u16 == expected_hi || (word & TAG_FLAG) == 0 {
            std::sync::atomic::fence(Ordering::Acquire);
            let p = if (word & TAG_FLAG) != 0 {
               (word & PTR_MASK) as *mut Entry<V>
            } else {
               word as *mut Entry<V>
            };
            let entry = unsafe { &*p };
            let state = entry.state.load(Ordering::Relaxed);
            if stored_hash(state) != hash as u32 as u64 || !entry.key.eq_str(key) {
               continue;
            }
            let mut current_state = state;
            let mut backoff = 1u32;
            for _ in 0..256 {
               while current_state & STATE_LOCK != 0 {
                  for _ in 0..backoff {
                     std::hint::spin_loop();
                  }
                  if backoff < 64 {
                     backoff <<= 1;
                  }
                  current_state = entry.state.load(Ordering::Relaxed);
               }
               if current_state & STATE_OCCUPIED == 0 {
                  break;
               }
               let locked = bump_seq(current_state) | STATE_LOCK;
               match entry.state.compare_exchange_weak(
                  current_state,
                  locked,
                  Ordering::Acquire,
                  Ordering::Relaxed,
               ) {
                  Ok(_) => {
                     // Optimistic readers must see the lock before any new byte.
                     std::sync::atomic::fence(Ordering::Release);
                     self.snap.before_write(entry);
                     unsafe { (*entry.value.get()).assume_init_drop() };
                     unsafe { (*entry.value.get()).write(value) };
                     unlock_write(&entry.state, locked, true);
                     return InsertFastResult::Updated;
                  }
                  Err(observed) => {
                     current_state = observed;
                     for _ in 0..backoff {
                        std::hint::spin_loop();
                     }
                     if backoff < 64 {
                        backoff <<= 1;
                     }
                  }
               }
            }
            return InsertFastResult::Fallback(value);
         }
      }
      InsertFastResult::Fallback(value)
   }

   /// Bytes-key variant of `insert_or_update_slot_fast`, building `V` lazily.
   #[inline(always)]
   pub(crate) fn insert_or_update_slot_fast_bytes_with<F: FnOnce() -> V>(
      &self,
      hash: u64,
      key: &[u8],
      make_value: F,
      _pin: &ebr::Guard,
   ) -> Option<bool> {
      if self.insert_gate.load(Ordering::Relaxed) & GROWING != 0 {
         return None;
      }
      let table_ptr = self.table.load(Ordering::Acquire);
      let table = unsafe { &*table_ptr };
      let base = (hash as usize) & table.mask;
      let expected_hi = (hash_tag(hash) | (1 << TAG_BITS)) as u16;
      for offset in 0..16 {
         let slot = unsafe { table.slot((base + offset) & table.mask) };
         let word = slot.0.load(Ordering::Relaxed) as usize;
         if word == 0 {
            let insert_guard = self.enter_insert();
            if self.table.load(Ordering::Acquire) != table_ptr
               || self.len.load(Ordering::Relaxed) >= table.threshold
            {
               return None;
            }
            let entry = alloc_entry_with(
               CompactKey::from_bytes(key),
               self.snap.fresh_state() | hash_bits(hash),
               make_value,
            );
            if slot.claim(entry, hash) {
               let new_len = self.len.fetch_add(1, Ordering::Relaxed) + 1;
               drop(insert_guard);
               if new_len >= table.threshold {
                  self.grow();
               }
               return Some(true);
            }
            unsafe {
               state_set_occupied(&(*entry).state, false, Ordering::Relaxed);
               drop_raw_entry::<V>(entry.cast());
            }
            return None;
         }
         if (word >> TAG_SHIFT) as u16 == expected_hi || (word & TAG_FLAG) == 0 {
            std::sync::atomic::fence(Ordering::Acquire);
            let p = if (word & TAG_FLAG) != 0 {
               (word & PTR_MASK) as *mut Entry<V>
            } else {
               word as *mut Entry<V>
            };
            let entry = unsafe { &*p };
            let state = entry.state.load(Ordering::Relaxed);
            if stored_hash(state) != hash as u32 as u64 || !entry.key.eq_bytes(key) {
               continue;
            }
            let mut current_state = state;
            let mut backoff = 1u32;
            for _ in 0..256 {
               while current_state & STATE_LOCK != 0 {
                  for _ in 0..backoff {
                     std::hint::spin_loop();
                  }
                  if backoff < 64 {
                     backoff <<= 1;
                  }
                  current_state = entry.state.load(Ordering::Relaxed);
               }
               if current_state & STATE_OCCUPIED == 0 {
                  break;
               }
               let locked = bump_seq(current_state) | STATE_LOCK;
               match entry.state.compare_exchange_weak(
                  current_state,
                  locked,
                  Ordering::Acquire,
                  Ordering::Relaxed,
               ) {
                  Ok(_) => {
                     // Optimistic readers must see the lock before any new byte.
                     std::sync::atomic::fence(Ordering::Release);
                     self.snap.before_write(entry);
                     unsafe { (*entry.value.get()).assume_init_drop() };
                     unsafe { (*entry.value.get()).write(make_value()) };
                     unlock_write(&entry.state, locked, true);
                     return Some(false);
                  }
                  Err(observed) => {
                     current_state = observed;
                     for _ in 0..backoff {
                        std::hint::spin_loop();
                     }
                     if backoff < 64 {
                        backoff <<= 1;
                     }
                  }
               }
            }
            return None;
         }
      }
      None
   }

   /// Single-pass lookup-or-insert: returns existing entry or claims empty slot.
   #[inline(always)]
   pub(crate) fn probe_or_insert<F>(&self, hash: u64, key: &str, make_value: F) -> FastSet<V>
   where
      F: FnOnce() -> V,
   {
      self.probe_or_insert_bytes(hash, key.as_bytes(), make_value)
   }

   /// Bytes-key variant of `probe_or_insert`.
   #[inline(always)]
   pub(crate) fn probe_or_insert_bytes<F>(&self, hash: u64, key: &[u8], make_value: F) -> FastSet<V>
   where
      F: FnOnce() -> V,
   {
      let table_ptr = self.table.load(Ordering::Acquire);
      let t = unsafe { &*table_ptr };
      let base_idx = (hash as usize) & t.mask;
      let expected_hi = (hash_tag(hash) | (1 << TAG_BITS)) as u16;
      let mut vacant = None;
      for offset in 0..16.min(t.capacity) {
         let idx = (base_idx + offset) & t.mask;
         let word = unsafe { t.slot(idx) }.0.load(Ordering::Acquire) as usize;
         if word == 0 {
            vacant = Some(idx);
            break;
         }
         if word & TAG_FLAG != 0 && (word >> TAG_SHIFT) as u16 != expected_hi {
            continue;
         }
         let ptr = TaggedSlot::<V>::decode(word);
         let entry = unsafe { &*ptr };
         let state = entry.state.load(Ordering::Relaxed);
         if stored_hash(state) == hash as u32 as u64 && entry.key.eq_bytes(key) {
            return if state & STATE_OCCUPIED != 0 {
               FastSet::Existing(ptr)
            } else {
               FastSet::Retry
            };
         }
      }
      let Some(vacant) = vacant else {
         return FastSet::Retry;
      };

      let insert_guard = self.enter_insert();
      if self.table.load(Ordering::Acquire) != table_ptr {
         drop(insert_guard);
         return FastSet::Retry;
      }
      if self.len.load(Ordering::Relaxed) >= t.threshold {
         drop(insert_guard);
         self.grow();
         return FastSet::Retry;
      }

      let entry = alloc_entry(
         CompactKey::from_bytes(key),
         self.snap.fresh_state() | hash_bits(hash),
         make_value(),
      );
      let slot = unsafe { t.slot(vacant) };
      if slot.claim(entry, hash) {
         let new_len = self.len.fetch_add(1, Ordering::Relaxed) + 1;
         drop(insert_guard);
         if new_len >= t.threshold {
            self.grow();
         }
         return FastSet::Inserted;
      }
      unsafe { drop_raw_entry::<V>(entry.cast()) };
      drop(insert_guard);
      FastSet::Retry
   }

   pub(crate) fn set_key<F>(&self, key: &str, hash: u64, value: V, key_owned: F) -> bool
   where
      F: FnOnce() -> CompactKey,
   {
      self.set_key_with_overwrite(key, hash, value, true, key_owned)
   }

   pub(crate) fn set_key_with_overwrite<F>(
      &self,
      key: &str,
      hash: u64,
      value: V,
      overwrite: bool,
      key_owned: F,
   ) -> bool
   where
      F: FnOnce() -> CompactKey,
   {
      let expected_tag = TAG_FLAG | (hash_tag(hash) << TAG_SHIFT);
      let expected_hash = hash as u32 as u64;
      let mut value = Some(value);
      let mut key_owned = Some(key_owned);
      let mut compact_key: Option<CompactKey> = None;

      loop {
         let insert_guard = self.enter_insert();
         let t = self.table();
         if self.len.load(Ordering::Relaxed) >= t.threshold {
            drop(insert_guard);
            self.grow();
            continue;
         }

         let mut i = (hash as usize) & t.mask;
         let mut entry: *mut Entry<V> = ptr::null_mut();
         let mut probes = 0usize;

         loop {
            if probes >= t.capacity {
               if !entry.is_null() {
                  let owned_key = unsafe { std::ptr::read(&(*entry).key) };
                  let extracted_val = unsafe { (*(*entry).value.get()).assume_init_read() };
                  unsafe {
                     rust_zmalloc::dealloc_raw(entry.cast(), std::alloc::Layout::new::<Entry<V>>());
                  }
                  compact_key = Some(owned_key);
                  value = Some(extracted_val);
               }
               drop(insert_guard);
               // Rebuild at current capacity to reclaim tombstones.
               self.rehash(t);
               break;
            }
            probes += 1;

            let slot = unsafe { t.slot(i) };
            let word = slot.0.load(Ordering::Acquire) as usize;

            if word == 0 {
               if entry.is_null() {
                  let owned_key = match compact_key.take() {
                     Some(k) => k,
                     None => (key_owned.take().expect("key_owned called once"))(),
                  };
                  let val = value.take().expect("value taken once");
                  entry = alloc_entry(owned_key, self.snap.fresh_state() | hash_bits(hash), val);
               }

               if slot.claim(entry, hash) {
                  let new_len = self.len.fetch_add(1, Ordering::Relaxed) + 1;
                  drop(insert_guard);
                  if new_len >= t.threshold {
                     self.grow();
                  }
                  return true;
               }
               continue;
            }

            let is_match = if (word & RESERVED_MASK) == expected_tag {
               let p = (word & PTR_MASK) as *mut Entry<V>;
               let e = unsafe { &*p };
               if stored_hash(e.state.load(Ordering::Relaxed)) == expected_hash && e.key.eq_str(key)
               {
                  Some(e)
               } else {
                  None
               }
            } else if word & TAG_FLAG == 0 {
               let p = word as *mut Entry<V>;
               let e = unsafe { &*p };
               if stored_hash(e.state.load(Ordering::Relaxed)) == expected_hash && e.key.eq_str(key)
               {
                  Some(e)
               } else {
                  None
               }
            } else {
               None
            };

            if let Some(e) = is_match {
               let val = if !entry.is_null() {
                  let extracted_val = unsafe { (*(*entry).value.get()).assume_init_read() };
                  unsafe {
                     state_set_occupied(&(*entry).state, false, Ordering::Relaxed);
                     drop_raw_entry::<V>(entry.cast());
                  }
                  extracted_val
               } else {
                  value.take().expect("value taken once")
               };
               state_lock(&e.state);
               let was_occupied = state_occupied(&e.state, Ordering::Relaxed);
               if !overwrite && was_occupied {
                  state_unlock(&e.state);
                  drop(insert_guard);
                  return false;
               }
               self.snap.before_write(e);
               write_begin(&e.state);
               if was_occupied {
                  unsafe { (*e.value.get()).assume_init_drop() };
               }
               unsafe { (*e.value.get()).write(val) };
               write_end(&e.state, true);
               drop(insert_guard);

               if !was_occupied {
                  return true;
               }
               return false;
            }

            i = (i + 1) & t.mask;
         }
      }
   }

   /// Bytes-key variant of `set_key_with_overwrite`.
   pub(crate) fn set_key_with_overwrite_bytes(
      &self,
      key: &[u8],
      hash: u64,
      value: V,
      overwrite: bool,
   ) -> bool {
      let expected_tag = TAG_FLAG | (hash_tag(hash) << TAG_SHIFT);
      let expected_hash = hash as u32 as u64;
      let mut value = Some(value);

      loop {
         let insert_guard = self.enter_insert();
         let t = self.table();
         if self.len.load(Ordering::Relaxed) >= t.threshold {
            drop(insert_guard);
            self.grow();
            continue;
         }

         let mut i = (hash as usize) & t.mask;
         let mut entry: *mut Entry<V> = ptr::null_mut();
         let mut probes = 0usize;

         loop {
            if probes >= t.capacity {
               if !entry.is_null() {
                  let owned_key = unsafe { std::ptr::read(&(*entry).key) };
                  let extracted_val = unsafe { (*(*entry).value.get()).assume_init_read() };
                  unsafe {
                     rust_zmalloc::dealloc_raw(entry.cast(), std::alloc::Layout::new::<Entry<V>>());
                  }
                  value = Some(extracted_val);
                  let _ = owned_key;
               }
               drop(insert_guard);
               self.rehash(t);
               break;
            }
            probes += 1;

            let slot = unsafe { t.slot(i) };
            let word = slot.0.load(Ordering::Acquire) as usize;

            if word == 0 {
               if entry.is_null() {
                  let val = value.take().expect("value taken once");
                  entry = alloc_entry(
                     CompactKey::from_bytes(key),
                     self.snap.fresh_state() | hash_bits(hash),
                     val,
                  );
               }

               if slot.claim(entry, hash) {
                  let new_len = self.len.fetch_add(1, Ordering::Relaxed) + 1;
                  drop(insert_guard);
                  if new_len >= t.threshold {
                     self.grow();
                  }
                  return true;
               }
               continue;
            }

            let is_match = if (word & RESERVED_MASK) == expected_tag {
               let p = (word & PTR_MASK) as *mut Entry<V>;
               let e = unsafe { &*p };
               if stored_hash(e.state.load(Ordering::Relaxed)) == expected_hash
                  && e.key.eq_bytes(key)
               {
                  Some(e)
               } else {
                  None
               }
            } else if word & TAG_FLAG == 0 {
               let p = word as *mut Entry<V>;
               let e = unsafe { &*p };
               if stored_hash(e.state.load(Ordering::Relaxed)) == expected_hash
                  && e.key.eq_bytes(key)
               {
                  Some(e)
               } else {
                  None
               }
            } else {
               None
            };

            if let Some(e) = is_match {
               let val = if !entry.is_null() {
                  let extracted_val = unsafe { (*(*entry).value.get()).assume_init_read() };
                  unsafe {
                     state_set_occupied(&(*entry).state, false, Ordering::Relaxed);
                     drop_raw_entry::<V>(entry.cast());
                  }
                  extracted_val
               } else {
                  value.take().expect("value taken once")
               };
               state_lock(&e.state);
               let was_occupied = state_occupied(&e.state, Ordering::Relaxed);
               if !overwrite && was_occupied {
                  state_unlock(&e.state);
                  drop(insert_guard);
                  return false;
               }
               self.snap.before_write(e);
               write_begin(&e.state);
               if was_occupied {
                  unsafe { (*e.value.get()).assume_init_drop() };
               }
               unsafe { (*e.value.get()).write(val) };
               write_end(&e.state, true);
               drop(insert_guard);

               if !was_occupied {
                  return true;
               }
               return false;
            }

            i = (i + 1) & t.mask;
         }
      }
   }

   pub(crate) fn set_compact_key(
      &self,
      key: CompactKey,
      hash: u64,
      value: V,
      overwrite: bool,
   ) -> bool {
      let expected_tag = TAG_FLAG | (hash_tag(hash) << TAG_SHIFT);
      let expected_hash = hash as u32 as u64;
      let mut value = Some(value);
      let mut key = Some(key);

      loop {
         let insert_guard = self.enter_insert();
         let t = self.table();
         if self.len.load(Ordering::Relaxed) >= t.threshold {
            drop(insert_guard);
            self.grow();
            continue;
         }

         let mut i = (hash as usize) & t.mask;
         let mut entry: *mut Entry<V> = ptr::null_mut();
         let mut probes = 0usize;

         loop {
            if probes >= t.capacity {
               if !entry.is_null() {
                  let owned_key = unsafe { std::ptr::read(&(*entry).key) };
                  let extracted_val = unsafe { (*(*entry).value.get()).assume_init_read() };
                  unsafe {
                     rust_zmalloc::dealloc_raw(entry.cast(), std::alloc::Layout::new::<Entry<V>>());
                  }
                  key = Some(owned_key);
                  value = Some(extracted_val);
               }
               drop(insert_guard);
               // Rebuild at current capacity to reclaim tombstones.
               self.rehash(t);
               break;
            }
            probes += 1;

            let slot = unsafe { t.slot(i) };
            let word = slot.0.load(Ordering::Acquire) as usize;

            if word == 0 {
               if entry.is_null() {
                  let owned_key = key.take().expect("key taken once");
                  let val = value.take().expect("value taken once");
                  entry = alloc_entry(owned_key, self.snap.fresh_state() | hash_bits(hash), val);
               }

               if slot.claim(entry, hash) {
                  let new_len = self.len.fetch_add(1, Ordering::Relaxed) + 1;
                  drop(insert_guard);
                  if new_len >= t.threshold {
                     self.grow();
                  }
                  return true;
               }
               continue;
            }

            let is_match = if (word & RESERVED_MASK) == expected_tag {
               let p = (word & PTR_MASK) as *mut Entry<V>;
               let e = unsafe { &*p };
               let key_str = match &key {
                  Some(k) => k.as_str(),
                  None => unsafe { (*entry).key.as_str() },
               };
               if stored_hash(e.state.load(Ordering::Relaxed)) == expected_hash
                  && e.key.eq_str(key_str)
               {
                  Some(e)
               } else {
                  None
               }
            } else if word & TAG_FLAG == 0 {
               let p = word as *mut Entry<V>;
               let e = unsafe { &*p };
               let key_str = match &key {
                  Some(k) => k.as_str(),
                  None => unsafe { (*entry).key.as_str() },
               };
               if stored_hash(e.state.load(Ordering::Relaxed)) == expected_hash
                  && e.key.eq_str(key_str)
               {
                  Some(e)
               } else {
                  None
               }
            } else {
               None
            };

            if let Some(e) = is_match {
               let val = if !entry.is_null() {
                  let extracted_val = unsafe { (*(*entry).value.get()).assume_init_read() };
                  unsafe {
                     state_set_occupied(&(*entry).state, false, Ordering::Relaxed);
                     drop_raw_entry::<V>(entry.cast());
                  }
                  extracted_val
               } else {
                  value.take().expect("value taken once")
               };
               state_lock(&e.state);
               let was_occupied = state_occupied(&e.state, Ordering::Relaxed);
               if !overwrite && was_occupied {
                  state_unlock(&e.state);
                  drop(insert_guard);
                  return false;
               }
               self.snap.before_write(e);
               write_begin(&e.state);
               if was_occupied {
                  unsafe { (*e.value.get()).assume_init_drop() };
               }
               unsafe { (*e.value.get()).write(val) };
               write_end(&e.state, true);
               drop(insert_guard);

               if !was_occupied {
                  return true;
               }
               return false;
            }

            i = (i + 1) & t.mask;
         }
      }
   }

   #[inline(always)]
   pub(crate) fn insert_hashed(&self, key: String, value: V, hash: u64) -> bool {
      self.insert_hashed_key(CompactKey::from_string(key), value, hash)
   }

   pub(crate) fn insert_hashed_key(&self, key: CompactKey, value: V, hash: u64) -> bool {
      let _guard = ebr::pin();
      self.set_compact_key(key, hash, value, true)
   }

   /// Adds an absent key with its entry lock held, so readers wait for the
   /// caller to publish it. Never waits, never replaces a live value and never
   /// grows the table: `None` changed nothing. The flag asks for `grow` once
   /// every lock is released.
   pub(crate) fn insert_locked(
      &self,
      hash: u64,
      key: &[u8],
      value: V,
   ) -> Option<(*mut Entry<V>, u64, bool)> {
      let gate = self.insert_gate.fetch_add(1, Ordering::Acquire);
      let _insert = InsertGuard {
         gate: &self.insert_gate,
      };
      let t = self.table();
      if gate & GROWING != 0 || self.len.load(Ordering::Relaxed) >= t.threshold {
         return None;
      }
      let expected_hi = (hash_tag(hash) | (1 << TAG_BITS)) as u16;
      for offset in 0..64.min(t.capacity) {
         let slot = unsafe { t.slot((hash as usize).wrapping_add(offset) & t.mask) };
         let word = slot.0.load(Ordering::Acquire) as usize;
         if word == 0 {
            let locked = self.snap.fresh_state() | hash_bits(hash) | STATE_LOCK;
            let entry = alloc_entry(CompactKey::from_bytes(key), locked, value);
            if !slot.claim(entry, hash) {
               unsafe { drop_raw_entry::<V>(entry.cast()) };
               return None;
            }
            let len = self.len.fetch_add(1, Ordering::Relaxed) + 1;
            return Some((entry, locked, len >= t.threshold));
         }
         if word & TAG_FLAG != 0 && (word >> TAG_SHIFT) as u16 != expected_hi {
            continue;
         }
         let p = TaggedSlot::<V>::decode(word);
         let entry = unsafe { &*p };
         let state = entry.state.load(Ordering::Relaxed);
         if stored_hash(state) != hash as u32 as u64 || !entry.key.eq_bytes(key) {
            continue;
         }
         if state & (STATE_OCCUPIED | STATE_LOCK) != 0
            || entry
               .state
               .compare_exchange(
                  state,
                  bump_seq(state) | STATE_LOCK,
                  Ordering::Acquire,
                  Ordering::Relaxed,
               )
               .is_err()
         {
            return None;
         }
         std::sync::atomic::fence(Ordering::Release);
         self.snap.before_write(entry);
         unsafe { (*entry.value.get()).write(value) };
         let locked = entry.state.load(Ordering::Relaxed) | STATE_OCCUPIED;
         entry.state.store(locked, Ordering::Release);
         return Some((p, locked, false));
      }
      None
   }

   pub(crate) fn grow(&self) {
      let _lock = self.grow_lock.lock();

      let cur_table = self.table();
      if self.len.load(Ordering::Relaxed) < cur_table.threshold {
         return;
      }

      self.insert_gate.fetch_or(GROWING, Ordering::AcqRel);
      let mut spins: u32 = 0;
      while (self.insert_gate.load(Ordering::Acquire) & !GROWING) != 0 {
         spins += 1;
         if spins <= 64 {
            std::hint::spin_loop();
         } else {
            std::thread::yield_now();
         }
      }
      if self.len.load(Ordering::Relaxed) >= self.table().threshold {
         let old_ptr = self.table.load(Ordering::Acquire);
         let old_table = unsafe { &*old_ptr };
         let old_cap = old_table.capacity();
         let mut live = self.live.load(Ordering::Relaxed);
         if live < old_table.threshold {
            // `live` lags inserts that claimed a slot but have not counted
            // themselves yet; their thread may be waiting on this lock. Trusting
            // it here rebuilt a full table at the same size over and over (one
            // shard did 61,155 rebuilds and the heap reached 4 GiB). The gate is
            // drained, so the occupied count is exact.
            live = live.max(old_table.occupied());
         }
         let mut new_cap = (old_cap * 2).max(capacity_for(live));
         if live < old_table.threshold {
            new_cap = old_cap;
         } else if old_cap <= INITIAL_SHARD_CAPACITY * 4 {
            // Early growth skips a step, up to and including 32,768 slots. Doubling
            // at 32,768 (2026-12-06, 10 M-key insert) was 31% slower and peaked
            // 134 MiB higher from the extra rebuild and the retired table it keeps.
            new_cap = old_cap * 4;
         }
         if new_cap > old_cap && old_cap == self.initial_capacity {
            new_cap = new_cap.max(self.first_growth);
         }
         self.rebuild_to(old_ptr, new_cap);
      }
      self.insert_gate.fetch_and(!GROWING, Ordering::Release);
   }

   /// Rebuild at current capacity when table is full of tombstones.
   fn rehash(&self, observed: &SlotTable<V>) {
      let observed = observed as *const SlotTable<V>;
      let _lock = self.grow_lock.lock();
      if !std::ptr::eq(self.table.load(Ordering::Acquire), observed) {
         return;
      }
      self.insert_gate.fetch_or(GROWING, Ordering::AcqRel);
      let mut spins: u32 = 0;
      while (self.insert_gate.load(Ordering::Acquire) & !GROWING) != 0 {
         spins += 1;
         if spins <= 64 {
            std::hint::spin_loop();
         } else {
            std::thread::yield_now();
         }
      }
      if std::ptr::eq(self.table.load(Ordering::Acquire), observed) {
         let old_ptr = self.table.load(Ordering::Acquire);
         let old_table = unsafe { &*old_ptr };
         let live = self.live.load(Ordering::Relaxed);
         let new_cap = capacity_for(live).max(old_table.capacity());
         self.rebuild_to(old_ptr, new_cap);
      }
      self.insert_gate.fetch_and(!GROWING, Ordering::Release);
   }

   /// Migrate occupied entries to new table and retire old table.
   pub(crate) fn rebuild_to(&self, old_ptr: *mut SlotTable<V>, new_cap: usize) {
      let old_table = unsafe { &*old_ptr };
      let new_table = SlotTable::<V>::new(new_cap);
      let mut live_count = 0usize;
      let mut retired = Vec::new();
      let old_slots = old_table.slots;
      let old_cap = old_table.capacity;
      let new_slots = new_table.slots;
      let new_mask = new_table.mask;

      const PREFETCH_AHEAD: usize = 16;
      for idx in 0..old_cap {
         if idx + PREFETCH_AHEAD < old_cap {
            let next_word = unsafe {
               (*old_slots.add(idx + PREFETCH_AHEAD))
                  .0
                  .load(Ordering::Acquire)
            } as usize;
            if next_word != 0 {
               let next_p = TaggedSlot::<V>::decode(next_word);
               #[cfg(target_arch = "x86_64")]
               unsafe {
                  std::arch::x86_64::_mm_prefetch(
                     next_p as *const i8,
                     std::arch::x86_64::_MM_HINT_T0,
                  );
               }
            }
         }

         let slot = unsafe { &*old_slots.add(idx) };
         let word = slot.0.load(Ordering::Acquire) as usize;
         if word == 0 {
            continue;
         }
         let p = TaggedSlot::<V>::decode(word);
         let e = unsafe { &*p };
         let state = e.state.load(Ordering::Relaxed);
         if (state & STATE_OCCUPIED) == 0 {
            retired.push(p);
            continue;
         }

         live_count += 1;
         let h = stored_hash(state);
         let encoded = TaggedSlot::<V>::encode(p, h);
         let mut i = (h as usize) & new_mask;
         loop {
            let target_slot = unsafe { &*new_slots.add(i) };
            if target_slot.0.load(Ordering::Acquire).is_null() {
               target_slot.0.store(encoded, Ordering::Relaxed);
               break;
            }
            i = (i + 1) & new_mask;
         }
      }

      self.len.store(live_count, Ordering::Relaxed);

      let new_slots = new_table.slots;
      let new_mask = new_table.mask;
      let new_threshold = new_table.threshold;
      let new_ptr = alloc_table(new_table);
      self.slots.store(new_slots, Ordering::Release);
      self.mask.store(new_mask, Ordering::Release);
      self.threshold.store(new_threshold, Ordering::Release);
      let fast_ptr = self.fast.load(Ordering::Relaxed);
      if !fast_ptr.is_null() {
         unsafe {
            (*fast_ptr).publish(new_slots, new_mask);
         }
      }
      self.table.store(new_ptr, Ordering::Release);
      unsafe {
         ebr::retire_with(move || {
            for entry in retired {
               drop_raw_entry::<V>(entry.cast());
            }
            drop_raw_table::<V>(old_ptr.cast());
         });
      }
   }
}

impl<V> Drop for Shard<V> {
   fn drop(&mut self) {
      let t_ptr = self.table.load(Ordering::Relaxed);
      if !t_ptr.is_null() {
         let t = unsafe { &*t_ptr };
         for slot in t.slots().iter() {
            let p = slot.load(Ordering::Relaxed);
            if !p.is_null() {
               unsafe { drop_raw_entry::<V>(p.cast()) };
            }
         }
         unsafe {
            drop_raw_table::<V>(t_ptr.cast());
         }
      }
   }
}

unsafe impl<V: Send> Sync for Shard<V> {}
unsafe impl<V: Send> Send for Shard<V> {}

#[cfg(test)]
mod tests {

   /// Inserts that have not reached the map's `live` counter must not stop a
   /// full table from growing. At shard level nothing bumps `live`, so a grow
   /// that trusted it rebuilt the full table at the same size forever.
   #[test]
   fn a_full_table_grows_even_when_live_lags() {
      use super::{CompactKey, Shard};
      let shard = Shard::<u32>::new(64, 0, std::sync::Arc::new(crate::snap::SnapCtl::new()));
      let _pin = super::ebr::pin();
      for i in 0..1_000u32 {
         let key = format!("k{i}");
         let hash = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
         assert!(shard.set_key(&key, hash, i, || CompactKey::from_str(&key)));
      }
      assert_eq!(shard.live.load(std::sync::atomic::Ordering::Relaxed), 0);
      assert_eq!(shard.table().occupied(), 1_000);
      assert!(shard.table().capacity() >= 1_024);
   }

   #[test]
   fn packed_layout_publishes_the_slot_address_and_mask_together() {
      for capacity in [8, 16, 32, 1024, 32768] {
         let table = super::SlotTable::<u64>::new(capacity);
         let fast = super::ShardFast::new(table.slots, table.mask);
         assert_eq!(fast.layout(), (table.slots, capacity - 1));
         assert_eq!(table.slots as usize & 63, 0);
      }
   }
   use super::*;

   #[test]
   fn large_clear_reclaims_all_groups_including_an_uneven_tail() {
      let value = std::sync::Arc::new(7);
      let mut retired = Vec::new();
      for n in 0..11 {
         let table = SlotTable::new(8);
         let entry = alloc_entry(
            CompactKey::from_string(n.to_string()),
            STATE_OCCUPIED,
            value.clone(),
         );
         assert!(table.slots()[0].claim(entry, 0));
         retired.push(alloc_table(table));
      }
      unsafe { reclaim_cleared(retired, 4 << 20) };
      assert_eq!(std::sync::Arc::strong_count(&value), 1);
   }

   /// Contended overwrites must not enter the insert gate: it is a shared
   /// cache line, and one hot key would serialize every writer on that shard.
   #[test]
   fn overwrites_leave_the_insert_gate_untouched() {
      let shard = Shard::<u32>::new(64, 0, std::sync::Arc::new(crate::snap::SnapCtl::new()));
      let hash = 0x1234_5678_9abc_def0;
      assert!(matches!(
         shard.probe_or_insert(hash, "hot", || 1),
         FastSet::Inserted
      ));
      assert_eq!(shard.insert_gate.load(Ordering::Relaxed), 0);
      for value in 2..64 {
         assert!(matches!(
            shard.probe_or_insert(hash, "hot", || value),
            FastSet::Existing(_)
         ));
         assert_eq!(shard.insert_gate.load(Ordering::Relaxed), 0);
      }
   }

   #[test]
   fn tags_round_trip_and_never_collide_with_the_pointer() {
      let mut entry = Entry::<u32>::new(CompactKey::from_string("k".to_owned()), STATE_OCCUPIED, 7);
      let raw: *mut Entry<u32> = &mut entry;
      let slot = TaggedSlot::<u32>::null();

      for hash in [0u64, 1, u64::MAX, 0x1234_5678_9abc_def0, 1 << 32] {
         slot.store(raw, hash, Ordering::Relaxed);
         assert_eq!(slot.load(Ordering::Relaxed), raw, "hash {hash:#x}");
         assert_eq!(
            slot.load_if_tag_matches(hash, Ordering::Relaxed),
            Ok(raw),
            "matching tag should hand back the pointer for {hash:#x}"
         );
      }

      // A hash landing on a different tag must be rejected without a deref.
      slot.store(raw, 0, Ordering::Relaxed);
      let stored_tag = hash_tag(0);
      let other = (1..)
         .map(|n| (n as u64) << 18)
         .find(|&h| hash_tag(h) != stored_tag)
         .unwrap();
      assert_eq!(slot.load_if_tag_matches(other, Ordering::Relaxed), Err(()));

      std::mem::forget(entry);
   }

   #[test]
   fn tag_derivation_stays_within_the_reserved_width() {
      for shift in 0..64 {
         assert!(hash_tag(1u64 << shift) <= TAG_MAX);
      }
      for hash in 0..4096u64 {
         assert!(hash_tag(hash << 18) <= TAG_MAX);
      }
      let tags: std::collections::HashSet<usize> =
         (0..1024u64).map(|n| hash_tag(n << 18)).collect();
      assert_eq!(tags.len(), 1024);
   }

   /// Slot words remain dereferenceable after stripping tag bits.
   #[test]
   fn tag_bits_do_not_overlap_the_address() {
      let value = Box::into_raw(Box::new(0u64));
      let addr = value as usize;
      assert_eq!(
         addr & RESERVED_MASK,
         0,
         "test allocation already uses reserved bits"
      );
      let encoded = TaggedSlot::<u64>::encode(value.cast(), 0xffff_ffff_ffff_ffff);
      assert_ne!(encoded as usize & TAG_FLAG, 0, "tag flag was not applied");
      assert_eq!(encoded as usize & !RESERVED_MASK, addr);
      assert_eq!(TaggedSlot::<u64>::decode(encoded as usize), value.cast());
      unsafe { drop(Box::from_raw(value)) };
   }

   /// Pointers using high bits are stored untagged.
   #[test]
   fn addresses_using_reserved_bits_survive_untagged() {
      let high = ((1usize << TAG_SHIFT) | 0x40) as *mut Entry<u64>;
      assert_eq!(
         TaggedSlot::<u64>::encode(high, u64::MAX) as usize,
         high as usize,
         "high address must be left alone"
      );

      let slot = TaggedSlot::<u64>::null();
      slot.store(high, u64::MAX, Ordering::Relaxed);
      assert_eq!(slot.load(Ordering::Relaxed), high);
      // Untagged slots match every hash probe.
      assert_eq!(slot.load_if_tag_matches(0, Ordering::Relaxed), Ok(high));
      assert_eq!(
         slot.load_if_tag_matches(u64::MAX, Ordering::Relaxed),
         Ok(high)
      );
   }
}
