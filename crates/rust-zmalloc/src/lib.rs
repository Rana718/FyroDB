use std::alloc::{GlobalAlloc, Layout};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicPtr, AtomicUsize, Ordering};

#[cfg(not(any(feature = "jemalloc", feature = "system")))]
const BACKEND: mimalloc::MiMalloc = mimalloc::MiMalloc;
#[cfg(feature = "jemalloc")]
const BACKEND: jemallocator::Jemalloc = jemallocator::Jemalloc;
#[cfg(feature = "system")]
const BACKEND: std::alloc::System = std::alloc::System;

#[inline(always)]
fn backend_alloc(layout: Layout) -> *mut u8 {
   unsafe { BACKEND.alloc(layout) }
}

#[inline(always)]
fn backend_dealloc(ptr: *mut u8, layout: Layout) {
   unsafe { BACKEND.dealloc(ptr, layout) }
}

#[inline(always)]
fn backend_alloc_zeroed(layout: Layout) -> *mut u8 {
   unsafe { BACKEND.alloc_zeroed(layout) }
}

#[inline(always)]
fn backend_realloc(ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
   unsafe { BACKEND.realloc(ptr, layout, new_size) }
}

#[repr(align(128))]
struct ThreadSlot {
   total: AtomicI64,
   in_use: AtomicBool,
   next: AtomicPtr<ThreadSlot>,
}

static SLOTS_HEAD: AtomicPtr<ThreadSlot> = AtomicPtr::new(std::ptr::null_mut());
static EXITED_TOTAL: AtomicI64 = AtomicI64::new(0);

const SENTINEL_SLOT: *const ThreadSlot = std::ptr::without_provenance(1);

#[derive(Clone, Copy)]
struct ThreadTracking {
   total: i64,
   slot: *const ThreadSlot,
}

thread_local! {
   static TRACK: std::cell::Cell<ThreadTracking> = const {
      std::cell::Cell::new(ThreadTracking { total: 0, slot: std::ptr::null() })
   };
}

#[cfg(unix)]
unsafe extern "C" fn on_thread_exit(ptr: *mut libc::c_void) {
   if ptr.is_null() {
      return;
   }
   let _ = TRACK.try_with(|cell| {
      cell.set(ThreadTracking {
         total: 0,
         slot: SENTINEL_SLOT,
      });
   });
   let slot = unsafe { &*(ptr as *const ThreadSlot) };
   // Leave `slot.total` in place and only release ownership (`in_use = false`).
   // The next thread that reuses this slot inherits `slot.total` via AcqRel on
   // `in_use`, eliminating any handoff window where `used_memory()` could miss
   // or double-count live bytes across `EXITED_TOTAL` and `slot.total`.
   slot.in_use.store(false, Ordering::Release);
   #[cfg(test)]
   test_hooks::signal_allocator_exit();
}

#[cfg(unix)]
fn tls_key() -> Option<libc::pthread_key_t> {
   static KEY: std::sync::OnceLock<Option<libc::pthread_key_t>> = std::sync::OnceLock::new();
   *KEY.get_or_init(|| {
      let mut key: libc::pthread_key_t = 0;
      let rc = unsafe { libc::pthread_key_create(&mut key, Some(on_thread_exit)) };
      if rc == 0 { Some(key) } else { None }
   })
}

#[cold]
#[inline(never)]
fn acquire_slot() -> *const ThreadSlot {
   let mut cur = SLOTS_HEAD.load(Ordering::Acquire);
   while !cur.is_null() {
      let slot = unsafe { &*cur };
      if !slot.in_use.load(Ordering::Relaxed)
         && slot
            .in_use
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Relaxed)
            .is_ok()
      {
         return cur;
      }
      cur = slot.next.load(Ordering::Relaxed);
   }

   let layout = Layout::new::<ThreadSlot>();
   let raw = backend_alloc_zeroed(layout).cast::<ThreadSlot>();
   if raw.is_null() {
      return std::ptr::null();
   }
   unsafe {
      raw.write(ThreadSlot {
         total: AtomicI64::new(0),
         in_use: AtomicBool::new(true),
         next: AtomicPtr::new(std::ptr::null_mut()),
      });
   }
   let mut head = SLOTS_HEAD.load(Ordering::Acquire);
   loop {
      unsafe { (*raw).next.store(head, Ordering::Relaxed) };
      match SLOTS_HEAD.compare_exchange_weak(head, raw, Ordering::AcqRel, Ordering::Relaxed) {
         Ok(_) => break,
         Err(actual) => head = actual,
      }
   }
   raw
}

#[cold]
#[inline(never)]
fn record_init_or_fallback(cell: &std::cell::Cell<ThreadTracking>, delta: i64) {
   #[cfg(unix)]
   {
      record_init_or_fallback_with_ops(cell, delta, tls_key, set_tls_slot);
   }
   #[cfg(not(unix))]
   {
      if cell.get().slot == SENTINEL_SLOT {
         EXITED_TOTAL.fetch_add(delta, Ordering::Relaxed);
         return;
      }
      cell.set(ThreadTracking {
         total: 0,
         slot: SENTINEL_SLOT,
      });
      let slot = acquire_slot();
      if slot.is_null() {
         cell.set(ThreadTracking {
            total: 0,
            slot: std::ptr::null(),
         });
         EXITED_TOTAL.fetch_add(delta, Ordering::Relaxed);
         return;
      }
      let prev = unsafe { (*slot).total.load(Ordering::Relaxed) };
      let new_total = prev.wrapping_add(delta);
      unsafe { (*slot).total.store(new_total, Ordering::Relaxed) };
      cell.set(ThreadTracking {
         total: new_total,
         slot,
      });
   }
}

#[cfg(unix)]
#[inline(always)]
fn set_tls_slot(key: libc::pthread_key_t, slot: *const ThreadSlot) -> libc::c_int {
   unsafe { libc::pthread_setspecific(key, slot as *mut libc::c_void) }
}

#[cfg(unix)]
#[cold]
#[inline(never)]
fn record_init_or_fallback_with_ops(
   cell: &std::cell::Cell<ThreadTracking>,
   delta: i64,
   get_key: fn() -> Option<libc::pthread_key_t>,
   set_specific: fn(libc::pthread_key_t, *const ThreadSlot) -> libc::c_int,
) {
   if cell.get().slot == SENTINEL_SLOT {
      EXITED_TOTAL.fetch_add(delta, Ordering::Relaxed);
      return;
   }
   // Guard against re-entrancy if pthread_key_create / pthread_setspecific allocates via GlobalAlloc.
   cell.set(ThreadTracking {
      total: 0,
      slot: SENTINEL_SLOT,
   });
   let Some(key) = get_key() else {
      EXITED_TOTAL.fetch_add(delta, Ordering::Relaxed);
      return;
   };
   let slot = acquire_slot();
   if slot.is_null() {
      cell.set(ThreadTracking {
         total: 0,
         slot: std::ptr::null(),
      });
      EXITED_TOTAL.fetch_add(delta, Ordering::Relaxed);
      return;
   }
   let rc = set_specific(key, slot);
   if rc != 0 {
      unsafe { (*slot).in_use.store(false, Ordering::Release) };
      EXITED_TOTAL.fetch_add(delta, Ordering::Relaxed);
      return;
   }
   let prev = unsafe { (*slot).total.load(Ordering::Relaxed) };
   let new_total = prev.wrapping_add(delta);
   unsafe { (*slot).total.store(new_total, Ordering::Relaxed) };
   cell.set(ThreadTracking {
      total: new_total,
      slot,
   });
}

#[inline(always)]
fn record(delta: i64) {
   let res = TRACK.try_with(|cell| {
      let mut t = cell.get();
      if (t.slot as usize) > 1 {
         let new_total = t.total.wrapping_add(delta);
         t.total = new_total;
         cell.set(t);
         unsafe { (*t.slot).total.store(new_total, Ordering::Relaxed) };
      } else {
         record_init_or_fallback(cell, delta);
      }
   });
   if res.is_err() {
      EXITED_TOTAL.fetch_add(delta, Ordering::Relaxed);
   }
}

pub struct Zmalloc;

unsafe impl GlobalAlloc for Zmalloc {
   #[inline]
   unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
      let ptr = backend_alloc(layout);
      if !ptr.is_null() {
         record(layout.size() as i64);
      }
      ptr
   }
   #[inline]
   unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
      record(-(layout.size() as i64));
      backend_dealloc(ptr, layout);
   }
   #[inline]
   unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
      let ptr = backend_alloc_zeroed(layout);
      if !ptr.is_null() {
         record(layout.size() as i64);
      }
      ptr
   }
   #[inline]
   unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
      let new_ptr = backend_realloc(ptr, layout, new_size);
      if !new_ptr.is_null() {
         record(new_size as i64 - layout.size() as i64);
      }
      new_ptr
   }
}

/// Live bytes tracked by the allocator (`zmalloc_used_memory` analogue): requested bytes for
/// heap allocations and page-rounded mapping lengths for `alloc_pages_zeroed` mmap allocations.
/// Exact after synchronizing with all producing/freeing threads (e.g. thread join); approximate
/// under concurrent allocation or cross-thread free because per-thread slots are summed without
/// a global snapshot lock.
#[inline]
pub fn used_memory() -> usize {
   let mut total = EXITED_TOTAL.load(Ordering::Relaxed);
   #[cfg(test)]
   test_hooks::maybe_pause_after_exited_total_load();
   let mut cur = SLOTS_HEAD.load(Ordering::Acquire);
   while !cur.is_null() {
      let slot = unsafe { &*cur };
      total = total.wrapping_add(slot.total.load(Ordering::Relaxed));
      cur = slot.next.load(Ordering::Relaxed);
   }
   total.max(0) as usize
}

/// Reads /proc/self/statm; maintenance/INFO cadences only.
pub fn resident_memory() -> usize {
   rss_bytes_inner()
}

#[derive(Debug, Clone, Copy, Default)]
pub struct Stats {
   pub allocated: usize,
   pub active: usize,
   pub resident: usize,
   pub retained: usize,
   pub muzzy: usize,
}

pub fn stats() -> Stats {
   let allocated = used_memory();
   let rss = rss_bytes_inner();
   Stats {
      allocated,
      active: allocated,
      resident: rss,
      retained: rss.saturating_sub(allocated),
      muzzy: 0,
   }
}

#[cfg(all(
   not(any(feature = "jemalloc", feature = "system")),
   target_os = "linux"
))]
#[used]
#[unsafe(link_section = ".init_array")]
static INIT_ALLOC: extern "C" fn() = {
   extern "C" fn init() {
      configure_allocator();
   }
   init
};

#[cfg(not(any(feature = "jemalloc", feature = "system")))]
pub fn configure_allocator() {
   static INIT: std::sync::Once = std::sync::Once::new();
   // mi_option_e is renumbered across major versions; pick positions from the linked library's version and skip deprecated options.
   struct Positions {
      eager_commit: Option<i32>,
      arena_eager_commit: i32,
      purge_decommits: i32,
      abandoned_page_purge: Option<i32>,
      purge_delay: i32,
      arena_reserve: i32,
   }
   const V2: Positions = Positions {
      eager_commit: Some(3),
      arena_eager_commit: 4,
      purge_decommits: 5,
      abandoned_page_purge: Some(12),
      purge_delay: 15,
      arena_reserve: 23,
   };
   const V3: Positions = Positions {
      eager_commit: None,
      arena_eager_commit: 4,
      purge_decommits: 5,
      abandoned_page_purge: None,
      purge_delay: 15,
      arena_reserve: 23,
   };

   INIT.call_once(|| {
      unsafe extern "C" {
         fn mi_option_set(option: i32, value: i64);
         fn mi_version() -> i32;
      }
      let version = unsafe { mi_version() };
      // MI_MALLOC_VERSION is major * 10000 + minor * 100 + patch (3.3.2 = 30302).
      let options = match version / 10_000 {
         2 => V2,
         3 => V3,
         _ => {
            eprintln!(
               "rust-zmalloc: unknown mimalloc version {version}; leaving allocator options at defaults"
            );
            return;
         }
      };
      // 3,000ms decay avoids page-fault storms while returning memory on idle.
      let purge_delay_ms = std::env::var("FYRODB_MALLOC_PURGE_DELAY_MS")
         .ok()
         .and_then(|v| v.parse::<i64>().ok())
         .filter(|&v| v >= 0)
         .unwrap_or(3_000);
      // 0 maps each 64 KiB page (lowest RSS); maybe_reserve_arenas switches to arenas past 1 GiB.
      let arena_reserve_kib = std::env::var("FYRODB_MALLOC_ARENA_RESERVE_MB")
         .ok()
         .and_then(|v| v.parse::<i64>().ok())
         .filter(|&mb| mb >= 0)
         .map_or(0, |mb| mb.saturating_mul(1024));
      // These override MIMALLOC_* env values: letting the env win measured ~40 MiB higher peak RSS.
      unsafe {
         if let Some(option) = options.eager_commit {
            mi_option_set(option, 0);
         }
         mi_option_set(options.arena_eager_commit, 0);
         mi_option_set(options.purge_decommits, 1);
         if let Some(option) = options.abandoned_page_purge {
            mi_option_set(option, 1);
         }
         mi_option_set(options.purge_delay, purge_delay_ms);
         mi_option_set(options.arena_reserve, arena_reserve_kib);
      }
   });
}

/// Heap size (bytes allocated through this crate) at which the allocator
/// switches to reserving arenas. Below it every heap page is its own OS
/// mapping, which gives the lowest peak RSS; past ~4 GiB that would exceed
/// the kernel's default `vm.max_map_count` (65,530) and allocations would
/// fail. Switching at 1 GiB (about 16 K mappings) keeps a wide margin, and
/// at that size an arena's purge delay costs well under 1% of the heap.
const ARENA_SWITCH_DEFAULT: usize = 1 << 30;
/// Arena reservation once switched (KiB); mimalloc grows later arenas
/// geometrically, so the mapping count stays in the hundreds.
const ARENA_RESERVE_KIB: i64 = 64 * 1024;

static ARENA_SWITCH: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
static ARENA_SWITCHED: AtomicBool = AtomicBool::new(false);

/// Call periodically (a background tick). Once the heap passes the switch
/// size, new memory comes from reserved arenas instead of one mapping per
/// page. Costs one relaxed counter read per call until then.
pub fn maybe_reserve_arenas() {
   #[cfg(not(any(feature = "jemalloc", feature = "system")))]
   {
      if ARENA_SWITCHED.load(Ordering::Relaxed) {
         return;
      }
      let threshold = *ARENA_SWITCH.get_or_init(|| {
         std::env::var("FYRODB_MALLOC_ARENA_SWITCH_MB")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .map_or(ARENA_SWITCH_DEFAULT, |mb| mb.saturating_mul(1 << 20))
      });
      if used_memory() < threshold || ARENA_SWITCHED.swap(true, Ordering::AcqRel) {
         return;
      }
      unsafe extern "C" {
         fn mi_option_set(option: i32, value: i64);
         fn mi_version() -> i32;
      }
      // arena_reserve sits at position 23 in both v2 and v3.
      if matches!(unsafe { mi_version() } / 10_000, 2 | 3) {
         unsafe { mi_option_set(23, ARENA_RESERVE_KIB) };
      }
   }
}

#[cfg(any(feature = "jemalloc", feature = "system"))]
pub fn configure_allocator() {}

/// Only mimalloc exposes forced collection; others decay on their own.
pub fn purge() {
   #[cfg(not(any(feature = "jemalloc", feature = "system")))]
   {
      unsafe extern "C" {
         fn mi_collect(force: bool);
      }
      unsafe { mi_collect(true) };
   }
}

/// >1.0 means fragmentation; Redis calls this mem_fragmentation_ratio.
pub fn fragmentation_ratio() -> f64 {
   let allocated = used_memory();
   if allocated == 0 {
      return 0.0;
   }
   rss_bytes_inner() as f64 / allocated as f64
}

/// # Safety
/// Caller must handle null return (allocation failure) and free with matching layout.
#[inline]
pub unsafe fn alloc_raw(layout: Layout) -> *mut u8 {
   let ptr = backend_alloc(layout);
   if !ptr.is_null() {
      record(layout.size() as i64);
   }
   ptr
}

/// # Safety
/// Caller must handle null return and free with matching layout.
#[inline]
pub unsafe fn alloc_raw_zeroed(layout: Layout) -> *mut u8 {
   let ptr = backend_alloc_zeroed(layout);
   if !ptr.is_null() {
      record(layout.size() as i64);
   }
   ptr
}

/// # Safety
/// `ptr` must have been allocated with the same layout via `alloc_raw` or `alloc_raw_zeroed`.
#[inline]
pub unsafe fn dealloc_raw(ptr: *mut u8, layout: Layout) {
   if !ptr.is_null() {
      record(-(layout.size() as i64));
      backend_dealloc(ptr, layout);
   }
}

/// Smallest allocation `alloc_pages_zeroed` maps directly from the OS.
pub const PAGE_ALLOC_MIN: usize = 64 * 1024;

/// A zeroed allocation for large, long-lived buffers that are freed whole
/// (hash-table slot arrays). At `PAGE_ALLOC_MIN` and above it is mapped
/// straight from the OS, so freeing it returns the pages immediately: memory
/// freed back to the allocator stays resident until the owning thread
/// allocates again, which an idle worker may never do. Smaller requests, other
/// platforms and a failed mapping use the allocator.
///
/// Returns the pointer and whether it is page-backed; pass both to
/// `dealloc_pages`.
///
/// # Safety
/// The caller must handle a null pointer and free with `dealloc_pages`.
pub unsafe fn alloc_pages_zeroed(layout: Layout) -> (*mut u8, bool) {
   #[cfg(target_os = "linux")]
   if layout.size() >= PAGE_ALLOC_MIN && layout.align() <= page_size() {
      let len = layout.size().next_multiple_of(page_size());
      let ptr = unsafe {
         libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
         )
      };
      if ptr != libc::MAP_FAILED {
         record(len as i64);
         return (ptr.cast(), true);
      }
   }
   (unsafe { alloc_raw_zeroed(layout) }, false)
}

/// # Safety
/// `ptr`, `layout` and `paged` must come from one `alloc_pages_zeroed` call.
pub unsafe fn dealloc_pages(ptr: *mut u8, layout: Layout, paged: bool) {
   if ptr.is_null() {
      return;
   }
   #[cfg(target_os = "linux")]
   if paged {
      let len = layout.size().next_multiple_of(page_size());
      record(-(len as i64));
      unsafe { libc::munmap(ptr.cast(), len) };
      return;
   }
   debug_assert!(!paged);
   unsafe { dealloc_raw(ptr, layout) };
}

fn rss_bytes_inner() -> usize {
   #[cfg(target_os = "linux")]
   {
      // `/proc/self/statm` is a single short line; `/proc/self/status` is
      // ~60 lines the kernel formats on every read.
      let Ok(statm) = std::fs::read_to_string("/proc/self/statm") else {
         return 0;
      };
      let Some(resident_pages) = statm
         .split_ascii_whitespace()
         .nth(1)
         .and_then(|field| field.parse::<usize>().ok())
      else {
         return 0;
      };
      resident_pages.saturating_mul(page_size())
   }
   #[cfg(not(target_os = "linux"))]
   {
      0
   }
}

#[cfg(target_os = "linux")]
fn page_size() -> usize {
   static CACHED: AtomicUsize = AtomicUsize::new(0);
   match CACHED.load(Ordering::Relaxed) {
      0 => {
         let size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
         let size = if size > 0 { size as usize } else { 4096 };
         CACHED.store(size, Ordering::Relaxed);
         size
      }
      cached => cached,
   }
}

#[cfg(test)]
mod test_hooks {
   use std::cell::Cell;
   use std::sync::atomic::{AtomicBool, Ordering};

   static PAUSE_ARMED: AtomicBool = AtomicBool::new(false);
   static READER_PAUSED: AtomicBool = AtomicBool::new(false);
   static ALLOCATOR_EXITED: AtomicBool = AtomicBool::new(false);

   thread_local! {
      static PAUSE_THIS_THREAD: Cell<bool> = const { Cell::new(false) };
   }

   pub(super) struct ReaderPauseGuard;

   impl Drop for ReaderPauseGuard {
      fn drop(&mut self) {
         PAUSE_ARMED.store(false, Ordering::Release);
         READER_PAUSED.store(false, Ordering::Release);
      }
   }

   pub(super) fn set_pause_this_thread(enabled: bool) {
      PAUSE_THIS_THREAD.with(|c| c.set(enabled));
   }

   pub(super) fn arm_reader_pause() -> ReaderPauseGuard {
      ALLOCATOR_EXITED.store(false, Ordering::Release);
      READER_PAUSED.store(false, Ordering::Release);
      PAUSE_ARMED.store(true, Ordering::Release);
      ReaderPauseGuard
   }

   pub(super) fn allocator_exited() -> bool {
      ALLOCATOR_EXITED.load(Ordering::Acquire)
   }

   pub(super) fn wait_reader_paused() {
      while !READER_PAUSED.load(Ordering::Acquire) {
         std::hint::spin_loop();
      }
   }

   pub(super) fn release_reader() {
      PAUSE_ARMED.store(false, Ordering::Release);
   }

   #[inline(always)]
   pub(super) fn maybe_pause_after_exited_total_load() {
      if PAUSE_ARMED.load(Ordering::Acquire)
         && PAUSE_THIS_THREAD.try_with(|c| c.get()).unwrap_or(false)
      {
         READER_PAUSED.store(true, Ordering::Release);
         while PAUSE_ARMED.load(Ordering::Acquire) {
            std::thread::yield_now();
         }
         READER_PAUSED.store(false, Ordering::Release);
      }
   }

   #[inline(always)]
   pub(super) fn signal_allocator_exit() {
      ALLOCATOR_EXITED.store(true, Ordering::Release);
   }
}

#[cfg(test)]
#[path = "../../../tests/unit/allocator/accounting.rs"]
mod tests;
