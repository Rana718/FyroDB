use super::*;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

// Tests in this module share process-global `EXITED_TOTAL` and `SLOTS_HEAD`.
static TEST_LOCK: Mutex<()> = Mutex::new(());

struct RawAlloc {
   ptr: *mut u8,
   layout: Layout,
}

unsafe impl Send for RawAlloc {}

impl Drop for RawAlloc {
   fn drop(&mut self) {
      unsafe { dealloc_raw(self.ptr, self.layout) };
   }
}

#[test]
#[cfg(all(
   target_os = "linux",
   not(any(feature = "jemalloc", feature = "system"))
))]
fn allocator_keeps_user_page_candidate_policy() {
   const CHILD: &str = "FYRODB_ALLOCATOR_POLICY_TEST_CHILD";
   if std::env::var_os(CHILD).is_some() {
      unsafe extern "C" {
         fn mi_version() -> i32;
         fn mi_option_get(option: i32) -> libc::c_long;
      }
      configure_allocator();
      assert_eq!(
         unsafe { mi_version() } / 10_000,
         3,
         "review allocator option ABI after an upgrade"
      );
      assert_eq!(
         unsafe { mi_option_get(37) },
         7,
         "configuration overwrote the page-search policy"
      );
      return;
   }
   let result = std::process::Command::new(std::env::current_exe().unwrap())
      .args([
         "--exact",
         "tests::allocator_keeps_user_page_candidate_policy",
         "--nocapture",
      ])
      .env(CHILD, "1")
      .env("MIMALLOC_PAGE_MAX_CANDIDATES", "7")
      .output()
      .unwrap();
   assert!(
      result.status.success(),
      "{}",
      String::from_utf8_lossy(&result.stdout)
   );
}

#[test]
fn raw_alloc_preserves_alignment_and_contents() {
   let _g = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
   for &(size, align) in &[(1, 1), (17, 8), (129, 64), (4096, 4096)] {
      let layout = Layout::from_size_align(size, align).unwrap();
      let ptr = unsafe { alloc_raw(layout) };
      assert!(!ptr.is_null());
      assert_eq!((ptr as usize) % align, 0);
      unsafe {
         std::ptr::write_bytes(ptr, 0xA5, size);
         assert_eq!(*ptr, 0xA5);
         assert_eq!(*ptr.add(size - 1), 0xA5);
         dealloc_raw(ptr, layout);
      }
   }
}

/// `used_memory` used to report RSS, which made it useless for the
/// fragmentation ratio (rss/rss == 1) and for the purge/defrag triggers.
#[test]
fn used_memory_tracks_live_requested_bytes() {
   let _g = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
   const SIZE: usize = 4 * 1024 * 1024;
   let layout = Layout::from_size_align(SIZE, 64).unwrap();

   let before = used_memory();
   let ptr = unsafe { alloc_raw(layout) };
   assert!(!ptr.is_null());
   let during = used_memory();
   unsafe { dealloc_raw(ptr, layout) };
   let after = used_memory();

   assert!(
      during >= before + SIZE,
      "expected used_memory to grow by at least {SIZE}, went {before} -> {during}"
   );
   assert!(
      after + SIZE / 2 < during,
      "expected used_memory to drop after free, {during} -> {after}"
   );
}

#[test]
fn rss_reading_is_plausible() {
   let rss = rss_bytes_inner();
   assert!(rss > 0, "RSS reading should be non-zero on Linux");
   assert!(rss < 1 << 40);
}

#[test]
fn stress_concurrent_alloc_free_and_thread_exits() {
   let _g = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
   const THREADS: usize = 8;
   const WAVES: usize = 80;
   const LOOP_ITERS: usize = 200;
   const RETAINED_SIZE: usize = 4096;

   let baseline = used_memory();
   let proven_live = Arc::new(AtomicUsize::new(0));
   let stop_observer = Arc::new(AtomicBool::new(false));
   let retained_all: Arc<Mutex<Vec<RawAlloc>>> = Arc::new(Mutex::new(Vec::new()));

   let obs_proven = Arc::clone(&proven_live);
   let obs_stop = Arc::clone(&stop_observer);
   let observer = std::thread::spawn(move || {
      let mut samples = 0usize;
      while !obs_stop.load(Ordering::Acquire) {
         let min_live = baseline + obs_proven.load(Ordering::Acquire);
         let observed = used_memory();
         assert!(
            observed >= min_live,
            "used_memory dropped below proven live bytes during concurrent alloc/free/exit: observed={observed}, min_live={min_live}, baseline={baseline}"
         );
         samples += 1;
      }
      samples
   });

   for _ in 0..WAVES {
      let mut handles = Vec::with_capacity(THREADS);
      for t in 0..THREADS {
         let proven = Arc::clone(&proven_live);
         let retained = Arc::clone(&retained_all);
         handles.push(std::thread::spawn(move || {
            let ret_layout = Layout::from_size_align(RETAINED_SIZE, 64).unwrap();
            let ret_ptr = unsafe { alloc_raw(ret_layout) };
            assert!(!ret_ptr.is_null());
            {
               let mut guard = retained.lock().unwrap();
               guard.push(RawAlloc {
                  ptr: ret_ptr,
                  layout: ret_layout,
               });
            }
            proven.fetch_add(RETAINED_SIZE, Ordering::Release);

            for i in 0..LOOP_ITERS {
               let size = 64 + ((i * 37 + t * 13) % 8192);
               let layout = Layout::from_size_align(size, 16).unwrap();
               let ptr = unsafe { alloc_raw(layout) };
               assert!(!ptr.is_null());
               unsafe {
                  std::ptr::write_bytes(ptr, 0x5A, size);
                  dealloc_raw(ptr, layout);
               }
            }
         }));
      }
      for h in handles {
         h.join().unwrap();
      }
   }

   stop_observer.store(true, Ordering::Release);
   let samples = observer.join().unwrap();
   assert!(samples > 0);

   let expected_live = THREADS * WAVES * RETAINED_SIZE;
   assert_eq!(proven_live.load(Ordering::Acquire), expected_live);
   assert_eq!(
      used_memory(),
      baseline + expected_live,
      "after all threads exit, used_memory must equal baseline + live bytes"
   );

   drop(retained_all);
   assert_eq!(used_memory(), baseline);
}

#[test]
fn exiting_threads_with_live_allocations_counted_once() {
   let _g = TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
   const THREAD_EXITS: usize = 600;
   const CHUNK: usize = 64 * 1024;

   let baseline = used_memory();
   let mut live_allocs = Vec::with_capacity(THREAD_EXITS);

   // Keep some extra slots in the list so `used_memory()` spends time walking
   // slots across the exit handoff window if there is a race.
   let mut padding_threads = Vec::new();
   let hold = Arc::new(AtomicBool::new(false));
   for _ in 0..16 {
      let h = Arc::clone(&hold);
      padding_threads.push(std::thread::spawn(move || {
         let layout = Layout::from_size_align(128, 8).unwrap();
         let p = unsafe { alloc_raw(layout) };
         while !h.load(Ordering::Acquire) {
            std::thread::yield_now();
         }
         unsafe { dealloc_raw(p, layout) };
      }));
   }

   //Wait until all 16 padding threads have allocated so slots exist.
   while used_memory() < baseline + 16 * 128 {
      std::thread::yield_now();
   }
   let active_base = baseline + 16 * 128;

   for i in 0..THREAD_EXITS {
      let ready = Arc::new(AtomicBool::new(false));
      let ready_tx = Arc::clone(&ready);
      let (tx, rx) = std::sync::mpsc::channel();
      let handle = std::thread::spawn(move || {
         let layout = Layout::from_size_align(CHUNK, 64).unwrap();
         let ptr = unsafe { alloc_raw(layout) };
         assert!(!ptr.is_null());
         tx.send(RawAlloc { ptr, layout }).unwrap();
         ready_tx.store(true, Ordering::Release);
         // Thread exits immediately with `CHUNK` bytes still live.
      });

      while !ready.load(Ordering::Acquire) {
         std::hint::spin_loop();
      }
      let expected = active_base + (i + 1) * CHUNK;
      // Poll `used_memory()` across the thread teardown/handoff window.
      for _ in 0..64 {
         let observed = used_memory();
         assert_eq!(
            observed, expected,
            "exiting thread live allocation not counted exactly once at iter {i}: observed={observed}, expected={expected}"
         );
      }
      live_allocs.push(rx.recv().unwrap());
      handle.join().unwrap();
      assert_eq!(used_memory(), expected);
   }

   // Test negative per-thread totals across thread exit (cross-thread free).
   let cross_layout = Layout::from_size_align(CHUNK, 64).unwrap();
   let base_before_cross = used_memory();
   for i in 0..200 {
      let ptr = unsafe { alloc_raw(cross_layout) };
      assert!(!ptr.is_null());
      let freed = Arc::new(AtomicBool::new(false));
      let freed_tx = Arc::clone(&freed);
      let alloc = RawAlloc {
         ptr,
         layout: cross_layout,
      };
      let handle = std::thread::spawn(move || {
         drop(alloc);
         freed_tx.store(true, Ordering::Release);
      });
      while !freed.load(Ordering::Acquire) {
         std::hint::spin_loop();
      }
      for _ in 0..64 {
         let observed = used_memory();
         assert_eq!(
            observed, base_before_cross,
            "negative per-thread total across thread exit miscounted at iter {i}: observed={observed}, expected={base_before_cross}"
         );
      }
      handle.join().unwrap();
      assert_eq!(used_memory(), base_before_cross);
   }

   hold.store(true, Ordering::Release);
   for h in padding_threads {
      h.join().unwrap();
   }
   live_allocs.clear();
   assert_eq!(used_memory(), baseline);
}

#[cfg(unix)]
#[test]
fn pthread_key_or_setspecific_failure_releases_slot_and_counts_in_exited_total() {
   const CHILD: &str = "FYRODB_PTHREAD_FAIL_TEST_CHILD";
   if std::env::var_os(CHILD).is_none() {
      let result = std::process::Command::new(std::env::current_exe().unwrap())
         .args([
            "--exact",
            "tests::pthread_key_or_setspecific_failure_releases_slot_and_counts_in_exited_total",
            "--nocapture",
         ])
         .env(CHILD, "1")
         .output()
         .unwrap();
      assert!(
         result.status.success(),
         "{}\n{}",
         String::from_utf8_lossy(&result.stdout),
         String::from_utf8_lossy(&result.stderr)
      );
      return;
   }

   fn count_slots() -> (usize, usize) {
      let mut total_slots = 0usize;
      let mut in_use_slots = 0usize;
      let mut cur = SLOTS_HEAD.load(Ordering::Acquire);
      while !cur.is_null() {
         let slot = unsafe { &*cur };
         total_slots += 1;
         if slot.in_use.load(Ordering::Acquire) {
            in_use_slots += 1;
         }
         cur = slot.next.load(Ordering::Relaxed);
      }
      (total_slots, in_use_slots)
   }

   fn missing_key() -> Option<libc::pthread_key_t> {
      None
   }

   fn invalid_key() -> Option<libc::pthread_key_t> {
      // Create and immediately delete a key so pthread_setspecific returns EINVAL.
      let mut key: libc::pthread_key_t = 0;
      let rc = unsafe { libc::pthread_key_create(&mut key, None) };
      assert_eq!(rc, 0);
      let del_rc = unsafe { libc::pthread_key_delete(key) };
      assert_eq!(del_rc, 0);
      Some(key)
   }

   let baseline = used_memory();
   let (slots_before, in_use_before) = count_slots();

   // 1. pthread_key_create failure (`None`): no slot acquired/retained, delta in EXITED_TOTAL.
   std::thread::spawn(|| {
      TRACK.with(|cell| {
         record_init_or_fallback_with_key(cell, 4096, missing_key);
         assert_eq!(cell.get().slot, SENTINEL_SLOT);
         record_init_or_fallback_with_key(cell, 1024, missing_key);
      });
   })
   .join()
   .unwrap();

   let (slots_after_key_fail, in_use_after_key_fail) = count_slots();
   assert_eq!(slots_after_key_fail, slots_before);
   assert_eq!(in_use_after_key_fail, in_use_before);
   assert_eq!(used_memory(), baseline + 5120);

   // 2. pthread_setspecific failure (`EINVAL`): acquired slot is released, not installed in TRACK.
   std::thread::spawn(|| {
      TRACK.with(|cell| {
         record_init_or_fallback_with_key(cell, 2048, invalid_key);
         assert_eq!(cell.get().slot, SENTINEL_SLOT);
         record_init_or_fallback_with_key(cell, -2048, invalid_key);
      });
   })
   .join()
   .unwrap();

   let (slots_after_set_fail, in_use_after_set_fail) = count_slots();
   assert_eq!(in_use_after_set_fail, in_use_before);
   assert_eq!(used_memory(), baseline + 5120);

   // 3. A subsequent thread with a valid key reuses the released slot without growing the slot list.
   std::thread::spawn(move || {
      let layout = Layout::from_size_align(512, 8).unwrap();
      let ptr = unsafe { alloc_raw(layout) };
      assert!(!ptr.is_null());
      assert_eq!(used_memory(), baseline + 5120 + 512);
      unsafe { dealloc_raw(ptr, layout) };
   })
   .join()
   .unwrap();

   let (slots_after_reuse, in_use_after_reuse) = count_slots();
   assert_eq!(slots_after_reuse, slots_after_set_fail);
   assert_eq!(in_use_after_reuse, in_use_before);
   assert_eq!(used_memory(), baseline + 5120);
}
