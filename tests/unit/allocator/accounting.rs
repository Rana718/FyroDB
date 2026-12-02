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

#[cfg(unix)]
struct PostExitSignal {
   key: libc::pthread_key_t,
}

#[cfg(unix)]
impl PostExitSignal {
   unsafe extern "C" fn on_destruct(ptr: *mut libc::c_void) {
      if !ptr.is_null() {
         let flag = unsafe { &*(ptr as *const AtomicBool) };
         flag.store(true, Ordering::Release);
      }
   }

   fn new() -> Self {
      let mut key: libc::pthread_key_t = 0;
      let rc = unsafe { libc::pthread_key_create(&mut key, Some(Self::on_destruct)) };
      assert_eq!(rc, 0);
      Self { key }
   }

   fn register(key: libc::pthread_key_t, flag: &Arc<AtomicBool>) {
      let ptr = Arc::as_ptr(flag) as *mut libc::c_void;
      let rc = unsafe { libc::pthread_setspecific(key, ptr) };
      assert_eq!(rc, 0);
   }
}

#[cfg(unix)]
impl Drop for PostExitSignal {
   fn drop(&mut self) {
      unsafe {
         libc::pthread_key_delete(self.key);
      }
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
   const CHILD: &str = "FYRODB_EXIT_HANDOFF_TEST_CHILD";
   if std::env::var_os(CHILD).is_none() {
      let result = std::process::Command::new(std::env::current_exe().unwrap())
         .args([
            "--exact",
            "tests::exiting_threads_with_live_allocations_counted_once",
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

   const THREAD_EXITS: usize = 200;
   const PAD_THREADS: usize = 256;
   const CHUNK: usize = 64 * 1024;

   let baseline = used_memory();
   let mut live_allocs = Vec::with_capacity(THREAD_EXITS);

   // Seed one tail slot first, then prepend PAD_THREADS active slots in front
   // of it so `used_memory()` spends several microseconds walking `SLOTS_HEAD`
   // between reading `EXITED_TOTAL` and reading the exiting thread's slot.
   let tail_ready = Arc::new(AtomicBool::new(false));
   let tail_release = Arc::new(AtomicBool::new(false));
   let tail_ready_tx = Arc::clone(&tail_ready);
   let tail_release_rx = Arc::clone(&tail_release);
   let tail_seed = std::thread::spawn(move || {
      let layout = Layout::from_size_align(64, 8).unwrap();
      let p = unsafe { alloc_raw(layout) };
      tail_ready_tx.store(true, Ordering::Release);
      while !tail_release_rx.load(Ordering::Acquire) {
         std::thread::yield_now();
      }
      unsafe { dealloc_raw(p, layout) };
   });
   while !tail_ready.load(Ordering::Acquire) {
      std::thread::yield_now();
   }

   let hold = Arc::new(AtomicBool::new(false));
   let pad_ready = Arc::new(AtomicUsize::new(0));
   let mut padding_threads = Vec::with_capacity(PAD_THREADS);
   for _ in 0..PAD_THREADS {
      let h = Arc::clone(&hold);
      let pr = Arc::clone(&pad_ready);
      padding_threads.push(std::thread::spawn(move || {
         let layout = Layout::from_size_align(128, 8).unwrap();
         let p = unsafe { alloc_raw(layout) };
         pr.fetch_add(1, Ordering::Release);
         while !h.load(Ordering::Acquire) {
            std::thread::yield_now();
         }
         unsafe { dealloc_raw(p, layout) };
      }));
   }
   while pad_ready.load(Ordering::Acquire) < PAD_THREADS {
      std::thread::yield_now();
   }

   // Now release the tail seed so its slot becomes the sole free slot at the
   // very tail of `SLOTS_HEAD`, behind all PAD_THREADS active slots.
   tail_release.store(true, Ordering::Release);
   tail_seed.join().unwrap();

   let active_base = baseline + PAD_THREADS * 128;
   assert_eq!(used_memory(), active_base);

   #[cfg(unix)]
   let post_exit = PostExitSignal::new();

   for i in 0..THREAD_EXITS {
      let ready = Arc::new(AtomicBool::new(false));
      let start_exit = Arc::new(AtomicBool::new(false));
      let exited = Arc::new(AtomicBool::new(false));
      let ready_tx = Arc::clone(&ready);
      let start_exit_rx = Arc::clone(&start_exit);
      #[cfg(unix)]
      let post_key = post_exit.key;
      let exited_tx = Arc::clone(&exited);
      let (tx, rx) = std::sync::mpsc::channel();
      let handle = std::thread::spawn(move || {
         let layout = Layout::from_size_align(CHUNK, 64).unwrap();
         let ptr = unsafe { alloc_raw(layout) };
         assert!(!ptr.is_null());
         #[cfg(unix)]
         PostExitSignal::register(post_key, &exited_tx);
         tx.send(RawAlloc { ptr, layout }).unwrap();
         ready_tx.store(true, Ordering::Release);
         while !start_exit_rx.load(Ordering::Acquire) {
            std::hint::spin_loop();
         }
      });

      while !ready.load(Ordering::Acquire) {
         std::hint::spin_loop();
      }
      let expected = active_base + (i + 1) * CHUNK;
      start_exit.store(true, Ordering::Release);
      // Poll continuously across the entire thread teardown / on_thread_exit window.
      let mut polls = 0usize;
      while !exited.load(Ordering::Acquire) || polls < 64 {
         let observed = used_memory();
         assert_eq!(
            observed, expected,
            "exiting thread live allocation not counted exactly once at iter {i}: observed={observed}, expected={expected}"
         );
         polls += 1;
         #[cfg(not(unix))]
         if handle.is_finished() && polls >= 64 {
            break;
         }
      }
      live_allocs.push(rx.recv().unwrap());
      handle.join().unwrap();
      assert_eq!(used_memory(), expected);
   }

   // Cross-thread free across thread exit on the tail slot.
   let cross_layout = Layout::from_size_align(CHUNK, 64).unwrap();
   let base_before_cross = used_memory();
   for i in 0..200 {
      let ptr = unsafe { alloc_raw(cross_layout) };
      assert!(!ptr.is_null());
      let freed = Arc::new(AtomicBool::new(false));
      let start_exit = Arc::new(AtomicBool::new(false));
      let exited = Arc::new(AtomicBool::new(false));
      let freed_tx = Arc::clone(&freed);
      let start_exit_rx = Arc::clone(&start_exit);
      #[cfg(unix)]
      let post_key = post_exit.key;
      let exited_tx = Arc::clone(&exited);
      let alloc = RawAlloc {
         ptr,
         layout: cross_layout,
      };
      let handle = std::thread::spawn(move || {
         drop(alloc);
         #[cfg(unix)]
         PostExitSignal::register(post_key, &exited_tx);
         freed_tx.store(true, Ordering::Release);
         while !start_exit_rx.load(Ordering::Acquire) {
            std::hint::spin_loop();
         }
      });
      while !freed.load(Ordering::Acquire) {
         std::hint::spin_loop();
      }
      start_exit.store(true, Ordering::Release);
      let mut polls = 0usize;
      while !exited.load(Ordering::Acquire) || polls < 64 {
         let observed = used_memory();
         assert_eq!(
            observed, base_before_cross,
            "negative/cross-thread delta across thread exit miscounted at iter {i}: observed={observed}, expected={base_before_cross}"
         );
         polls += 1;
         #[cfg(not(unix))]
         if handle.is_finished() && polls >= 64 {
            break;
         }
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

#[test]
fn negative_slot_total_persists_across_exit_and_is_inherited_on_reuse() {
   const CHILD: &str = "FYRODB_NEG_SLOT_TEST_CHILD";
   if std::env::var_os(CHILD).is_none() {
      let result = std::process::Command::new(std::env::current_exe().unwrap())
         .args([
            "--exact",
            "tests::negative_slot_total_persists_across_exit_and_is_inherited_on_reuse",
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

   const CHUNK: usize = 64 * 1024;
   const PAD_THREADS: usize = 128;

   let baseline = used_memory();
   let main_layout = Layout::from_size_align(4 * CHUNK, 64).unwrap();
   let main_ptr = unsafe { alloc_raw(main_layout) };
   assert!(!main_ptr.is_null());
   let main_alloc = RawAlloc {
      ptr: main_ptr,
      layout: main_layout,
   };
   let main_slot = TRACK.with(|c| c.get().slot) as usize;
   assert!(main_slot > 1);
   assert_eq!(used_memory(), baseline + 4 * CHUNK);

   // Spawn thread B first so it acquires a fresh zeroed slot `S_B`.
   let (alloc_tx, alloc_rx) = std::sync::mpsc::channel::<RawAlloc>();
   let (slot_tx, slot_rx) = std::sync::mpsc::channel::<usize>();
   let b_ready = Arc::new(AtomicBool::new(false));
   let b_start_exit = Arc::new(AtomicBool::new(false));
   let b_exited = Arc::new(AtomicBool::new(false));
   let b_ready_tx = Arc::clone(&b_ready);
   let b_start_exit_rx = Arc::clone(&b_start_exit);
   let b_exited_tx = Arc::clone(&b_exited);
   #[cfg(unix)]
   let post_exit = PostExitSignal::new();
   #[cfg(unix)]
   let post_key = post_exit.key;

   let b_handle = std::thread::spawn(move || {
      // Touch the allocator so B acquires a brand-new slot with total == 0.
      let small = Layout::from_size_align(64, 8).unwrap();
      let sp = unsafe { alloc_raw(small) };
      unsafe { dealloc_raw(sp, small) };

      let b_slot = TRACK.with(|c| c.get().slot);
      assert!((b_slot as usize) > 1);
      assert_ne!(b_slot as usize, main_slot);
      assert_eq!(unsafe { (*b_slot).total.load(Ordering::Relaxed) }, 0);
      slot_tx.send(b_slot as usize).unwrap();

      // Receive the 4*CHUNK allocation from main and free it here so S_B is strictly negative.
      let alloc = alloc_rx.recv().unwrap();
      drop(alloc);
      assert_eq!(
         unsafe { (*b_slot).total.load(Ordering::Relaxed) },
         -(4 * CHUNK as i64)
      );
      assert_eq!(TRACK.with(|c| c.get().total), -(4 * CHUNK as i64));

      #[cfg(unix)]
      PostExitSignal::register(post_key, &b_exited_tx);
      b_ready_tx.store(true, Ordering::Release);
      while !b_start_exit_rx.load(Ordering::Acquire) {
         std::hint::spin_loop();
      }
   });

   let b_slot_addr = slot_rx.recv().unwrap();
   let b_slot = b_slot_addr as *const ThreadSlot;

   // Prepend PAD_THREADS active slots in front of `S_B` so `S_B` is the sole
   // free slot at the tail of `SLOTS_HEAD`.
   let pad_hold = Arc::new(AtomicBool::new(false));
   let pad_ready = Arc::new(AtomicUsize::new(0));
   let mut pads = Vec::with_capacity(PAD_THREADS);
   for _ in 0..PAD_THREADS {
      let ph = Arc::clone(&pad_hold);
      let pr = Arc::clone(&pad_ready);
      pads.push(std::thread::spawn(move || {
         let l = Layout::from_size_align(128, 8).unwrap();
         let p = unsafe { alloc_raw(l) };
         pr.fetch_add(1, Ordering::Release);
         while !ph.load(Ordering::Acquire) {
            std::thread::yield_now();
         }
         unsafe { dealloc_raw(p, l) };
      }));
   }
   while pad_ready.load(Ordering::Acquire) < PAD_THREADS {
      std::thread::yield_now();
   }

   let active_base = baseline + PAD_THREADS * 128;
   alloc_tx.send(main_alloc).unwrap();
   while !b_ready.load(Ordering::Acquire) {
      std::hint::spin_loop();
   }
   assert_eq!(used_memory(), active_base);

   b_start_exit.store(true, Ordering::Release);
   let mut polls = 0usize;
   while !b_exited.load(Ordering::Acquire) || polls < 64 {
      assert_eq!(
         used_memory(),
         active_base,
         "negative slot total miscounted during exit"
      );
      polls += 1;
      #[cfg(not(unix))]
      if b_handle.is_finished() && polls >= 64 {
         break;
      }
   }
   b_handle.join().unwrap();

   // After exit, S_B stays released with its negative total intact.
   assert!(!unsafe { (*b_slot).in_use.load(Ordering::Acquire) });
   assert_eq!(
      unsafe { (*b_slot).total.load(Ordering::Relaxed) },
      -(4 * CHUNK as i64)
   );
   assert_eq!(used_memory(), active_base);

   // Thread C must reuse S_B and inherit `-4 * CHUNK`.
   let c_handle = std::thread::spawn(move || {
      let l1 = Layout::from_size_align(CHUNK, 64).unwrap();
      let p1 = unsafe { alloc_raw(l1) };
      assert!(!p1.is_null());

      let c_slot = TRACK.with(|c| c.get().slot);
      assert_eq!(c_slot as usize, b_slot_addr, "expected thread C to reuse S_B");
      assert_eq!(
         unsafe { (*c_slot).total.load(Ordering::Relaxed) },
         -(3 * CHUNK as i64),
         "reuse must inherit negative slot total (-4*CHUNK + CHUNK = -3*CHUNK)"
      );
      assert_eq!(TRACK.with(|c| c.get().total), -(3 * CHUNK as i64));
      assert_eq!(used_memory(), active_base + CHUNK);

      let l5 = Layout::from_size_align(5 * CHUNK, 64).unwrap();
      let p5 = unsafe { alloc_raw(l5) };
      assert!(!p5.is_null());
      assert_eq!(
         unsafe { (*c_slot).total.load(Ordering::Relaxed) },
         2 * CHUNK as i64
      );
      assert_eq!(used_memory(), active_base + 6 * CHUNK);

      unsafe {
         dealloc_raw(p5, l5);
         dealloc_raw(p1, l1);
      }
      assert_eq!(
         unsafe { (*c_slot).total.load(Ordering::Relaxed) },
         -(4 * CHUNK as i64)
      );
      assert_eq!(used_memory(), active_base);
   });
   c_handle.join().unwrap();

   assert_eq!(
      unsafe { (*b_slot).total.load(Ordering::Relaxed) },
      -(4 * CHUNK as i64)
   );
   assert_eq!(used_memory(), active_base);

   pad_hold.store(true, Ordering::Release);
   for h in pads {
      h.join().unwrap();
   }
   assert_eq!(used_memory(), baseline);
}

#[cfg(unix)]
#[test]
fn pthread_key_exhaustion_does_not_leak_slot_and_counts_in_exited_total() {
   const CHILD: &str = "FYRODB_PTHREAD_EXHAUST_TEST_CHILD";
   if std::env::var_os(CHILD).is_none() {
      let result = std::process::Command::new(std::env::current_exe().unwrap())
         .args([
            "--exact",
            "tests::pthread_key_exhaustion_does_not_leak_slot_and_counts_in_exited_total",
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

   // Exhaust pthread keys BEFORE calling `alloc_raw` so `tls_key()` returns `None`.
   let mut keys = Vec::new();
   loop {
      let mut key: libc::pthread_key_t = 0;
      let rc = unsafe { libc::pthread_key_create(&mut key, None) };
      if rc != 0 {
         break;
      }
      keys.push(key);
   }
   assert!(
      !keys.is_empty(),
      "expected to allocate pthread keys until exhaustion"
   );

   let baseline = used_memory();
   let (slots_before, in_use_before) = count_slots();
   assert_eq!(slots_before, 0);
   assert_eq!(in_use_before, 0);

   std::thread::spawn(|| {
      let layout = Layout::from_size_align(4096, 64).unwrap();
      let p = unsafe { alloc_raw(layout) };
      assert!(!p.is_null());
      // Intentionally keep live across thread exit so a leaked slot retains +4096.
      let _ = p;
   })
   .join()
   .unwrap();

   let (slots_after, in_use_after) = count_slots();
   assert_eq!(
      slots_after, 0,
      "expected no slot acquired when pthread_key_create fails"
   );
   assert_eq!(
      in_use_after, 0,
      "expected no leaked in_use slot when pthread_key_create fails"
   );
   assert_eq!(used_memory(), baseline + 4096);

   for k in keys {
      unsafe { libc::pthread_key_delete(k) };
   }
}

// Gated on `zmalloc_pthread_inject` (emitted by `crates/rust-zmalloc/build.rs` on
// the new allocator) because `record_init_or_fallback_with_key` does not exist on
// parent commit `4a68243`; gating keeps this file compiling on `4a68243` while
// covering `pthread_setspecific` failure (`EINVAL`) on the new code.
#[allow(unexpected_cfgs)]
#[cfg(all(unix, zmalloc_pthread_inject))]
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
