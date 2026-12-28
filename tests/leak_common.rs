#![allow(dead_code)]
//! Leak-suite helpers: drain EBR + purge allocator before/after `ops`, then
//! assert `rust_zmalloc::used_memory()` stays within tolerance (no buffered TLS deltas).

/// Library only wires `Zmalloc` in `main.rs`; test binaries need it explicitly
/// so `Vec`/`Box` allocations are visible to `used_memory()`.
#[global_allocator]
static ZMALLOC: rust_zmalloc::Zmalloc = rust_zmalloc::Zmalloc;

/// Serializes tests within one binary because `used_memory()` is process-global.
pub static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

thread_local! {
   static DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Reentrant wrapper around `LOCK` (std Mutex is non-reentrant).
pub struct SerialGuard {
   _inner: Option<std::sync::MutexGuard<'static, ()>>,
}

impl Drop for SerialGuard {
   fn drop(&mut self) {
      DEPTH.with(|d| d.set(d.get() - 1));
   }
}

pub fn guard() -> SerialGuard {
   let inner = if DEPTH.with(std::cell::Cell::get) == 0 {
      Some(
         LOCK
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
      )
   } else {
      None
   };
   DEPTH.with(|d| d.set(d.get() + 1));
   SerialGuard { _inner: inner }
}

/// Drain EBR garbage and return released allocator pages to the OS.
pub fn drain() {
   customhash::force_collect_quiescent();
   rust_zmalloc::purge();
}

/// Tracked live bytes (requested heap bytes plus page-rounded `mmap` allocations;
/// exact when synchronized/quiescent, approximate under concurrent activity).
pub fn used() -> usize {
   rust_zmalloc::used_memory()
}

/// Drains EBR/allocator repeatedly until async teardown stabilizes; genuine leaks
/// remain elevated across all retries.
fn settle(before: usize, tolerance: usize, attempts: usize) -> (usize, usize) {
   let mut after = used();
   for i in 0..attempts {
      drain();
      after = used();
      if after.saturating_sub(before) <= tolerance {
         return (after, i + 1);
      }
      std::thread::sleep(std::time::Duration::from_millis(25));
   }
   (after, attempts)
}

/// Asserts `used_memory()` returns within `tolerance` bytes of baseline after `ops`.
pub fn assert_no_leak(tolerance: usize, ops: impl FnOnce()) {
   let _g = guard();
   drain();
   let before = used();

   ops();

   let (after, attempts) = settle(before, tolerance, 24);

   let leaked = after.saturating_sub(before);
   assert!(
      leaked <= tolerance,
      "leaked {leaked} bytes (baseline {before}, final {after}, tolerance {tolerance}, \
       stable after {attempts} settle attempts)"
   );
}

/// Like [`assert_no_leak`], returning the delta instead (for positive-control tests).
pub fn measure(ops: impl FnOnce()) -> usize {
   let _g = guard();
   drain();
   let before = used();

   ops();

   let (after, _attempts) = settle(before, 0, 24);

   after.saturating_sub(before)
}

/// Deliberately leaks `size` bytes as a positive control for [`measure`].
pub fn intentional_leak(size: usize) {
   let v = vec![0u8; size];
   std::mem::forget(v);
}

/// Warms steady-state retained capacity (e.g. shard arrays), then asserts
/// `repeats` identical cycles grow by at most `tolerance`.
pub fn assert_stable_across_cycles(tolerance: usize, repeats: usize, mut ops: impl FnMut()) {
   let _g = guard();
   // Warm-up run: grow/allocate everything the workload will touch.
   ops();
   drain();
   let baseline = used();

   for round in 1..=repeats {
      ops();
      let (now, _attempts) = settle(baseline, tolerance, 24);
      let growth = now.saturating_sub(baseline);
      assert!(
         growth <= tolerance,
         "cycle {round}/{repeats} grew the footprint by {growth} bytes \
          (baseline {baseline}, now {now}, tolerance {tolerance})"
      );
   }
}
