#![allow(dead_code)]
//! Shared helpers for the leak-detection suite (`tests/leak_*.rs`).
//!
//! Leak-check idiom used across the suite:
//!
//! 1. Drain once so pre-existing EBR garbage / allocator churn is flushed.
//! 2. Snapshot `rust_zmalloc::used_memory()` — a per-thread-slot counter of
//!    tracked live bytes (requested heap bytes plus page-rounded `mmap`
//!    allocations, not RSS); exact when synchronized/quiescent, approximate
//!    under concurrent churn.
//! 3. Run the stress ops.
//! 4. Drain again: `customhash::force_collect_quiescent()` retires all EBR
//!    garbage (shard tables, entry boxes) and `rust_zmalloc::purge()` asks
//!    mimalloc to release muzzy pages. Skipping the drain produces false
//!    positives — this is the same logic the production maintenance loop in
//!    `src/main.rs` runs every 100 ticks.
//! 5. Assert the delta is within tolerance.
//!
//! Note on per-thread slot accounting: `used_memory()` sums `EXITED_TOTAL` and
//! every `ThreadSlot` without a global snapshot lock. Each tracked alloc/dealloc
//! updates its thread-local slot immediately (there is no deferred thread-local
//! delta buffering); small (<= tolerance) slack absorbs async EBR/pool teardown
//! and minor concurrent churn, while multi-KiB growth indicates a leak.

/// Install the tracked allocator in every leak test binary. The library
/// itself only wires `Zmalloc` as the global allocator in `src/main.rs`;
/// without this, test binaries use the System allocator and ordinary
/// Vec/Box allocations are invisible to `used_memory()`.
#[global_allocator]
static ZMALLOC: rust_zmalloc::Zmalloc = rust_zmalloc::Zmalloc;

/// Serializes every leak test within one test binary. `used_memory()` is a
/// process-global counter, and cargo runs a binary's tests in parallel —
/// concurrent allocations from another test would look like leaks. cargo
/// runs test *binaries* one at a time, so this lock is sufficient.
pub static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

thread_local! {
   static DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Reentrant guard: a test may hold it for its whole duration while the
/// assert helpers acquire it again internally. (std Mutex is not
/// reentrant, so depth is tracked per thread.)
pub struct SerialGuard {
   _inner: Option<std::sync::MutexGuard<'static, ()>>,
}

impl Drop for SerialGuard {
   fn drop(&mut self) {
      DEPTH.with(|d| d.set(d.get() - 1));
   }
}

pub fn guard() -> SerialGuard {
   let inner = if DEPTH.with(|d| d.get()) == 0 {
      Some(LOCK.lock().unwrap_or_else(|e| e.into_inner()))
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

/// Settle the counter after `ops`: drain repeatedly and return the final
/// reading once growth stops (EBR reclamation and buffer-pool teardown
/// release memory in bursts over a few milliseconds). Retries absorb
/// async teardown from background worker threads; a genuine leak keeps
/// the elevated reading through every attempt.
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

/// Run `ops` and assert that the store's live allocation counter returned to
/// within `tolerance` bytes of the baseline. `ops` must leave every resource
/// it allocated dropped; anything still alive after `ops` counts as a leak.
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

/// Like [`assert_no_leak`] but returns the measured delta instead of
/// asserting — used by the positive-control test that proves the harness
/// would flag a genuine leak (`mem::forget`) without failing itself.
pub fn measure(ops: impl FnOnce()) -> usize {
   let _g = guard();
   drain();
   let before = used();

   ops();

   let (after, _attempts) = settle(before, 0, 24);

   after.saturating_sub(before)
}

/// Allocate `size` bytes and deliberately forget them. Used with
/// [`measure`] as a positive control: the returned delta must exceed any
/// sane tolerance, proving the counter actually tracks real leaks.
pub fn intentional_leak(size: usize) {
   let v = vec![0u8; size];
   std::mem::forget(v);
}

/// Stability check for structures that intentionally *retain* capacity
/// (shard slot arrays grow and never shrink, like a Redis dict). Runs
/// `ops` once to establish the steady-state footprint, then asserts that
/// `repeats` identical runs add nothing beyond `tolerance`. A leak shows
/// up as linear growth across repeats; by-design retention does not.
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
