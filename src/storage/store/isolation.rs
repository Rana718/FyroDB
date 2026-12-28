use crossbeam_utils::CachePadded;
use parking_lot::lock_api::{GuardNoSend, RawRwLock as _};
use parking_lot::{Mutex, MutexGuard, RawRwLock};
use std::cell::Cell;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

/// Striped auxiliary slots for non-worker threads (expiry, AOF, search,
/// proxy) to avoid bouncing one lock line or sharing worker lines.
const AUX_SLOTS: usize = 4;

thread_local! {
   pub(crate) static CURRENT: Cell<(*const Isolation, bool)> = const { Cell::new((std::ptr::null(), false)) };
   static AUX_STRIPE: usize = {
      static NEXT: AtomicUsize = AtomicUsize::new(0);
      NEXT.fetch_add(1, Ordering::Relaxed) % AUX_SLOTS
   };
}

/// Keeps `MSET` apart from commands that look at several keys. Either side may
/// overlap with its own kind and with single-key commands.
#[derive(Default)]
struct Gate {
   batches: AtomicUsize,
   multi_key: AtomicUsize,
}

/// Exclusive holders in a row that may pass the locked slots on.
const MAX_HANDOFFS: u32 = 4;

#[derive(Default)]
struct Handoff {
   /// The previous holder left every slot locked for the next one.
   slots_locked: bool,
   streak: u32,
}

pub struct Isolation {
   /// One slot per worker, then `AUX_SLOTS` for every other thread.
   slots: Box<[CachePadded<RawRwLock>]>,
   gates: Box<[CachePadded<Gate>]>,
   workers: usize,
   writer: Mutex<Handoff>,
   /// Threads committed to locking `writer`; each leaves the count once it has.
   writers_waiting: AtomicUsize,
   /// Total exclusive-admission acquisitions (EVAL / EXEC / WATCH).
   exclusive_total: AtomicU64,
}

enum Held<'a> {
   Nested,
   Shared(
      &'a RawRwLock,
      Option<GuardNoSend>,
      Option<MultiKeyGuard<'a>>,
   ),
   Exclusive {
      isolation: &'a Isolation,
      guard: MutexGuard<'a, Handoff>,
   },
}

pub struct CommandGuard<'a> {
   held: Held<'a>,
   previous: (*const Isolation, bool),
   _thread: PhantomData<*mut ()>,
}

/// No `MSET` runs on another worker while this lives.
#[must_use]
pub struct MultiKeyGuard<'a>(&'a AtomicUsize);

impl Drop for MultiKeyGuard<'_> {
   #[inline]
   fn drop(&mut self) {
      self.0.fetch_sub(1, Ordering::Release);
   }
}

/// No command that looks at several keys runs while this lives.
#[must_use]
pub struct BatchGuard<'a>(&'a AtomicUsize);

impl Drop for BatchGuard<'_> {
   #[inline]
   fn drop(&mut self) {
      self.0.fetch_sub(1, Ordering::Release);
   }
}

impl Isolation {
   /// Waits for running batches, which are short and never wait for this side.
   #[inline]
   fn multi_key(&self, index: usize) -> MultiKeyGuard<'_> {
      let mine = &self.gates[index].multi_key;
      // Pairs with `try_batch`: one of the two sees the other.
      mine.fetch_add(1, Ordering::SeqCst);
      for gate in &self.gates {
         let backoff = crossbeam_utils::Backoff::new();
         while gate.batches.load(Ordering::SeqCst) != 0 {
            backoff.snooze();
         }
      }
      MultiKeyGuard(mine)
   }

   #[inline]
   fn try_batch(&self, worker: usize) -> Option<BatchGuard<'_>> {
      let mine = &self.gates.get(worker)?.batches;
      mine.fetch_add(1, Ordering::SeqCst);
      let guard = BatchGuard(mine);
      let free = self
         .gates
         .iter()
         .all(|gate| gate.multi_key.load(Ordering::SeqCst) == 0);
      free.then_some(guard)
   }

   pub(super) fn new(workers: usize) -> Self {
      let workers = workers.max(1);
      Self {
         slots: (0..workers + AUX_SLOTS)
            .map(|_| CachePadded::new(RawRwLock::INIT))
            .collect::<Vec<_>>()
            .into_boxed_slice(),
         gates: (0..workers + AUX_SLOTS)
            .map(|_| Default::default())
            .collect(),
         workers,
         writer: Mutex::default(),
         writers_waiting: AtomicUsize::new(0),
         exclusive_total: AtomicU64::new(0),
      }
   }

   #[inline]
   pub(super) fn enter(&self, worker: usize, mode: IsolationMode) -> CommandGuard<'_> {
      let previous = CURRENT.get();
      let exclusive = matches!(mode, IsolationMode::Exclusive);
      let held = if std::ptr::eq(previous.0, self) {
         assert!(
            !exclusive || previous.1,
            "command isolation cannot be upgraded"
         );
         Held::Nested
      } else {
         match mode {
            IsolationMode::Exclusive => {
               self.exclusive_total.fetch_add(1, Ordering::Relaxed);
               self.writers_waiting.fetch_add(1, Ordering::Relaxed);
               let mut guard = self.writer.lock();
               self.writers_waiting.fetch_sub(1, Ordering::Relaxed);
               if std::mem::take(&mut guard.slots_locked) {
                  guard.streak += 1;
               } else {
                  guard.streak = 0;
                  for slot in &self.slots {
                     slot.lock_exclusive();
                  }
               }
               CURRENT.set((self, true));
               Held::Exclusive {
                  isolation: self,
                  guard,
               }
            }
            IsolationMode::Shared => {
               // Auxiliary threads (and out-of-range indexes) use the reserved
               // stripes after the worker slots, never a worker's line.
               let index = if worker < self.workers {
                  worker
               } else {
                  self.workers + AUX_STRIPE.with(|stripe| *stripe)
               };
               let slot = &*self.slots[index];
               let guard = slot.lock_shared();
               // Only workers tell which commands touch a single key.
               let multi_key = (index >= self.workers).then(|| self.multi_key(index));
               CURRENT.set((self, false));
               Held::Shared(slot, Some(guard), multi_key)
            }
         }
      };
      CommandGuard {
         held,
         previous,
         _thread: PhantomData,
      }
   }
}

pub enum IsolationMode {
   Shared,
   Exclusive,
}

impl Drop for CommandGuard<'_> {
   #[inline]
   fn drop(&mut self) {
      CURRENT.set(self.previous);
      match &mut self.held {
         Held::Nested => {}
         Held::Shared(slot, guard, multi_key) => {
            drop(multi_key.take());
            if let Some(g) = guard.take() {
               unsafe { slot.unlock_shared(g) };
            }
         }
         Held::Exclusive { isolation, guard } => {
            // Whoever is counted here will take the mutex, so the slots cannot
            // stay locked with nobody to release them.
            if guard.streak < MAX_HANDOFFS && isolation.writers_waiting.load(Ordering::Relaxed) != 0
            {
               guard.slots_locked = true;
               return;
            }
            for slot in isolation.slots.iter().rev() {
               unsafe { slot.unlock_exclusive(GuardNoSend::new()) };
            }
         }
      }
   }
}

impl super::Store {
   /// Configured worker slots, excluding the auxiliary slots.
   #[inline(always)]
   pub(crate) fn worker_capacity(&self) -> usize {
      self.isolation.workers
   }

   /// Total exclusive-admission acquisitions (EVAL / EXEC / WATCH).
   pub fn isolation_exclusive_total(&self) -> u64 {
      self
         .isolation
         .exclusive_total
         .load(std::sync::atomic::Ordering::Relaxed)
   }

   #[inline]
   pub fn command_guard(&self, worker: usize) -> CommandGuard<'_> {
      self.isolation.enter(worker, IsolationMode::Shared)
   }

   /// For a worker's command that looks at more than one key.
   #[inline]
   pub(crate) fn multi_key_guard(&self, worker: usize) -> MultiKeyGuard<'_> {
      self.isolation.multi_key(worker.min(self.isolation.workers))
   }

   /// For an `MSET` under the shared guard of `worker`.
   #[inline]
   pub(crate) fn try_batch_guard(&self, worker: usize) -> Option<BatchGuard<'_>> {
      self.isolation.try_batch(worker)
   }

   pub fn atomic_command_guard(&self) -> CommandGuard<'_> {
      self.isolation.enter(usize::MAX, IsolationMode::Exclusive)
   }
}

#[cfg(test)]
mod aux_slot_tests {
   use super::*;

   #[test]
   fn auxiliary_threads_spread_over_reserved_slots_and_exclusive_still_waits() {
      let isolation = std::sync::Arc::new(Isolation::new(2));
      // Which slot each of several auxiliary threads takes.
      let used: std::collections::HashSet<usize> = (0..16)
         .map(|_| {
            let isolation = std::sync::Arc::clone(&isolation);
            std::thread::spawn(move || {
               let guard = isolation.enter(usize::MAX, IsolationMode::Shared);
               let Held::Shared(slot, ..) = &guard.held else {
                  panic!("shared")
               };
               let index = isolation
                  .slots
                  .iter()
                  .position(|s| std::ptr::eq(&**s, *slot))
                  .unwrap();
               drop(guard);
               index
            })
            .join()
            .unwrap()
         })
         .collect();
      assert!(
         used.iter().all(|&i| i >= 2),
         "auxiliary threads never use a worker slot"
      );
      assert!(
         used.len() > 1,
         "auxiliary threads are striped, not all on one line"
      );

      // An exclusive holder still excludes every auxiliary stripe.
      let exclusive = isolation.enter(0, IsolationMode::Exclusive);
      let blocked = {
         let isolation = std::sync::Arc::clone(&isolation);
         std::thread::spawn(move || {
            let started = std::time::Instant::now();
            let _guard = isolation.enter(usize::MAX, IsolationMode::Shared);
            started.elapsed()
         })
      };
      std::thread::sleep(std::time::Duration::from_millis(50));
      drop(exclusive);
      assert!(blocked.join().unwrap() >= std::time::Duration::from_millis(40));
   }
}
