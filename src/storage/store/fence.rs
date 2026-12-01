use super::*;

/// Writers increment per-worker counters; a fence holder sets the flag
/// and waits for all counters to drain before proceeding.
pub(super) struct WriteFence {
   /// In-flight write count per worker. Uncontended: one worker owns each.
   pub(super) in_flight: Box<[CachePadded<AtomicUsize>]>,
   /// Set while a fence holder is draining or holding the barrier.
   pub(super) engaged: AtomicBool,
   pub(super) gate: parking_lot::Mutex<()>,
}

impl WriteFence {
   pub(super) fn new(workers: usize) -> Self {
      Self {
         in_flight: (0..workers.max(1))
            .map(|_| CachePadded::new(AtomicUsize::new(0)))
            .collect::<Vec<_>>()
            .into_boxed_slice(),
         engaged: AtomicBool::new(false),
         gate: parking_lot::Mutex::new(()),
      }
   }
}

/// Held for the duration of one write command.
pub struct WriteTicket<'a> {
   pub(super) slot: Option<&'a AtomicUsize>,
   pub(super) _gate: Option<parking_lot::MutexGuard<'a, ()>>,
}

impl Drop for WriteTicket<'_> {
   #[inline(always)]
   fn drop(&mut self) {
      if let Some(slot) = self.slot {
         slot.fetch_sub(1, Ordering::Release);
      }
   }
}

/// Held while a bulk cluster operation needs a stable view of the keyspace.
pub struct WriteFenceGuard<'a> {
   pub(super) fence: &'a WriteFence,
   pub(super) _gate: parking_lot::MutexGuard<'a, ()>,
}

impl Drop for WriteFenceGuard<'_> {
   fn drop(&mut self) {
      self.fence.engaged.store(false, Ordering::Release);
   }
}

impl Store {
   #[inline]
   fn try_begin_write(&self, worker: usize) -> Option<WriteTicket<'_>> {
      let fence = &self.cluster_write_fence;
      let slot = &**fence.in_flight.get(worker)?;
      slot.fetch_add(1, Ordering::SeqCst);
      if !fence.engaged.load(Ordering::SeqCst) {
         return Some(WriteTicket {
            slot: Some(slot),
            _gate: None,
         });
      }
      slot.fetch_sub(1, Ordering::Release);
      None
   }

   /// Taken inside command isolation, never before it.
   #[inline]
   pub fn begin_write(&self, worker: usize) -> WriteTicket<'_> {
      self.try_begin_write(worker).unwrap_or_else(|| WriteTicket {
         slot: None,
         _gate: Some(self.cluster_write_fence.gate.lock()),
      })
   }

   /// Exclusive isolation plus a ticket. Waits for the fence with neither held,
   /// so reads on other workers go on.
   pub fn begin_atomic_write(&self, worker: usize) -> (WriteTicket<'_>, super::CommandGuard<'_>) {
      let fence = &self.cluster_write_fence;
      loop {
         if fence.engaged.load(Ordering::SeqCst) || worker >= fence.in_flight.len() {
            drop(fence.gate.lock());
         }
         let isolation = self.atomic_command_guard();
         if let Some(ticket) = self.try_begin_write(worker) {
            return (ticket, isolation);
         }
         if worker >= fence.in_flight.len() {
            return (self.begin_write(worker), isolation);
         }
      }
   }

   pub fn drain_writes(&self) {
      let _guard = self.cluster_write_guard();
   }

   /// Slot migration and snapshot bootstrap need a stable keyspace,
   /// not writer exclusion.
   pub fn cluster_write_guard(&self) -> WriteFenceGuard<'_> {
      let fence = &self.cluster_write_fence;
      let gate = fence.gate.lock();
      fence.engaged.store(true, Ordering::SeqCst);
      for slot in fence.in_flight.iter() {
         while slot.load(Ordering::SeqCst) != 0 {
            std::hint::spin_loop();
         }
      }
      WriteFenceGuard { fence, _gate: gate }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn overlapping_fence_requests_each_keep_the_fence_engaged() {
      let store = Store::with_config_workers(1, 16, 2);
      let start = std::sync::Barrier::new(2);
      std::thread::scope(|scope| {
         for _ in 0..2 {
            scope.spawn(|| {
               start.wait();
               for _ in 0..500 {
                  let _guard = store.cluster_write_guard();
                  std::thread::yield_now();
                  assert!(store.cluster_write_fence.engaged.load(Ordering::SeqCst));
               }
            });
         }
      });
   }

   #[test]
   fn batches_scripts_and_snapshots_never_wait_for_each_other_in_a_circle() {
      let store = std::sync::Arc::new(Store::with_config_workers(1, 16, 3));
      let (done, finished) = std::sync::mpsc::channel();
      for role in 0..6 {
         let (store, done) = (std::sync::Arc::clone(&store), done.clone());
         std::thread::spawn(move || {
            for _ in 0..2000 {
               match role {
                  0 | 1 => {
                     let _batch = store.command_guard(role);
                     drop(store.begin_write(role));
                     drop(store.begin_write(role));
                  }
                  2 => drop(store.begin_atomic_write(role)),
                  3 => {
                     let boundary = store.command_guard(usize::MAX);
                     let _fence = store.cluster_write_guard();
                     drop(boundary);
                  }
                  4 => {
                     let _cluster_command = store.atomic_command_guard();
                     store.drain_writes();
                  }
                  _ => drop(store.begin_atomic_write(99)),
               }
            }
            done.send(()).unwrap();
         });
      }
      for _ in 0..6 {
         finished
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("deadlock");
      }
   }
}
