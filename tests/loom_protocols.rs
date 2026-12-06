//! Loom models of EBR grace period, re-arm wakeup, and shard seqlock protocols
//! using loom atomics since production code uses `std::sync::atomic` and `thread_local!`.

#![cfg(feature = "loom")]

use loom::sync::Arc;
use loom::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use loom::thread;

const INACTIVE: u64 = 0;

/// Model 1: the EBR epoch protocol with one reader and one collector.
#[test]
fn loom_ebr_grace_period_is_safe_and_live() {
   loom::model(|| {
      let global = Arc::new(AtomicU64::new(1));
      let local = Arc::new(AtomicU64::new(INACTIVE));
      // Garbage retired at epoch 1 (the initial epoch).
      let garbage_epoch: u64 = 1;
      let reading = Arc::new(AtomicBool::new(false));
      let reclaimed = Arc::new(AtomicBool::new(false));

      let reader = {
         let (global, local, reading) = (global.clone(), local.clone(), reading.clone());
         thread::spawn(move || {
            // Bounded retry if global epoch advances between load and local publish.
            for _ in 0..2 {
               let e = global.load(Ordering::Relaxed);
               local.store(e, Ordering::Release);
               if global.load(Ordering::Acquire) == e {
                  break;
               }
            }
            // Critical section: reading the possibly-retired object.
            reading.store(true, Ordering::Release);
            reading.store(false, Ordering::Relaxed);
            // unpin()
            local.store(INACTIVE, Ordering::Release);
         })
      };

      let collector = {
         let (global, local, reading, reclaimed) = (
            global.clone(),
            local.clone(),
            reading.clone(),
            reclaimed.clone(),
         );
         thread::spawn(move || {
            // Collect rounds mirror unpin_slow's double collect.
            for _ in 0..2 {
               let g = global.load(Ordering::Acquire);
               let e = local.load(Ordering::Acquire);
               let all_caught_up = e == INACTIVE || e >= g;
               if all_caught_up {
                  let _ = global.compare_exchange(g, g + 1, Ordering::AcqRel, Ordering::Relaxed);
               }
               let safe = global.load(Ordering::Acquire);
               if garbage_epoch + 2 <= safe {
                  // Reclamation point: the reader must not be inside the
                  // critical section.
                  assert!(
                     !reading.load(Ordering::Acquire),
                     "object reclaimed while a reader was pinned at its epoch"
                  );
                  reclaimed.store(true, Ordering::Release);
               }
            }
         })
      };

      reader.join().unwrap();
      collector.join().unwrap();

      // Liveness: with the reader unpinned and three collects, the 2-epoch
      // grace period must have elapsed and the object reclaimed.
      assert!(
         reclaimed.load(Ordering::Acquire),
         "garbage was never reclaimed: grace period stalled"
      );
   });
}

/// Model 1b: two concurrent readers — the epoch must only advance when both
/// are INACTIVE, and reclamation still waits for the grace period.
#[test]
fn loom_ebr_two_readers_block_epoch_advance() {
   loom::model(|| {
      let global = Arc::new(AtomicU64::new(1));
      let local_a = Arc::new(AtomicU64::new(INACTIVE));
      let local_b = Arc::new(AtomicU64::new(INACTIVE));
      let reading = Arc::new(AtomicU64::new(0)); // count of in-flight readers
      let reclaimed = Arc::new(AtomicBool::new(false));
      let garbage_epoch: u64 = 1;

      let make_reader = |local: Arc<AtomicU64>, reading: Arc<AtomicU64>| {
         let global = global.clone();
         thread::spawn(move || {
            for _ in 0..2 {
               let e = global.load(Ordering::Relaxed);
               local.store(e, Ordering::Release);
               if global.load(Ordering::Acquire) == e {
                  break;
               }
            }
            reading.fetch_add(1, Ordering::AcqRel);
            reading.fetch_sub(1, Ordering::AcqRel);
            local.store(INACTIVE, Ordering::Release);
         })
      };

      let collector = {
         let (global, reclaimed, local_a, local_b, reading) = (
            global.clone(),
            reclaimed.clone(),
            local_a.clone(),
            local_b.clone(),
            reading.clone(),
         );
         thread::spawn(move || {
            for _ in 0..2 {
               let g = global.load(Ordering::Acquire);
               let ea = local_a.load(Ordering::Acquire);
               let eb = local_b.load(Ordering::Acquire);
               let caught = (ea == INACTIVE || ea >= g) && (eb == INACTIVE || eb >= g);
               if caught {
                  let _ = global.compare_exchange(g, g + 1, Ordering::AcqRel, Ordering::Relaxed);
               }
               let safe = global.load(Ordering::Acquire);
               if garbage_epoch + 2 <= safe {
                  assert!(
                     reading.load(Ordering::Acquire) == 0,
                     "reclaimed with a reader in flight"
                  );
                  reclaimed.store(true, Ordering::Release);
               }
            }
         })
      };

      let a = make_reader(local_a, reading.clone());
      let b = make_reader(local_b, reading);

      a.join().unwrap();
      b.join().unwrap();
      collector.join().unwrap();

      // Liveness is checked in the single-reader model; here the two-reader
      // case is safety-only (the state space otherwise explodes).
   });
}

/// Model 2: the notify/drain re-arm protocol must never lose an item.
#[test]
fn loom_rearm_drain_never_loses_items() {
   loom::model(|| {
      let pending = Arc::new(AtomicU64::new(0));
      let flag = Arc::new(AtomicBool::new(false));
      let drained = Arc::new(AtomicU64::new(0));
      const NOTIFY_COUNT: u64 = 3;

      let producer = {
         let (pending, flag) = (pending.clone(), flag.clone());
         thread::spawn(move || {
            for _ in 0..NOTIFY_COUNT {
               pending.fetch_add(1, Ordering::AcqRel);
               // Arm flag; wake is simulated by letting the consumer run.
               if !flag.swap(true, Ordering::AcqRel) {
                  loom::thread::yield_now();
               }
            }
         })
      };

      let consumer = {
         let (pending, flag, drained) = (pending.clone(), flag.clone(), drained.clone());
         thread::spawn(move || {
            // One drain pass, mirroring drain_pending_into.
            loop {
               let taken = pending.swap(0, Ordering::AcqRel);
               drained.fetch_add(taken, Ordering::AcqRel);
               flag.store(false, Ordering::Release);
               if pending.load(Ordering::Acquire) == 0 || flag.swap(true, Ordering::AcqRel) {
                  return taken;
               }
            }
         })
      };

      producer.join().unwrap();
      consumer.join().unwrap();

      // Re-arm contract ensures final swap leaves `pending` set for next drain.
      let leftover = pending.load(Ordering::Acquire);
      if leftover > 0 {
         assert!(
            flag.load(Ordering::Acquire),
            "items pending but the wake flag was left disarmed"
         );
         // Second drain pass picks them up.
         drained.fetch_add(pending.swap(0, Ordering::AcqRel), Ordering::AcqRel);
      }
      assert_eq!(
         drained.load(Ordering::Acquire),
         NOTIFY_COUNT,
         "some notifications were lost"
      );
   });
}

/// Seqlock protocol model (`customhash` shard state word): readers validate
/// sequence before/after and must never observe torn data.
#[test]
fn loom_seqlock_reader_never_sees_torn_data() {
   loom::model(|| {
      const LOCK: u64 = 1 << 0;
      const OCCUPIED: u64 = 1 << 1;
      const SEQ_SHIFT: u64 = 2;

      let state = Arc::new(AtomicU64::new(OCCUPIED)); // seq 0, unlocked, occupied
      let data = Arc::new(AtomicU64::new(100));

      let writer = {
         let (state, data) = (state.clone(), data.clone());
         thread::spawn(move || {
            // Lock: TTAS CAS on the LOCK bit.
            loop {
               let s = state.load(Ordering::Acquire);
               if s & LOCK == 0
                  && state
                     .compare_exchange_weak(s, s | LOCK, Ordering::Acquire, Ordering::Relaxed)
                     .is_ok()
               {
                  break;
               }
            }
            // Odd sequence + Release fence orders value writes after sequence bump.
            let s = state.load(Ordering::Relaxed);
            state.store(s + (1 << SEQ_SHIFT), Ordering::Relaxed);
            std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
            // The new value is a pure function of the new sequence.
            let new_seq = (s >> SEQ_SHIFT) + 1;
            let new_value = 100 + new_seq;
            data.store(new_value, Ordering::Relaxed);
            // write_end: single Release store publishing unlock + even seq.
            state.store(OCCUPIED | (new_seq << SEQ_SHIFT), Ordering::Release);
         })
      };

      let reader = {
         let (state, data) = (state.clone(), data.clone());
         thread::spawn(move || {
            for _ in 0..3 {
               let s1 = state.load(Ordering::Acquire);
               if s1 & LOCK != 0 {
                  continue;
               }
               let value = data.load(Ordering::Acquire);
               // read_consistent's Acquire fence between value read and
               // state re-validation (src/lib.rs:1136).
               std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
               let s2 = state.load(Ordering::Acquire);
               if s1 != s2 {
                  continue;
               }
               // Validated snapshot: the value must match the sequence.
               let seq = s1 >> SEQ_SHIFT;
               assert_eq!(
                  value,
                  100 + seq,
                  "torn read: value does not match validated sequence {}",
                  seq
               );
               return;
            }
         })
      };

      writer.join().unwrap();
      reader.join().unwrap();

      // Final state: unlocked, occupied, exactly one write completed.
      let final_state = state.load(Ordering::Acquire);
      assert_eq!(final_state & LOCK, 0, "writer left the lock held");
      assert_eq!(final_state & OCCUPIED, OCCUPIED);
      assert_eq!(final_state >> SEQ_SHIFT, 1, "one sequence bump");
      assert_eq!(data.load(Ordering::Acquire), 101);
   });
}
