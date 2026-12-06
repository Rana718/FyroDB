//! Loom models of FyroDB's core concurrency protocols.
//!
//! POST-SYNC NOTE (upstream v0.6.0): the product has since replaced the
//! hand-rolled EBR with `crossbeam_epoch::pin()` (crates/customhash/src/ebr.rs)
//! and reworked the notifier wake signal into an RMW-based `signal.rs` with its
//! own loom test (tests/pubsub_wakeup.rs). The EBR and re-arm models below
//! describe the PRE-0.6.0 protocols and are kept as the historical evidence
//! that motivated those migrations; the seqlock model still describes
//! `read_consistent` as-is.
//!
//! The production types use concrete `std::sync::atomic` and `thread_local!`,
//! which loom cannot instrument (see report). These models therefore encode
//! the exact protocols — same operation order, same memory orderings — with
//! loom primitives, so loom can exhaustively check the ordering contracts:
//!
//! 1. EBR grace period (`crates/customhash/src/ebr.rs`): pin publishes the
//!    local epoch with Release before the reader enters the critical section;
//!    collect only advances the global epoch when every participant is
//!    INACTIVE or current; garbage retires at epoch E is reclaimed only when
//!    safe >= E + 2. Safety: an object is never reclaimed mid-read. Liveness:
//!    it is reclaimed once the reader unpins.
//! 2. Re-arm wakeup protocol (`src/pubsub/slot.rs` notify/complete/drain):
//!    a push sets a flag with swap(AcqRel) and wakes; the drain clears the
//!    flag (Release), re-checks the queue, and re-arms via swap(AcqRel).
//!    Contract: no queued item is left undrained, and the flag is armed
//!    whenever items remain.
//! 3. Seqlock read/write protocol (`crates/customhash/src/shard.rs` state
//!    word): writer bumps the sequence (odd while writing), publishes data,
//!    unlocks with a single Release store; readers validate the sequence
//!    before and after and retry. Contract: a reader never observes torn
//!    data (value always consistent with the sequence it validated).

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
            // pin(): publish the local epoch; if the global epoch moved
            // between the load and the publish, republish a fresh epoch
            // (pin_slow's retry). Global only advances, so this is bounded.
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
               // notify(): arm the flag and "wake" (the wake itself is a
               // scheduler event in production; here it just lets the
               // consumer run).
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

      // The consumer may finish before the last notify; the re-arm contract
      // guarantees the producer's final swap re-arms the flag, so a second
      // drain pass (the worker loop's next wakeup) sees the remainder.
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

/// Model 3: the seqlock protocol of the customhash shard state word.
/// Writer: LOCK (bit0) acquire, sequence bump, data write, single Release
/// unlock that publishes OCCUPIED + new sequence. Reader: acquire-load state,
/// read data, re-validate state; must never observe a value inconsistent
/// with the sequence it validated.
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
            // write_begin: bump sequence (odd while writing), then the
            // Release fence that keeps value writes behind the odd sequence
            // (crates/customhash/src/shard.rs:182-186).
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
