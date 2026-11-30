//! The lock-free value copy in customhash (`Entry::peek`) against both writer protocols.
//! The mutants drop one fence each, and loom must find the torn read they allow.

use customhash::{STATE_LOCK, STATE_MATCH_MASK, STATE_OCCUPIED, STATE_SEQ_MASK, bump_seq};
use loom::sync::Arc;
use loom::sync::atomic::Ordering::{Acquire, Relaxed, Release};
use loom::sync::atomic::{AtomicU64, fence};
use loom::thread;

#[derive(Clone, Copy, PartialEq)]
enum Fences {
   Both,
   NoReader,
   NoWriter,
}

#[derive(Clone, Copy)]
enum Writer {
   /// `state_lock`, `write_begin`, `write_end`.
   LockThenBump,
   /// `insert_or_update_slot_fast`: one CAS locks and bumps, then `unlock_write`.
   LockAndBump,
}

struct Entry {
   state: AtomicU64,
   value: [AtomicU64; 2],
}

impl Entry {
   fn lock(&self, next: impl Fn(u64) -> u64) -> u64 {
      loop {
         let current = self.state.load(Relaxed);
         if current & STATE_LOCK == 0
            && self
               .state
               .compare_exchange(current, next(current), Acquire, Relaxed)
               .is_ok()
         {
            return next(current);
         }
         thread::yield_now();
      }
   }

   fn write(&self, value: u64, writer: Writer, fences: Fences) {
      let locked = match writer {
         Writer::LockThenBump => {
            self.lock(|s| s | STATE_LOCK);
            let bumped = bump_seq(self.state.load(Relaxed));
            self.state.store(bumped, Relaxed);
            bumped
         }
         Writer::LockAndBump => self.lock(|s| bump_seq(s) | STATE_LOCK),
      };
      if fences != Fences::NoWriter {
         fence(Release);
      }
      self
         .value
         .iter()
         .for_each(|word| word.store(value, Relaxed));
      self.state.store(bump_seq(locked) & !STATE_LOCK, Release);
   }

   /// The sequence has 14 bits: a reader stalled for exactly 8,192 writes of one
   /// entry (two bumps each) would accept a torn copy. Not modelled.
   fn peek(&self, fences: Fences) -> Option<[u64; 2]> {
      let state = self.state.load(Acquire);
      if state & STATE_MATCH_MASK != STATE_OCCUPIED {
         return None;
      }
      let copy = [self.value[0].load(Relaxed), self.value[1].load(Relaxed)];
      let unchanged = if fences == Fences::NoReader {
         self.state.load(Acquire) == state
      } else {
         fence(Acquire);
         self.state.load(Relaxed) == state
      };
      unchanged.then_some(copy)
   }
}

/// Every copy a reader accepts must be one committed value, and never older than
/// one it accepted before.
fn explore(writer: Writer, fences: Fences, writes: u64, readers: usize, bound: Option<usize>) {
   let mut model = loom::model::Builder::new();
   model.preemption_bound = bound;
   model.check(move || {
      let entry = Arc::new(Entry {
         state: AtomicU64::new(STATE_OCCUPIED),
         value: [AtomicU64::new(0), AtomicU64::new(0)],
      });
      let handles: Vec<_> = (0..readers)
         .map(|_| {
            let entry = entry.clone();
            thread::spawn(move || {
               let mut last = 0;
               for _ in 0..2 {
                  if let Some([a, b]) = entry.peek(fences) {
                     assert_eq!(a, b, "torn");
                     assert!(a >= last, "went back in time");
                     last = a;
                  }
               }
            })
         })
         .collect();
      for value in 1..=writes {
         entry.write(value, writer, fences);
      }
      handles.into_iter().for_each(|h| h.join().unwrap());
      assert_eq!(entry.peek(fences), Some([writes; 2]));
   });
}

fn finds_a_torn_read(writer: Writer, fences: Fences) -> bool {
   let failure = std::panic::catch_unwind(|| explore(writer, fences, 1, 1, None));
   let Err(payload) = failure else {
      return false;
   };
   let text = payload.downcast_ref::<String>().map_or_else(
      || payload.downcast_ref::<&str>().copied().unwrap_or_default(),
      |s| s,
   );
   text.contains("torn")
}

#[test]
fn a_copy_is_never_torn() {
   for writer in [Writer::LockThenBump, Writer::LockAndBump] {
      explore(writer, Fences::Both, 1, 1, None);
      explore(writer, Fences::Both, 2, 1, Some(2));
      explore(writer, Fences::Both, 1, 2, Some(2));
   }
}

#[test]
fn two_writers_and_a_reader_never_tear() {
   for writer in [Writer::LockThenBump, Writer::LockAndBump] {
      let mut model = loom::model::Builder::new();
      model.preemption_bound = Some(2);
      model.check(move || {
         let entry = Arc::new(Entry {
            state: AtomicU64::new(STATE_OCCUPIED),
            value: [AtomicU64::new(0), AtomicU64::new(0)],
         });
         let writers: Vec<_> = (1..=2)
            .map(|value| {
               let entry = entry.clone();
               thread::spawn(move || entry.write(value, writer, Fences::Both))
            })
            .collect();
         if let Some([a, b]) = entry.peek(Fences::Both) {
            assert_eq!(a, b, "torn");
         }
         writers.into_iter().for_each(|h| h.join().unwrap());
      });
   }
}

#[test]
fn the_model_rejects_a_reader_without_its_fence() {
   assert!(finds_a_torn_read(Writer::LockThenBump, Fences::NoReader));
   assert!(finds_a_torn_read(Writer::LockAndBump, Fences::NoReader));
}

#[test]
fn the_model_rejects_a_writer_without_its_fence() {
   assert!(finds_a_torn_read(Writer::LockThenBump, Fences::NoWriter));
   assert!(finds_a_torn_read(Writer::LockAndBump, Fences::NoWriter));
}

#[test]
fn the_sequence_wraps_inside_its_own_bits() {
   let last = STATE_OCCUPIED | STATE_SEQ_MASK;
   assert_eq!(bump_seq(last), STATE_OCCUPIED);
   assert_eq!(STATE_SEQ_MASK.count_ones(), 14);
}
