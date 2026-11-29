use customhash::CustomMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[derive(Clone)]
#[repr(C)]
struct Words([u64; 4]);

#[test]
fn a_peeked_copy_is_never_torn() {
   let map = CustomMap::<Words>::with_capacity(1, 16);
   map.set_str("hot", Words([0; 4]));
   let (hash, idx) = map.locate_key("hot");
   let (stop, seen) = (AtomicBool::new(false), AtomicUsize::new(0));
   std::thread::scope(|scope| {
      for t in 0..3u64 {
         let (map, stop) = (&map, &stop);
         scope.spawn(move || {
            let mut n = t;
            while !stop.load(Ordering::Relaxed) {
               n += 3;
               match n % 3 {
                  0 => {
                     map.set_str("hot", Words([n; 4]));
                  }
                  1 => {
                     map.update_with("hot", |w| w.0 = [n; 4]);
                  }
                  _ => {
                     let hint = map.probe_slot_entry(hash, idx);
                     map.set_with_hint("hot", hash, hint as *const (), Words([n; 4]));
                  }
               }
            }
         });
      }
      for _ in 0..3 {
         let (map, stop, seen) = (&map, &stop, &seen);
         scope.spawn(move || {
            let _pin = customhash::pin();
            let entry = unsafe { &*map.probe_slot_entry(hash, idx) };
            // Also stops the writers when an assertion below fails.
            struct StopOnExit<'a>(&'a AtomicBool);
            impl Drop for StopOnExit<'_> {
               fn drop(&mut self) {
                  self.0.store(true, Ordering::Relaxed);
               }
            }
            let _stop = StopOnExit(stop);
            for _ in 0..2_000_000 {
               let state = entry.state.load(Ordering::Acquire);
               if state & customhash::STATE_LOCK != 0 {
                  continue;
               }
               if let Some(copy) = entry.peek(state) {
                  assert!(copy.0.iter().all(|&w| w == copy.0[0]), "torn: {:?}", copy.0);
                  seen.fetch_add(1, Ordering::Relaxed);
               }
            }
         });
      }
   });
   assert!(seen.load(Ordering::Relaxed) > 0);
}
