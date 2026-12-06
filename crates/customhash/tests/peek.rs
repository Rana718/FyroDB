use customhash::{CustomMap, Peeked};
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

#[test]
fn a_probed_entry_answers_only_while_it_holds_the_key() {
   let map = CustomMap::<Words>::with_capacity(1, 16);
   map.set_str("a", Words([7; 4]));
   let pin = customhash::pin();
   let (mut hashes, mut tables, mut entries) =
      ([0; 2], [std::ptr::null(); 2], [std::ptr::null(); 2]);
   map.prefetch_slots(&["a", "nope"], &mut hashes, &mut tables);
   map.probe_and_prefetch_entries(&tables, &hashes, &mut entries);
   let peek = |key: &[u8], i: usize| unsafe {
      map.peek_entry(key, hashes[i], entries[i], &pin, |w| Some(w.0[0]))
   };
   let read = |key: &[u8], i: usize| unsafe {
      map.read_entry(key, hashes[i], entries[i], &pin)
         .map(|w| w.0[0])
   };
   assert_eq!((peek(b"a", 0), read(b"a", 0)), (Some(7), Some(7)));
   assert_eq!((peek(b"b", 0), read(b"b", 0)), (None, None));
   assert_eq!((peek(b"nope", 1), read(b"nope", 1)), (None, None));
   // Readers share the entry: a lock already held by one sends a peek to it.
   let held = unsafe { map.read_entry(b"a", hashes[0], entries[0], &pin) }.unwrap();
   assert_eq!((peek(b"a", 0), read(b"a", 0)), (None, Some(7)));
   drop(held);
   map.remove_no_clone("a");
   assert_eq!((peek(b"a", 0), read(b"a", 0)), (None, None));
   map.set_str("a", Words([8; 4]));
   assert!(matches!(peek(b"a", 0), None | Some(8)));
   assert!(matches!(read(b"a", 0), None | Some(8)));
}

#[test]
fn peek_with_tells_missing_from_declined() {
   let map = CustomMap::<Words>::with_capacity(1, 16);
   map.set_str("a", Words([7; 4]));
   let look = |key: &str, take: bool| unsafe { map.peek_with(key, |w| take.then_some(w.0[0])) };
   assert!(matches!(look("a", true), Peeked::Answer(7)));
   assert!(matches!(look("a", false), Peeked::Unknown));
   assert!(matches!(look("b", true), Peeked::Missing));
   let held = map.get_ref("a").unwrap();
   assert!(matches!(look("a", true), Peeked::Unknown));
   drop(held);
   map.remove_no_clone("a");
   assert!(matches!(look("a", true), Peeked::Missing));
}
