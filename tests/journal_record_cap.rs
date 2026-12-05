//! The journal reader never allocates for a record it will not accept.

use fyro_db::cluster::ReplicationCoordinator;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct Counted;
thread_local! {
   static ACTIVE: Cell<bool> = const { Cell::new(false) };
   static BYTES: Cell<usize> = const { Cell::new(0) };
}
fn record(bytes: usize) {
   if ACTIVE.try_with(Cell::get).unwrap_or(false) {
      let _ = BYTES.try_with(|total| total.set(total.get().saturating_add(bytes)));
   }
}
unsafe impl GlobalAlloc for Counted {
   unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
      record(layout.size());
      unsafe { System.alloc(layout) }
   }
   unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
      record(layout.size());
      unsafe { System.alloc_zeroed(layout) }
   }
   unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
      unsafe { System.dealloc(ptr, layout) }
   }
   unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, bytes: usize) -> *mut u8 {
      record(bytes);
      unsafe { System.realloc(ptr, layout, bytes) }
   }
}
#[global_allocator]
static ALLOCATOR: Counted = Counted;

fn journal_with_tail(name: &str, tail: &[u8]) -> String {
   let path = std::env::temp_dir().join(format!("fyrodb-{name}-{}.journal", std::process::id()));
   let mut bytes = b"FLRJ\x01".to_vec();
   bytes.extend_from_slice(&[9; 16]);
   bytes.extend_from_slice(tail);
   std::fs::write(&path, bytes).unwrap();
   path.to_str().unwrap().to_owned()
}

fn open_measured(path: &str) -> (std::io::Result<()>, usize) {
   let coordinator = ReplicationCoordinator::new(16);
   BYTES.with(|b| b.set(0));
   ACTIVE.with(|a| a.set(true));
   let result = coordinator.open_journal(path, [9; 16]);
   ACTIVE.with(|a| a.set(false));
   (result, BYTES.with(Cell::get))
}

#[test]
fn a_record_declaring_a_huge_size_is_rejected_without_allocating_it() {
   for declared in [u32::MAX, 1 << 30, 64 << 20, 20 << 20] {
      let path = journal_with_tail("huge", &declared.to_le_bytes());
      let (result, bytes) = open_measured(&path);
      let error = result.unwrap_err();
      assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{declared}");
      assert!(
         bytes < 1 << 20,
         "declared {declared}: allocated {bytes} bytes"
      );
      let _ = std::fs::remove_file(&path);
   }
}

#[test]
fn a_torn_record_declaring_a_big_size_fails_open_and_allocates_only_what_is_present() {
   let mut tail = (15u32 << 20).to_le_bytes().to_vec();
   tail.extend_from_slice(&[0; 100]);
   let path = journal_with_tail("torn", &tail);
   let (result, bytes) = open_measured(&path);
   let error = result.unwrap_err();
   assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
   assert!(bytes < 1 << 20, "allocated {bytes} bytes for 100 present");
   assert_eq!(
      std::fs::metadata(&path).unwrap().len(),
      21 + 4 + 100,
      "torn tail left in place"
   );
   let _ = std::fs::remove_file(&path);
}
