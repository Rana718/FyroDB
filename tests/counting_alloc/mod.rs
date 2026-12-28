//! An allocator that counts the bytes a thread asks for inside `measured`.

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

/// The result of `f` and the bytes it allocated on this thread.
pub fn measured<R>(f: impl FnOnce() -> R) -> (R, usize) {
   BYTES.with(|b| b.set(0));
   ACTIVE.with(|a| a.set(true));
   let result = f();
   ACTIVE.with(|a| a.set(false));
   (result, BYTES.with(Cell::get))
}
