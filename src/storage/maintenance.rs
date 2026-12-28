//! Periodic housekeeping for the extension features, driven by the expiry
//! thread's 100 ms tick.

use crate::storage::store::Store;

/// Hash keys purged per tick by active field expiry.
const FIELD_SWEEP_BUDGET: usize = 1024;
/// Ticks between AI housekeeping passes (one minute).
const AI_EVERY_TICKS: u64 = 600;

impl Store {
   pub fn background_maintenance(&self, tick: u64) {
      // Each field that goes is logged; reads hide them without that.
      if !self.hash_field_index().is_empty() && !crate::storage::persistence::aof::is_full() {
         let _guard = self.command_guard(usize::MAX);
         self.sweep_hash_field_ttls(FIELD_SWEEP_BUDGET);
      }
      if tick.is_multiple_of(10) && crate::storage::persistence::aof::enabled() {
         crate::storage::persistence::aof::set_replaceable(self.is_replaceable());
      }
      if tick.is_multiple_of(10) {
         self.search_state().sweep_cursors();
      }
      if tick.is_multiple_of(10) && self.ai().has_semcache() {
         self.ai().sweep_semcache();
      }
      if tick.is_multiple_of(AI_EVERY_TICKS) {
         self
            .ai()
            .throttle
            .sweep_idle(std::time::Duration::from_secs(600));
      }
   }
}
