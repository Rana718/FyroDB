use foldhash::fast::FixedState;
use parking_lot::Mutex;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64};

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct TableCounters {
   pub inserts: u64,
   pub updates: u64,
   pub deletes: u64,
   /// Moves on DDL and `TRUNCATE`, which leave the write counters alone. A
   /// change retires the view catalog.
   pub schema: u64,
}

/// Versions remembered one by one before they are folded into `floor`.
const MAX_EPOCHS: usize = 4_096;

pub(super) struct TableTracker {
   tables: HashMap<String, HashSet<String, FixedState>, FixedState>,
   markers: HashMap<String, Tracked, FixedState>,
   /// Version of each recently invalidated table, by bare lowercase name, so
   /// every way of spelling a table shares one version.
   epochs: HashMap<String, u64, FixedState>,
   /// Version of every table not in `epochs`. Raising it rejects all fills in
   /// flight, which is what lets `epochs` be emptied.
   floor: u64,
   clock: u64,
   /// Live keys by insertion sequence: one entry per live key, oldest first.
   pub(super) insert_order: BTreeMap<u64, String>,
   next_seq: u64,
}

struct Tracked {
   seq: u64,
   markers: Vec<String>,
}

impl Default for TableTracker {
   fn default() -> Self {
      Self {
         tables: HashMap::with_hasher(FixedState::with_seed(crate::keyed::table_seed())),
         markers: HashMap::with_hasher(FixedState::with_seed(crate::keyed::table_seed())),
         epochs: HashMap::with_hasher(FixedState::with_seed(crate::keyed::table_seed())),
         floor: 0,
         clock: 0,
         insert_order: BTreeMap::new(),
         next_seq: 0,
      }
   }
}

impl TableTracker {
   pub(super) fn register(&mut self, table: &str, key: String, marker: String) {
      self
         .tables
         .entry(table.to_string())
         .or_insert_with(|| HashSet::with_hasher(FixedState::with_seed(crate::keyed::table_seed())))
         .insert(key.clone());
      if let Some(tracked) = self.markers.get_mut(&key) {
         if !tracked.markers.contains(&marker) {
            tracked.markers.push(marker);
         }
         return;
      }
      let seq = self.next_seq;
      self.next_seq += 1;
      self.insert_order.insert(seq, key.clone());
      self.markers.insert(
         key,
         Tracked {
            seq,
            markers: vec![marker],
         },
      );
   }

   /// The oldest live key, left in place for `detach_key`.
   pub(super) fn oldest_key(&self) -> Option<String> {
      self.insert_order.values().next().cloned()
   }

   fn forget(&mut self, key: &str) -> Vec<String> {
      let Some(tracked) = self.markers.remove(key) else {
         return Vec::new();
      };
      self.insert_order.remove(&tracked.seq);
      tracked.markers
   }

   pub(super) fn remove_markers(&mut self, key: &str) -> Vec<String> {
      let markers = self.forget(key);
      for marker in &markers {
         if let Some(table) = table_from_marker_any(marker)
            && let Some(set) = self.tables.get_mut(table)
         {
            set.remove(key);
            if set.is_empty() {
               self.tables.remove(table);
            }
         }
      }
      markers
   }

   pub(super) fn epoch(&self, table: &str) -> u64 {
      let name = canonical_table(table);
      self.epochs.get(&*name).copied().unwrap_or(self.floor)
   }

   pub(super) fn bump(&mut self, tables: &TableNames<'_>) {
      // Folded before anything is inserted, so the map never holds, or grows to
      // hold, more than the cap.
      if self.epochs.len() + tables.len() > MAX_EPOCHS {
         self.raise_floor();
         return;
      }
      self.clock += 1;
      for name in tables {
         match self.epochs.get_mut(&**name) {
            Some(epoch) => *epoch = self.clock,
            None => {
               self.epochs.insert(name.to_string(), self.clock);
            }
         }
      }
   }

   /// Moves the version of every table at once.
   pub(super) fn raise_floor(&mut self) {
      self.clock += 1;
      self.floor = self.clock;
      self.epochs.clear();
   }

   pub(super) fn remove_table(&mut self, table: &str) -> Vec<String> {
      self
         .tables
         .remove(table)
         .map(|keys| keys.into_iter().collect())
         .unwrap_or_default()
   }

   /// One pass over the tracked tables. A write through the proxy names one or
   /// two, which are cheaper to compare than to hash.
   pub(super) fn matching_tables(&self, names: &TableNames<'_>) -> Vec<String> {
      let few = names.len() <= 4;
      self
         .tables
         .keys()
         .filter(|tracked| {
            if few {
               let bare = bare_table(tracked);
               names.iter().any(|name| bare.eq_ignore_ascii_case(name))
            } else {
               names.contains(&*canonical_table(tracked))
            }
         })
         .cloned()
         .collect()
   }

   pub(super) fn clear(&mut self) {
      drop(self.drain());
   }

   /// Empties the tracker and hands back every key with its markers, so the
   /// caller can delete them after releasing the lock.
   pub(super) fn drain(&mut self) -> impl Iterator<Item = (String, Vec<String>)> + use<> {
      self.raise_floor();
      self.insert_order.clear();
      self.tables.clear();
      let empty = HashMap::with_hasher(FixedState::with_seed(crate::keyed::table_seed()));
      std::mem::replace(&mut self.markers, empty)
         .into_iter()
         .map(|(key, tracked)| (key, tracked.markers))
   }

   pub(super) fn key_count(&self) -> usize {
      self.markers.len()
   }

   pub(super) fn tracked_table_names(&self) -> Vec<String> {
      let mut set: HashSet<String, FixedState> =
         HashSet::with_hasher(FixedState::with_seed(crate::keyed::table_seed()));
      for table in self.tables.keys() {
         let norm = canonical_table(table);
         if !norm.is_empty() {
            set.insert(norm.into_owned());
         }
      }
      let mut list: Vec<String> = set.into_iter().collect();
      list.sort();
      list
   }

   // Removes a key from the marker map and from every table set it belongs to.
   pub(super) fn detach_key(&mut self, prefix: &str, key: &str) -> Vec<String> {
      let markers = self.forget(key);
      for marker in &markers {
         if let Some(table) = table_from_marker(prefix, marker)
            && let Some(set) = self.tables.get_mut(table)
         {
            set.remove(key);
            if set.is_empty() {
               self.tables.remove(table);
            }
         }
      }
      markers
   }

   pub(super) fn contains_key(&self, key: &str) -> bool {
      self.markers.contains_key(key)
   }

   pub(super) fn markers_keys(&self) -> impl Iterator<Item = &String> {
      self.markers.keys()
   }
}

pub(super) struct ExternalSync {
   pub(super) last_poll_ms: AtomicU64,
   pub(super) poll_started_ms: AtomicU64,
   pub(super) in_progress: AtomicBool,
   /// The previous poll's counters; `None` until the first one succeeds.
   pub(super) snapshot: Mutex<Option<HashMap<String, TableCounters, FixedState>>>,
}

impl Default for ExternalSync {
   fn default() -> Self {
      Self {
         last_poll_ms: AtomicU64::new(0),
         poll_started_ms: AtomicU64::new(0),
         in_progress: AtomicBool::new(false),
         snapshot: Mutex::new(None),
      }
   }
}

pub(super) fn index_prefix(prefix: &str) -> String {
   format!("{prefix}idx:")
}

pub(super) fn index_key(prefix: &str, table: &str, fingerprint: u64) -> String {
   format!("{prefix}idx:{table}:{fingerprint:016x}")
}

// Extracts the table name from an index marker key.
pub(super) fn table_from_marker<'a>(prefix: &str, marker: &'a str) -> Option<&'a str> {
   marker
      .strip_prefix(&index_prefix(prefix))?
      .rsplit_once(':')
      .map(|(table, _)| table)
}

pub(super) fn table_from_marker_any(marker: &str) -> Option<&str> {
   let idx_part = marker.split("idx:").nth(1)?;
   idx_part.rsplit_once(':').map(|(table, _)| table)
}

pub(super) type TableNames<'a> = HashSet<Cow<'a, str>, FixedState>;

fn bare_table(name: &str) -> &str {
   name.rsplit('.').next().unwrap_or(name).trim_matches('"')
}

/// A table's bare lowercase name, which invalidation and versions are keyed by.
pub(super) fn canonical_table(name: &str) -> Cow<'_, str> {
   let bare = bare_table(name);
   if bare.bytes().any(|byte| byte.is_ascii_uppercase()) {
      Cow::Owned(bare.to_ascii_lowercase())
   } else {
      Cow::Borrowed(bare)
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   fn names<'a>(list: &[&'a str]) -> TableNames<'a> {
      let mut set = TableNames::with_hasher(FixedState::with_seed(crate::keyed::table_seed()));
      set.extend(list.iter().map(|name| canonical_table(name)));
      set
   }

   #[test]
   fn short_lived_table_names_do_not_accumulate() {
      let mut tracker = TableTracker::default();
      let before = tracker.epoch("users");
      for round in 0..100_000 {
         let name = format!("staging_{round}");
         tracker.bump(&names(&[&name]));
         assert!(tracker.epochs.len() <= MAX_EPOCHS);
      }
      assert_ne!(
         tracker.epoch("users"),
         before,
         "folding rejects fills in flight"
      );
      let settled = tracker.epoch("users");
      tracker.bump(&names(&["orders"]));
      assert_eq!(tracker.epoch("users"), settled);
      assert_ne!(tracker.epoch("public.\"Orders\""), settled);
   }

   #[test]
   fn one_huge_batch_does_not_grow_the_version_map() {
      let mut tracker = TableTracker::default();
      let small: Vec<String> = (0..1_000).map(|i| format!("small_{i}")).collect();
      tracker.bump(&names(
         &small.iter().map(String::as_str).collect::<Vec<_>>(),
      ));
      let before = tracker.epoch("small_1");
      let capacity = tracker.epochs.capacity();

      let huge: Vec<String> = (0..100_000).map(|i| format!("huge_{i}")).collect();
      tracker.bump(&names(&huge.iter().map(String::as_str).collect::<Vec<_>>()));
      assert_eq!(tracker.epochs.capacity(), capacity);
      assert_ne!(tracker.epoch("small_1"), before);
      assert_ne!(tracker.epoch("huge_1"), before);
   }

   #[test]
   fn insert_order_stays_bounded_across_fill_and_invalidate() {
      let mut tracker = TableTracker::default();
      for round in 0..50_000u64 {
         let key = format!("db:t:{}", round % 8);
         let marker = format!("db:idx:t:{:016x}", round % 8);
         tracker.register("t", key.clone(), marker);
         tracker.remove_markers(&key);
      }
      assert_eq!(tracker.key_count(), 0);
      assert!(
         tracker.insert_order.is_empty(),
         "insert_order leaked {} stale keys",
         tracker.insert_order.len()
      );
   }

   #[test]
   fn insert_order_compaction_keeps_live_keys_in_order() {
      let mut tracker = TableTracker::default();
      for i in 0..10_000u64 {
         let key = format!("db:t:{i}");
         tracker.register("t", key.clone(), format!("db:idx:t:{i:016x}"));
         if i % 100 != 0 {
            tracker.remove_markers(&key);
         }
      }
      let live: Vec<&String> = tracker.insert_order.values().collect();
      assert_eq!(live.len(), 100);
      assert_eq!(live[0], "db:t:0");
      assert_eq!(live[99], "db:t:9900");
      assert_eq!(tracker.insert_order.len(), 100);
   }

   #[test]
   fn refilled_key_has_one_entry_at_its_new_position() {
      let mut tracker = TableTracker::default();
      let register = |t: &mut TableTracker, k: &str| {
         t.register("t", k.to_string(), "db:idx:t:0000000000000000".to_string())
      };
      register(&mut tracker, "A");
      register(&mut tracker, "B");
      tracker.remove_markers("A");
      register(&mut tracker, "A");
      assert_eq!(tracker.insert_order.len(), 2, "A is queued once");
      assert_eq!(tracker.key_count(), 2);
   }

   #[test]
   fn refilled_key_is_evicted_after_the_keys_filled_before_it() {
      let mut tracker = TableTracker::default();
      for k in ["A", "B", "C"] {
         tracker.register("t", k.to_string(), "db:idx:t:0000000000000000".to_string());
      }
      tracker.remove_markers("A");
      tracker.register(
         "t",
         "A".to_string(),
         "db:idx:t:0000000000000000".to_string(),
      );
      let mut evicted = Vec::new();
      while let Some(key) = tracker.oldest_key() {
         tracker.detach_key("db:", &key);
         evicted.push(key);
      }
      assert_eq!(evicted, ["B", "C", "A"]);
   }
}
