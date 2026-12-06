use foldhash::fast::FixedState;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64};

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub struct TableCounters {
   pub inserts: u64,
   pub updates: u64,
   pub deletes: u64,
}

pub(super) struct TableTracker {
   tables: HashMap<String, HashSet<String, FixedState>, FixedState>,
   markers: HashMap<String, Tracked, FixedState>,
   epochs: HashMap<String, u64, FixedState>,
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
      self.epochs.get(table).copied().unwrap_or_else(|| {
         let bare = normalize_table_name(table);
         self.epochs.get(&bare).copied().unwrap_or(0)
      })
   }

   pub(super) fn bump(&mut self, tables: &[String]) {
      for table in tables {
         let epoch = self.epochs.entry(table.clone()).or_insert(0);
         *epoch = epoch.wrapping_add(1);
         let bare = normalize_table_name(table);
         if bare != *table {
            let bare_epoch = self.epochs.entry(bare).or_insert(0);
            *bare_epoch = bare_epoch.wrapping_add(1);
         }
      }
   }

   pub(super) fn remove_table(&mut self, table: &str) -> Vec<String> {
      self
         .tables
         .remove(table)
         .map(|keys| keys.into_iter().collect())
         .unwrap_or_default()
   }

   pub(super) fn matching_tables(&self, name: &str) -> Vec<String> {
      let bare = normalized_table_slice(name);
      self
         .tables
         .keys()
         .filter(|tracked| normalized_table_slice(tracked).eq_ignore_ascii_case(bare))
         .cloned()
         .collect()
   }

   pub(super) fn clear(&mut self) {
      self.tables.clear();
      self.markers.clear();
      self.insert_order.clear();
   }

   pub(super) fn key_count(&self) -> usize {
      self.markers.len()
   }

   pub(super) fn tracked_table_names(&self) -> Vec<String> {
      let mut set: HashSet<String, FixedState> =
         HashSet::with_hasher(FixedState::with_seed(crate::keyed::table_seed()));
      for table in self.tables.keys() {
         let norm = normalize_table_name(table);
         if !norm.is_empty() {
            set.insert(norm);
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
   pub(super) snapshot: Mutex<HashMap<String, TableCounters, FixedState>>,
}

impl Default for ExternalSync {
   fn default() -> Self {
      Self {
         last_poll_ms: AtomicU64::new(0),
         poll_started_ms: AtomicU64::new(0),
         in_progress: AtomicBool::new(false),
         snapshot: Mutex::new(HashMap::with_hasher(FixedState::with_seed(
            crate::keyed::table_seed(),
         ))),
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

fn normalized_table_slice(name: &str) -> &str {
   name.rsplit('.').next().unwrap_or(name).trim_matches('"')
}

fn normalize_table_name(name: &str) -> String {
   normalized_table_slice(name).to_ascii_lowercase()
}

#[cfg(test)]
mod tests {
   use super::*;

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
