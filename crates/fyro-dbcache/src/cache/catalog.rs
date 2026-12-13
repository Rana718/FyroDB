use super::tracker::canonical_table;
use crate::row::{DbRow, DbValue};
use foldhash::fast::FixedState;
use parking_lot::RwLock;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64};

// Catalog metadata that decides whether a query result is shareable.
pub struct CatalogSnapshot {
   volatile: HashSet<String, FixedState>,
   view_tables: HashMap<String, Vec<String>, FixedState>,
   volatile_views: HashSet<String, FixedState>,
}

impl Default for CatalogSnapshot {
   fn default() -> Self {
      Self {
         volatile: HashSet::with_hasher(FixedState::with_seed(crate::keyed::table_seed())),
         view_tables: HashMap::with_hasher(FixedState::with_seed(crate::keyed::table_seed())),
         volatile_views: HashSet::with_hasher(FixedState::with_seed(crate::keyed::table_seed())),
      }
   }
}

impl CatalogSnapshot {
   // Builds a snapshot from `(nspname, proname)` rows and
   // `(view, pg_get_viewdef, base relation)` rows.
   pub fn from_rows(function_rows: &[DbRow], view_rows: &[DbRow]) -> Self {
      let mut snapshot = CatalogSnapshot::default();
      for row in function_rows {
         let (Some(schema), Some(name)) = (row_text(row, 0), row_text(row, 1)) else {
            continue;
         };
         // Parsed queries carry lowercase names.
         let name = name.to_ascii_lowercase();
         snapshot
            .volatile
            .insert(format!("{}.{name}", schema.to_ascii_lowercase()));
         snapshot.volatile.insert(name);
      }

      // Every distinct definition: views in two schemas may share a name.
      let mut definitions: HashSet<(String, String), FixedState> =
         HashSet::with_hasher(FixedState::with_seed(crate::keyed::table_seed()));
      for row in view_rows {
         let Some(view) = row_text(row, 0) else {
            continue;
         };
         let view = view.to_ascii_lowercase();
         if let Some(definition) = row_text(row, 1) {
            // Unquoted, so a needle also finds `"MyFn"(`.
            definitions.insert((
               view.clone(),
               definition.to_ascii_lowercase().replace('"', ""),
            ));
         }
         let Some(base) = row_text(row, 2) else {
            continue;
         };
         let base = base.to_ascii_lowercase();
         let mut bases = vec![base.clone()];
         if let Some((_, bare)) = base.rsplit_once('.') {
            bases.push(bare.to_string());
         }
         let entry = snapshot.view_tables.entry(view.clone()).or_default();
         for candidate in bases {
            if !entry.contains(&candidate) {
               entry.push(candidate);
            }
         }
      }

      let needles: Vec<String> = snapshot.volatile.iter().map(|n| format!("{n}(")).collect();
      for (view, definition) in &definitions {
         if needles
            .iter()
            .any(|needle| definition_mentions(definition, needle))
         {
            snapshot.volatile_views.insert(view.clone());
         }
      }
      // Propagate volatility through nested views.
      for _ in 0..8 {
         let mut changed = false;
         for (view, bases) in &snapshot.view_tables {
            if snapshot.volatile_views.contains(view) {
               continue;
            }
            if bases.iter().any(|base| {
               let bare = base.rsplit('.').next().unwrap_or(base);
               snapshot.volatile_views.contains(base) || snapshot.volatile_views.contains(bare)
            }) {
               snapshot.volatile_views.insert(view.clone());
               changed = true;
            }
         }
         if !changed {
            break;
         }
      }
      snapshot
   }

   pub fn is_volatile(&self, name: &str) -> bool {
      self.volatile.contains(name)
         || self
            .volatile
            .contains(name.rsplit('.').next().unwrap_or(name))
   }

   /// Whether `tables` already holds every base of every view in it, as a
   /// list expanded under this snapshot does.
   pub(super) fn covers(&self, tables: &[String]) -> bool {
      let mut listed = HashSet::with_capacity_and_hasher(
         tables.len(),
         FixedState::with_seed(crate::keyed::table_seed()),
      );
      listed.extend(tables.iter().map(|table| canonical_table(table)));
      tables.iter().all(|table| {
         let bare = table.rsplit('.').next().unwrap_or(table);
         let bases = self
            .view_tables
            .get(table)
            .or_else(|| self.view_tables.get(bare));
         bases.is_none_or(|bases| {
            bases
               .iter()
               .all(|base| listed.contains(&canonical_table(base)))
         })
      })
   }

   /// Whether results cached under `previous` are registered against the same
   /// tables they would be under this snapshot. Row order does not matter.
   pub(super) fn same_dependencies(&self, previous: Option<&CatalogSnapshot>) -> bool {
      // Sorted, so that a view over thousands of tables stays cheap to compare.
      fn names(bases: &[String]) -> Vec<Cow<'_, str>> {
         let mut names: Vec<_> = bases.iter().map(|base| canonical_table(base)).collect();
         names.sort_unstable();
         names.dedup();
         names
      }
      match previous {
         Some(previous) => {
            self.volatile_views == previous.volatile_views
               && self.view_tables.len() == previous.view_tables.len()
               && self.view_tables.iter().all(|(view, bases)| {
                  previous
                     .view_tables
                     .get(view)
                     .is_some_and(|old| names(bases) == names(old))
               })
         }
         None => self.view_tables.is_empty() && self.volatile_views.is_empty(),
      }
   }

   pub fn has_volatile_views(&self) -> bool {
      !self.volatile_views.is_empty()
   }

   pub fn references_volatile_view(&self, tables: &[String]) -> bool {
      tables.iter().any(|table| {
         let bare = table.rsplit('.').next().unwrap_or(table);
         self.volatile_views.contains(table) || self.volatile_views.contains(bare)
      })
   }

   // Expands view references into the base relations they read, up to a small
   // nesting depth. Used for invalidation registration only, never for keys.
   pub fn expand(&self, tables: &[String]) -> Vec<String> {
      let mut out: Vec<String> = Vec::with_capacity(tables.len());
      let mut seen: HashSet<String, FixedState> = HashSet::with_capacity_and_hasher(
         tables.len() * 4,
         FixedState::with_seed(crate::keyed::table_seed()),
      );
      let mut queue: VecDeque<(String, usize)> = tables.iter().map(|t| (t.clone(), 0)).collect();
      while let Some((table, depth)) = queue.pop_front() {
         if !seen.insert(table.clone()) {
            continue;
         }
         if depth < 8 {
            let bare = table.rsplit('.').next().unwrap_or(&table);
            let bases = self
               .view_tables
               .get(&table)
               .or_else(|| self.view_tables.get(bare));
            if let Some(bases) = bases {
               for base in bases {
                  if !seen.contains(base.as_str()) {
                     queue.push_back((base.clone(), depth + 1));
                  }
               }
            }
         }
         out.push(table);
      }
      out
   }
}

pub(super) struct CatalogState {
   pub(super) snapshot: RwLock<Option<Arc<CatalogSnapshot>>>,
   pub(super) generation: AtomicU64,
   pub(super) stale: AtomicBool,
   pub(super) refreshing: AtomicBool,
   // Counts `mark_catalog_stale` calls; a refresh that was overtaken by one
   // may have read the old definitions, so it leaves the catalog stale.
   pub(super) marks: AtomicU64,
   pub(super) marks_at_refresh: AtomicU64,
   pub(super) last_attempt_ms: AtomicU64,
   pub(super) last_refresh_ms: AtomicU64,
   // Set to true once any snapshot contains volatile views.  Used by
   // is_cacheable() to skip the RwLock entirely for function-free queries.
   pub(super) has_volatile_views: AtomicBool,
}

impl Default for CatalogState {
   fn default() -> Self {
      Self {
         snapshot: RwLock::new(None),
         generation: AtomicU64::new(0),
         stale: AtomicBool::new(false),
         refreshing: AtomicBool::new(false),
         marks: AtomicU64::new(0),
         marks_at_refresh: AtomicU64::new(0),
         last_attempt_ms: AtomicU64::new(0),
         last_refresh_ms: AtomicU64::new(0),
         has_volatile_views: AtomicBool::new(false),
      }
   }
}

impl CatalogState {
   pub(super) fn new() -> Self {
      Self {
         stale: AtomicBool::new(true),
         ..Self::default()
      }
   }
}

fn row_text(row: &DbRow, index: usize) -> Option<&str> {
   match row.values.get(index) {
      Some(DbValue::Text(text)) => Some(text.as_str()),
      _ => None,
   }
}

fn definition_mentions(definition: &str, needle: &str) -> bool {
   let mut from = 0;
   while let Some(offset) = definition[from..].find(needle) {
      let position = from + offset;
      let qualified = position > 0 && definition.as_bytes()[position - 1] == b'.';
      if !qualified {
         return true;
      }
      from = position + needle.len();
   }
   false
}
