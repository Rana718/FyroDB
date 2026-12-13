//! Forces a fill into the middle of a catalog reload, which no sequence of
//! public calls can do.

use super::*;
use crate::query::parse_sql;
use crate::row::{DbResultSet, DbRow, DbValue};
use std::sync::mpsc;

fn view_over(base: &str) -> CatalogSnapshot {
   let row = DbRow {
      values: ["v", "select 1", base]
         .map(|text| DbValue::Text(text.to_string()))
         .to_vec(),
   };
   CatalogSnapshot::from_rows(&[], &[row])
}

/// A fill between a miss and a stored result, planned as sessions plan it or
/// from the separate calls, which read the catalog twice.
fn fill(manager: &DbCacheManager, planned: bool) -> bool {
   let parsed = parse_sql("SELECT id FROM v");
   let plan = if planned {
      manager.plan_fill(&parsed, manager.context_epoch())
   } else {
      manager.is_cacheable(&parsed).then(|| {
         let tables = manager.expanded_tables(&parsed);
         let versions = manager.table_versions(&tables);
         (tables, versions)
      })
   };
   let Some((tables, versions)) = plan else {
      return false;
   };
   let result = DbResultSet {
      columns: Vec::new(),
      rows: Vec::new(),
      rows_affected: 0,
   };
   manager.store_cached_query_versioned(
      "db:",
      &tables,
      parsed.fingerprint,
      &result,
      60_000,
      &versions,
   )
}

#[test]
fn a_reload_overtaken_by_a_change_never_accepts_a_fill() {
   for planned in [true, false] {
      reload_overtaken_by_a_change(planned);
   }
}

fn reload_overtaken_by_a_change(planned: bool) {
   let manager = Arc::new(DbCacheManager::new(Arc::new(MemoryStorage::default())));
   manager.install_catalog(view_over("a"));
   manager.mark_catalog_stale();
   // This reload reads `v -> a`.
   assert!(manager.try_begin_catalog_refresh());
   // `v` is redefined to read `b` before the reload is installed.
   manager.mark_catalog_stale();
   manager.invalidate_tables(&["v".to_string()]);

   let (done, stored) = mpsc::channel();
   let filler = Arc::downgrade(&manager);
   manager.on_catalog_published(move || {
      let (filler, done) = (filler.upgrade().unwrap(), done.clone());
      // While the reload holds the tracker a fill cannot be planned or accepted,
      // so it ends after the reload. Without that, run it to the end right here,
      // in the gap.
      let held = filler.tracker.is_locked_exclusive();
      let fill = std::thread::spawn(move || done.send(fill(&filler, planned)));
      if !held {
         fill.join().unwrap().unwrap();
      }
   });

   manager.install_catalog(view_over("a"));
   let stored = stored.recv_timeout(Duration::from_secs(5)).unwrap();
   assert!(!stored, "a result of `b` was registered against `a`");
}
