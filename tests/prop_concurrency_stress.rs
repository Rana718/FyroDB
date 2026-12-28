use fyro_db::storage::store::Store;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Two writers and three readers on one key: a read must return a value that was written.
fn stress_get_vs_set(values: Vec<String>, millis: u64) {
   let store = Arc::new(Store::new());
   let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
   let corruptions = Arc::new(AtomicUsize::new(0));

   let mut handles = Vec::new();
   for w in 0..2usize {
      let store = Arc::clone(&store);
      let values = values.clone();
      let stop = Arc::clone(&stop);
      handles.push(std::thread::spawn(move || {
         let mut i = w;
         while !stop.load(Ordering::Relaxed) {
            let value = &values[i % values.len()];
            store.set(
               "hot",
               fyro_db::storage::value::StoreValue::string(value.clone()),
            );
            i += 1;
         }
      }));
   }
   for _ in 0..3usize {
      let store = Arc::clone(&store);
      let values = values.clone();
      let stop = Arc::clone(&stop);
      let corruptions = Arc::clone(&corruptions);
      handles.push(std::thread::spawn(move || {
         while !stop.load(Ordering::Relaxed) {
            if let Some(got) = store.get("hot")
               && !values.iter().any(|v| v == &got)
            {
               corruptions.fetch_add(1, Ordering::Relaxed);
            }
         }
      }));
   }
   std::thread::sleep(std::time::Duration::from_millis(millis));
   stop.store(true, Ordering::Relaxed);
   for h in handles {
      h.join().unwrap();
   }
   let count = corruptions.load(Ordering::Relaxed);
   println!("corrupted reads observed: {count}");
   assert_eq!(count, 0, "GET observed values that were never SET");
}

#[test]
fn stress_get_vs_set_large_values() {
   // Heap-backed SmallStr values (len > 23).
   let value = |i| format!("value-{i:04}-{}", "x".repeat(60));
   stress_get_vs_set((0..8).map(value).collect(), 1500);
}

/// Inline (<= 23 byte) values are written in place as a 24-byte struct copy;
/// the unlocked read path observes those copies mid-flight as well.
#[test]
fn stress_get_vs_set_inline_values() {
   let value = |i| format!("v{}", "y".repeat(i));
   stress_get_vs_set((0..8).map(value).collect(), 1200);
}
