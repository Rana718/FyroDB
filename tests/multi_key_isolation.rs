use fyro_db::{commands::execute, storage::store::Store};
use std::sync::{Arc, Barrier, mpsc};
use std::time::Duration;

#[test]
fn mset_and_mget_never_expose_partial_updates() {
   let store = Arc::new(Store::with_config_workers(16, usize::MAX, 2));
   let keys: Vec<String> = (0..256).map(|i| format!("key:{i}")).collect();
   let mut initial = vec!["MSET"];
   for key in &keys {
      initial.extend([key.as_str(), "0"]);
   }
   execute(&initial, &store, &mut Vec::new());
   let barrier = Arc::new(Barrier::new(2));
   let writer_store = store.clone();
   let writer_barrier = barrier.clone();
   let writer = std::thread::spawn(move || {
      let mut out = Vec::new();
      writer_barrier.wait();
      for i in 0..2000 {
         let mut parts = vec!["MSET"];
         for key in &keys {
            parts.extend([key.as_str(), if i % 2 == 0 { "1" } else { "0" }]);
         }
         out.clear();
         execute(&parts, &writer_store, &mut out);
         assert_eq!(out, b"+OK\r\n");
      }
   });
   barrier.wait();
   for _ in 0..4000 {
      let mut out = Vec::new();
      execute(&["MGET", "key:0", "key:255"], &store, &mut out);
      assert!(
         out == b"*2\r\n$1\r\n0\r\n$1\r\n0\r\n" || out == b"*2\r\n$1\r\n1\r\n$1\r\n1\r\n",
         "partial MSET: {:?}",
         String::from_utf8_lossy(&out)
      );
   }
   writer.join().unwrap();
}

#[test]
fn msetnx_cannot_check_absence_during_a_set_batch() {
   let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
   let batch = store.command_guard(0);
   let (started, ready) = mpsc::channel();
   let (done, result) = mpsc::channel();
   let writer_store = store.clone();
   let writer = std::thread::spawn(move || {
      started.send(()).unwrap();
      let mut out = Vec::new();
      execute(&["MSETNX", "a", "new", "b", "new"], &writer_store, &mut out);
      done.send(out).unwrap();
   });
   ready.recv_timeout(Duration::from_secs(5)).unwrap();
   let early = result.recv_timeout(Duration::from_millis(100));
   let mut out = Vec::new();
   execute(&["SET", "a", "ordinary"], &store, &mut out);
   drop(batch);
   writer.join().unwrap();
   assert!(matches!(early, Err(mpsc::RecvTimeoutError::Timeout)));
   assert_eq!(result.recv().unwrap(), b":0\r\n");
   assert_eq!(store.get("a").as_deref(), Some("ordinary"));
   assert!(!store.exists("b"));
}

#[test]
fn watch_admission_waits_for_an_unobserved_set_batch() {
   let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
   let batch = store.command_guard(0);
   let (started, ready) = mpsc::channel();
   let (done, result) = mpsc::channel();
   let watcher_store = store.clone();
   let watcher = std::thread::spawn(move || {
      started.send(()).unwrap();
      done.send(watcher_store.watch_key("k")).unwrap();
   });
   ready.recv_timeout(Duration::from_secs(5)).unwrap();
   let early = result.recv_timeout(Duration::from_millis(100));
   store.set_string("k", "batch", 0);
   drop(batch);
   watcher.join().unwrap();
   assert!(matches!(early, Err(mpsc::RecvTimeoutError::Timeout)));
   let watched = result.recv().unwrap();
   store.set_string("k", "after-watch", 0);
   assert!(watched.changed());
}
