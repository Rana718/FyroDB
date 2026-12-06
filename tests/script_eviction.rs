//! Evicting an EVAL script source drops it for every worker, not just the evicting one.

use fyro_db::storage::store::Store;
use std::sync::Arc;
use std::sync::mpsc::channel;

fn run(store: &Arc<Store>, parts: &[&str]) -> String {
   let mut out = Vec::new();
   fyro_db::commands::execute(parts, store, &mut out);
   String::from_utf8(out).unwrap()
}

#[test]
fn eviction_on_one_worker_gives_noscript_on_another() {
   let store = Arc::new(Store::with_config(2, usize::MAX));
   let body = "return 'cached'";
   let sha = fyro_db::scripting::compute_sha1_hex(body.as_bytes());
   let (to_a, from_main) = channel::<()>();
   let (to_main, from_a) = channel::<String>();
   let worker_a = {
      let store = store.clone();
      let sha = sha.clone();
      std::thread::spawn(move || {
         assert_eq!(run(&store, &["EVAL", body, "0"]), "$6\r\ncached\r\n");
         assert_eq!(run(&store, &["EVALSHA", &sha, "0"]), "$6\r\ncached\r\n");
         to_main.send(String::new()).unwrap();
         from_main.recv().unwrap();
         to_main.send(run(&store, &["EVALSHA", &sha, "0"])).unwrap();
      })
   };
   from_a.recv().unwrap();
   // Worker B: enough distinct EVALs that the oldest, unpinned source is evicted.
   for n in 0..6_000 {
      let other = format!("return {n}");
      run(&store, &["EVAL", &other, "0"]);
   }
   assert!(!store.script_exists(&sha), "source was not evicted");
   to_a.send(()).unwrap();
   let reply = from_a.recv().unwrap();
   worker_a.join().unwrap();
   assert!(
      reply.starts_with("-NOSCRIPT"),
      "worker A still ran it: {reply}"
   );
}

#[test]
fn eviction_keeps_loaded_scripts_runnable_on_every_worker() {
   let store = Arc::new(Store::with_config(2, usize::MAX));
   let sha = run(&store, &["SCRIPT", "LOAD", "return 'kept'"]);
   let sha = sha.trim().rsplit("\r\n").next().unwrap().to_owned();
   assert_eq!(run(&store, &["EVALSHA", &sha, "0"]), "$4\r\nkept\r\n");
   for n in 0..6_000 {
      run(&store, &["EVAL", &format!("return {n}"), "0"]);
   }
   assert_eq!(run(&store, &["EVALSHA", &sha, "0"]), "$4\r\nkept\r\n");
}
