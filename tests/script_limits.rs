//! A runaway script must be stopped instead of freezing every worker.

use fyro_db::commands;
use fyro_db::storage::store::Store;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn eval(store: &Arc<Store>, script: &str) -> String {
   let mut out = Vec::new();
   commands::execute(&["EVAL", script, "0"], store, &mut out);
   String::from_utf8_lossy(&out).into_owned()
}

#[test]
fn runaway_scripts_are_stopped_and_the_vm_stays_usable() {
   // Read once per process, before the first script runs.
   unsafe { std::env::set_var("FYRODB_SCRIPT_TIME_LIMIT_MS", "200") };
   let store = Arc::new(Store::new());
   for script in [
      "while true do end",
      "while true do pcall(function() while true do end end) end",
      "local co = coroutine.wrap(function() while true do end end) co()",
      "local function f() return f() end return f()",
      "redis.call('SET', 'before', '1') repeat until false",
   ] {
      let started = Instant::now();
      let reply = eval(&store, script);
      assert!(reply.contains("time limit"), "{script} -> {reply}");
      assert!(started.elapsed() < Duration::from_secs(5), "{script}");
      assert_eq!(eval(&store, "return 7"), ":7\r\n");
      assert_eq!(
         eval(
            &store,
            "local s = 0 for i = 1, 100000 do s = s + i end return s"
         ),
         ":5000050000\r\n"
      );
   }
   assert_eq!(store.get("before").as_deref(), Some("1"));
}
