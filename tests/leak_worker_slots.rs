//! Leak tests for the worker connection-slot arena (`src/worker.rs`,
//! `src/handler/conn/park.rs`).
//!
//! Spawns a real worker on an ephemeral port, hammers connect/disconnect
//! cycles (slot reuse, generational bumps, parked-client arenas) and then
//! verifies the exact allocation counter returned to baseline. The worker
//! thread itself retains steady-state buffers; those are part of the
//! baseline, not the delta.

#[path = "leak_common.rs"]
mod leak_common;

use fyro_db::pubsub::PubSub;
use fyro_db::storage::store::Store;
use fyro_db::worker::run_worker;
use leak_common::{assert_no_leak, assert_stable_across_cycles, guard};
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

const TOLERANCE: usize = 64 * 1024; // per-connection buffers are recycled; slack for arena growth

struct Server {
   port: u16,
   _store: Arc<Store>,
}

fn spawn_server() -> Server {
   let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
   let port = probe.local_addr().unwrap().port();
   drop(probe);

   let store = Arc::new(Store::with_config(2, 1024));
   let pubsub = Arc::new(PubSub::new());
   let s = Arc::clone(&store);
   let p = Arc::clone(&pubsub);
   std::thread::spawn(move || {
      run_worker(&s, &p, port, "127.0.0.1", None, 0);
   });
   std::thread::sleep(Duration::from_millis(300));

   Server {
      port,
      _store: store,
   }
}

fn set_and_check(port: u16, key: &str, val: &str) {
   let mut client = TcpStream::connect(("127.0.0.1", port)).expect("connect");
   client.set_nodelay(true).unwrap();
   client.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
   let mut r = BufReader::new(client.try_clone().unwrap());
   let cmd = format!(
      "*3\r\n$3\r\nSET\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
      key.len(),
      key,
      val.len(),
      val
   );
   client.write_all(cmd.as_bytes()).unwrap();
   let mut rep = String::new();
   r.read_line(&mut rep).unwrap();
   assert_eq!(rep.trim_end(), "+OK");
   drop(client);
}

#[test]
fn rapid_connect_disconnect_cycles_leak_nothing() {
   let _g = guard(); // serialize with sibling tests: the counter is process-global
   // Warm the server before the baseline so worker steady-state buffers
   // (slot arena, parked-client arenas, read buffers) are excluded.
   let server = spawn_server();
   for i in 0..32u32 {
      set_and_check(server.port, &format!("warm:{i}"), "warm");
   }

   assert_no_leak(TOLERANCE, || {
      for i in 0..256u32 {
         set_and_check(server.port, &format!("iter:{i}"), &i.to_string());
      }
   });
}

#[test]
fn abrupt_disconnects_release_slot_memory() {
   let _g = guard(); // serialize with sibling tests: the counter is process-global
   let server = spawn_server();
   for i in 0..16u32 {
      set_and_check(server.port, &format!("warm:{i}"), "warm");
   }

   // Buffer pools and the slot arena warm up to a steady state; the warm-up
   // round absorbs it and later rounds must not grow. Linear growth here
   // would be a genuine per-connection leak.
   // The first heavy park churn retains ~290 KB (global reply-pool thread
   // warm-up); the tolerance documents that one-time floor while cycles 2+
   // must not grow linearly (that would be a genuine per-connection leak).
   const PARK_TOLERANCE: usize = 512 * 1024;
   leak_common::assert_stable_across_cycles(PARK_TOLERANCE, 3, || {
      // Clients that connect, send a partial command, and vanish — the
      // parked-client / blocked-connection arena path.
      for i in 0..64u32 {
         let mut c = TcpStream::connect(("127.0.0.1", server.port)).unwrap();
         c.set_nodelay(true).unwrap();
         // BLPOP on a missing key parks the connection.
         let cmd = format!("*3\r\n$5\r\nBLPOP\r\n$5\r\npark{}\r\n$1\r\n0\r\n", i % 4);
         let _ = c.write_all(cmd.as_bytes());
         // Drop without reading a reply: abrupt park + abrupt disconnect.
         drop(c);
      }
      // Unblock the parked keys so nothing is left parked.
      for i in 0..4u32 {
         set_and_check(server.port, &format!("park{i}"), "done");
      }
   });
}

#[test]
fn large_value_roundtrips_recycle_buffers() {
   let _g = guard(); // serialize with sibling tests: the counter is process-global
   let server = spawn_server();
   for i in 0..8u32 {
      set_and_check(server.port, &format!("warm:{i}"), "warm");
   }

   // Oversized reply buffers should be recycled into a bounded pool, not
   // accumulated per connection: warm-up absorbs pool growth, repeats must
   // not grow.
   leak_common::assert_stable_across_cycles(TOLERANCE * 4, 3, || {
      // 64 KiB values force oversized reply buffers through the codec; the
      // worker must recycle rather than accumulate them per connection.
      for i in 0..64u32 {
         let big = "L".repeat(64 * 1024);
         set_and_check(server.port, &format!("big:{i}"), &big);
      }
   });
}
