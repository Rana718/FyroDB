//! Integration tests for dynamic cluster join via CLUSTER MEET.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT_DIR_ID: AtomicU64 = AtomicU64::new(1);

struct TempDir(PathBuf);

impl TempDir {
   fn new(prefix: &str) -> Self {
      let id = NEXT_DIR_ID.fetch_add(1, Ordering::Relaxed);
      let path = std::env::temp_dir().join(format!("{prefix}-{}-{id}", std::process::id()));
      let _ = std::fs::remove_dir_all(&path);
      std::fs::create_dir_all(&path).unwrap();
      Self(path)
   }
}

impl Drop for TempDir {
   fn drop(&mut self) {
      let _ = std::fs::remove_dir_all(&self.0);
   }
}

struct ClusterNode {
   child: Child,
   client_port: u16,
   bus_port: u16,
   dir: TempDir,
}

impl ClusterNode {
   fn stop(mut self) -> (TempDir, u16, u16) {
      let _ = self.child.kill();
      let _ = self.child.wait();
      let dir = std::mem::replace(&mut self.dir, TempDir(PathBuf::new()));
      let client_port = self.client_port;
      let bus_port = self.bus_port;
      std::mem::forget(self);
      (dir, client_port, bus_port)
   }
}

impl Drop for ClusterNode {
   fn drop(&mut self) {
      let _ = self.child.kill();
      let _ = self.child.wait();
   }
}

/// Below the range for outgoing connections, so that none takes the port
/// before the node does.
fn free_port() -> u16 {
   use std::sync::atomic::{AtomicU32, Ordering};
   static NEXT: AtomicU32 = AtomicU32::new(0);
   loop {
      let next = NEXT.fetch_add(1, Ordering::Relaxed);
      let port = 12_000 + (std::process::id().wrapping_mul(97).wrapping_add(next)) % 20_000;
      if TcpListener::bind(("127.0.0.1", port as u16)).is_ok() {
         return port as u16;
      }
   }
}

fn start_node(node_id: Option<&str>) -> ClusterNode {
   let dir = TempDir::new("fyro-cluster-join");
   let client_port = free_port();
   let bus_port = free_port();
   start_node_in(dir, client_port, bus_port, node_id)
}

fn start_node_in(
   dir: TempDir,
   client_port: u16,
   bus_port: u16,
   node_id: Option<&str>,
) -> ClusterNode {
   start_node_with_bind(dir, "127.0.0.1", client_port, bus_port, node_id)
}

fn start_node_with_bind(
   dir: TempDir,
   bind: &str,
   client_port: u16,
   bus_port: u16,
   node_id: Option<&str>,
) -> ClusterNode {
   let id = node_id
      .map(str::to_owned)
      .unwrap_or_else(|| format!("127.0.0.1:{client_port}"));

   let mut cmd = Command::new(env!("CARGO_BIN_EXE_fyro_db"));
   for (name, _) in std::env::vars().filter(|(n, _)| n.starts_with("FYRODB_")) {
      cmd.env_remove(name);
   }
   let child = cmd
      .current_dir(&dir.0)
      .env("TMPDIR", &dir.0)
      .env("FYRODB_BIND", bind)
      .env("FYRODB_PORT", client_port.to_string())
      .env("FYRODB_WORKERS", "1")
      .env("FYRODB_SHARDS", "4")
      .env("FYRODB_RDB_PATH", dir.0.join("dump.rdb"))
      .env("FYRODB_RDB_INTERVAL", "0")
      .env("FYRODB_CLUSTER_ENABLED", "true")
      .env("FYRODB_NODE_ID", id)
      .env("FYRODB_CLUSTER_PORT", bus_port.to_string())
      .env("FYRODB_CLUSTER_CONFIG_FILE", dir.0.join("nodes.conf"))
      .env("FYRODB_CLUSTER_HEARTBEAT_MS", "200")
      .env("FYRODB_CLUSTER_SUSPECT_MS", "2000")
      .stdout(Stdio::null())
      .stderr(Stdio::null())
      .spawn()
      .unwrap();

   let deadline = Instant::now() + Duration::from_secs(10);
   loop {
      if let Ok(mut client) = TcpStream::connect(("127.0.0.1", client_port)) {
         client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
         if client.write_all(b"*1\r\n$4\r\nPING\r\n").is_ok() {
            let mut buf = [0u8; 7];
            if client.read_exact(&mut buf).is_ok() && &buf == b"+PONG\r\n" {
               break;
            }
         }
      }
      assert!(
         Instant::now() < deadline,
         "node failed to start on port {client_port}"
      );
      std::thread::sleep(Duration::from_millis(20));
   }

   ClusterNode {
      child,
      client_port,
      bus_port,
      dir,
   }
}

struct Client(BufReader<TcpStream>);

impl Client {
   fn connect(port: u16) -> Self {
      let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
      stream.set_nodelay(true).unwrap();
      stream
         .set_read_timeout(Some(Duration::from_secs(5)))
         .unwrap();
      Self(BufReader::new(stream))
   }

   fn send(&mut self, args: &[&str]) {
      let mut cmd = format!("*{}\r\n", args.len());
      for a in args {
         cmd.push_str(&format!("${}\r\n{}\r\n", a.len(), a));
      }
      self.0.get_mut().write_all(cmd.as_bytes()).unwrap();
   }

   fn read_reply(&mut self) -> RespValue {
      let mut line = String::new();
      self.0.read_line(&mut line).unwrap();
      let body = line.trim_end_matches("\r\n");
      match line.as_bytes().first().copied() {
         Some(b'+') => RespValue::Simple(body[1..].to_owned()),
         Some(b'-') => RespValue::Error(body[1..].to_owned()),
         Some(b':') => RespValue::Int(body[1..].parse().unwrap()),
         Some(b'$') => {
            let len: isize = body[1..].parse().unwrap();
            if len < 0 {
               return RespValue::Nil;
            }
            let mut buf = vec![0u8; len as usize + 2];
            self.0.read_exact(&mut buf).unwrap();
            buf.truncate(len as usize);
            RespValue::Bulk(String::from_utf8(buf).unwrap())
         }
         Some(b'*') => {
            let count: isize = body[1..].parse().unwrap();
            let mut items = Vec::with_capacity(count.max(0) as usize);
            for _ in 0..count {
               items.push(self.read_reply());
            }
            RespValue::Array(items)
         }
         other => panic!("unexpected RESP prefix {other:?} in {line:?}"),
      }
   }

   fn call(&mut self, args: &[&str]) -> RespValue {
      self.send(args);
      self.read_reply()
   }

   fn cluster_nodes(&mut self) -> String {
      match self.call(&["CLUSTER", "NODES"]) {
         RespValue::Bulk(s) => s,
         other => panic!("unexpected CLUSTER NODES reply: {other:?}"),
      }
   }
}

#[derive(Debug, PartialEq, Eq)]
enum RespValue {
   Simple(String),
   Error(String),
   Int(i64),
   Bulk(String),
   Nil,
   Array(Vec<RespValue>),
}

fn has_peer_with_state(nodes_text: &str, target_id: &str, expected_state: &str) -> bool {
   nodes_text.lines().any(|line| {
      let mut fields = line.split_whitespace();
      fields.next() == Some(target_id) && line.split_whitespace().any(|tok| tok == expected_state)
   })
}

fn has_node(nodes_text: &str, target_id: &str) -> bool {
   nodes_text
      .lines()
      .any(|line| line.split_whitespace().next() == Some(target_id))
}

#[test]
fn cluster_meet_gossips_to_seed_and_converges_both_views() {
   let seed = start_node(None);
   let joiner = start_node(None);
   let mut seed_client = Client::connect(seed.client_port);
   let mut joiner_client = Client::connect(joiner.client_port);

   assert_eq!(
      joiner_client.call(&["CLUSTER", "SLOTS"]),
      RespValue::Array(vec![]),
      "unconfigured joiner starts with empty CLUSTER SLOTS"
   );

   let seed_port_str = seed.client_port.to_string();
   let seed_bus_str = seed.bus_port.to_string();
   assert_eq!(
      joiner_client.call(&[
         "CLUSTER",
         "MEET",
         "127.0.0.1",
         &seed_port_str,
         &seed_bus_str
      ]),
      RespValue::Simple("OK".into())
   );

   let seed_id = format!("127.0.0.1:{}", seed.client_port);
   let join_id = format!("127.0.0.1:{}", joiner.client_port);

   let deadline = Instant::now() + Duration::from_secs(5);
   let mut converged = false;
   while Instant::now() < deadline {
      let seed_nodes = seed_client.cluster_nodes();
      let join_nodes = joiner_client.cluster_nodes();
      if has_peer_with_state(&seed_nodes, &join_id, "connected")
         && has_peer_with_state(&join_nodes, &seed_id, "connected")
      {
         converged = true;
         break;
      }
      std::thread::sleep(Duration::from_millis(50));
   }
   assert!(
      converged,
      "CLUSTER NODES did not converge:\nseed:\n{}\njoiner:\n{}",
      seed_client.cluster_nodes(),
      joiner_client.cluster_nodes()
   );
}

#[test]
fn cluster_meet_with_custom_node_ids_and_preassigned_slots_converges() {
   let seed = start_node(Some("seed-primary"));
   let joiner = start_node(Some("joiner-node"));
   let mut seed_client = Client::connect(seed.client_port);
   let mut joiner_client = Client::connect(joiner.client_port);

   assert_eq!(
      seed_client.call(&["CLUSTER", "ADDSLOTSRANGE", "0", "8191"]),
      RespValue::Simple("OK".into())
   );

   let seed_port_str = seed.client_port.to_string();
   let seed_bus_str = seed.bus_port.to_string();
   assert_eq!(
      joiner_client.call(&[
         "CLUSTER",
         "MEET",
         "127.0.0.1",
         &seed_port_str,
         &seed_bus_str
      ]),
      RespValue::Simple("OK".into())
   );

   let deadline = Instant::now() + Duration::from_secs(5);
   let mut converged = false;
   while Instant::now() < deadline {
      let seed_nodes = seed_client.cluster_nodes();
      let join_nodes = joiner_client.cluster_nodes();
      if has_peer_with_state(&seed_nodes, "joiner-node", "connected")
         && has_peer_with_state(&join_nodes, "seed-primary", "connected")
      {
         converged = true;
         break;
      }
      std::thread::sleep(Duration::from_millis(50));
   }
   assert!(
      converged,
      "CLUSTER NODES did not converge with custom IDs:\nseed:\n{}\njoiner:\n{}",
      seed_client.cluster_nodes(),
      joiner_client.cluster_nodes()
   );

   // Seed's preassigned slots must survive the join on both nodes.
   assert_eq!(
      seed_client.call(&["CLUSTER", "SLOTS"]),
      joiner_client.call(&["CLUSTER", "SLOTS"]),
      "joiner should learn seed's slot assignments"
   );
   assert_ne!(
      seed_client.call(&["CLUSTER", "SLOTS"]),
      RespValue::Array(vec![]),
      "seed must not lose its slots during CLUSTER MEET"
   );
}

#[test]
fn cluster_meet_unreachable_address_does_not_crash_and_reports_pending_or_error() {
   let node = start_node(Some("solo-node"));
   let mut client = Client::connect(node.client_port);

   // Allocate and immediately drop listeners so the ports are closed/unreachable.
   let dead_client_port = free_port();
   let dead_bus_port = free_port();
   let dead_id = format!("127.0.0.1:{dead_client_port}");
   let dead_c_str = dead_client_port.to_string();
   let dead_b_str = dead_bus_port.to_string();

   let reply = client.call(&["CLUSTER", "MEET", "127.0.0.1", &dead_c_str, &dead_b_str]);
   match reply {
      RespValue::Error(_) => {}
      RespValue::Simple(ref s) if s == "OK" => {
         // Give the peer worker a brief moment to attempt connection.
         std::thread::sleep(Duration::from_millis(150));
         let nodes = client.cluster_nodes();
         assert!(
            has_node(&nodes, &dead_id),
            "pending node should appear in CLUSTER NODES:\n{nodes}"
         );
         assert!(
            !has_peer_with_state(&nodes, &dead_id, "connected"),
            "unreachable peer must not be reported as connected:\n{nodes}"
         );
      }
      other => panic!("unexpected CLUSTER MEET reply for unreachable address: {other:?}"),
   }

   // Server must remain alive and responsive.
   assert_eq!(client.call(&["PING"]), RespValue::Simple("PONG".into()));
}

#[test]
fn three_nodes_gossip_mesh_via_cluster_meet() {
   let seed = start_node(Some("node-a"));
   let joiner_b = start_node(Some("node-b"));
   let joiner_c = start_node(Some("node-c"));

   let mut client_a = Client::connect(seed.client_port);
   let mut client_b = Client::connect(joiner_b.client_port);
   let mut client_c = Client::connect(joiner_c.client_port);

   let seed_port = seed.client_port.to_string();
   let seed_bus = seed.bus_port.to_string();
   assert_eq!(
      client_b.call(&["CLUSTER", "MEET", "127.0.0.1", &seed_port, &seed_bus]),
      RespValue::Simple("OK".into())
   );
   assert_eq!(
      client_c.call(&["CLUSTER", "MEET", "127.0.0.1", &seed_port, &seed_bus]),
      RespValue::Simple("OK".into())
   );

   let deadline = Instant::now() + Duration::from_secs(6);
   let mut converged = false;
   while Instant::now() < deadline {
      let a_nodes = client_a.cluster_nodes();
      let b_nodes = client_b.cluster_nodes();
      let c_nodes = client_c.cluster_nodes();
      let ok = has_peer_with_state(&a_nodes, "node-b", "connected")
         && has_peer_with_state(&a_nodes, "node-c", "connected")
         && has_peer_with_state(&b_nodes, "node-a", "connected")
         && has_peer_with_state(&b_nodes, "node-c", "connected")
         && has_peer_with_state(&c_nodes, "node-a", "connected")
         && has_peer_with_state(&c_nodes, "node-b", "connected");
      if ok {
         converged = true;
         break;
      }
      std::thread::sleep(Duration::from_millis(50));
   }
   assert!(
      converged,
      "3-node mesh did not converge:\nA:\n{}\nB:\n{}\nC:\n{}",
      client_a.cluster_nodes(),
      client_b.cluster_nodes(),
      client_c.cluster_nodes()
   );
}

#[test]
fn cluster_meet_down_custom_id_seed_survives_joiner_restart() {
   let joiner = start_node(Some("joiner-node"));
   let seed_client_port = free_port();
   let seed_bus_port = free_port();
   let provisional_id = format!("127.0.0.1:{seed_client_port}");

   {
      let mut join_client = Client::connect(joiner.client_port);
      let sp = seed_client_port.to_string();
      let sb = seed_bus_port.to_string();
      assert_eq!(
         join_client.call(&["CLUSTER", "MEET", "127.0.0.1", &sp, &sb]),
         RespValue::Simple("OK".into())
      );
      let nodes = join_client.cluster_nodes();
      assert!(
         has_node(&nodes, &provisional_id),
         "expected pending node:\n{nodes}"
      );
   }

   let nodes_conf = std::fs::read_to_string(joiner.dir.0.join("nodes.conf")).unwrap();
   assert!(
      nodes_conf.contains("handshake"),
      "pending MEET must persist handshake flag in nodes.conf:\n{nodes_conf}"
   );

   let (dir, join_cport, join_bport) = joiner.stop();
   let _joiner = start_node_in(dir, join_cport, join_bport, Some("joiner-node"));
   let mut join_client = Client::connect(join_cport);

   let seed_dir = TempDir::new("fyro-cluster-seed");
   let _seed = start_node_in(
      seed_dir,
      seed_client_port,
      seed_bus_port,
      Some("seed-primary"),
   );
   let mut seed_client = Client::connect(seed_client_port);
   assert_eq!(
      seed_client.call(&["CLUSTER", "ADDSLOTSRANGE", "0", "8191"]),
      RespValue::Simple("OK".into())
   );

   let deadline = Instant::now() + Duration::from_secs(6);
   let mut converged = false;
   while Instant::now() < deadline {
      let seed_nodes = seed_client.cluster_nodes();
      let join_nodes = join_client.cluster_nodes();
      if has_peer_with_state(&seed_nodes, "joiner-node", "connected")
         && has_peer_with_state(&join_nodes, "seed-primary", "connected")
      {
         converged = true;
         break;
      }
      std::thread::sleep(Duration::from_millis(50));
   }
   assert!(
      converged,
      "restarted joiner did not discover custom-ID seed:\nseed:\n{}\njoiner:\n{}",
      seed_client.cluster_nodes(),
      join_client.cluster_nodes()
   );
   assert_eq!(
      seed_client.call(&["CLUSTER", "SLOTS"]),
      join_client.call(&["CLUSTER", "SLOTS"])
   );
}

#[test]
fn cluster_meet_to_self_via_localhost_alias_does_not_add_phantom_peer() {
   let node = start_node(Some("self-node"));
   let mut client = Client::connect(node.client_port);
   let cport = node.client_port.to_string();
   let bport = node.bus_port.to_string();

   assert_eq!(
      client.call(&["CLUSTER", "MEET", "localhost", &cport, &bport]),
      RespValue::Simple("OK".into())
   );
   std::thread::sleep(Duration::from_millis(200));

   let nodes = client.cluster_nodes();
   assert_eq!(
      nodes.lines().count(),
      1,
      "aliased self-MEET must not create a phantom peer:\n{nodes}"
   );
   assert!(has_node(&nodes, "self-node"));
   if let RespValue::Bulk(info) = client.call(&["CLUSTER", "INFO"]) {
      assert!(
         info.contains("cluster_known_nodes:1\r\n"),
         "expected cluster_known_nodes:1, got:\n{info}"
      );
   } else {
      panic!("unexpected CLUSTER INFO reply");
   }
}

#[test]
fn cluster_meet_then_forget_does_not_leave_or_resurrect_peer() {
   let node = start_node(Some("solo-forget"));
   let mut client = Client::connect(node.client_port);

   for _ in 0..10 {
      let dead_c = free_port();
      let dead_b = free_port();
      let dead_id = format!("127.0.0.1:{dead_c}");
      let cs = dead_c.to_string();
      let bs = dead_b.to_string();
      assert_eq!(
         client.call(&["CLUSTER", "MEET", "127.0.0.1", &cs, &bs]),
         RespValue::Simple("OK".into())
      );
      assert_eq!(
         client.call(&["CLUSTER", "FORGET", &dead_id]),
         RespValue::Simple("OK".into())
      );
      let nodes = client.cluster_nodes();
      assert!(
         !has_node(&nodes, &dead_id),
         "forgotten peer remained in CLUSTER NODES:\n{nodes}"
      );
   }
   assert_eq!(client.cluster_nodes().lines().count(), 1);
}

#[test]
fn cluster_meet_wildcard_bind_rejects_local_interface_self() {
   let dir = TempDir::new("fyro-cluster-wildcard-self");
   let client_port = free_port();
   let bus_port = free_port();
   let node = start_node_with_bind(dir, "0.0.0.0", client_port, bus_port, Some("wild-self"));
   let mut client = Client::connect(node.client_port);
   let cport = node.client_port.to_string();
   let bport = node.bus_port.to_string();

   assert_eq!(
      client.call(&["CLUSTER", "MEET", "127.0.0.1", &cport, &bport]),
      RespValue::Simple("OK".into())
   );
   assert_eq!(
      client.call(&["CLUSTER", "MEET", "localhost", &cport, &bport]),
      RespValue::Simple("OK".into())
   );
   std::thread::sleep(Duration::from_millis(200));

   let nodes = client.cluster_nodes();
   assert_eq!(
      nodes.lines().count(),
      1,
      "wildcard bind self-MEET must not create a phantom peer:\n{nodes}"
   );
   assert!(has_node(&nodes, "wild-self"));
}

#[test]
fn cluster_meet_wildcard_bind_rejects_loopback_alias_127_0_0_2() {
   let dir = TempDir::new("fyro-cluster-wildcard-alias");
   let client_port = free_port();
   let bus_port = free_port();
   let node = start_node_with_bind(dir, "0.0.0.0", client_port, bus_port, Some("wild-alias"));
   let mut client = Client::connect(node.client_port);
   let cport = node.client_port.to_string();
   let bport = node.bus_port.to_string();

   assert_eq!(
      client.call(&["CLUSTER", "MEET", "127.0.0.2", &cport, &bport]),
      RespValue::Simple("OK".into())
   );
   let nodes = client.cluster_nodes();
   assert_eq!(
      nodes.lines().count(),
      1,
      "0.0.0.0 listener must reject 127.0.0.2 synchronously without creating a phantom peer:\n{nodes}"
   );
   assert!(has_node(&nodes, "wild-alias"));
}

fn cluster_current_epoch(info: &str) -> u64 {
   info
      .lines()
      .find_map(|line| line.strip_prefix("cluster_current_epoch:"))
      .and_then(|v| v.trim().parse().ok())
      .unwrap_or(0)
}

#[test]
fn cluster_forget_persists_tombstone_across_restart_and_blocks_gossip() {
   let node1 = start_node(Some("node-1"));
   let node_a = start_node(Some("node-a"));
   let node_b = start_node(Some("node-b"));

   let mut c1 = Client::connect(node1.client_port);
   let mut cb = Client::connect(node_b.client_port);
   assert_eq!(
      c1.call(&[
         "CLUSTER",
         "MEET",
         "127.0.0.1",
         &node_a.client_port.to_string(),
         &node_a.bus_port.to_string(),
      ]),
      RespValue::Simple("OK".into())
   );
   assert_eq!(
      c1.call(&[
         "CLUSTER",
         "MEET",
         "127.0.0.1",
         &node_b.client_port.to_string(),
         &node_b.bus_port.to_string(),
      ]),
      RespValue::Simple("OK".into())
   );

   let deadline = Instant::now() + Duration::from_secs(10);
   while Instant::now() < deadline {
      let n1 = c1.cluster_nodes();
      let nb = cb.cluster_nodes();
      if has_peer_with_state(&n1, "node-a", "connected")
         && has_peer_with_state(&n1, "node-b", "connected")
         && has_peer_with_state(&nb, "node-1", "connected")
         && has_peer_with_state(&nb, "node-a", "connected")
      {
         break;
      }
      std::thread::sleep(Duration::from_millis(50));
   }
   assert!(has_peer_with_state(
      &cb.cluster_nodes(),
      "node-a",
      "connected"
   ));

   // Pause node-b and node-a so node-b retains node-a in its topology.
   drop(cb);
   let (dir_b, port_b, bus_b) = node_b.stop();
   let _ = node_a.stop();

   // Forget node-a on node-1, then restart node-1.
   assert_eq!(
      c1.call(&["CLUSTER", "FORGET", "node-a"]),
      RespValue::Simple("OK".into())
   );
   assert!(!has_node(&c1.cluster_nodes(), "node-a"));
   drop(c1);
   let (dir1, port1, bus1) = node1.stop();

   // Restart node-b alone and bump its epoch so its gossip dominates node-1.
   let node_b = start_node_in(dir_b, port_b, bus_b, Some("node-b"));
   let mut cb = Client::connect(node_b.client_port);
   for _ in 0..10 {
      assert_eq!(
         cb.call(&["CLUSTER", "FLUSHSLOTS"]),
         RespValue::Simple("OK".into())
      );
   }
   let b_epoch = match cb.call(&["CLUSTER", "INFO"]) {
      RespValue::Bulk(info) => cluster_current_epoch(&info),
      other => panic!("unexpected CLUSTER INFO from node-b: {other:?}"),
   };

   // Restart node-1 and wait until node-b pushes its higher-epoch gossip.
   let node1 = start_node_in(dir1, port1, bus1, Some("node-1"));
   let mut c1 = Client::connect(node1.client_port);
   let deadline = Instant::now() + Duration::from_secs(10);
   let mut synced_epoch = 0;
   while Instant::now() < deadline {
      let n1 = c1.cluster_nodes();
      if has_peer_with_state(&n1, "node-b", "connected")
         && let RespValue::Bulk(info) = c1.call(&["CLUSTER", "INFO"])
      {
         synced_epoch = cluster_current_epoch(&info);
         if synced_epoch >= b_epoch {
            break;
         }
      }
      std::thread::sleep(Duration::from_millis(50));
   }
   assert!(
      synced_epoch >= b_epoch,
      "node-1 did not receive node-b's higher-epoch gossip (got {synced_epoch}, expected >= {b_epoch})"
   );

   let final_nodes = c1.cluster_nodes();
   assert!(
      !has_node(&final_nodes, "node-a"),
      "forgotten node-a was resurrected by gossip after restart:\n{final_nodes}"
   );
}

#[test]
fn cluster_meet_keeps_retrying_seed_after_deadline_while_live_seed_completes() {
   let dir1 = TempDir::new("fyro-cluster-meet-deadline");
   let port1 = free_port();
   let bus1 = free_port();
   let late_dir = TempDir::new("fyro-cluster-meet-late-seed");
   let late_port = free_port();
   let late_bus = free_port();
   let seed = start_node(Some("live-seed"));

   let mut cmd = Command::new(env!("CARGO_BIN_EXE_fyro_db"));
   for (name, _) in std::env::vars().filter(|(n, _)| n.starts_with("FYRODB_")) {
      cmd.env_remove(name);
   }
   let child = cmd
      .current_dir(&dir1.0)
      .env("TMPDIR", &dir1.0)
      .env("FYRODB_BIND", "127.0.0.1")
      .env("FYRODB_PORT", port1.to_string())
      .env("FYRODB_WORKERS", "1")
      .env("FYRODB_SHARDS", "4")
      .env("FYRODB_RDB_PATH", dir1.0.join("dump.rdb"))
      .env("FYRODB_RDB_INTERVAL", "0")
      .env("FYRODB_CLUSTER_ENABLED", "true")
      .env("FYRODB_NODE_ID", "joiner")
      .env("FYRODB_CLUSTER_PORT", bus1.to_string())
      .env("FYRODB_CLUSTER_CONFIG_FILE", dir1.0.join("nodes.conf"))
      .env("FYRODB_CLUSTER_HEARTBEAT_MS", "100")
      .env("FYRODB_CLUSTER_SUSPECT_MS", "2000")
      .env("FYRODB_CLUSTER_MEET_TIMEOUT_MS", "250")
      .stdout(Stdio::null())
      .stderr(Stdio::null())
      .spawn()
      .unwrap();
   let node1 = ClusterNode {
      child,
      client_port: port1,
      bus_port: bus1,
      dir: dir1,
   };
   let startup_deadline = Instant::now() + Duration::from_secs(10);
   while Instant::now() < startup_deadline {
      if let Ok(mut client) = TcpStream::connect(("127.0.0.1", port1)) {
         client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
         if client.write_all(b"*1\r\n$4\r\nPING\r\n").is_ok() {
            let mut buf = [0u8; 7];
            if client.read_exact(&mut buf).is_ok() && &buf == b"+PONG\r\n" {
               break;
            }
         }
      }
      std::thread::sleep(Duration::from_millis(20));
   }

   let mut c1 = Client::connect(node1.client_port);
   assert_eq!(
      c1.call(&[
         "CLUSTER",
         "MEET",
         "127.0.0.1",
         &seed.client_port.to_string(),
         &seed.bus_port.to_string(),
      ]),
      RespValue::Simple("OK".into())
   );
   assert_eq!(
      c1.call(&[
         "CLUSTER",
         "MEET",
         "127.0.0.1",
         &late_port.to_string(),
         &late_bus.to_string(),
      ]),
      RespValue::Simple("OK".into())
   );

   let deadline = Instant::now() + Duration::from_secs(5);
   while Instant::now() < deadline {
      let nodes = c1.cluster_nodes();
      if has_peer_with_state(&nodes, "live-seed", "connected") {
         break;
      }
      std::thread::sleep(Duration::from_millis(50));
   }
   assert!(has_peer_with_state(
      &c1.cluster_nodes(),
      "live-seed",
      "connected"
   ));

   // Sleep well past the 250ms prune-pin deadline while late-seed is still down.
   std::thread::sleep(Duration::from_millis(600));
   let late_id = format!("127.0.0.1:{late_port}");
   let mid_nodes = c1.cluster_nodes();
   assert!(
      has_node(&mid_nodes, &late_id),
      "down seed should remain retrying past prune-pin deadline:\n{mid_nodes}"
   );

   // Bring late-seed online after the outage; joiner must still connect and join it.
   let _late_seed = start_node_in(late_dir, late_port, late_bus, Some("late-seed"));
   let join_deadline = Instant::now() + Duration::from_secs(10);
   while Instant::now() < join_deadline {
      let nodes = c1.cluster_nodes();
      if has_peer_with_state(&nodes, "late-seed", "connected") {
         break;
      }
      std::thread::sleep(Duration::from_millis(50));
   }
   let final_nodes = c1.cluster_nodes();
   assert!(
      has_peer_with_state(&final_nodes, "late-seed", "connected"),
      "seed recovering after deadline outage did not join:\n{final_nodes}"
   );
}

#[test]
fn cluster_meet_and_forget_reject_excess_in_window_and_stay_bounded_after_restart() {
   let dir1 = TempDir::new("fyro-cluster-tombstone-window");
   let port1 = free_port();
   let bus1 = free_port();
   let conf_path = dir1.0.join("nodes.conf");

   let spawn_node = |dir: &std::path::Path| {
      let mut cmd = Command::new(env!("CARGO_BIN_EXE_fyro_db"));
      for (name, _) in std::env::vars().filter(|(n, _)| n.starts_with("FYRODB_")) {
         cmd.env_remove(name);
      }
      let child = cmd
         .current_dir(dir)
         .env("TMPDIR", dir)
         .env("FYRODB_BIND", "127.0.0.1")
         .env("FYRODB_PORT", port1.to_string())
         .env("FYRODB_WORKERS", "1")
         .env("FYRODB_SHARDS", "4")
         .env("FYRODB_RDB_PATH", dir.join("dump.rdb"))
         .env("FYRODB_RDB_INTERVAL", "0")
         .env("FYRODB_CLUSTER_ENABLED", "true")
         .env("FYRODB_NODE_ID", "window-node")
         .env("FYRODB_CLUSTER_PORT", bus1.to_string())
         .env("FYRODB_CLUSTER_CONFIG_FILE", dir.join("nodes.conf"))
         .env("FYRODB_CLUSTER_HEARTBEAT_MS", "100")
         .env("FYRODB_CLUSTER_SUSPECT_MS", "2000")
         .env("FYRODB_CLUSTER_TOMBSTONE_WINDOW_LIMIT", "12")
         .env("FYRODB_CLUSTER_TOMBSTONE_WINDOW_MS", "60000")
         .stdout(Stdio::null())
         .stderr(Stdio::null())
         .spawn()
         .unwrap();
      let startup_deadline = Instant::now() + Duration::from_secs(10);
      while Instant::now() < startup_deadline {
         if let Ok(mut client) = TcpStream::connect(("127.0.0.1", port1)) {
            client
               .set_read_timeout(Some(Duration::from_secs(2)))
               .unwrap();
            if client.write_all(b"*1\r\n$4\r\nPING\r\n").is_ok() {
               let mut buf = [0u8; 7];
               if client.read_exact(&mut buf).is_ok() && &buf == b"+PONG\r\n" {
                  break;
               }
            }
         }
         std::thread::sleep(Duration::from_millis(20));
      }
      child
   };

   let child = spawn_node(&dir1.0);
   let node = ClusterNode {
      child,
      client_port: port1,
      bus_port: bus1,
      dir: dir1,
   };
   let mut c = Client::connect(port1);
   let mut rejected = false;
   for i in 0..20u16 {
      let port = 22000 + i;
      let meet_reply = c.call(&["CLUSTER", "MEET", "198.51.100.1", &port.to_string()]);
      if matches!(meet_reply, RespValue::Error(_)) {
         rejected = true;
         break;
      }
      assert_eq!(meet_reply, RespValue::Simple("OK".into()));
      let id = format!("198.51.100.1:{port}");
      let forget_reply = c.call(&["CLUSTER", "FORGET", &id]);
      if matches!(forget_reply, RespValue::Error(_)) {
         rejected = true;
         break;
      }
      assert_eq!(forget_reply, RespValue::Simple("OK".into()));
   }
   assert!(
      rejected,
      "excess MEET/FORGET changes in one window must return an error"
   );

   let disk_before = std::fs::read_to_string(&conf_path).unwrap();
   let tombs_before = disk_before
      .lines()
      .filter(|l| l.starts_with("# fyrodb-tombstone "))
      .count();
   assert!(
      tombs_before <= 12,
      "tombstones exceeded window limit: {tombs_before}"
   );

   drop(c);
   let (dir1, _, _) = node.stop();
   let restarted = ClusterNode {
      child: spawn_node(&dir1.0),
      client_port: port1,
      bus_port: bus1,
      dir: dir1,
   };
   let mut c2 = Client::connect(port1);
   assert_eq!(c2.call(&["PING"]), RespValue::Simple("PONG".into()));
   let disk_after = std::fs::read_to_string(&conf_path).unwrap();
   let tombs_after = disk_after
      .lines()
      .filter(|l| l.starts_with("# fyrodb-tombstone "))
      .count();
   assert_eq!(tombs_after, tombs_before);

   // Restored tombstones must consume admission credit: a post-restart MEET
   // cannot bypass the window just because the process restarted.
   let post_restart_meet = c2.call(&["CLUSTER", "MEET", "198.51.100.250", "30100", "40100"]);
   assert!(
      matches!(post_restart_meet, RespValue::Error(_)),
      "restart replenished the tombstone admission window: {post_restart_meet:?}"
   );
   drop(restarted);
}
