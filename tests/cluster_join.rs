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
   _dir: TempDir,
}

impl Drop for ClusterNode {
   fn drop(&mut self) {
      let _ = self.child.kill();
      let _ = self.child.wait();
   }
}

fn free_port() -> u16 {
   TcpListener::bind("127.0.0.1:0")
      .unwrap()
      .local_addr()
      .unwrap()
      .port()
}

fn start_node(node_id: Option<&str>) -> ClusterNode {
   let dir = TempDir::new("fyro-cluster-join");
   let client_port = free_port();
   let bus_port = free_port();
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
      .env("FYRODB_BIND", "127.0.0.1")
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
         client.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
         if client.write_all(b"*1\r\n$4\r\nPING\r\n").is_ok() {
            let mut buf = [0u8; 7];
            if client.read_exact(&mut buf).is_ok() && &buf == b"+PONG\r\n" {
               break;
            }
         }
      }
      assert!(Instant::now() < deadline, "node failed to start on port {client_port}");
      std::thread::sleep(Duration::from_millis(20));
   }

   ClusterNode {
      child,
      client_port,
      bus_port,
      _dir: dir,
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
      fields.next() == Some(target_id)
         && line.split_whitespace().any(|tok| tok == expected_state)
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
      joiner_client.call(&["CLUSTER", "MEET", "127.0.0.1", &seed_port_str, &seed_bus_str]),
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
      joiner_client.call(&["CLUSTER", "MEET", "127.0.0.1", &seed_port_str, &seed_bus_str]),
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
