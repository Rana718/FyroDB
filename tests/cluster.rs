use std::time::Duration;

use fyro_db::cluster::{
   ClusterConfig, Frame, FrameCodec, MessageType, MutationKind, MutationLog, MutationRecord,
   NodeInfo, NodeRole, ReplicationStream, RouteDecision, Slot, SlotRange, Topology,
   decode_replication_message, encode_replication_message, hash_slot, route_command,
};

fn config() -> ClusterConfig {
   ClusterConfig {
      enabled: true,
      local_id: "node-a".into(),
      listen_address: "127.0.0.1:18000".into(),
      topology: Topology::new(
         1,
         vec![
            NodeInfo {
               id: "node-a".into(),
               address: "127.0.0.1:8000".into(),
               cluster_address: "127.0.0.1:18000".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![SlotRange::new(Slot(0), Slot(8191)).unwrap()],
            },
            NodeInfo {
               id: "node-b".into(),
               address: "127.0.0.1:8001".into(),
               cluster_address: "127.0.0.1:18001".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![SlotRange::new(Slot(8192), Slot(16383)).unwrap()],
            },
         ],
      ),
      peer_queue_capacity: 16,
      heartbeat_interval: Duration::from_secs(2),
      suspect_timeout: Duration::from_secs(6),
      pending_meet_timeout: fyro_db::cluster::DEFAULT_PENDING_MEET_TIMEOUT,
      tombstone_window_limit: fyro_db::cluster::DEFAULT_TOMBSTONE_WINDOW_LIMIT,
      tombstone_window: fyro_db::cluster::DEFAULT_TOMBSTONE_WINDOW,
      failure_quorum: 2,
      min_replicas: 0,
      min_replicas_max_lag: std::time::Duration::from_secs(1),
      max_inbound_peers: 16,
      auth_token: None,
      replication_log_capacity: 16,
      is_replica: false,
      nodes_config_file: String::new(),
   }
}

#[test]
fn routes_local_remote_cross_slot_and_no_key_commands() {
   let cluster = config();
   let remote = (0u32..10000)
      .map(|n| n.to_string())
      .find(|key| hash_slot(key.as_bytes()).value() >= 8192)
      .unwrap();
   assert_eq!(route_command(&cluster, b"PING", &[]), RouteDecision::Local);
   assert!(matches!(
      route_command(&cluster, b"GET", &[remote.as_bytes()]),
      RouteDecision::Moved { .. }
   ));
   assert_eq!(
      route_command(&cluster, b"MGET", &[b"local", remote.as_bytes()]),
      RouteDecision::CrossSlot
   );
   assert_eq!(
      route_command(&cluster, b"MSET", &[b"a{same}", b"1", b"b{same}", b"2"]),
      RouteDecision::Moved {
         slot: hash_slot(b"{same}"),
         address: "127.0.0.1:8001"
      }
   );
}

#[test]
fn replication_log_and_stream_are_strict_and_idempotent() {
   let mut log = MutationLog::new(2);
   let record = || MutationRecord {
      offset: 0,
      slot: Slot(1),
      kind: MutationKind::Delete,
      key: b"key".to_vec(),
      value: Vec::new(),
      expire_at_ms: None,
   };
   assert_eq!(log.append(record()).unwrap(), 1);
   assert_eq!(log.append(record()).unwrap(), 2);
   assert_eq!(log.append(record()).unwrap(), 3);
   assert!(log.replay_from(1).is_err());

   let mut entry = record();
   entry.offset = 1;
   let message = fyro_db::cluster::ReplicationMessage::Entry(std::sync::Arc::new(entry));
   let bytes = encode_replication_message(&message).unwrap();
   assert_eq!(decode_replication_message(&bytes).unwrap(), message);
   let mut stream = ReplicationStream::default();
   stream
      .apply(&fyro_db::cluster::ReplicationMessage::Begin {
         epoch: 1,
         from_offset: 1,
         identity: [7; 16],
      })
      .unwrap();
   assert!(stream.apply(&message).is_ok());
}

#[test]
fn frame_codec_round_trips_cluster_ping() {
   let frame = Frame {
      message_type: MessageType::Ping,
      flags: 0,
      request_id: 1,
      source_id: 2,
      target_id: 3,
      epoch: 4,
      payload: Vec::new(),
   };
   let codec = FrameCodec::default();
   let mut bytes = Vec::new();
   codec.write_frame(&mut bytes, &frame).unwrap();
   assert_eq!(codec.read_frame(&mut bytes.as_slice()).unwrap(), frame);
}

#[test]
fn replication_begin_identity_codec_is_strict() {
   let message = fyro_db::cluster::ReplicationMessage::Begin {
      epoch: 4,
      from_offset: 9,
      identity: [3; 16],
   };
   let encoded = encode_replication_message(&message).unwrap();
   assert_eq!(decode_replication_message(&encoded).unwrap(), message);
   assert!(decode_replication_message(&encoded[..encoded.len() - 1]).is_err());
}

#[test]
fn routed_string_runs_recheck_each_slot_and_consume_asking_once() {
   use fyro_db::handler::{Conn, net::Stream};
   use fyro_db::pubsub::{PubSub, WorkerNotifier};
   use fyro_db::storage::store::Store;
   use std::sync::Arc;

   let mut base = Store::with_config_workers(2, usize::MAX, 1);
   *base.cluster = config();
   let state = base.cluster_state();
   assert!(state.replace_topology(base.cluster.topology.clone()));
   let local = "bar";
   let remote = "foo";
   let slot = hash_slot(remote.as_bytes());
   assert!(state.begin_slot_import(slot, "node-b".into()));
   let store = Arc::new(base);
   let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
   let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
   let (mut peer, _) = listener.accept().unwrap();
   client.set_nonblocking(true).unwrap();
   let poll = mio::Poll::new().unwrap();
   let notifier = WorkerNotifier::new(
      Arc::new(mio::Waker::new(poll.registry(), mio::Token(1)).unwrap()),
      0,
   );
   let bus = PubSub::new();
   let mut conn = Conn::new(
      Stream::Tcp(mio::net::TcpStream::from_std(client)),
      &store,
      &bus,
      1,
      &notifier,
      None,
      0,
   );
   let commands: &[&[&str]] = &[
      &["SET", local, "x"],
      &["SET", remote, "y"],
      &["ASKING"],
      &["SET", remote, "z"],
      &["SET", remote, "y"],
      &["GET", local],
      &["GET", remote],
      &["ASKING"],
      &["GET", remote],
      &["GET", remote],
      &["MGET", local, remote],
   ];
   fn send(conn: &mut Conn<'_>, commands: &[&[&str]]) -> Vec<u8> {
      conn.parser.rbuf.clear();
      conn.parser.pos = 0;
      for args in commands {
         conn
            .parser
            .rbuf
            .extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
         for arg in *args {
            conn
               .parser
               .rbuf
               .extend_from_slice(format!("${}\r\n{arg}\r\n", arg.len()).as_bytes());
         }
      }
      conn.parser.filled = conn.parser.rbuf.len();
      assert!(conn.process_buffered());
      std::mem::take(&mut conn.parser.wbuf)
   }
   let replies = send(&mut conn, commands);
   let moved = format!("-MOVED {} 127.0.0.1:8001\r\n", slot.value());
   assert_eq!(replies,format!("+OK\r\n{moved}+OK\r\n+OK\r\n{moved}$1\r\nx\r\n{moved}+OK\r\n$1\r\nz\r\n{moved}-CROSSSLOT Keys in request don't hash to the same slot\r\n").as_bytes());
   store.set_string("expired{bar}", "old", 1);
   let big = "a".repeat(65536);
   store.set_string("big{bar}", &big, 0);
   let replies = send(
      &mut conn,
      &[
         &["GET", local],
         &["GET", "missing{bar}"],
         &["GET", "expired{bar}"],
         &["SET", local, "1"],
         &["SET", local, "2"],
         &["GET", local],
         &["GET", local],
         &["GET", "big{bar}"],
      ],
   );
   let expected =
      format!("$1\r\nx\r\n$-1\r\n$-1\r\n+OK\r\n+OK\r\n$1\r\n2\r\n$1\r\n2\r\n$65536\r\n{big}\r\n");
   assert_eq!(replies, expected.as_bytes());
   assert_eq!(store.dbsize(), 3);

   let set = b"*3\r\n$3\r\nSET\r\n$7\r\n{bar}\xff\0\r\n$2\r\n\0\xfe\r\n";
   let get = b"*2\r\n$3\r\nGET\r\n$7\r\n{bar}\xff\0\r\n";
   let redirect = b"*2\r\n$3\r\nGET\r\n$7\r\n{foo}\xff\0\r\n";
   let del = b"*2\r\n$3\r\nDEL\r\n$7\r\n{bar}\xff\0\r\n";
   let writes = set.repeat(65);
   let reads = get.repeat(65);
   conn.parser.rbuf = [writes.as_slice(), &reads, redirect, del, get].concat();
   conn.parser.pos = 0;
   conn.parser.filled = conn.parser.rbuf.len();
   assert!(conn.process_buffered());
   let mut expected = b"+OK\r\n".repeat(65);
   expected.extend(b"$2\r\n\0\xfe\r\n".repeat(65));
   expected.extend_from_slice(moved.as_bytes());
   expected.extend_from_slice(b":1\r\n$-1\r\n");
   assert_eq!(std::mem::take(&mut conn.parser.wbuf), expected);
   assert_eq!(store.dbsize(), 3);

   // While its data is replaced, a replica still tells clients where the nodes are.
   store.set_replica_installing(true);
   conn.parser.rbuf = b"CLUSTER SLOTS\r\nCLUSTER KEYSLOT foo\r\nREADONLY\r\nGET big{bar}\r\nCLUSTER COUNTKEYSINSLOT 1\r\n".to_vec();
   conn.parser.pos = 0;
   conn.parser.filled = conn.parser.rbuf.len();
   assert!(conn.process_buffered());
   store.set_replica_installing(false);
   conn.readonly = false;
   let out = String::from_utf8(std::mem::take(&mut conn.parser.wbuf)).unwrap();
   let refused = "-CLUSTERDOWN Replica snapshot is installing\r\n".repeat(2);
   assert!(out.starts_with('*'), "{out}");
   assert!(
      out.ends_with(&format!(":12182\r\n+OK\r\n{refused}")),
      "{out}"
   );

   use std::io::{Read, Write};
   peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
   let bulk_get = b"*2\r\n$3\r\nGET\r\n$8\r\nbig{bar}\r\n";
   let remote_get = b"*2\r\n$3\r\nGET\r\n$3\r\nfoo\r\n";
   peer
      .write_all(
         &[
            bulk_get.as_slice(),
            remote_get,
            bulk_get,
            b"*1\r\n$4\r\nPING\r\n",
         ]
         .concat(),
      )
      .unwrap();
   let expected = format!("$65536\r\n{big}\r\n{moved}$65536\r\n{big}\r\n+PONG\r\n");
   let reader = std::thread::spawn(move || {
      let mut received = vec![0; expected.len()];
      peer.read_exact(&mut received).unwrap();
      assert!(received == expected.as_bytes());
   });
   assert!(conn.do_read());
   while conn.has_pending_write() {
      assert!(conn.do_write());
      std::thread::yield_now();
   }
   reader.join().unwrap();
}

#[test]
fn discovery_uses_live_slots_and_complete_resp2_shard_fields() {
   use fyro_db::commands::connection::cluster_cmd;
   use fyro_db::storage::store::Store;
   let mut store = Store::with_config_workers(2, usize::MAX, 1);
   *store.cluster = config();
   let mut topology = store.cluster.topology.clone();
   topology.epoch += 1;
   topology.nodes[0].slots = vec![SlotRange::new(Slot(0), Slot(16383)).unwrap()];
   topology.nodes[1].role = NodeRole::Replica;
   topology.nodes[1].slots.clear();
   topology.nodes[1].replica_of = Some("node-a".into());
   assert!(store.cluster_state().replace_topology(topology));
   let mut out = Vec::new();
   cluster_cmd(&["CLUSTER", "SLOTS"], &store, &mut out);
   assert!(out.starts_with(b"*1\r\n*3\r\n:0\r\n:16383\r\n"));
   out.clear();
   cluster_cmd(&["CLUSTER", "SHARDS"], &store, &mut out);
   let node = |id, port, role: &str| {
      format!(
         "*8\r\n$2\r\nid\r\n$6\r\n{id}\r\n$8\r\nendpoint\r\n$9\r\n127.0.0.1\r\n$4\r\nport\r\n:{port}\r\n$4\r\nrole\r\n${}\r\n{role}\r\n",
         role.len()
      )
   };
   let expected = format!(
      "*1\r\n*4\r\n$5\r\nslots\r\n*2\r\n:0\r\n:16383\r\n$5\r\nnodes\r\n*2\r\n{}{}",
      node("node-a", 8000, "master"),
      node("node-b", 8001, "replica")
   );
   assert_eq!(out, expected.as_bytes());
}

#[test]
fn dedicated_listener_connects_second_address_same_port_and_rejects_self() {
   use fyro_db::cluster::{PeerState, start_listener, start_peer_manager};
   use fyro_db::commands::connection::cluster_cmd;
   use fyro_db::storage::store::Store;
   use std::net::TcpListener;
   use std::sync::Arc;
   use std::time::Instant;

   let probe = TcpListener::bind("127.0.0.2:0").unwrap();
   let shared_bus_port = probe.local_addr().unwrap().port();
   drop(probe);
   let local_client_port = TcpListener::bind("127.0.0.1:0")
      .unwrap()
      .local_addr()
      .unwrap()
      .port();
   let remote_client_port = TcpListener::bind("127.0.0.2:0")
      .unwrap()
      .local_addr()
      .unwrap()
      .port();

   let mut remote_cfg = config();
   remote_cfg.local_id = "remote-peer".into();
   remote_cfg.listen_address = format!("127.0.0.2:{shared_bus_port}");
   remote_cfg.heartbeat_interval = Duration::from_millis(50);
   remote_cfg.suspect_timeout = Duration::from_millis(500);
   remote_cfg.topology = Topology::new(
      2,
      vec![NodeInfo {
         id: "remote-peer".into(),
         address: format!("127.0.0.2:{remote_client_port}"),
         cluster_address: format!("127.0.0.2:{shared_bus_port}"),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 2,
         slots: vec![SlotRange::new(Slot(8192), Slot(16383)).unwrap()],
      }],
   );
   let mut remote_store = Store::with_config_workers(2, usize::MAX, 1);
   *remote_store.cluster = remote_cfg.clone();
   assert!(
      remote_store
         .cluster_state()
         .replace_topology(remote_cfg.topology.clone())
   );
   let remote_store = Arc::new(remote_store);
   let _remote_listener = start_listener(
      remote_cfg,
      remote_store.cluster_state(),
      Arc::clone(&remote_store),
   )
   .unwrap();

   let mut local_cfg = config();
   local_cfg.local_id = "local-node".into();
   local_cfg.listen_address = format!("127.0.0.1:{shared_bus_port}");
   local_cfg.heartbeat_interval = Duration::from_millis(50);
   local_cfg.suspect_timeout = Duration::from_millis(500);
   local_cfg.topology = Topology::new(
      2,
      vec![NodeInfo {
         id: "local-node".into(),
         address: format!("127.0.0.1:{local_client_port}"),
         cluster_address: format!("127.0.0.1:{shared_bus_port}"),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 2,
         slots: vec![SlotRange::new(Slot(0), Slot(8191)).unwrap()],
      }],
   );
   let mut local_store = Store::with_config_workers(2, usize::MAX, 1);
   *local_store.cluster = local_cfg.clone();
   assert!(
      local_store
         .cluster_state()
         .replace_topology(local_cfg.topology.clone())
   );
   let local_store = Arc::new(local_store);
   let _local_listener = start_listener(
      local_cfg.clone(),
      local_store.cluster_state(),
      Arc::clone(&local_store),
   )
   .unwrap();
   let manager = Arc::new(start_peer_manager(&local_cfg, local_store.cluster_state()));
   local_store.install_peer_manager(Arc::clone(&manager));

   let bus_port_s = shared_bus_port.to_string();
   let local_cport_s = local_client_port.to_string();
   let remote_cport_s = remote_client_port.to_string();

   // 1. Own listener address on the same bus port must be rejected as self.
   let mut out = Vec::new();
   cluster_cmd(
      &["CLUSTER", "MEET", "127.0.0.1", &local_cport_s, &bus_port_s],
      &local_store,
      &mut out,
   );
   assert_eq!(out, b"+OK\r\n");
   assert_eq!(local_store.cluster_topology().nodes.len(), 1);
   assert_eq!(manager.pending_meet_count(), 0);

   // 2. A second address on the same bus port must connect when bound to 127.0.0.1.
   out.clear();
   cluster_cmd(
      &["CLUSTER", "MEET", "127.0.0.2", &remote_cport_s, &bus_port_s],
      &local_store,
      &mut out,
   );
   assert_eq!(out, b"+OK\r\n");

   let deadline = Instant::now() + Duration::from_secs(5);
   let mut connected = false;
   while Instant::now() < deadline {
      let topo = local_store.cluster_topology();
      let has_remote = topo.nodes.iter().any(|n| n.id == "remote-peer");
      let healthy = local_store
         .peer_health("remote-peer")
         .is_some_and(|h| matches!(h.state, PeerState::Connected | PeerState::Healthy));
      if has_remote && healthy {
         connected = true;
         break;
      }
      std::thread::sleep(Duration::from_millis(20));
   }
   assert!(
      connected,
      "MEET to 127.0.0.2 on same bus port {shared_bus_port} did not connect: {:?}",
      local_store.cluster_topology()
   );
}

#[test]
fn wildcard_listener_rejects_loopback_alias_and_local_addresses_same_port() {
   use fyro_db::cluster::start_listener;
   use fyro_db::commands::connection::cluster_cmd;
   use fyro_db::storage::store::Store;
   use std::net::{TcpListener, TcpStream, UdpSocket};
   use std::sync::Arc;

   let probe = TcpListener::bind("0.0.0.0:0").unwrap();
   let bus_port = probe.local_addr().unwrap().port();
   drop(probe);
   let client_port = TcpListener::bind("127.0.0.1:0")
      .unwrap()
      .local_addr()
      .unwrap()
      .port();

   let mut local_cfg = config();
   local_cfg.local_id = "wild-node".into();
   local_cfg.listen_address = format!("0.0.0.0:{bus_port}");
   local_cfg.topology = Topology::new(
      2,
      vec![NodeInfo {
         id: "wild-node".into(),
         address: format!("0.0.0.0:{client_port}"),
         cluster_address: format!("0.0.0.0:{bus_port}"),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 2,
         slots: vec![SlotRange::new(Slot(0), Slot(16383)).unwrap()],
      }],
   );
   let mut local_store = Store::with_config_workers(2, usize::MAX, 1);
   *local_store.cluster = local_cfg.clone();
   assert!(
      local_store
         .cluster_state()
         .replace_topology(local_cfg.topology.clone())
   );
   let local_store = Arc::new(local_store);
   let _listener = start_listener(
      local_cfg,
      local_store.cluster_state(),
      Arc::clone(&local_store),
   )
   .unwrap();

   // Confirm the real 0.0.0.0 listener actually accepts loopback alias 127.0.0.2.
   let stream = TcpStream::connect(("127.0.0.2", bus_port))
      .expect("0.0.0.0 listener must accept connections to 127.0.0.2");
   drop(stream);

   let bus_port_s = bus_port.to_string();
   let cport_s = client_port.to_string();
   let mut local_ips = vec![
      "127.0.0.1".to_owned(),
      "127.0.0.2".to_owned(),
      "127.255.255.254".to_owned(),
   ];
   if let Ok(sock) = UdpSocket::bind("0.0.0.0:0")
      && sock.connect("192.0.2.1:80").is_ok()
      && let Ok(addr) = sock.local_addr()
   {
      local_ips.push(addr.ip().to_string());
   }

   let mut out = Vec::new();
   for ip in local_ips {
      out.clear();
      cluster_cmd(
         &["CLUSTER", "MEET", &ip, &cport_s, &bus_port_s],
         &local_store,
         &mut out,
      );
      assert_eq!(out, b"+OK\r\n");
      assert_eq!(
         local_store.cluster_topology().nodes.len(),
         1,
         "0.0.0.0 listener must reject local address {ip}:{bus_port} as self"
      );
      assert_eq!(local_store.cluster_state().pending_meet_count(), 0);
   }

   // A genuine remote host on the same bus port must not be rejected as self.
   out.clear();
   cluster_cmd(
      &["CLUSTER", "MEET", "203.0.113.10", &cport_s, &bus_port_s],
      &local_store,
      &mut out,
   );
   assert_eq!(out, b"+OK\r\n");
   assert_eq!(local_store.cluster_topology().nodes.len(), 2);
   assert_eq!(local_store.cluster_state().pending_meet_count(), 1);
}

#[test]
fn every_key_of_a_multi_key_command_is_found() {
   let cases: &[(&str, &[usize])] = &[
      ("SINTER k k k", &[0, 1, 2]),
      ("SUNIONSTORE k k", &[0, 1]),
      ("SINTERCARD 2 k k LIMIT 1", &[1, 2]),
      ("ZUNIONSTORE k 2 k k WEIGHTS 1 2", &[0, 2, 3]),
      ("BLPOP k k 0", &[0, 1]),
      ("BLMOVE k k LEFT RIGHT 0", &[0, 1]),
      ("BITOP AND k k k", &[1, 2, 3]),
      ("EVAL script 2 k k arg", &[2, 3]),
      ("EVAL script 0 arg", &[]),
      ("EVAL script 9 k", &[2]),
      ("XREAD COUNT 1 STREAMS k k 0 0", &[3, 4]),
      ("XREADGROUP GROUP g c STREAMS k >", &[4]),
      ("XREAD COUNT 1", &[]),
      ("XGROUP CREATE k g $", &[1]),
      ("OBJECT HELP", &[]),
      ("SORT k LIMIT 0 1 STORE k", &[0, 5]),
      ("SORT k STORE", &[0]),
      ("JSON.MGET k k path", &[0, 1]),
      ("sort_ro k", &[]),
      ("GET k", &[0]),
   ];
   for (line, expected) in cases {
      let mut words = line.split(' ').map(str::as_bytes);
      let command = words.next().unwrap();
      let args: Vec<&[u8]> = words.collect();
      let found: Vec<usize> = fyro_db::cluster::key_indices(command, &args).collect();
      assert_eq!(&found, expected, "{line}");
   }
}
