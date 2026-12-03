use fyro_db::cluster::{
   ClusterConfig, ClusterState, MeetHandshakeOutcome, NodeInfo, NodeRole, Topology,
};
use std::time::{Duration, Instant};

fn node(id: &str, port: u16) -> NodeInfo {
   NodeInfo {
      id: id.into(),
      address: format!("127.0.0.1:{port}"),
      cluster_address: format!("127.0.0.1:{}", port + 10000),
      role: NodeRole::Primary,
      replica_of: None,
      epoch: 1,
      slots: vec![],
   }
}

// Deliberately uses only APIs present at 0836e90, so this exact test can run there.
#[test]
fn expired_pin_does_not_allow_connected_peer_gossip_to_resurrect() {
   let local = node("local", 8000);
   let forgotten = node("forgotten", 8001);
   let connected = node("connected", 8003);
   let state = ClusterState::with_topology(
      2,
      Duration::from_secs(30),
      Topology::new(1, vec![local.clone(), forgotten.clone(), connected.clone()]),
   )
   .with_meet_timeout(Duration::from_secs(30));
   state.meet_node(node("pending", 8002)).unwrap();
   state.forget_node("forgotten").unwrap();
   for i in 0..4200 {
      let id = format!("churn-{i}");
      let _ = state.meet_node(node(&id, 10000 + i));
      let _ = state.forget_node(&id);
   }
   // Release only the old seed's prune pin before accepting connected-peer gossip.
   std::thread::sleep(Duration::from_secs(31));
   state.expire_pending_meets();
   state.replace_topology(Topology::new(
      state.epoch() + 10,
      vec![local, connected, forgotten],
   ));
   assert!(!state.topology().nodes.iter().any(|n| n.id == "forgotten"));
}

#[test]
fn late_apply_cleans_persisted_handshake_and_joins() {
   let local = node("local", 8000);
   let seed = node("seed", 8001);
   let state =
      ClusterState::with_topology(2, Duration::from_secs(30), Topology::new(1, vec![local]))
         .with_meet_timeout(Duration::from_millis(10));
   state.meet_node(node("provisional", 8001)).unwrap();
   let generation = state.pending_meet_generation("provisional").unwrap();
   let path =
      std::env::temp_dir().join(format!("late-apply-regression-{}.conf", std::process::id()));
   state
      .persist_nodes_conf(path.to_str().unwrap(), "local")
      .unwrap();
   std::thread::sleep(Duration::from_millis(25));
   let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
   let expiry_barrier = barrier.clone();
   let expiry_state = state.clone();
   let expiry_path = path.clone();
   let expiry = std::thread::spawn(move || {
      expiry_barrier.wait();
      if expiry_state.expire_pending_meets() {
         expiry_state
            .persist_nodes_conf(expiry_path.to_str().unwrap(), "local")
            .unwrap();
      }
   });
   barrier.wait();
   let outcome = state.apply_meet_handshake(
      "local",
      "provisional",
      generation,
      "seed",
      Topology::new(2, vec![seed]),
   );
   state
      .persist_nodes_conf(path.to_str().unwrap(), "local")
      .unwrap();
   expiry.join().unwrap();
   let content = std::fs::read_to_string(&path).unwrap();
   std::fs::remove_file(path).unwrap();
   assert!(!content.contains(",handshake") && !content.contains("# fyrodb-pending "));
   assert_ne!(outcome, MeetHandshakeOutcome::Aborted);
   assert!(state.topology().nodes.iter().any(|n| n.id == "seed"));
}

#[test]
fn blackholed_handshake_socket_is_released_promptly_on_forget() {
   use std::io::Read;
   let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
   let mut seed = node("provisional", 8001);
   seed.cluster_address = listener.local_addr().unwrap().to_string();
   let mut config = ClusterConfig::disabled();
   config.enabled = true;
   config.local_id = "local".into();
   config.nodes_config_file.clear();
   config.heartbeat_interval = Duration::from_millis(10);
   config.topology = Topology::new(1, vec![node("local", 8000)]);
   let state = ClusterState::with_topology(2, Duration::from_secs(30), config.topology.clone());
   let manager = fyro_db::cluster::start_peer_manager(&config, state.clone());
   state.meet_node(seed).unwrap();
   manager.sync_peers();
   listener.set_nonblocking(true).unwrap();
   let until = Instant::now() + Duration::from_secs(2);
   let mut stream = loop {
      if let Ok((stream, _)) = listener.accept() {
         break stream;
      }
      assert!(Instant::now() < until, "worker never connected");
      std::thread::sleep(Duration::from_millis(5));
   };
   stream
      .set_read_timeout(Some(Duration::from_millis(300)))
      .unwrap();
   // Consume the complete Hello before cancelling a worker waiting for its reply.
   let mut connection = fyro_db::cluster::PeerConnection::from_stream(
      stream.try_clone().unwrap(),
      fyro_db::cluster::FrameCodec::default(),
   )
   .unwrap();
   connection.receive().unwrap();
   state.forget_node("provisional").unwrap();
   manager.sync_peers();
   let start = Instant::now();
   let mut buf = [0; 1];
   assert_eq!(stream.read(&mut buf).unwrap(), 0);
   assert!(start.elapsed() < Duration::from_millis(300));
}
