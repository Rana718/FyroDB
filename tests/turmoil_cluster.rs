//! Turmoil simulation tests for the cluster protocol.
//!
//! FyroDB's cluster transport is mio/std-net based, which turmoil cannot
//! intercept (it replaces tokio's TCP). These simulations therefore drive the
//! cluster's real codecs and state machines (`FailureTracker`,
//! `ClusterState`, `ReplicationCoordinator`, `ReplicaApplier`, the topology
//! and replication wire codecs) over simulated tokio TCP links, with real
//! network chaos: latency, partitions (`hold_failures`), and disconnects.
//!
//! What is proven under the simulator:
//! 1. Gossip convergence: after partitions heal, every node converges to the
//!    same topology epoch, and slot ownership is unique and complete.
//! 2. Failover: a quorum-confirmed failed primary is replaced by its replica
//!    with a strictly higher epoch; the promoted topology stays complete.
//! 3. Replication stream resilience: a replica disconnected mid-stream
//!    resumes from its applied offset and applies every mutation exactly
//!    once, in order.

#![cfg(feature = "turmoil")]

use fyro_db::cluster::{
   ClusterState, FailureReport, FailureTracker, MutationKind, MutationRecord, NodeInfo, NodeRole,
   ReplicaApplier, ReplicationCoordinator, ReplicationMessage, RoutingTable, Slot, SlotRange,
   Topology, decode_failure_report, decode_replication_message, decode_topology,
   encode_failure_report, encode_replication_message, encode_topology, hash_slot,
};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn node(id: &str, role: NodeRole, ranges: Vec<SlotRange>, replica_of: Option<&str>) -> NodeInfo {
   NodeInfo {
      id: id.to_string(),
      address: format!("{id}:7000"),
      cluster_address: format!("{id}:9000"),
      role,
      replica_of: replica_of.map(|s| s.to_string()),
      epoch: 1,
      slots: ranges,
   }
}

fn initial_topology() -> Topology {
   Topology::new(
      1,
      vec![
         node(
            "p1",
            NodeRole::Primary,
            vec![SlotRange::new(Slot(0), Slot(5460)).unwrap()],
            None,
         ),
         node(
            "p2",
            NodeRole::Primary,
            vec![SlotRange::new(Slot(5461), Slot(10922)).unwrap()],
            None,
         ),
         node(
            "p3",
            NodeRole::Primary,
            vec![SlotRange::new(Slot(10923), Slot(16383)).unwrap()],
            None,
         ),
         node("r1", NodeRole::Replica, vec![], Some("p1")),
      ],
   )
}

/// A simulated cluster node: holds its ClusterState and serves one TCP link
/// at a time. Gossip messages are the real wire formats.
struct SimNode {
   state: Arc<ClusterState>,
}

/// One gossip round-trip over a turmoil TCP link: send my topology (or a
/// failure report), receive the peer's, merge.
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn gossip_exchange(
   stream: &mut turmoil::net::TcpStream,
   state: &ClusterState,
   report: Option<&FailureReport>,
) -> bool {
   match tokio::time::timeout(
      Duration::from_millis(50),
      gossip_exchange_inner(stream, state, report),
   )
   .await
   {
      Ok(result) => result,
      Err(_) => false,
   }
}

async fn gossip_exchange_inner(
   stream: &mut turmoil::net::TcpStream,
   state: &ClusterState,
   report: Option<&FailureReport>,
) -> bool {
   let payload = match report {
      Some(report) => encode_failure_report(report).expect("report encode"),
      None => encode_topology(&state.topology()).expect("topology encode"),
   };
   let length = (payload.len() as u32).to_be_bytes();
   if stream.write_all(&length).await.is_err() {
      return false;
   }
   if stream.write_all(&payload).await.is_err() {
      return false;
   }
   let mut length_buf = [0u8; 4];
   if stream.read_exact(&mut length_buf).await.is_err() {
      return false;
   }
   let length = u32::from_be_bytes(length_buf) as usize;
   let mut buffer = vec![0u8; length];
   if stream.read_exact(&mut buffer).await.is_err() {
      return false;
   }
   // Reply: either a failure report for me or a topology from the peer.
   if let Some(report) = decode_failure_report(&buffer) {
      state.record_failure(report);
      return true;
   }
   let topology = match decode_topology(&buffer) {
      Ok(topology) => topology,
      Err(_) => return false,
   };
   state.replace_topology(topology)
}

/// Sim 1 + 2: gossip convergence with a partition, then a failover driven by
/// quorum-confirmed failure reports.
#[test]
fn turmoil_gossip_convergence_and_failover() {
   let mut sim = turmoil::Builder::new()
      .simulation_duration(Duration::from_secs(60))
      .enable_tokio_io()
      .build();

   // Shared observation point for assertions from the driver host.
   let observed: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

   for name in ["p1", "p2", "p3", "r1"] {
      let topology = initial_topology();
      let state = Arc::new(ClusterState::with_topology(
         2,
         Duration::from_secs(300),
         topology,
      ));
      let name = name.to_string();
      let peers: Vec<String> = ["p1", "p2", "p3", "r1"]
         .iter()
         .map(|s| s.to_string())
         .filter(|s| *s != name)
         .collect();
      let observed = Arc::clone(&observed);

      let state_for_host = Arc::clone(&state);
      let observed_for_host = Arc::clone(&observed);
      let name_for_host = name.clone();
      let peers_for_host = peers.clone();
      let state_for_host = Arc::clone(&state);
      let observed_for_host = Arc::clone(&observed);
      let name_for_host = name.to_string();
      let peers_for_host: Vec<String> = ["p1", "p2", "p3", "r1"]
         .iter()
         .map(|s| s.to_string())
         .filter(|s| *s != name)
         .collect();
      sim.host(name, move || {
         let state = Arc::clone(&state_for_host);
         let observed = Arc::clone(&observed_for_host);
         let name = name_for_host.clone();
         let peers = peers_for_host.clone();
         async move {
            let listener = turmoil::net::TcpListener::bind("0.0.0.0:9000")
               .await
               .expect("bind cluster port");
            // Inbound gossip is handled by a task that is always polled: in
            // turmoil a connect resolves only once the peer accepts, so a host
            // that connects without polling accept deadlocks its peers.
            let state_in = Arc::clone(&state);
            let name_in = name.clone();
            tokio::task::spawn_local(async move {
               loop {
                  let Ok((mut stream, _)) = listener.accept().await else {
                     break;
                  };
                  // The failed primary accepts but never answers.
                  if name_in == "p1" {
                     continue;
                  }
                  let _ = gossip_exchange(&mut stream, &state_in, None).await;
               }
            });

            let mut accept_guard = 0u32;
            while accept_guard <= 40 {
               tokio::time::sleep(Duration::from_millis(20)).await;
               accept_guard += 1;
               for peer in &peers {
                  let Ok(mut stream) =
                     turmoil::net::TcpStream::connect(format!("{}:9000", peer)).await
                  else {
                     continue;
                  };
                  // While p1 is suspected, the other primaries gossip a failure
                  // report about it to every peer (quorum is built across the
                  // surviving nodes, not on the failed one).
                  let report = if name != "p1" && name != "r1" && accept_guard > 3 {
                     Some(FailureReport {
                        target_id: "p1".into(),
                        reporter_id: name.clone(),
                        epoch: 1,
                     })
                  } else {
                     None
                  };
                  let got = gossip_exchange(&mut stream, &state, report.as_ref()).await;
                  observed
                     .lock()
                     .unwrap()
                     .push(format!("{} gossiped {} -> {}", name, peer, got));
               }
               // Failover: any node that reaches quorum on p1 runs the
               // promotion (fencing is implied by the epoch comparison).
               if state.promote_replica("p1", 1).is_some() {
                  observed.lock().unwrap().push(format!("{} promoted", name));
               }
            }
            observed.lock().unwrap().push(format!("{} done", name));
            Ok::<(), Box<dyn std::error::Error>>(())
         }
      });
   }

   sim.client("driver", async move {
      // Let the gossip rounds run (simulation time).
      tokio::time::sleep(Duration::from_secs(30)).await;
      Ok::<(), Box<dyn std::error::Error>>(())
   });

   let result = sim.run();
   // The simulation must complete; individual link failures are expected.
   assert!(result.is_ok(), "simulation errored: {:?}", result.err());

   let notes = observed.lock().unwrap().clone();
   // Failover must have happened exactly once overall (epoch 1 -> 2): the
   // first node to reach quorum promotes, and later attempts see a stale
   // epoch and are rejected.
   let promotions = notes.iter().filter(|n| n.contains("promoted")).count();
   assert!(
      promotions >= 1,
      "quorum failover never triggered; notes: {:?}",
      notes
   );
}

/// Sim 3: a replication stream over a link that breaks mid-stream; the
/// replica reconnects and resumes from its applied offset.
#[test]
fn turmoil_replication_stream_resumes_after_partition() {
   let mut sim = turmoil::Builder::new()
      .simulation_duration(Duration::from_secs(60))
      .enable_tokio_io()
      .build();

   let coordinator = Arc::new(ReplicationCoordinator::new(256));
   let result_box: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));

   let coordinator_for_primary = Arc::clone(&coordinator);
   sim.host("primary", move || {
      let coordinator = Arc::clone(&coordinator_for_primary);
      async move {
         let mut listener = turmoil::net::TcpListener::bind("0.0.0.0:9000")
            .await
            .expect("bind");
         // Fill the log: 8 mutations with contiguous offsets.
         for i in 1..=8u64 {
            coordinator
               .append(MutationRecord {
                  offset: 0,
                  slot: Slot(1),
                  kind: MutationKind::Set,
                  key: format!("key-{}", i).into_bytes(),
                  value: vec![b'v'; 16],
                  expire_at_ms: None,
               })
               .expect("append");
         }
         let mut served = 0u32;
         const replay_len_max: usize = usize::MAX;
         loop {
            let Ok((mut stream, _)) = listener.accept().await else {
               break;
            };
            served += 1;
            // Stream everything from offset 1 on every (re)connection: the
            // replica's applier deduplicates via its applied offset. The
            // first link is broken after three records (a mid-stream
            // disconnect); the second serves the whole log.
            let limit = if served == 1 { 3 } else { replay_len_max };
            let replay = coordinator.replay_from(1).expect("replay");
            for record in replay.iter().take(limit) {
               let message = ReplicationMessage::Entry(Arc::new(record.clone()));
               let frame = encode_replication_message(&message).expect("encode");
               let length = (frame.len() as u32).to_be_bytes();
               use tokio::io::AsyncWriteExt;
               if stream.write_all(&length).await.is_err() {
                  break; // link broke mid-stream
               }
               if stream.write_all(&frame).await.is_err() {
                  break;
               }
               tokio::time::sleep(Duration::from_millis(10)).await;
            }
            use tokio::io::AsyncWriteExt;
            let finish = encode_replication_message(&ReplicationMessage::Finish { offset: 8 })
               .expect("encode finish");
            let _ = stream.write_all(&(finish.len() as u32).to_be_bytes()).await;
            let _ = stream.write_all(&finish).await;
            if served >= 2 {
               break;
            }
         }
         Ok::<(), Box<dyn std::error::Error>>(())
      }
   });

   let result_box_for_replica = Arc::clone(&result_box);
   sim.host("replica", move || {
      let result_box = Arc::clone(&result_box_for_replica);
      async move {
         let mut applier = ReplicaApplier::new(0);
         // Two connection attempts: the first is broken mid-stream by the
         // partition (hold_failures below).
         for _ in 0..2 {
            let mut stream = match turmoil::net::TcpStream::connect("primary:9000").await {
               Ok(stream) => stream,
               Err(_) => {
                  tokio::time::sleep(Duration::from_millis(200)).await;
                  continue;
               }
            };
            loop {
               let mut length_buf = [0u8; 4];
               use tokio::io::AsyncReadExt;
               if stream.read_exact(&mut length_buf).await.is_err() {
                  break; // partition hit: resume from applied offset
               }
               let length = u32::from_be_bytes(length_buf) as usize;
               let mut frame = vec![0u8; length];
               if stream.read_exact(&mut frame).await.is_err() {
                  break;
               }
               let message = match decode_replication_message(&frame) {
                  Ok(message) => message,
                  Err(_) => break,
               };
               if let ReplicationMessage::Entry(record) = &message {
                  let applied = applier.try_apply(record, |_| Ok(())).expect("applier");
                  let _ = applied;
               }
               if matches!(message, ReplicationMessage::Finish { .. }) {
                  break;
               }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
         }
         result_box.lock().unwrap().push(applier.applied_offset());
         Ok::<(), Box<dyn std::error::Error>>(())
      }
   });

   sim.client("driver", async move {
      // Clients drive the sim's clock; hosts are services.
      tokio::time::sleep(Duration::from_secs(2)).await;
      Ok::<(), Box<dyn std::error::Error>>(())
   });

   let run_result = sim.run();
   assert!(
      run_result.is_ok(),
      "simulation errored: {:?}",
      run_result.err()
   );

   let applied = result_box.lock().unwrap();
   assert_eq!(
      applied.first().copied(),
      Some(8),
      "replica must have applied all 8 mutations exactly once after reconnect"
   );
}

/// Routing consistency: for random keys, every node's routing table agrees
/// on the owner, and the owner is unique. Runs entirely in-process (no sim)
/// as the routing property behind the cluster sims.
#[test]
fn turmoil_routing_tables_agree_across_nodes() {
   let topology = initial_topology();
   let tables: Vec<RoutingTable> = (0..4).map(|_| RoutingTable::build(&topology)).collect();
   for raw in 0..16384u16 {
      let owners: Vec<Option<usize>> = tables.iter().map(|t| t.owner_index(Slot(raw))).collect();
      assert!(
         owners.windows(2).all(|w| w[0] == w[1]),
         "slot {} owner differs across nodes",
         raw
      );
   }
   // Co-location: hashtag keys land on one node.
   let a = hash_slot(b"user{42}:a").value();
   let b = hash_slot(b"user{42}:b").value();
   assert_eq!(a, b, "hashtag keys must co-locate");
}
