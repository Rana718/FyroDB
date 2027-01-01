use std::fs::OpenOptions;
use std::io;
use std::io::Write;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

use super::{
   ClusterConfig, ClusterState, Frame, FrameCodec, MessageType, PeerConnection, ReplicaApplier,
   decode_failure_report, decode_replication_message, encode_replication_message, encode_topology,
};
use crate::storage::store::Store;

struct PeerPermit(Arc<AtomicUsize>);
impl Drop for PeerPermit {
   fn drop(&mut self) {
      self.0.fetch_sub(1, Ordering::Relaxed);
   }
}

/// Separate listener so malformed peer traffic cannot consume client
/// connection slots.
pub fn start_listener(
   config: ClusterConfig,
   state: ClusterState,
   store: Arc<Store>,
) -> io::Result<thread::JoinHandle<()>> {
   let Some(_) = config.local_node() else {
      return Err(io::Error::new(
         io::ErrorKind::InvalidInput,
         "cluster node is not in topology",
      ));
   };
   let address: SocketAddr = config.listen_address.parse().map_err(|error| {
      io::Error::new(
         io::ErrorKind::InvalidInput,
         format!("invalid cluster address: {error}"),
      )
   })?;
   let listener = TcpListener::bind(address)?;
   listener.set_nonblocking(false)?;
   let local_id = config.local_id.clone();
   let codec = FrameCodec::default();
   let active_peers = Arc::new(AtomicUsize::new(0));
   let max_inbound_peers = config.max_inbound_peers;
   let peer_timeout = config.suspect_timeout;
   let auth_token = config.auth_token.clone();
   let handle = thread::Builder::new()
      .name("fyrodb-cluster-listener".into())
      .stack_size(64 * 1024)
      .spawn(move || {
         for stream in listener.incoming() {
            match stream {
               Ok(stream) => {
                  if active_peers.fetch_add(1, Ordering::Relaxed) >= max_inbound_peers {
                     active_peers.fetch_sub(1, Ordering::Relaxed);
                     continue;
                  }
                  let permit = PeerPermit(Arc::clone(&active_peers));
                  let peer_id = local_id.clone();
                  let peer_codec = codec.clone();
                  let peer_topology = state.topology_arc();
                  let peer_state = state.clone();
                  let peer_auth = auth_token.clone();
                  let peer_store = Arc::clone(&store);
                  let peer_timeout = peer_timeout;
                  let _ = thread::Builder::new()
                     .name("fyrodb-cluster-peer".into())
                     // It writes whole records; 64 KiB overflows in debug builds.
                     .stack_size(512 * 1024)
                     .spawn(move || {
                        let _permit = permit;
                        let ctx = PeerContext {
                           local_id: &peer_id,
                           auth_token: peer_auth.as_deref(),
                           peer_timeout,
                        };
                        handle_peer(
                           stream,
                           peer_codec,
                           &ctx,
                           peer_topology.as_ref(),
                           &peer_state,
                           &peer_store,
                        )
                     });
               }
               Err(error) => eprintln!("fyrodb cluster accept error: {error}"),
            }
         }
      })?;
   Ok(handle)
}

/// Identity + auth + timeouts a peer handshake needs.
struct PeerContext<'a> {
   local_id: &'a str,
   auth_token: Option<&'a str>,
   peer_timeout: std::time::Duration,
}

fn is_replication_source(topology: &super::Topology, local_id: &str, remote_id: &str) -> bool {
   topology
      .nodes
      .iter()
      .find(|node| node.id == local_id)
      .and_then(|node| node.replica_of.as_deref())
      == Some(remote_id)
}

fn handle_peer(
   stream: TcpStream,
   codec: FrameCodec,
   ctx: &PeerContext<'_>,
   topology: &super::Topology,
   state: &ClusterState,
   store: &Store,
) {
   let Ok(mut peer) = PeerConnection::from_stream(stream, codec) else {
      return;
   };
   if peer.set_read_timeout(Some(ctx.peer_timeout)).is_err()
      || peer.set_write_timeout(Some(ctx.peer_timeout)).is_err()
   {
      return;
   }
   let Ok(hello) = peer.receive() else { return };
   if hello.message_type != MessageType::Hello || hello.payload.is_empty() {
      return;
   }
   let Some((remote_id, received_token)) = parse_hello(&hello.payload) else {
      return;
   };
   if !auth_matches(ctx.auth_token, received_token) {
      return;
   }
   let response = Frame {
      message_type: MessageType::Hello,
      flags: 0,
      request_id: hello.request_id,
      source_id: stable_id(ctx.local_id),
      target_id: hello.source_id,
      epoch: state.epoch(),
      payload: ctx.local_id.as_bytes().to_vec(),
   };
   if peer.send(&response).is_err() || remote_id == ctx.local_id {
      return;
   }
   let Ok(payload) = encode_topology(topology) else {
      return;
   };
   if peer
      .send(&Frame {
         message_type: MessageType::Topology,
         flags: 0,
         request_id: hello.request_id,
         source_id: stable_id(ctx.local_id),
         target_id: hello.source_id,
         epoch: state.epoch(),
         payload,
      })
      .is_err()
   {
      return;
   }
   let mut replica_applier = ReplicaApplier::new(store.replica_applied_offset());
   let snapshot_path = store.snapshot_transfer_path("from", remote_id);
   let mut snapshot_file: Option<std::fs::File> = None;
   let mut snapshot_header: Option<(u64, u64)> = None;
   let mut tells_up_to_date = false;
   let mut old_primary = false;
   // One Arc + version per connection; a topology clone only happens when the
   // generation actually changes, not on every inbound frame.
   let Some((mut topology_version, mut current_topology, _)) = state.topology_if_newer(0) else {
      return;
   };
   let mut source_allowed = is_replication_source(&current_topology, ctx.local_id, remote_id);
   while let Ok(frame) = peer.receive() {
      if let Some((version, topology, _)) = state.topology_if_newer(topology_version) {
         topology_version = version;
         source_allowed = is_replication_source(&topology, ctx.local_id, remote_id);
         current_topology = topology;
      }
      let topology = current_topology.as_ref();
      // Don't filter by epoch: a peer's live epoch legitimately lags or leads during changes; check live topology per message.
      let current_epoch = state.epoch();
      match frame.message_type {
         MessageType::Ping => {
            if source_allowed {
               store.note_replica_fed();
            }
            let _ = peer.send(&Frame {
               message_type: MessageType::Pong,
               flags: if store.can_take_over() {
                  0
               } else {
                  super::FLAG_CANNOT_TAKE_OVER
               },
               request_id: frame.request_id,
               source_id: stable_id(ctx.local_id),
               target_id: frame.source_id,
               epoch: state.epoch(),
               payload: Vec::new(),
            });
         }
         MessageType::Hello => {}
         MessageType::FailureReport => {
            if let Some(report) = decode_failure_report(&frame.payload) {
               // A peer may only attest for itself — reject reports
               // from a node claiming to speak for another.
               let known_reporter = report.reporter_id == remote_id
                  && topology
                     .nodes
                     .iter()
                     .any(|node| node.id == report.reporter_id);
               let known_target = topology
                  .nodes
                  .iter()
                  .any(|node| node.id == report.target_id);
               if known_reporter && known_target && report.target_id != ctx.local_id {
                  let confirmed = state.record_failure(report.clone());
                  if confirmed
                     && state
                        .take_over(ctx.local_id, &report.target_id, report.epoch, |id| {
                           store.can_be_promoted(id)
                        })
                        .is_some()
                  {
                     store.persist_cluster_topology();
                     store.share_cluster_topology();
                  }
               }
            }
         }
         MessageType::Topology => {
            if let Ok(received) = super::decode_topology(&frame.payload) {
               let _ = store.install_cluster_topology(received);
            }
         }
         MessageType::ReplicationEntry => {
            if !source_allowed || !store.may_follow() {
               continue;
            }
            let before = replica_applier.applied_offset();
            // A single entry (older primaries) or a batch: applied in order,
            // stopping at the first failure, then acknowledged once.
            let last = match decode_replication_message(&frame.payload) {
               Ok(super::ReplicationMessage::Entry(record)) => {
                  if replica_applier
                     .try_apply(&record, |record| store.apply_replica_mutation(record))
                     .is_err()
                  {
                     // Unchanged reply for single entries: no ack, the
                     // primary retries after its timeout.
                     continue;
                  }
                  Some(record.offset)
               }
               Ok(super::ReplicationMessage::Entries(records)) => {
                  for record in &records {
                     if replica_applier
                        .try_apply(record, |record| store.apply_replica_mutation(record))
                        .is_err()
                     {
                        break;
                     }
                  }
                  records.last().map(|record| record.offset)
               }
               _ => continue,
            };
            store.note_replica_fed();
            if replica_applier.applied_offset() != before {
               store.set_replica_applied_offset(replica_applier.applied_offset());
            }
            if last.is_some_and(|last| replica_applier.applied_offset() >= last)
               // With an older one, having applied what it sent has to do.
               && (old_primary || frame.flags & super::FLAG_UP_TO_DATE != 0)
            {
               store.set_replica_in_sync(true);
            }
            // Always ack a batch, even at a gap, so the primary rewinds at once instead of waiting for a timeout.
            if let Ok(payload) = encode_replication_message(&super::ReplicationMessage::Ack {
               applied_offset: replica_applier.applied_offset(),
            }) {
               let _ = peer.send(&Frame {
                  message_type: MessageType::ReplicationAck,
                  flags: 0,
                  request_id: frame.request_id,
                  source_id: stable_id(ctx.local_id),
                  target_id: frame.source_id,
                  epoch: state.epoch(),
                  payload,
               });
            }
         }
         MessageType::MigrateBegin => {
            if frame.payload.len() != 2 {
               continue;
            }
            let Some(slot) =
               super::Slot::new(u16::from_be_bytes([frame.payload[0], frame.payload[1]]))
            else {
               continue;
            };
            if !state.begin_slot_import(slot, remote_id.to_owned()) {
               continue;
            }
            let _ = peer.send(&Frame {
               message_type: MessageType::ReplicationAck,
               flags: 0,
               request_id: frame.request_id,
               source_id: stable_id(ctx.local_id),
               target_id: frame.source_id,
               epoch: current_epoch,
               payload: Vec::new(),
            });
         }
         MessageType::MigrateChunk => {
            let Ok(records) = super::decode_mutation_batch(&frame.payload) else {
               continue;
            };
            let mut applied = true;
            for record in &records {
               let source_ok = state
                  .import_source(record.slot)
                  .is_some_and(|source| stable_id(&source) == frame.source_id);
               if !source_ok
                  || store.at_key_capacity()
                  || store.apply_replica_mutation(record).is_err()
               {
                  applied = false;
                  break;
               }
               store.record_current_value_bytes(&record.key);
            }
            // The sender deletes them once told they are here.
            store.settle_records();
            applied &= !crate::storage::persistence::aof::withholds_replies();
            crate::storage::persistence::aof::replies_dropped();
            if applied {
               let _ = peer.send(&Frame {
                  message_type: MessageType::ReplicationAck,
                  flags: 0,
                  request_id: frame.request_id,
                  source_id: stable_id(ctx.local_id),
                  target_id: frame.source_id,
                  epoch: current_epoch,
                  payload: Vec::new(),
               });
            }
         }
         MessageType::MigrateFinish => {
            if frame.payload.len() != 2 {
               continue;
            }
            if let Some(slot) =
               super::Slot::new(u16::from_be_bytes([frame.payload[0], frame.payload[1]]))
            {
               state.finish_slot_import(slot);
            }
            let _ = peer.send(&Frame {
               message_type: MessageType::ReplicationAck,
               flags: 0,
               request_id: frame.request_id,
               source_id: stable_id(ctx.local_id),
               target_id: frame.source_id,
               epoch: current_epoch,
               payload: Vec::new(),
            });
         }
         MessageType::ReplicationSnapshot => {
            if !source_allowed || !store.may_follow() {
               continue;
            }
            let Ok(super::ReplicationMessage::Snapshot {
               epoch: snapshot_epoch,
               offset,
               payload,
            }) = decode_replication_message(&frame.payload)
            else {
               continue;
            };
            // Chunks must all belong to the transfer the start chunk opened;
            // the sender's epoch is no longer compared with our startup one.
            if frame.flags & 1 != 0 {
               snapshot_header = Some((snapshot_epoch, offset));
            } else if snapshot_header != Some((snapshot_epoch, offset)) {
               continue;
            }
            if frame.flags & 1 != 0 {
               // An earlier connection may still have the file open.
               let _ = std::fs::remove_file(&snapshot_path);
               snapshot_file = OpenOptions::new()
                  .create_new(true)
                  .write(true)
                  .open(&snapshot_path)
                  .ok();
               store.note_replica_fed();
               store.set_replica_in_sync(false);
               store.set_replica_installing(true);
            }
            let Some(file) = snapshot_file.as_mut() else {
               continue;
            };
            if file.write_all(&payload).is_err() {
               snapshot_file = None;
               store.set_replica_installing(false);
               continue;
            }
            let mut ack_offset = replica_applier.applied_offset();
            if frame.flags & 2 != 0 {
               let _ = file.flush();
               let _ = file.sync_all();
               snapshot_file = None;
               snapshot_header = None;
               // What it had is gone, also if the snapshot cannot be loaded.
               replica_applier.reset(0);
               store.set_replica_applied_offset(0);
               store.flush();
               let result =
                  crate::storage::rdb::load_strict(store, snapshot_path.to_str().unwrap_or(""));
               let _ = std::fs::remove_file(&snapshot_path);
               if result.is_ok() {
                  replica_applier.reset(offset);
                  store.set_replica_applied_offset(offset);
                  store.set_replica_installing(false);
                  if !tells_up_to_date {
                     store.set_replica_in_sync(true);
                  }
                  ack_offset = offset;
               } else {
                  continue;
               }
            }
            if let Ok(payload) = encode_replication_message(&super::ReplicationMessage::Ack {
               applied_offset: ack_offset,
            }) {
               let _ = peer.send(&Frame {
                  message_type: MessageType::ReplicationAck,
                  flags: 0,
                  request_id: frame.request_id,
                  source_id: stable_id(ctx.local_id),
                  target_id: frame.source_id,
                  epoch: state.epoch(),
                  payload,
               });
            }
         }
         MessageType::ReplicationBegin => {
            if let Ok(super::ReplicationMessage::Begin {
               identity,
               from_offset,
               ..
            }) = decode_replication_message(&frame.payload)
            {
               if !source_allowed || !store.may_follow() {
                  let _ = peer.send(&Frame {
                     message_type: MessageType::ReplicationAck,
                     flags: super::FLAG_REPLICA_NOT_READY,
                     request_id: frame.request_id,
                     source_id: stable_id(ctx.local_id),
                     target_id: frame.source_id,
                     epoch: state.epoch(),
                     payload: Vec::new(),
                  });
                  continue;
               }
               let accepted = store
                  .replica_identity()
                  .is_some_and(|current| current == identity);
               store.set_replica_identity(identity);
               replica_applier.reset(store.replica_applied_offset());
               store.note_replica_fed();
               // An older primary does not tell when all has been sent.
               tells_up_to_date = frame.flags & super::FLAG_TELLS_UP_TO_DATE != 0;
               old_primary = !tells_up_to_date;
               let up_to_date = !tells_up_to_date
                  || (frame.flags & super::FLAG_UP_TO_DATE != 0
                     && store.replica_applied_offset() >= from_offset);
               if accepted && up_to_date && store.replica_applied_offset() != 0 {
                  store.set_replica_in_sync(true);
               }
               let mut payload = Vec::with_capacity(24);
               payload.extend_from_slice(&identity);
               payload.extend_from_slice(
                  &(if accepted {
                     store.replica_applied_offset()
                  } else {
                     0
                  })
                  .to_be_bytes(),
               );
               let _ = peer.send(&Frame {
                  message_type: MessageType::ReplicationAck,
                  flags: super::FLAG_REPLICATION_BATCHES
                     | super::replication::FLAG_COLLECTION_EDITS,
                  request_id: frame.request_id,
                  source_id: stable_id(ctx.local_id),
                  target_id: frame.source_id,
                  epoch: state.epoch(),
                  payload,
               });
            }
         }
         MessageType::ReplicationAck | MessageType::ReplicationFinish => {}
         _ => break,
      }
   }
   if snapshot_file.is_some() {
      store.set_replica_installing(false);
      let _ = std::fs::remove_file(snapshot_path);
   }
}

pub(crate) fn stable_id(id: &str) -> u64 {
   id.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
      (hash ^ u64::from(byte)).wrapping_mul(0x1000_0000_01b3)
   })
}

fn parse_hello(payload: &[u8]) -> Option<(&str, Option<&str>)> {
   let value = std::str::from_utf8(payload).ok()?;
   value
      .split_once('\0')
      .map_or(Some((value, None)), |(token, id)| Some((id, Some(token))))
}

fn auth_matches(expected: Option<&str>, received: Option<&str>) -> bool {
   match (expected, received) {
      (None, _) => true,
      (Some(expected), Some(received)) => {
         let a = expected.as_bytes();
         let b = received.as_bytes();
         let mut diff = a.len() ^ b.len();
         for index in 0..a.len().max(b.len()) {
            diff |= usize::from(a.get(index) != b.get(index));
         }
         diff == 0
      }
      _ => false,
   }
}

#[cfg(test)]
mod tests {
   use std::net::{TcpListener, TcpStream};
   use std::sync::Arc;
   use std::thread;

   use super::{
      ClusterState, Frame, FrameCodec, MessageType, PeerConnection, PeerContext, auth_matches,
      handle_peer, stable_id,
   };
   use crate::storage::store::Store;

   #[test]
   fn stable_ids_are_deterministic() {
      assert_eq!(stable_id("node-a"), stable_id("node-a"));
      assert_ne!(stable_id("node-a"), stable_id("node-b"));
   }

   #[test]
   fn hello_auth_requires_matching_secret() {
      assert!(auth_matches(Some("secret"), Some("secret")));
      assert!(!auth_matches(Some("secret"), Some("wrong")));
      assert!(!auth_matches(Some("secret"), None));
      assert!(auth_matches(None, None));
   }

   #[test]
   fn hello_handshake_and_ping_pong_work() {
      let (reply, _) = begin_reply(Some("node-b".into()), 0);
      assert_ne!(reply.flags & crate::cluster::FLAG_REPLICATION_BATCHES, 0);
      assert_eq!(
         reply.payload.len(),
         24,
         "payload layout unchanged for older primaries"
      );
   }

   #[test]
   fn only_its_own_primary_can_feed_a_node() {
      let (reply, _) = begin_reply(None, 0);
      assert_ne!(reply.flags & crate::cluster::FLAG_REPLICA_NOT_READY, 0);
      assert!(reply.payload.is_empty());
   }

   #[test]
   fn a_replica_of_an_older_primary_is_in_sync_once_it_has_applied_its_writes() {
      // Newer ones tell when they have sent everything, v0.7.0 does not.
      let source = || Some("node-b".to_owned());
      assert!(begin_reply(source(), 0).1);
      assert!(!begin_reply(source(), crate::cluster::FLAG_TELLS_UP_TO_DATE).1);
   }

   /// What node-a, a replica of `source`, answers to a stream from node-b, and
   /// whether it is in sync after a first write.
   fn begin_reply(source: Option<String>, flags: u16) -> (Frame, bool) {
      let fed = source.is_some();
      let listener = TcpListener::bind("127.0.0.1:0").unwrap();
      let address = listener.local_addr().unwrap();
      let store = Arc::new(Store::with_config(1, 16));
      let replica = Arc::clone(&store);
      let server = thread::spawn(move || {
         let (stream, _) = listener.accept().unwrap();
         let ctx = PeerContext {
            local_id: "node-a",
            auth_token: None,
            peer_timeout: std::time::Duration::from_secs(6),
         };
         let node = |id: &str, replica_of: Option<&str>| super::super::NodeInfo {
            id: id.into(),
            address: format!("{id}:8000"),
            cluster_address: format!("{id}:18000"),
            role: match replica_of {
               Some(_) => super::super::NodeRole::Replica,
               None => super::super::NodeRole::Primary,
            },
            replica_of: replica_of.map(Into::into),
            epoch: 7,
            slots: Vec::new(),
         };
         let live = super::super::Topology::new(
            7,
            vec![node("node-a", source.as_deref()), node("node-b", None)],
         );
         handle_peer(
            stream,
            FrameCodec::default(),
            &ctx,
            &live,
            &ClusterState::with_topology(2, std::time::Duration::from_secs(30), live.clone()),
            &replica,
         );
      });

      let stream = TcpStream::connect(address).unwrap();
      let mut peer = PeerConnection::from_stream(stream, FrameCodec::default()).unwrap();
      peer
         .send(&Frame {
            message_type: MessageType::Hello,
            flags: 0,
            request_id: 11,
            source_id: stable_id("node-b"),
            target_id: stable_id("node-a"),
            epoch: 1,
            payload: b"node-b".to_vec(),
         })
         .unwrap();
      let hello = peer.receive().unwrap();
      assert_eq!(hello.message_type, MessageType::Hello);
      assert_eq!(hello.request_id, 11);
      assert_eq!(hello.epoch, 7);
      assert_eq!(hello.payload, b"node-a");
      let topology = peer.receive().unwrap();
      assert_eq!(topology.message_type, MessageType::Topology);

      // Answer peers whose epoch differs; the live topology decides what a frame may do, so heartbeats don't stall.
      for (request_id, epoch) in [(12, 1), (13, 9)] {
         peer
            .send(&Frame {
               message_type: MessageType::Ping,
               flags: 0,
               request_id,
               source_id: stable_id("node-b"),
               target_id: stable_id("node-a"),
               epoch,
               payload: Vec::new(),
            })
            .unwrap();
         let pong = peer.receive().unwrap();
         assert_eq!(pong.message_type, MessageType::Pong);
         assert_eq!(pong.request_id, request_id);
         assert_eq!(pong.epoch, 7, "replies carry the live epoch");
      }
      // A replica advertises batched entries on its ReplicationBegin reply;
      // primaries that see no flag (older replicas) send single entries.
      let begin =
         crate::cluster::encode_replication_message(&crate::cluster::ReplicationMessage::Begin {
            epoch: 7,
            from_offset: 0,
            identity: [5; 16],
         })
         .unwrap();
      peer
         .send(&Frame {
            message_type: MessageType::ReplicationBegin,
            flags,
            request_id: 14,
            source_id: stable_id("node-b"),
            target_id: stable_id("node-a"),
            epoch: 7,
            payload: begin,
         })
         .unwrap();
      let reply = peer.receive().unwrap();
      assert_eq!(reply.message_type, MessageType::ReplicationAck);
      assert_eq!(reply.request_id, 14);
      if fed {
         let key = b"k".to_vec();
         let value = crate::storage::rdb::encode_string_value(b"v", 0);
         let mut record = crate::cluster::MutationRecord::replace(
            crate::cluster::hash_slot(&key),
            key,
            value,
            None,
         );
         record.offset = 1;
         let payload = crate::cluster::encode_replication_message(
            &crate::cluster::ReplicationMessage::Entry(Arc::new(record)),
         )
         .unwrap();
         peer
            .send(&Frame {
               message_type: MessageType::ReplicationEntry,
               flags: 0,
               request_id: 15,
               source_id: stable_id("node-b"),
               target_id: stable_id("node-a"),
               epoch: 7,
               payload,
            })
            .unwrap();
         assert_eq!(peer.receive().unwrap().request_id, 15, "not applied");
      }
      drop(peer);
      server.join().unwrap();
      (reply, store.is_replica_in_sync())
   }
}
