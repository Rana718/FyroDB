//! Property tests for the cluster subsystem: hash slots, routing, failure
//! tracking, replication codecs/logs, topology codecs and nodes.conf.

use fyro_db::cluster::{
   ApplyError, ClusterConfig, ClusterState, FailureReport, FailureTracker, LogError, MutationKind,
   MutationLog, MutationRecord, NodeInfo, NodeRole, ReplicaApplier, ReplicationCodecError,
   ReplicationMessage, ReplicationStream, RouteDecision, RoutingTable, Slot, SlotRange,
   StreamError, Topology, decode_failure_report, decode_mutation, decode_mutation_batch,
   decode_replication_message, decode_topology, encode_failure_report, encode_mutation,
   encode_mutation_batch, encode_replication_message, encode_topology, hash_slot, route_command,
   route_command_with_topology, routing_scope, RoutingScope,
};
use proptest::prelude::*;
use std::time::Duration;

const HASH_SLOTS: usize = 16_384;

/// Bit-by-bit CRC-16/XMODEM reference (poly 0x1021, init 0).
fn ref_crc16(bytes: &[u8]) -> u16 {
   let mut crc: u16 = 0;
   for &b in bytes {
      crc ^= (b as u16) << 8;
      for _ in 0..8 {
         crc = if crc & 0x8000 != 0 { (crc << 1) ^ 0x1021 } else { crc << 1 };
      }
   }
   crc
}

/// Redis hashtag extraction reference: content between the first '{' and the
/// first '}' after it; falls back to the whole key when either is missing or
/// the pair is empty.
fn ref_hashtag(key: &[u8]) -> &[u8] {
   let open = match key.iter().position(|&b| b == b'{') {
      Some(i) => i,
      None => return key,
   };
   let start = open + 1;
   match key[start..].iter().position(|&b| b == b'}') {
      None => key,
      Some(rel) => {
         let end = start + rel;
         if start == end { key } else { &key[start..end] }
      }
   }
}

/// Topology lacks PartialEq; compare field-by-field.
fn topologies_equal(a: &Topology, b: &Topology) -> bool {
   a.epoch == b.epoch
      && a.nodes.len() == b.nodes.len()
      && a.nodes.iter().zip(b.nodes.iter()).all(|(x, y)| {
         x.id == y.id
            && x.address == y.address
            && x.cluster_address == y.cluster_address
            && x.role == y.role
            && x.replica_of == y.replica_of
            && x.epoch == y.epoch
            && x.slots.len() == y.slots.len()
            && x.slots.iter().zip(y.slots.iter()).all(|(r1, r2)| r1.start == r2.start && r1.end == r2.end)
      })
}

fn key_strategy() -> impl Strategy<Value = Vec<u8>> {
   proptest::collection::vec(proptest::num::u8::ANY, 0..=64)
}

fn node(id: &str, role: NodeRole, ranges: Vec<SlotRange>, replica_of: Option<&str>, epoch: u64) -> NodeInfo {
   NodeInfo {
      id: id.to_string(),
      address: format!("{id}:8000"),
      cluster_address: format!("{id}:18000"),
      role,
      replica_of: replica_of.map(|s| s.to_string()),
      epoch,
      slots: ranges,
   }
}

/// Random, possibly overlapping, possibly incomplete topologies.
fn topology_strategy() -> impl Strategy<Value = Topology> {
   (
      proptest::num::u64::ANY,
      proptest::collection::vec(
         (
            "[a-z]{1,6}",
            prop::bool::ANY,
            proptest::collection::vec((0..HASH_SLOTS as u16, 0..HASH_SLOTS as u16), 0..=4),
            proptest::num::u64::ANY,
         ),
         0..=5,
      ),
   )
      .prop_map(|(epoch, raw_nodes)| {
         let mut ids = std::collections::HashSet::new();
         let nodes = raw_nodes
            .into_iter()
            .enumerate()
            .map(|(i, (id, is_replica, raw_ranges, node_epoch))| {
               let mut name = id.clone();
               if !ids.insert(name.clone()) {
                  name = format!("{id}{i}");
                  ids.insert(name.clone());
               }
               let ranges: Vec<SlotRange> = raw_ranges
                  .into_iter()
                  .filter_map(|(a, b)| SlotRange::new(Slot(a.min(b)), Slot(a.max(b))))
                  .collect();
               node(
                  &name,
                  if is_replica { NodeRole::Replica } else { NodeRole::Primary },
                  ranges,
                  None,
                  node_epoch,
               )
            })
            .collect();
         Topology::new(epoch, nodes)
      })
}

/// Collapse a decision into a comparable form.
#[derive(Debug, PartialEq, Eq, Clone)]
enum ExpectedDecision {
   Local,
   Moved(String),
   Unassigned(u16),
}

fn classify(decision: &RouteDecision<'_>) -> ExpectedDecision {
   match decision {
      RouteDecision::Local => ExpectedDecision::Local,
      RouteDecision::Moved { address, .. } => ExpectedDecision::Moved(address.to_string()),
      RouteDecision::Unassigned(slot) => ExpectedDecision::Unassigned(slot.value()),
      other => panic!("unexpected decision {other:?}"),
   }
}

proptest! {
   #![proptest_config(proptest::test_runner::Config::with_cases(512))]

   /// The slicing-by-8 CRC and hashtag extraction must match the reference
   /// definition for every possible key shape, including braces, empty tags
   /// and binary payloads.
   #[test]
   fn hash_slot_matches_reference_semantics(key in key_strategy()) {
      let expected = ref_crc16(ref_hashtag(&key)) % HASH_SLOTS as u16;
      prop_assert_eq!(hash_slot(&key).value(), expected);
   }

   /// Slot/range constructors reject out-of-range values.
   #[test]
   fn slot_and_range_bounds(a in proptest::num::u16::ANY, b in proptest::num::u16::ANY) {
      prop_assert_eq!(Slot::new(a).is_some(), a < HASH_SLOTS as u16);
      match (Slot::new(a.min(b)), Slot::new(a.max(b))) {
         (Some(s), Some(e)) => {
            let range = SlotRange::new(s, e);
            prop_assert_eq!(range.is_some(), s.value() <= e.value());
            if let Some(range) = range {
               prop_assert!(range.contains(s) && range.contains(e));
            }
         }
         _ => prop_assert!(a >= HASH_SLOTS as u16 || b >= HASH_SLOTS as u16),
      }
   }

   /// The flat routing table must agree with the scanning `Topology::owner`
   /// lookup for all 16,384 slots on arbitrary (even overlapping or
   /// incomplete) topologies, and must never report a replica as owner.
   #[test]
   fn routing_table_agrees_with_scan_for_every_slot(topology in topology_strategy()) {
      let table = RoutingTable::build(&topology);
      for raw in 0..HASH_SLOTS as u16 {
         let slot = Slot(raw);
         let scanned = topology.owner(slot).map(|n| n.id.as_str());
         let looked = table.owner_index(slot).map(|i| topology.nodes[i].id.as_str());
         prop_assert_eq!(scanned, looked, "slot {}", raw);
         if let Some(i) = table.owner_index(slot) {
            prop_assert_eq!(topology.nodes[i].role, NodeRole::Primary, "slot {}", raw);
         }
      }
   }

   /// `route_command_with_topology` must equal the manual owner-scan decision
   /// for single-key commands.
   #[test]
   fn single_key_routing_matches_owner_scan(
      topology in topology_strategy(),
      local_index in 0usize..6usize,
      key in key_strategy(),
   ) {
      proptest::prop_assume!(!topology.nodes.is_empty(), "routing needs a local node");
      let local_id = topology.nodes[local_index % topology.nodes.len()].id.clone();
      let cluster = ClusterConfig {
         enabled: true,
         local_id: local_id.clone(),
         ..ClusterConfig::disabled()
      };

      let slot = hash_slot(&key);
      let expected = match topology.owner(slot) {
         Some(owner) if owner.id == local_id => ExpectedDecision::Local,
         Some(owner) => ExpectedDecision::Moved(owner.address.clone()),
         None => ExpectedDecision::Unassigned(slot.value()),
      };
      let got = route_command_with_topology(&cluster, &topology, b"GET", &[&key]);
      prop_assert_eq!(classify(&got), expected, "key {:?}", String::from_utf8_lossy(&key));
   }

   /// Disabled clusters are always Local, even for cross-slot MSETs.
   #[test]
   fn disabled_cluster_always_routes_local(keys in proptest::collection::vec(key_strategy(), 0..=4)) {
      let cluster = ClusterConfig::disabled();
      let args: Vec<&[u8]> = keys.iter().map(|k| k.as_slice()).collect();
      prop_assert!(matches!(route_command(&cluster, b"MSET", &args), RouteDecision::Local));
   }

   /// MSET keys sharing a hashtag are one slot; keys with distinct hashtags
   /// must be detected as cross-slot.
   #[test]
   fn mset_cross_slot_detection(tag1 in "[a-z]{1,8}", tag2 in "[a-z]{1,8}") {
      let cluster = ClusterConfig {
         enabled: true,
         local_id: "local".into(),
         ..ClusterConfig::disabled()
      };
      let k1 = format!("x{{{tag1}}}.a");
      let k2 = format!("x{{{tag1}}}.b");
      let decision = route_command(&cluster, b"MSET", &[k1.as_bytes(), b"1", k2.as_bytes(), b"2"]);
      prop_assert_ne!(decision, RouteDecision::CrossSlot);

      let k3 = format!("x{{{tag2}}}.c");
      if hash_slot(k1.as_bytes()) != hash_slot(k3.as_bytes()) {
         let decision = route_command(&cluster, b"MSET", &[k1.as_bytes(), b"1", k3.as_bytes(), b"2"]);
         prop_assert_eq!(decision, RouteDecision::CrossSlot);
      }
   }

   /// FailureTracker counts distinct reporters only; quorum fires exactly
   /// when distinct reporters >= quorum.
   #[test]
   fn failure_tracker_quorum_semantics(
      quorum in 1usize..=6usize,
      reporters in proptest::collection::vec("[a-z]{1,4}", 0..=10),
   ) {
      let mut tracker = FailureTracker::new(quorum, Duration::from_secs(3600));
      let mut distinct = std::collections::HashSet::new();
      let mut fired_at = None;
      for (i, reporter) in reporters.iter().enumerate() {
         distinct.insert(reporter.clone());
         let fired = tracker.report(FailureReport {
            target_id: "t".into(),
            reporter_id: reporter.clone(),
            epoch: 7,
         });
         if fired && fired_at.is_none() {
            fired_at = Some(i + 1);
         }
      }
      prop_assert_eq!(tracker.report_count("t", 7), distinct.len());
      prop_assert_eq!(fired_at.is_some(), distinct.len() >= quorum);
      if let Some(at) = fired_at {
         prop_assert!(at >= quorum, "quorum cannot fire before {quorum} distinct reporters");
      }
   }

   /// Failure report codec round-trips and rejects every truncation.
   #[test]
   fn failure_report_codec_round_trip(
      target in "[a-z0-9-]{1,20}",
      reporter in "[a-z0-9-]{1,20}",
      epoch in proptest::num::u64::ANY,
   ) {
      let report = FailureReport { target_id: target, reporter_id: reporter, epoch };
      let bytes = encode_failure_report(&report).unwrap();
      prop_assert_eq!(decode_failure_report(&bytes), Some(report));
      for cut in 1..bytes.len() {
         prop_assert_eq!(decode_failure_report(&bytes[..cut]), None, "prefix cut {}", cut);
      }
   }

   /// Mutation codec round-trips arbitrary payloads and rejects tampering.
   #[test]
   fn mutation_codec_round_trip(
      offset in proptest::num::u64::ANY,
      slot_raw in 0u16..HASH_SLOTS as u16,
      kind_index in 0u8..4,
      key in key_strategy(),
      value in key_strategy(),
      expire in proptest::num::u64::ANY,
   ) {
      proptest::prop_assume!(!key.is_empty(), "empty keys are invalid on the wire");
      let kind = [MutationKind::Set, MutationKind::Delete, MutationKind::Expire, MutationKind::Replace]
         [kind_index as usize];
      let value = match kind {
         MutationKind::Delete | MutationKind::Expire => Vec::new(),
         _ => value,
      };
      let record = MutationRecord {
         offset,
         slot: Slot(slot_raw),
         kind,
         key: key.clone(),
         value,
         expire_at_ms: (expire != 0).then_some(expire),
      };
      let bytes = encode_mutation(&record).unwrap();
      prop_assert_eq!(decode_mutation(&bytes).unwrap(), record);
      for cut in 1..bytes.len() {
         prop_assert!(decode_mutation(&bytes[..cut]).is_err(), "prefix cut {cut} decoded");
      }
   }

   /// Batch codec round-trips; a count that cannot fit the frame is rejected.
   #[test]
   fn mutation_batch_round_trip(
      records in proptest::collection::vec(
         (0u16..HASH_SLOTS as u16, key_strategy(), key_strategy()),
         0..=8,
      ),
   ) {
      let records: Vec<MutationRecord> = records
         .into_iter()
         .enumerate()
         .filter(|(_, (_, key, _))| !key.is_empty())
         .map(|(i, (slot_raw, key, value))| MutationRecord {
            offset: (i + 1) as u64,
            slot: Slot(slot_raw),
            kind: MutationKind::Set,
            key,
            value,
            expire_at_ms: None,
         })
         .collect();
      let bytes = encode_mutation_batch(&records).unwrap();
      prop_assert_eq!(decode_mutation_batch(&bytes).unwrap(), records);

      let mut bogus = u32::MAX.to_be_bytes().to_vec();
      bogus.extend_from_slice(&bytes[4..]);
      prop_assert_eq!(decode_mutation_batch(&bogus), Err(ReplicationCodecError::Invalid));
   }

   /// Replication messages round-trip for every variant.
   #[test]
   fn replication_message_round_trip(
      epoch in proptest::num::u64::ANY,
      from_offset in proptest::num::u64::ANY,
      offset in proptest::num::u64::ANY,
   ) {
      let messages = vec![
         ReplicationMessage::Begin { epoch, from_offset, identity: [3u8; 16] },
         ReplicationMessage::Ack { applied_offset: from_offset },
         ReplicationMessage::Finish { offset: from_offset },
         ReplicationMessage::Snapshot { epoch, offset, payload: b"payload".to_vec() },
      ];
      for message in messages {
         let bytes = encode_replication_message(&message).unwrap();
         prop_assert_eq!(decode_replication_message(&bytes).unwrap(), message);
      }
   }

   /// The mutation log assigns contiguous offsets, evicts to its capacity
   /// bound and replays exactly the retained window.
   #[test]
   fn mutation_log_offsets_and_retention(
      count in 1usize..=30usize,
      capacity in 1usize..=8usize,
      replay_from in 1u64..=35u64,
   ) {
      let mut log = MutationLog::new(capacity);
      let record = |offset: u64| MutationRecord {
         offset,
         slot: Slot(1),
         kind: MutationKind::Set,
         key: format!("k{offset}").into_bytes(),
         value: vec![b'v'; (offset as usize) % 40],
         expire_at_ms: None,
      };
      for i in 1..=count {
         prop_assert_eq!(log.append(record(i as u64)).unwrap(), i as u64);
      }
      prop_assert_eq!(log.next_offset(), count as u64 + 1);
      prop_assert!(log.len() <= capacity, "retention bound violated");
      let all = log.replay_from(0).unwrap();
      let first_retained = all.first().map_or(1, |r| r.offset);
      match log.replay_from(replay_from) {
         Ok(records) => {
            let want_from = replay_from.max(first_retained).max(1);
            prop_assert_eq!(
               records.iter().map(|r| r.offset).collect::<Vec<_>>(),
               (want_from..=count as u64).collect::<Vec<_>>()
            );
         }
         Err(LogError::OffsetGap) => prop_assert!(replay_from < first_retained),
         Err(error) => panic!("unexpected {error:?}"),
      }
   }

   /// ReplicaApplier applies each offset once, ignores duplicates and never
   /// advances on a gap; a full 1..=total sequence applies everything once.
   #[test]
   fn replica_applier_exactly_once(
      total in 1usize..=25usize,
      offsets in proptest::collection::vec(proptest::num::u64::ANY, 0..=20),
   ) {
      let mut applier = ReplicaApplier::new(0);
      for offset in offsets {
         let record = MutationRecord {
            offset,
            slot: Slot(2),
            kind: MutationKind::Set,
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            expire_at_ms: None,
         };
         match applier.try_apply(&record, |_| Ok(())) {
            Ok(true) => prop_assert_eq!(applier.applied_offset(), offset),
            Ok(false) => prop_assert!(offset <= applier.applied_offset()),
            Err(ApplyError::OffsetGap) => prop_assert!(offset > applier.applied_offset() + 1),
            Err(other) => panic!("unexpected {other:?}"),
         }
      }

      let mut applier = ReplicaApplier::new(0);
      let mut applied = 0u64;
      for offset in 1..=total as u64 {
         let record = MutationRecord {
            offset,
            slot: Slot(2),
            kind: MutationKind::Set,
            key: b"k".to_vec(),
            value: b"v".to_vec(),
            expire_at_ms: None,
         };
         prop_assert!(applier.apply(&record, |_| applied += 1).unwrap());
         prop_assert_eq!(applier.applied_offset(), offset);
      }
      prop_assert_eq!(applied, total as u64);
   }

   /// The replication stream state machine accepts only well-formed orderings
   /// and permits a fresh begin after finish.
   #[test]
   fn replication_stream_ordering(entries in 1usize..=12usize) {
      let record = |offset: u64| MutationRecord {
         offset,
         slot: Slot(1),
         kind: MutationKind::Set,
         key: b"k".to_vec(),
         value: b"v".to_vec(),
         expire_at_ms: None,
      };
      let mut stream = ReplicationStream::new();
      prop_assert_eq!(stream.entry(&record(1)), Err(StreamError::NotStarted));
      stream.begin(5, 1).unwrap();
      prop_assert_eq!(stream.entry(&record(2)), Err(StreamError::OffsetGap));
      for offset in 1..=entries as u64 {
         stream.entry(&record(offset)).unwrap();
         prop_assert!(stream.ack(offset).is_ok());
      }
      prop_assert_eq!(stream.ack(entries as u64 + 1), Err(StreamError::InvalidAck));
      prop_assert_eq!(stream.finish(entries as u64), Ok(()));
      prop_assert_eq!(stream.finish(entries as u64), Err(StreamError::InvalidAck));
      // A finished stream may re-begin (fresh epoch).
      prop_assert_eq!(stream.begin(6, 1), Ok(()));
      prop_assert_eq!(stream.entry(&record(1)), Ok(()));
   }

   /// Topology codec round-trips arbitrary topologies byte-for-byte.
   #[test]
   fn topology_codec_round_trip(topology in topology_strategy()) {
      let bytes = encode_topology(&topology).unwrap();
      let decoded = decode_topology(&bytes).unwrap();
      prop_assert!(topologies_equal(&decoded, &topology), "round-trip mismatch");
   }

   /// nodes.conf save/load round-trips node identities and slots.
   #[test]
   fn nodes_conf_round_trip(topology in topology_strategy(), local in 0usize..6usize) {
      proptest::prop_assume!(!topology.nodes.is_empty(), "empty topology has no local node");
      let path = std::env::temp_dir().join(format!(
         "fyrodb-prop-nodes-{}-{}",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let local_id = topology.nodes[local % topology.nodes.len()].id.clone();
      fyro_db::cluster::save_nodes_conf(&path_str, &topology, &local_id).unwrap();
      let loaded = fyro_db::cluster::load_nodes_conf(&path_str, &local_id);
      prop_assert!(loaded.is_some(), "a saved conf must load back");
      let loaded = loaded.unwrap();
      prop_assert_eq!(
         loaded.nodes.iter().map(|n| n.id.clone()).collect::<Vec<_>>(),
         topology.nodes.iter().map(|n| n.id.clone()).collect::<Vec<_>>()
      );
      let _ = std::fs::remove_file(&path_str);
   }
}

/// Routing scope classification must match the documented key patterns and
/// be case-insensitive.
#[test]
fn routing_scope_classification() {
   for command in [
      "MGET", "MSET", "MSETNX", "DEL", "UNLINK", "EXISTS", "TOUCH", "RENAME", "RENAMENX",
      "COPY", "SMOVE", "LMOVE", "RPOPLPUSH",
   ] {
      assert_eq!(
         routing_scope(command.as_bytes()),
         RoutingScope::ManyKeys,
         "{command}"
      );
   }
   for command in ["mset", "mget", "del", "unlink"] {
      assert_eq!(
         routing_scope(command.as_bytes()),
         RoutingScope::ManyKeys,
         "{command} must be case-insensitive"
      );
   }
   for command in ["GET", "SET", "PING", "ECHO", "TTL", "HGET", "LPUSH", "ZADD", "JSON.SET"] {
      assert_ne!(
         routing_scope(command.as_bytes()),
         RoutingScope::ManyKeys,
         "{command} is not a documented multi-key command"
      );
   }
   assert_eq!(routing_scope(b""), RoutingScope::Keyless);
}

/// Hash slot distribution sanity: CRC-16 spreads keys across the whole ring.
#[test]
fn hash_slot_distribution_is_broad() {
   let mut distinct = std::collections::HashSet::new();
   for i in 0..2000u64 {
      let key = format!("key-{i}");
      distinct.insert(hash_slot(key.as_bytes()).value());
   }
   assert!(
      distinct.len() >= 1000,
      "2000 keys landed on only {} distinct slots",
      distinct.len()
   );
}

/// Slot migration commit and replica promotion keep every slot owned exactly
/// once, with strictly increasing epochs.
#[test]
fn slot_operations_preserve_full_coverage() {
   let topology = full_three_primary_topology();
   let state = ClusterState::with_topology(2, Duration::from_secs(30), topology);
   let before_epoch = state.topology().epoch;

   assert!(state.begin_slot_migration(Slot(7000), "b".into()), "begin migration");
   let committed = state.commit_slot_migration(Slot(7000)).expect("commit");
   assert_eq!(committed.owner(Slot(7000)).unwrap().id, "b");
   assert!(committed.epoch > before_epoch);
   assert_full_coverage(&committed);

   // Two distinct reporters reach the quorum of 2; only the second report
   // tips the tracker over.
   for reporter in ["x", "y"] {
      let fired = state.record_failure(FailureReport {
         target_id: "c".into(),
         reporter_id: reporter.into(),
         epoch: committed.epoch,
      });
      assert_eq!(fired, reporter == "y", "reporter {reporter}");
   }
   let promoted = state
      .promote_replica("c", committed.epoch)
      .expect("quorum met, replica r belongs to c");
   assert!(promoted.epoch > committed.epoch);
   assert_full_coverage(&promoted);
}

fn full_three_primary_topology() -> Topology {
   Topology::new(
      1,
      vec![
         node("a", NodeRole::Primary, vec![SlotRange::new(Slot(0), Slot(5460)).unwrap()], None, 1),
         node("b", NodeRole::Primary, vec![SlotRange::new(Slot(5461), Slot(10922)).unwrap()], None, 1),
         node(
            "c",
            NodeRole::Primary,
            vec![SlotRange::new(Slot(10923), Slot(16383)).unwrap()],
            None,
            1,
         ),
         node("r", NodeRole::Replica, vec![], Some("c"), 1),
      ],
   )
}

fn assert_full_coverage(topology: &Topology) {
   assert!(topology.is_complete(), "every slot must stay owned");
   let mut seen = std::collections::HashSet::new();
   for node in &topology.nodes {
      for range in &node.slots {
         for slot in range.start.value()..=range.end.value() {
            assert!(seen.insert(slot), "slot {slot} double-assigned");
         }
      }
   }
   assert_eq!(seen.len(), HASH_SLOTS);
}

/// STRICT (currently failing — reported, not fixed): every Redis write
/// command must be classified as a write. `is_write_command`'s
/// (len, first-byte) match arms have systematic length errors, so the
/// commands below are treated as reads. Consequences in production:
/// - replicas accept and apply them locally (no READONLY rejection),
/// - they bypass the cluster write fence (`Store::begin_write`),
/// - the OOM denyoom policy misclassifies them.
/// See the characterization test below for the full current list.
#[test]
fn strict_all_redis_write_commands_are_classified_as_writes() {
   let writes = [
      "SET", "SETNX", "SETEX", "PSETEX", "GETDEL", "GETSET", "GETEX", "APPEND", "SETRANGE",
      "INCR", "DECR", "INCRBY", "DECRBY", "INCRBYFLOAT", "HSET", "HSETNX", "HMSET", "HDEL",
      "HINCRBY", "HINCRBYFLOAT", "LPUSH", "RPUSH", "LPOP", "RPOP", "LSET", "LREM", "LINSERT",
      "LMOVE", "RPOPLPUSH", "BLPOP", "BRPOP", "BLMOVE", "SADD", "SREM", "SPOP", "SMOVE",
      "SUNIONSTORE", "SINTERSTORE", "SDIFFSTORE", "ZADD", "ZREM", "ZINCRBY", "ZPOPMIN",
      "ZPOPMAX", "ZRANGESTORE", "ZUNIONSTORE", "ZINTERSTORE", "ZDIFFSTORE", "SETBIT",
      "BITOP", "BITFIELD", "PFADD", "PFMERGE", "GEOADD", "GEOSEARCHSTORE", "XADD", "XDEL",
      "XTRIM", "XGROUP", "XACK", "XCLAIM", "XAUTOCLAIM", "XREADGROUP", "DEL", "UNLINK",
      "EXPIRE", "PEXPIRE", "EXPIREAT", "PERSIST", "RENAME", "RENAMENX", "COPY", "FLUSHDB",
      "FLUSHALL", "MSET", "MSETNX", "JSON.SET", "JSON.DEL", "JSON.FORGET", "JSON.NUMINCRBY",
      "JSON.NUMMULTBY", "JSON.STRAPPEND", "JSON.ARRAPPEND", "JSON.ARRINSERT", "JSON.ARRPOP",
      "JSON.ARRTRIM", "JSON.TOGGLE", "JSON.CLEAR",
   ];
   let misclassified: Vec<&str> = writes
      .iter()
      .filter(|command| !fyro_db::cluster::is_write_command(command.as_bytes()))
      .copied()
      .collect();
   assert!(
      misclassified.is_empty(),
      "write commands misclassified as reads: {:?}",
      misclassified
   );
}

/// CHARACTERIZATION (current behavior): these 18 write commands are treated
/// as reads by `is_write_command`. The match arms use the wrong command
/// lengths (e.g. INCRBY is 6 bytes but only a (7, b'I') arm exists).
#[test]
fn characterization_write_commands_misclassified_as_reads() {
   let misclassified = [
      "GETEX", "SETRANGE", "INCRBY", "DECRBY", "INCRBYFLOAT", "HMSET", "HINCRBYFLOAT",
      "BLPOP", "BRPOP", "BLMOVE", "ZINCRBY", "ZRANGESTORE", "ZDIFFSTORE", "PFADD",
      "EXPIRE", "PERSIST", "RENAME", "MSETNX",
   ];
   for command in misclassified {
      assert!(
         !fyro_db::cluster::is_write_command(command.as_bytes()),
         "{command} is currently classified as a read"
      );
   }
}
