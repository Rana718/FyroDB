//! Cluster-layer benchmarks: slot hashing (CRC16 + hash-tag parsing),
//! command routing, topology/routing-table construction, replication codec,
//! mutation log append/replay, and failure-report codec.
//! Run with: cargo bench --bench cluster

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use fyro_db::cluster::{
    ClusterConfig, FailureReport, MutationKind, MutationRecord, NodeInfo, NodeRole,
    ReplicationMessage, RoutingTable, Slot, SlotRange, Topology, decode_failure_report,
    decode_mutation, decode_mutation_batch, decode_replication_message, encode_failure_report,
    encode_mutation, encode_mutation_batch, encode_replication_message, encode_snapshot,
    hash_slot, route_command_with_topology, routing_scope,
};
use std::hint::black_box;
use std::sync::Arc;
use std::time::Duration;

macro_rules! group {
    ($c:expr, $name:expr) => {{
        let mut g = $c.benchmark_group($name);
        g.measurement_time(Duration::from_secs(2));
        g.warm_up_time(Duration::from_millis(500));
        g.sample_size(30);
        g
    }};
}

fn three_node_topology() -> Topology {
    let ranges: [(u16, u16); 3] = [(0, 5460), (5461, 10922), (10923, 16383)];
    let nodes = ranges
        .iter()
        .enumerate()
        .map(|(i, (a, b))| NodeInfo {
            id: format!("node{i}"),
            address: format!("127.0.0.1:{}", 7000 + i),
            cluster_address: format!("127.0.0.1:{}", 17000 + i),
            role: NodeRole::Primary,
            replica_of: None,
            epoch: 1,
            slots: vec![SlotRange::new(Slot::new(*a).unwrap(), Slot::new(*b).unwrap()).unwrap()],
        })
        .collect();
    Topology::new(1, nodes)
}

fn enabled_config(topology: Topology) -> ClusterConfig {
    let mut cfg = ClusterConfig::disabled();
    cfg.enabled = true;
    cfg.local_id = "node0".to_owned();
    cfg.topology = topology;
    cfg.is_replica = false;
    cfg
}

fn record(n: usize, val_len: usize) -> MutationRecord {
    MutationRecord {
        offset: (n + 1) as u64,
        slot: Slot(42),
        kind: MutationKind::Set,
        key: format!("key:{n}").into_bytes(),
        value: vec![b'v'; val_len],
        expire_at_ms: None,
    }
}

fn bench_slot_hash(c: &mut Criterion) {
    let mut g = group!(c, "cluster_slot_hash");
    let keys: Vec<String> = (0..10_000).map(|i| format!("user:{i:06}").into()).collect();
    let tagged: Vec<String> = (0..10_000)
        .map(|i| format!("{{tag{}}}:field:{:06}", i % 99, i))
        .collect();
    let long: Vec<String> = (0..1_000)
        .map(|i| format!("key:{i:04}:{}", "x".repeat(1024)))
        .collect();
    let mut i = 0usize;

    g.throughput(Throughput::Elements(1));
    g.bench_function("hash_slot_13b", |b| {
        b.iter(|| {
            i = (i + 7919) % keys.len();
            black_box(hash_slot(keys[i].as_bytes()))
        })
    });
    g.bench_function("hash_slot_hash_tagged", |b| {
        b.iter(|| {
            i = (i + 7919) % tagged.len();
            black_box(hash_slot(tagged[i].as_bytes()))
        })
    });
    g.throughput(Throughput::Bytes(1024));
    g.bench_function("hash_slot_1kb", |b| {
        b.iter(|| {
            i = (i + 7919) % long.len();
            black_box(hash_slot(long[i].as_bytes()))
        })
    });
    g.bench_function("hash_slot_all_10k", |b| {
        b.iter(|| {
            let mut last = Slot(0);
            for k in &keys {
                last = hash_slot(k.as_bytes());
            }
            black_box(last)
        })
    });
    g.finish();
}

fn bench_routing(c: &mut Criterion) {
    let topology = three_node_topology();
    let cfg = enabled_config(topology.clone());
    let routing = RoutingTable::build(&topology);
    let mut g = group!(c, "cluster_routing");
    let keys: Vec<String> = (0..10_000).map(|i| format!("user:{i:06}").into()).collect();
    let mut i = 0usize;

    g.throughput(Throughput::Elements(1));
    g.bench_function("routing_scope_set", |b| {
        b.iter(|| black_box(routing_scope(b"SET")))
    });
    g.bench_function("routing_scope_mget", |b| {
        b.iter(|| black_box(routing_scope(b"MGET")))
    });
    g.bench_function("routing_scope_ping", |b| {
        b.iter(|| black_box(routing_scope(b"PING")))
    });
    g.bench_function("route_get_local", |b| {
        b.iter(|| {
            i = (i + 7919) % keys.len();
            let key = keys[i].as_bytes();
            black_box(route_command_with_topology(
                &cfg,
                &topology,
                b"GET",
                &[key],
            ))
        })
    });
    g.bench_function("route_set_local", |b| {
        b.iter(|| {
            i = (i + 7919) % keys.len();
            let key = keys[i].as_bytes();
            black_box(route_command_with_topology(
                &cfg,
                &topology,
                b"SET",
                &[key, b"value"],
            ))
        })
    });
    g.bench_function("route_get_moved", |b| {
        // keys hashing into node1/node2 slots produce Moved decisions
        b.iter(|| {
            black_box(route_command_with_topology(
                &cfg,
                &topology,
                b"GET",
                &[b"other-node-key-xxxx"],
            ))
        })
    });
    g.bench_function("routing_table_build_3nodes", |b| {
        b.iter(|| black_box(RoutingTable::build(&topology)))
    });
    let _ = &routing;
    g.finish();
}

fn bench_replication_codec(c: &mut Criterion) {
    let mut g = group!(c, "cluster_replication_codec");
    let rec = record(0, 16);
    let rec_big = record(0, 1024);
    let batch16: Vec<MutationRecord> = (0..16).map(|n| record(n, 16)).collect();
    let batch100: Vec<MutationRecord> = (0..100).map(|n| record(n, 16)).collect();

    let enc = encode_mutation(&rec).unwrap();
    let enc_batch16 = encode_mutation_batch(&batch16).unwrap();
    let enc_batch100 = encode_mutation_batch(&batch100).unwrap();

    g.throughput(Throughput::Bytes(enc.len() as u64));
    g.bench_function("encode_mutation_16b_val", |b| {
        b.iter(|| black_box(encode_mutation(&rec)))
    });
    g.throughput(Throughput::Bytes(1024));
    g.bench_function("encode_mutation_1kb_val", |b| {
        b.iter(|| black_box(encode_mutation(&rec_big)))
    });
    g.bench_function("decode_mutation_16b_val", |b| {
        b.iter(|| black_box(decode_mutation(&enc)))
    });

    g.throughput(Throughput::Elements(16));
    g.bench_function("encode_mutation_batch_16", |b| {
        b.iter(|| black_box(encode_mutation_batch(&batch16)))
    });
    g.bench_function("decode_mutation_batch_16", |b| {
        b.iter(|| black_box(decode_mutation_batch(&enc_batch16)))
    });
    g.throughput(Throughput::Elements(100));
    g.bench_function("encode_mutation_batch_100", |b| {
        b.iter(|| black_box(encode_mutation_batch(&batch100)))
    });
    g.bench_function("decode_mutation_batch_100", |b| {
        b.iter(|| black_box(decode_mutation_batch(&enc_batch100)))
    });

    let entry = ReplicationMessage::Entry(Arc::new(rec.clone()));
    let ack = ReplicationMessage::Ack {
        applied_offset: 12345,
    };
    let begin = ReplicationMessage::Begin {
        epoch: 1,
        from_offset: 42,
        identity: [7u8; 16],
    };
    let snap = encode_snapshot(1, 42, &vec![b'x'; 512]).unwrap();
    g.throughput(Throughput::Elements(1));
    g.bench_function("encode_msg_entry", |b| {
        b.iter(|| black_box(encode_replication_message(&entry)))
    });
    g.bench_function("encode_msg_ack", |b| {
        b.iter(|| black_box(encode_replication_message(&ack)))
    });
    g.bench_function("encode_msg_begin", |b| {
        b.iter(|| black_box(encode_replication_message(&begin)))
    });
    g.bench_function("decode_msg_entry", |b| {
        let bytes = encode_replication_message(&entry).unwrap();
        b.iter(|| black_box(decode_replication_message(&bytes)))
    });
    g.throughput(Throughput::Bytes(512));
    g.bench_function("encode_snapshot_512b", |b| {
        b.iter(|| black_box(encode_snapshot(1, 42, &vec![b'x'; 512])))
    });
    g.bench_function("decode_snapshot_512b", |b| {
        b.iter(|| black_box(decode_replication_message(&snap)))
    });
    g.finish();
}

fn bench_replication_log(c: &mut Criterion) {
    use fyro_db::cluster::ReplicationCoordinator;
    let mut g = group!(c, "cluster_replication_log");
    let records: Vec<MutationRecord> = (0..1000).map(|n| record(n, 16)).collect();

    g.throughput(Throughput::Elements(1));
    g.bench_function("coordinator_append", |b| {
        b.iter_batched(
            || ReplicationCoordinator::new(4096),
            |log| {
                for r in &records[..100] {
                    let mut r = r.clone();
                    r.offset = 0;
                    black_box(log.append(r).is_ok());
                }
            },
            BatchSize::LargeInput,
        )
    });
    g.bench_function("coordinator_replay_from_1", |b| {
        let log = ReplicationCoordinator::new(4096);
        for (n, r) in records.iter().enumerate() {
            let mut r = r.clone();
            r.offset = (n + 1) as u64;
            let _ = log.append(r);
        }
        b.iter(|| black_box(log.replay_from(1)))
    });
    g.bench_function("coordinator_record_at", |b| {
        let log = ReplicationCoordinator::new(4096);
        for (n, r) in records.iter().enumerate() {
            let mut r = r.clone();
            r.offset = (n + 1) as u64;
            let _ = log.append(r);
        }
        b.iter(|| black_box(log.record_at(500)))
    });
    g.bench_function("coordinator_next_offset", |b| {
        let log = ReplicationCoordinator::new(4096);
        b.iter(|| black_box(log.next_offset()))
    });
    g.finish();
}

fn bench_failure_codec(c: &mut Criterion) {
    let mut g = group!(c, "cluster_failure");
    let report = FailureReport {
        target_id: "node1".to_owned(),
        reporter_id: "node0".to_owned(),
        epoch: 7,
    };
    let bytes = encode_failure_report(&report).unwrap();

    g.throughput(Throughput::Elements(1));
    g.bench_function("encode_failure_report", |b| {
        b.iter(|| black_box(encode_failure_report(&report)))
    });
    g.bench_function("decode_failure_report", |b| {
        b.iter(|| black_box(decode_failure_report(&bytes)))
    });
    g.finish();
}

fn bench_apply_mutation(c: &mut Criterion) {
    let mut g = group!(c, "cluster_apply");
    let store = std::sync::Arc::new(fyro_db::storage::store::Store::with_config(1, 1000));
    let key = b"apply:key".to_vec();
    let slot = hash_slot(&key);

    g.throughput(Throughput::Elements(1));
    g.bench_function("store_apply_replica_mutation_set", |b| {
        b.iter(|| {
            let rec = MutationRecord {
                offset: 1,
                slot,
                kind: MutationKind::Set,
                key: key.clone(),
                value: b"0123456789abcdef".to_vec(),
                expire_at_ms: None,
            };
            black_box(store.apply_replica_mutation(&rec))
        })
    });
    g.bench_function("store_apply_replica_mutation_replace", |b| {
        b.iter(|| {
            let rec = MutationRecord {
                offset: 1,
                slot,
                kind: MutationKind::Replace,
                key: key.clone(),
                value: b"0123456789abcdef".to_vec(),
                expire_at_ms: None,
            };
            black_box(store.apply_replica_mutation(&rec))
        })
    });
    g.finish();
}

criterion_group!(
    benches,
    bench_slot_hash,
    bench_routing,
    bench_replication_codec,
    bench_replication_log,
    bench_failure_codec,
    bench_apply_mutation
);
criterion_main!(benches);
