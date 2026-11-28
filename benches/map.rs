//! Hash-map micro-benchmarks for the custom sharded map (`customhash`):
//! locate/hash, read paths, write paths incl. the prefetch pipeline the
//! connection fast-path uses, shard maintenance scans, CompactKey, and EBR.
//! Run with: cargo bench --bench map

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use customhash::CompactKey;
use customhash::CustomMap;
use rust_zmalloc::configure_allocator;
use std::hint::black_box;
use std::time::Duration;

const N: usize = 65_536;
const INLINE_KEY: &str = "user:12345678"; // 13 bytes, inline
const HEAP_KEY: &str = "user:12345678:profile:extension"; // 31 bytes, heap

macro_rules! group {
    ($c:expr, $name:expr) => {{
        let mut g = $c.benchmark_group($name);
        g.measurement_time(Duration::from_secs(2));
        g.warm_up_time(Duration::from_millis(500));
        g.sample_size(30);
        g
    }};
}

fn keys(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("user:{i:08}")).collect()
}

fn filled(n: usize) -> (CustomMap<u64>, Vec<String>) {
    let ks = keys(n);
    let map: CustomMap<u64> = CustomMap::with_capacity(8, n);
    for (i, k) in ks.iter().enumerate() {
        map.set_str(k, i as u64);
    }
    (map, ks)
}

fn bench_read(c: &mut Criterion) {
    configure_allocator();
    let (map, ks) = filled(N);
    let mask = ks.len() - 1;
    let mut g = group!(c, "map_read");
    let mut i = 0usize;

    g.throughput(Throughput::Elements(1));
    g.bench_function("locate_key", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(map.locate_key(&ks[i]))
        })
    });
    g.bench_function("get_hit_u64", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(map.get(&ks[i]))
        })
    });
    g.bench_function("get_miss", |b| {
        b.iter(|| black_box(map.get("missing:key:0000")))
    });
    g.bench_function("get_ref_hit", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            if let Some(v) = map.get_ref(&ks[i]) {
                black_box(*v);
            }
        })
    });
    g.bench_function("contains_key_hit", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(map.contains_key(&ks[i]))
        })
    });
    g.bench_function("contains_key_miss", |b| {
        b.iter(|| black_box(map.contains_key("missing:key:0000")))
    });
    g.bench_function("with_entry_hit", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            let (h, idx) = map.locate_key(&ks[i]);
            black_box(map.with_entry(&ks[i], h, idx, |v| *v))
        })
    });
    g.bench_function("probe_entry_fast_hit", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            let (h, idx) = map.locate_key(&ks[i]);
            black_box(map.probe_entry_fast(&ks[i], h, idx).is_some())
        })
    });
    let mut vals: Vec<u64> = Vec::new();
    g.bench_function("update_with_hint_inplace", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            let (h, _idx) = map.locate_key(&ks[i]);
            vals.clear();
            black_box(map.update_with_hint(&ks[i], h, std::ptr::null(), |v| {
                *v = v.wrapping_add(1);
                *v
            }))
        })
    });
    g.finish();
}

fn bench_write(c: &mut Criterion) {
    configure_allocator();
    let (map, ks) = filled(N);
    let mask = ks.len() - 1;
    let mut g = group!(c, "map_write");
    let mut i = 0usize;

    g.throughput(Throughput::Elements(1));
    g.bench_function("set_str_overwrite_u64", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(map.set_str(&ks[i], 42))
        })
    });
    g.bench_function("set_str_hinted_overwrite", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            let (h, _) = map.locate_key(&ks[i]);
            black_box(map.set_str_hinted(&ks[i], Some(h), 43))
        })
    });
    g.bench_function("set_with_hint_overwrite", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            let (h, idx) = map.locate_key(&ks[i]);
            let hint = map.probe_entry_fast(&ks[i], h, idx);
            let hint: *const () = hint.map_or(std::ptr::null(), |p| p.cast());
            black_box(map.set_with_hint(&ks[i], h, hint, 44))
        })
    });
    g.bench_function("set_str_hinted_pinned_overwrite", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            let (h, _) = map.locate_key(&ks[i]);
            black_box(map.set_str_hinted_pinned(&ks[i], Some(h), 45))
        })
    });
    g.bench_function("insert_slot_fast_new", |b| {
        b.iter(|| {
            i = i.wrapping_add(1);
            let k = format!("fresh:{:08}", i & 0xFFFF);
            let (h, _) = map.locate_key(&k);
            black_box(map.insert_slot_fast(h, &k, 1))
        })
    });

    // Insert-into-fresh-map paths: setup builds the map (excluded), the
    // routine inserts new keys.
    g.bench_function("insert_string_new", |b| {
        b.iter_batched(
            || CustomMap::<u64>::with_capacity(8, 4096),
            |map| {
                for n in 0..1000 {
                    map.insert(format!("new:{n:04}"), n as u64);
                }
            },
            BatchSize::LargeInput,
        )
    });
    g.bench_function("insert_str_new", |b| {
        b.iter_batched(
            || CustomMap::<u64>::with_capacity(8, 4096),
            |map| {
                for n in 0..1000 {
                    map.insert_str(&format!("new:{n:04}"), n as u64);
                }
            },
            BatchSize::LargeInput,
        )
    });
    g.bench_function("insert_str_heap_key_new", |b| {
        b.iter_batched(
            || CustomMap::<u64>::with_capacity(8, 4096),
            |map| {
                for n in 0..1000 {
                    map.insert_str(HEAP_KEY, n as u64);
                }
            },
            BatchSize::LargeInput,
        )
    });
    g.bench_function("try_insert_new", |b| {
        b.iter_batched(
            || CustomMap::<u64>::with_capacity(8, 4096),
            |map| {
                for n in 0..1000 {
                    let _ = map.try_insert(format!("new:{n:04}"), n as u64);
                }
            },
            BatchSize::LargeInput,
        )
    });

    // The batched write pipeline used by the connection fast-path:
    // prefetch slots -> probe entries -> hinted writes.
    const B: usize = 16;
    let batch: Vec<String> = (0..B).map(|k| ks[(k * 4099) & mask].clone()).collect();
    g.throughput(Throughput::Elements(B as u64));
    g.bench_function("pipeline_prefetch_write_16", |b| {
        b.iter(|| {
            let mut hashes = vec![0u64; B];
            let mut tables = vec![std::ptr::null(); B];
            let mut entries = vec![std::ptr::null(); B];
            map.prefetch_slots_write(&batch, &mut hashes, &mut tables);
            map.probe_and_prefetch_entries_write(&tables, &hashes, &mut entries);
            for (k, (&h, &e)) in batch.iter().zip(hashes.iter().zip(entries.iter())) {
                black_box(map.set_with_hint(k, h, e, 99));
            }
        })
    });
    g.bench_function("pipeline_prefetch_read_16", |b| {
        b.iter(|| {
            let mut hashes = vec![0u64; B];
            let mut tables = vec![std::ptr::null(); B];
            let mut entries = vec![std::ptr::null(); B];
            map.prefetch_slots(&batch, &mut hashes, &mut tables);
            map.probe_and_prefetch_entries(&tables, &hashes, &mut entries);
            for (k, (&h, &e)) in batch.iter().zip(hashes.iter().zip(entries.iter())) {
                black_box(map.with_entry_hint(k, h, e, |v| *v));
            }
        })
    });
    g.bench_function("prefetch_batch_64", |b| {
        b.iter(|| {
            let batch64: Vec<&str> = (0..64).map(|k| ks[(k * 1021) & mask].as_str()).collect();
            let mut hashes = vec![0u64; 64];
            map.prefetch_batch(&batch64, &mut hashes);
            black_box(hashes[0])
        })
    });
    g.finish();
}

fn bench_scan(c: &mut Criterion) {
    configure_allocator();
    let (map, ks) = filled(N);
    let shard_count = map.shard_count();
    let mut g = group!(c, "map_scan");
    let mut cnt = 0usize;

    g.throughput(Throughput::Elements(N as u64));
    g.bench_function("for_each_full", |b| {
        b.iter(|| {
            cnt = 0;
            map.for_each(|_, _| cnt += 1);
            black_box(cnt)
        })
    });
    g.bench_function("for_each_shard_range_half", |b| {
        b.iter(|| {
            cnt = 0;
            map.for_each_shard_range(0, shard_count / 2, |_, _| cnt += 1);
            black_box(cnt)
        })
    });
    g.bench_function("keys_full_alloc", |b| b.iter(|| black_box(map.keys())));
    g.bench_function("retain_true_scan", |b| {
        b.iter(|| {
            map.retain(|_, _| true);
        })
    });
    g.bench_function("retain_shard_0_true", |b| {
        b.iter(|| {
            map.retain_shard(0, |_, _| true);
        })
    });
    g.bench_function("expire_shard_0_none", |b| {
        b.iter(|| {
            black_box(map.expire_shard_range(0, 0, usize::MAX, |_| None));
        })
    });
    g.bench_function("snapshot_shard_0", |b| {
        b.iter(|| {
            let mut seen = 0usize;
            map.snapshot_shard(0, |_, _| seen += 1);
            black_box(seen)
        })
    });
    g.bench_function("peek_slot_0", |b| {
        b.iter(|| black_box(map.peek_slot(0, 1)))
    });
    g.bench_function("peek_slot_with_0", |b| {
        b.iter(|| black_box(map.peek_slot_with(0, 1, |k, v| (k.len(), *v))))
    });
    g.bench_function("compact_shard_0", |b| {
        b.iter(|| map.compact_shard(0))
    });
    g.bench_function("defragment_shard_0_budget_1024", |b| {
        b.iter(|| black_box(map.defragment_shard_range(0, 0, 1024, |_| {})))
    });
    g.bench_function("shard_layout_check", |b| {
        let caps: Vec<usize> = (0..shard_count)
            .map(|s| map.shard_slot_count(s))
            .collect();
        b.iter(|| black_box(map.shard_layout_matches(&caps)))
    });
    let _ = ks.len();
    g.finish();
}

fn bench_key_ebr(c: &mut Criterion) {
    configure_allocator();
    let mut g = group!(c, "map_key_ebr");
    let mut i = 0u64;

    g.throughput(Throughput::Elements(1));
    g.bench_function("compact_key_from_str_inline", |b| {
        b.iter(|| black_box(CompactKey::from_str(INLINE_KEY)))
    });
    g.bench_function("compact_key_from_str_heap", |b| {
        b.iter(|| black_box(CompactKey::from_str(HEAP_KEY)))
    });
    let ck_inline = CompactKey::from_str(INLINE_KEY);
    let ck_heap = CompactKey::from_str(HEAP_KEY);
    g.bench_function("compact_key_as_str_inline", |b| {
        b.iter(|| black_box(ck_inline.as_str()))
    });
    g.bench_function("compact_key_as_str_heap", |b| {
        b.iter(|| black_box(ck_heap.as_str()))
    });
    g.bench_function("compact_key_eq_str_inline", |b| {
        b.iter(|| black_box(ck_inline.eq_str(INLINE_KEY)))
    });
    g.bench_function("compact_key_eq_str_heap", |b| {
        b.iter(|| black_box(ck_heap.eq_str(HEAP_KEY)))
    });
    g.bench_function("compact_key_eq_bytes_inline", |b| {
        b.iter(|| black_box(ck_inline.eq_bytes(INLINE_KEY.as_bytes())))
    });
    g.bench_function("ebr_pin_drop", |b| {
        b.iter(|| {
            i = i.wrapping_add(1);
            let guard = customhash::pin();
            black_box(&guard);
            drop(guard);
            black_box(i)
        })
    });
    g.bench_function("ebr_nested_pin", |b| {
        b.iter(|| {
            let outer = customhash::pin();
            let inner = customhash::pin();
            black_box((&outer, &inner));
        })
    });
    g.bench_function("ebr_force_collect_quiescent", |b| {
        b.iter(|| customhash::force_collect_quiescent())
    });
    g.finish();
}

criterion_group!(benches, bench_read, bench_write, bench_scan, bench_key_ebr);
criterion_main!(benches);
