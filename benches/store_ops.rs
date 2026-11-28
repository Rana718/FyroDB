//! Direct `Store` data-plane benchmarks (one layer below `commands::execute`)
//! so dispatch/parsing cost can be separated from storage cost.
//! Run with: cargo bench --bench store_ops

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use fyro_db::storage::bitmap::BitOp;
use fyro_db::storage::geo::{GeoCenter, GeoShape, GeoSearchQuery, GeoUnit};
use fyro_db::storage::hll::HllData;
use fyro_db::storage::store::Store;
use fyro_db::storage::stream::{Trim, TrimBy};
use fyro_db::storage::value::StoreValue;
use fyro_db::storage::zset::ZAddOptions;
use fyro_db::storage::zset::ZAggregate;
use std::hint::black_box;
use std::sync::Arc;
use std::time::Duration;

const VAL: &str = "0123456789abcdef";
const STR_KEYS: usize = 10_000;
const H_KEYS: usize = 1_000;
const H_FIELDS: usize = 64;
const L_KEYS: usize = 1_000;
const L_LEN: usize = 1_000;
const S_KEYS: usize = 1_000;
const S_MEMBERS: usize = 256;
const Z_KEYS: usize = 1_000;
const Z_MEMBERS: usize = 256;
const X_KEYS: usize = 64;
const X_ENTRIES: usize = 2_000;
const J_KEYS: usize = 1_000;
const G_KEYS: usize = 1_000;
const G_MEMBERS: usize = 256;

macro_rules! group {
    ($c:expr, $name:expr) => {{
        let mut g = $c.benchmark_group($name);
        g.measurement_time(Duration::from_secs(2));
        g.warm_up_time(Duration::from_millis(500));
        g.sample_size(30);
        g
    }};
}

fn new_store() -> Arc<Store> {
    Arc::new(Store::with_config(8, 500_000))
}

fn fill_strings(store: &Store) -> Vec<String> {
    let keys: Vec<String> = (0..STR_KEYS).map(|i| format!("s:{i:06}")).collect();
    for k in &keys {
        store.set_string(k, VAL, 0);
    }
    keys
}

fn fill_hashes(store: &Store) -> Vec<String> {
    let fields: Vec<String> = (0..H_FIELDS).map(|f| format!("f{f}")).collect();
    let fields: Vec<&str> = fields.iter().map(|s| s.as_str()).collect();
    let keys: Vec<String> = (0..H_KEYS).map(|i| format!("h:{i:06}")).collect();
    for k in &keys {
        let pairs: Vec<(&str, &str)> = fields.iter().map(|f| (*f, VAL)).collect();
        let _ = store.hset(k, &pairs);
    }
    keys
}

fn fill_lists(store: &Store) -> Vec<String> {
    let elems: Vec<String> = (0..L_LEN).map(|e| format!("e{e:06}")).collect();
    let elems: Vec<&str> = elems.iter().map(|s| s.as_str()).collect();
    let keys: Vec<String> = (0..L_KEYS).map(|i| format!("l:{i:06}")).collect();
    for k in &keys {
        let _ = store.rpush(k, &elems);
    }
    keys
}

fn fill_sets(store: &Store) -> Vec<String> {
    let members: Vec<String> = (0..S_MEMBERS).map(|m| format!("m{m:06}")).collect();
    let members: Vec<&str> = members.iter().map(|s| s.as_str()).collect();
    let keys: Vec<String> = (0..S_KEYS).map(|i| format!("s:{i:06}")).collect();
    for k in &keys {
        let _ = store.sadd(k, &members);
    }
    keys
}

fn fill_zsets(store: &Store) -> Vec<String> {
    let members: Vec<String> = (0..Z_MEMBERS).map(|m| format!("m{m:06}")).collect();
    let keys: Vec<String> = (0..Z_KEYS).map(|i| format!("z:{i:06}")).collect();
    for k in &keys {
        let pairs: Vec<(f64, &str)> = members
            .iter()
            .enumerate()
            .map(|(m, s)| (m as f64, s.as_str()))
            .collect();
        let _ = store.zadd(k, &pairs, ZAddOptions::default());
    }
    keys
}

fn json_doc() -> String {
    r#"{"user":{"name":"alice","age":30,"active":true},"tags":["alpha","beta","gamma"],"scores":[10,20,30,40],"nested":{"deep":{"x":1,"y":2}}}"#.to_owned()
}

fn fill_json(store: &Store) -> Vec<String> {
    let doc = json_doc();
    let keys: Vec<String> = (0..J_KEYS).map(|i| format!("j:{i:06}")).collect();
    for k in &keys {
        let _ = store.json_set(k, "$", &doc, false, false);
    }
    keys
}

fn fill_geo(store: &Store) -> Vec<String> {
    let members: Vec<String> = (0..G_MEMBERS).map(|m| format!("m{m:06}")).collect();
    let keys: Vec<String> = (0..G_KEYS).map(|i| format!("g:{i:06}")).collect();
    for k in &keys {
        let items: Vec<(f64, f64, &str)> = members
            .iter()
            .enumerate()
            .map(|(m, s)| (13.0 + m as f64 * 0.001, 52.0 + m as f64 * 0.001, s.as_str()))
            .collect();
        let _ = store.geoadd(k, &items, false, false, false);
    }
    keys
}

fn fill_streams(store: &Store) -> Vec<String> {
    let fields = [("f0", VAL), ("f1", VAL)];
    let keys: Vec<String> = (0..X_KEYS).map(|i| format!("x:{i:02}")).collect();
    for k in &keys {
        for e in 1..=X_ENTRIES {
            let _ = store.xadd_id(k, &format!("1-{e}"), &fields, None, false);
        }
        let _ = store.xgroup_create(k, "g1", "0-0", false);
    }
    keys
}

fn bench_string_ops(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_strings(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "store_string");
    let mut out = Vec::with_capacity(4096);
    let mut i = 0usize;

    g.throughput(Throughput::Elements(1));
    g.bench_function("get_hit", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.get(&keys[i]))
        })
    });
    g.bench_function("get_miss", |b| b.iter(|| black_box(store.get("missing:key"))));
    g.bench_function("get_to_buf", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            out.clear();
            black_box(store.get_to_buf(&keys[i], &mut out))
        })
    });
    g.bench_function("get_to_buf_hinted", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            out.clear();
            black_box(store.get_to_buf_hinted(&keys[i], None, &mut out))
        })
    });
    g.bench_function("set_string_overwrite", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            store.set_string(&keys[i], "fedcba9876543210", 0);
        })
    });
    g.bench_function("set_string_hinted_overwrite", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            store.set_string_hinted(&keys[i], None, "fedcba9876543210", 0);
        })
    });
    g.bench_function("set_store_value_overwrite", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            store.set(keys[i].clone(), StoreValue::string("v".to_owned()));
        })
    });
    g.bench_function("getdel", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                store.set_string(&keys[i], VAL, 0);
                i
            },
            |idx| black_box(store.getdel(&keys[idx])),
            BatchSize::SmallInput)
    });
    g.bench_function("getset", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.getset(&keys[i], "next-value"))
        })
    });
    g.bench_function("getex_ms", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.getex_ms(&keys[i], 3_600_000))
        })
    });
    g.bench_function("setnx_fresh", |b| {
        b.iter_batched(
            || { store.del("fresh:snx"); },
            |_| black_box(store.setnx("fresh:snx".to_owned(), VAL.to_owned())),
            BatchSize::SmallInput)
    });
    g.bench_function("append", |b| {
        b.iter_batched(
            || { store.set_string("str:append", VAL, 0); },
            |_| black_box(store.append("str:append", VAL)),
            BatchSize::SmallInput)
    });
    g.bench_function("strlen", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.strlen(&keys[i]))
        })
    });
    g.bench_function("getrange", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.getrange(&keys[i], 0, 7))
        })
    });
    g.bench_function("incr_shared", |b| {
        b.iter(|| black_box(store.incr_hinted("counter:shared", None)))
    });
    g.bench_function("incrby_10", |b| {
        b.iter(|| black_box(store.incrby("counter:shared", 10)))
    });
    g.bench_function("decrby_10", |b| {
        b.iter(|| black_box(store.decrby("counter:shared", 10)))
    });
    g.bench_function("incrbyfloat", |b| {
        b.iter(|| black_box(store.incrbyfloat("counter:float", 0.1)))
    });
    g.bench_function("lcs_len", |b| {
        b.iter(|| black_box(store.lcs_len("s:000000", "s:000001")))
    });

    // prefetch pipeline: hash batch, then hinted reads
    const B: usize = 16;
    let batch: Vec<String> = (0..B).map(|k| keys[(k * 613) & mask].clone()).collect();
    g.throughput(Throughput::Elements(B as u64));
    g.bench_function("prefetch_batch_plus_reads_16", |b| {
        b.iter(|| {
            let mut hashes = vec![0u64; B];
            store.prefetch_batch(&batch, &mut hashes);
            for (k, h) in batch.iter().zip(hashes.iter()) {
                out.clear();
                black_box(store.get_to_buf_hinted(k, Some(*h), &mut out));
            }
        })
    });
    g.finish();
}

fn bench_hash_ops(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_hashes(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "store_hash");
    let mut out = Vec::with_capacity(8192);
    let mut i = 0usize;
    let fields8: Vec<String> = (0..8).map(|k| format!("f{k}")).collect();
    let fields8: Vec<&str> = fields8.iter().map(|s| s.as_str()).collect();

    g.throughput(Throughput::Elements(1));
    g.bench_function("hset_overwrite", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.hset(&keys[i], &[("f0", "new-value")]))
        })
    });
    g.bench_function("hset_bytes_overwrite", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.hset_bytes(&keys[i], &[("f0", b"new-value")]))
        })
    });
    g.bench_function("hset_new_field", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                let _ = store.hdel(&keys[i], &["tmp:field"]);
                i
            },
            |idx| black_box(store.hset(&keys[idx], &[("tmp:field", VAL)])),
            BatchSize::SmallInput)
    });
    g.bench_function("hget", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.hget(&keys[i], "f0"))
        })
    });
    g.bench_function("hget_to_buf", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            out.clear();
            black_box(store.hget_to_buf(&keys[i], "f0", &mut out))
        })
    });
    g.bench_function("hmget_8", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.hmget(&keys[i], &fields8))
        })
    });
    g.bench_function("hmget_to_buf_8", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            out.clear();
            black_box(store.hmget_to_buf(&keys[i], &fields8, &mut out))
        })
    });
    g.bench_function("hgetall_64", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.hgetall(&keys[i]))
        })
    });
    g.bench_function("hgetall_to_buf_64", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            out.clear();
            black_box(store.hgetall_to_buf(&keys[i], &mut out))
        })
    });
    g.bench_function("hdel", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                let _ = store.hset(&keys[i], &[("tmp:field", VAL)]);
                i
            },
            |idx| black_box(store.hdel(&keys[idx], &["tmp:field"])),
            BatchSize::SmallInput)
    });
    g.bench_function("hexists", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.hexists(&keys[i], "f0"))
        })
    });
    g.bench_function("hlen", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.hlen(&keys[i]))
        })
    });
    g.bench_function("hkeys_64", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.hkeys(&keys[i]))
        })
    });
    g.bench_function("hvals_64", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.hvals(&keys[i]))
        })
    });
    g.bench_function("hincrby", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.hincrby(&keys[i], "ctr", 1))
        })
    });
    g.bench_function("hincrbyfloat", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.hincrbyfloat(&keys[i], "fctr", 0.1))
        })
    });
    g.finish();
}

fn bench_list_ops(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_lists(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "store_list");
    let mut out = Vec::with_capacity(8192);
    let mut i = 0usize;
    let elems: Vec<String> = (0..L_LEN).map(|e| format!("e{e:06}")).collect();
    let elems: Vec<&str> = elems.iter().map(|s| s.as_str()).collect();

    g.throughput(Throughput::Elements(1));
    g.bench_function("lpush_1", |b| {
        b.iter_batched(
            || { store.del("tmp:list"); },
            |_| black_box(store.lpush("tmp:list", &[VAL])),
            BatchSize::SmallInput)
    });
    g.bench_function("rpush_1", |b| {
        b.iter_batched(
            || { store.del("tmp:list"); },
            |_| black_box(store.rpush("tmp:list", &[VAL])),
            BatchSize::SmallInput)
    });
    g.bench_function("lpush_10_existing", |b| {
        b.iter(|| black_box(store.lpush("tmp:grow", &[VAL])))
    });
    g.bench_function("lpop_1", |b| {
        b.iter_batched(
            || {
                let _ = store.rpush("tmp:pop", &[VAL]);
            },
            |_| black_box(store.lpop("tmp:pop", 1)),
            BatchSize::SmallInput)
    });
    g.bench_function("rpop_1", |b| {
        b.iter_batched(
            || {
                let _ = store.rpush("tmp:pop", &[VAL]);
            },
            |_| black_box(store.rpop("tmp:pop", 1)),
            BatchSize::SmallInput)
    });
    g.bench_function("pop_many_to_buf_10", |b| {
        b.iter_batched(
            || {
                let _ = store.rpush("tmp:popb", &elems[..10]);
            },
            |_| {
                out.clear();
                black_box(store.pop_many_to_buf("tmp:popb", 10, false, &mut out))
            },
            BatchSize::SmallInput)
    });
    g.bench_function("llen_1000", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.llen(&keys[i]))
        })
    });
    g.bench_function("lindex_mid", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.lindex(&keys[i], 500))
        })
    });
    g.bench_function("lset_mid", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.lset(&keys[i], 500, "updated"))
        })
    });
    g.bench_function("lrange_100", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.lrange(&keys[i], 0, 99))
        })
    });
    g.bench_function("lrange_to_buf_100", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            out.clear();
            black_box(store.lrange_to_buf(&keys[i], 0, 99, &mut out))
        })
    });
    g.bench_function("ltrim_500", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                store.del(&keys[i]);
                let _ = store.rpush(&keys[i], &elems);
                i
            },
            |idx| black_box(store.ltrim(&keys[idx], 0, 499)),
            BatchSize::SmallInput)
    });
    g.bench_function("lrem_1", |b| {
        b.iter_batched(
            || {
                let _ = store.rpush("tmp:rem", &["a", "b", "c"]);
            },
            |_| black_box(store.lrem("tmp:rem", 1, "b")),
            BatchSize::SmallInput)
    });
    g.bench_function("linsert", |b| {
        b.iter_batched(
            || {
                let _ = store.rpush("tmp:ins", &["a", "c"]);
            },
            |_| black_box(store.linsert("tmp:ins", true, "c", "b")),
            BatchSize::SmallInput)
    });
    g.bench_function("lpos", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.lpos(&keys[i], "e000500", 1, 1, 0))
        })
    });
    g.bench_function("lmove", |b| {
        b.iter_batched(
            || {
                store.del("tmp:mv1");
                store.del("tmp:mv2");
                let _ = store.rpush("tmp:mv1", &[VAL]);
            },
            |_| black_box(store.lmove("tmp:mv1", "tmp:mv2", true, false)),
            BatchSize::SmallInput)
    });
    g.finish();
}

fn bench_set_ops(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_sets(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "store_set");
    let mut out = Vec::with_capacity(8192);
    let mut i = 0usize;
    let add10: Vec<String> = (0..10).map(|k| format!("n{k:06}")).collect();
    let add10: Vec<&str> = add10.iter().map(|s| s.as_str()).collect();

    g.throughput(Throughput::Elements(1));
    g.bench_function("sadd_1_new", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                let _ = store.srem(&keys[i], &["tmp:member"]);
                i
            },
            |idx| black_box(store.sadd(&keys[idx], &["tmp:member"])),
            BatchSize::SmallInput)
    });
    g.bench_function("sadd_1_existing", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.sadd(&keys[i], &["m000000"]))
        })
    });
    g.bench_function("sadd_10", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                let _ = store.srem(&keys[i], &add10);
                i
            },
            |idx| black_box(store.sadd(&keys[idx], &add10)),
            BatchSize::SmallInput)
    });
    g.bench_function("srem_1", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                let _ = store.sadd(&keys[i], &["tmp:member"]);
                i
            },
            |idx| black_box(store.srem(&keys[idx], &["tmp:member"])),
            BatchSize::SmallInput)
    });
    g.bench_function("sismember", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.sismember(&keys[i], "m000000"))
        })
    });
    let smis: Vec<String> = (0..8).map(|k| format!("m{k:06}")).collect();
    let smis: Vec<&str> = smis.iter().map(|s| s.as_str()).collect();
    g.bench_function("smismember_8", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.smismember(&keys[i], &smis))
        })
    });
    g.bench_function("smismember_to_buf_8", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            out.clear();
            black_box(store.smismember_to_buf(&keys[i], &smis, &mut out))
        })
    });
    g.bench_function("smembers_256", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.smembers(&keys[i]))
        })
    });
    g.bench_function("smembers_to_buf_256", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            out.clear();
            black_box(store.smembers_to_buf(&keys[i], &mut out))
        })
    });
    g.bench_function("scard", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.scard(&keys[i]))
        })
    });
    g.bench_function("spop_1", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                let _ = store.sadd(&keys[i], &["tmp:member"]);
                i
            },
            |idx| black_box(store.spop(&keys[idx], 1)),
            BatchSize::SmallInput)
    });
    g.bench_function("srandmember_5", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.srandmember(&keys[i], 5))
        })
    });
    g.bench_function("smove", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                let _ = store.sadd(&keys[i], &["tmp:member"]);
                let _ = store.srem("tmp:dst", &["tmp:member"]);
                i
            },
            |idx| black_box(store.smove(&keys[idx], "tmp:dst", "tmp:member")),
            BatchSize::SmallInput)
    });
    let two: Vec<&str> = vec!["s:000000", "s:000001"];
    g.bench_function("sunion_2x256", |b| b.iter(|| black_box(store.sunion(&two))));
    g.bench_function("sinter_2x256", |b| b.iter(|| black_box(store.sinter(&two))));
    g.bench_function("sdiff_2x256", |b| b.iter(|| black_box(store.sdiff(&two))));
    g.bench_function("sintercard_2x256", |b| {
        b.iter(|| black_box(store.sintercard(&two, 0)))
    });
    g.bench_function("sunionstore", |b| {
        b.iter_batched(
            || { store.del("tmp:udst"); },
            |_| black_box(store.sunionstore("tmp:udst", &two)),
            BatchSize::SmallInput)
    });
    g.bench_function("sinterstore", |b| {
        b.iter_batched(
            || { store.del("tmp:idst"); },
            |_| black_box(store.sinterstore("tmp:idst", &two)),
            BatchSize::SmallInput)
    });
    g.bench_function("sdiffstore", |b| {
        b.iter_batched(
            || { store.del("tmp:ddst"); },
            |_| black_box(store.sdiffstore("tmp:ddst", &two)),
            BatchSize::SmallInput)
    });
    g.finish();
}

fn bench_zset_ops(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_zsets(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "store_zset");
    let mut i = 0usize;
    let members8: Vec<String> = (0..8).map(|k| format!("m{k:06}")).collect();
    let members8: Vec<&str> = members8.iter().map(|s| s.as_str()).collect();

    g.throughput(Throughput::Elements(1));
    g.bench_function("zadd_update", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zadd(&keys[i], &[(1.5, "m000000")], ZAddOptions::default()))
        })
    });
    g.bench_function("zadd_added_flags_update", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zadd_added_flags(&keys[i], &[(1.5, "m000000")]))
        })
    });
    g.bench_function("zadd_new", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                let _ = store.zrem(&keys[i], &["tmp:member"]);
                i
            },
            |idx| black_box(store.zadd(&keys[idx], &[(9.5, "tmp:member")], ZAddOptions::default())),
            BatchSize::SmallInput)
    });
    g.bench_function("zrem", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                let _ = store.zadd(&keys[i], &[(9.5, "tmp:member")], ZAddOptions::default());
                i
            },
            |idx| black_box(store.zrem(&keys[idx], &["tmp:member"])),
            BatchSize::SmallInput)
    });
    g.bench_function("zscore", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zscore(&keys[i], "m000000"))
        })
    });
    g.bench_function("zmscore_8", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zmscore(&keys[i], &members8))
        })
    });
    g.bench_function("zrank", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zrank(&keys[i], "m000100"))
        })
    });
    g.bench_function("zrevrank", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zrevrank(&keys[i], "m000100"))
        })
    });
    g.bench_function("zcard", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zcard(&keys[i]))
        })
    });
    g.bench_function("zcount", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zcount(&keys[i], 0.0, 1000.0))
        })
    });
    g.bench_function("zincrby", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zincrby(&keys[i], 1.0, "m000000"))
        })
    });
    g.bench_function("zrange_100", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zrange(&keys[i], 0, 99, false))
        })
    });
    g.bench_function("zrevrange_100", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zrevrange(&keys[i], 0, 99))
        })
    });
    g.bench_function("zrangebyscore_50", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zrangebyscore(&keys[i], 0.0, 100.0, 0, 50))
        })
    });
    g.bench_function("zrevrangebyscore_50", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zrevrangebyscore(&keys[i], 100.0, 0.0, 0, 50))
        })
    });
    g.bench_function("zrangebylex_50", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zrangebylex(&keys[i], "[m000000", "[m000049", 0, 50))
        })
    });
    g.bench_function("zlexcount", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zlexcount(&keys[i], "[m000000", "[m000049"))
        })
    });
    g.bench_function("zpopmin_1", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                let _ = store.zadd(&keys[i], &[(0.5, "tmp:member")], ZAddOptions::default());
                i
            },
            |idx| black_box(store.zpopmin(&keys[idx], 1)),
            BatchSize::SmallInput)
    });
    g.bench_function("zpopmax_1", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                let _ = store.zadd(&keys[i], &[(99999.0, "tmp:member")], ZAddOptions::default());
                i
            },
            |idx| black_box(store.zpopmax(&keys[idx], 1)),
            BatchSize::SmallInput)
    });
    g.bench_function("zrandmember_5", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.zrandmember(&keys[i], 5))
        })
    });
    let two: Vec<&str> = vec!["z:000000", "z:000001"];
    let weights = [1.0, 1.0];
    g.bench_function("zunion_2x256", |b| {
        b.iter(|| black_box(store.zunion(&two, &weights, ZAggregate::Sum)))
    });
    g.bench_function("zinter_2x256", |b| {
        b.iter(|| black_box(store.zinter(&two, &weights, ZAggregate::Sum)))
    });
    g.bench_function("zdiff_2x256", |b| b.iter(|| black_box(store.zdiff(&two))));
    g.bench_function("zunionstore", |b| {
        b.iter_batched(
            || { store.del("tmp:zudst"); },
            |_| black_box(store.zunionstore("tmp:zudst", &two, &weights, ZAggregate::Sum)),
            BatchSize::SmallInput)
    });
    g.bench_function("zinterstore", |b| {
        b.iter_batched(
            || { store.del("tmp:zidst"); },
            |_| black_box(store.zinterstore("tmp:zidst", &two, &weights, ZAggregate::Sum)),
            BatchSize::SmallInput)
    });
    g.bench_function("zdiffstore", |b| {
        b.iter_batched(
            || { store.del("tmp:zddst"); },
            |_| black_box(store.zdiffstore("tmp:zddst", &two)),
            BatchSize::SmallInput)
    });
    g.finish();
}

fn bench_keys_ttl(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_strings(&store);
    let mask = keys.len() - 1;
    // a separate pocket of expiring keys for the cleanup scans
    let ttl_keys: Vec<String> = (0..1_000).map(|k| format!("t:{k:05}")).collect();
    for k in &ttl_keys {
        store.set_string(k, VAL, u64::MAX / 2);
    }
    let mut g = group!(c, "store_keys_ttl");
    let mut i = 0usize;

    g.throughput(Throughput::Elements(1));
    g.bench_function("del", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                store.set_string(&keys[i], VAL, 0);
                i
            },
            |idx| black_box(store.del(&keys[idx])),
            BatchSize::SmallInput)
    });
    g.bench_function("exists", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.exists(&keys[i]))
        })
    });
    g.bench_function("expire", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.expire(&keys[i], Duration::from_secs(3600)))
        })
    });
    g.bench_function("expire_ms", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.expire_ms(&keys[i], u64::MAX / 2))
        })
    });
    g.bench_function("persist", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                let _ = store.expire_ms(&keys[i], u64::MAX / 2);
                i
            },
            |idx| black_box(store.persist(&keys[idx])),
            BatchSize::SmallInput)
    });
    g.bench_function("ttl", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.ttl(&keys[i]))
        })
    });
    g.bench_function("pttl", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.pttl(&keys[i]))
        })
    });
    g.bench_function("ttl_value_ms", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.ttl_value_ms(&keys[i]))
        })
    });
    g.bench_function("rename", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                store.set_string(&keys[i], VAL, 0);
                store.del("renamed:dst");
                i
            },
            |idx| black_box(store.rename(&keys[idx], "renamed:dst")),
            BatchSize::SmallInput)
    });
    g.bench_function("renamenx", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                store.set_string(&keys[i], VAL, 0);
                store.del("renamed:dst");
                i
            },
            |idx| black_box(store.renamenx(&keys[idx], "renamed:dst")),
            BatchSize::SmallInput)
    });
    g.bench_function("copy", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                store.del("copied:dst");
                i
            },
            |idx| black_box(store.copy(&keys[idx], "copied:dst", false)),
            BatchSize::SmallInput)
    });
    g.bench_function("randomkey", |b| b.iter(|| black_box(store.randomkey())));
    g.bench_function("keys_matching_prefix", |b| {
        b.iter(|| black_box(store.keys_matching("s:*")))
    });
    g.bench_function("scan_100", |b| {
        b.iter(|| {
            let (cursor, keys) = store.scan(0, None, 100);
            black_box((cursor, keys.len()))
        })
    });
    g.bench_function("scan_100_match", |b| {
        b.iter(|| {
            let (cursor, keys) = store.scan(0, Some("s:*"), 100);
            black_box((cursor, keys.len()))
        })
    });
    g.bench_function("cleanup_expired", |b| {
        b.iter(|| store.cleanup_expired())
    });
    g.bench_function("cleanup_expired_shard_0", |b| {
        b.iter(|| black_box(store.cleanup_expired_shard(0, 0, usize::MAX)))
    });
    g.bench_function("type_of", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.type_of(&keys[i]))
        })
    });
    g.bench_function("dbsize", |b| b.iter(|| black_box(store.dbsize())));
    g.bench_function("info", |b| b.iter(|| black_box(store.info())));
    g.bench_function("begin_write_ticket", |b| {
        b.iter(|| {
            let t = store.begin_write(0);
            black_box(&t);
        })
    });
    g.finish();
}

fn bench_bitmap_hll(c: &mut Criterion) {
    let store = new_store();
    // bitmaps
    let bkeys: Vec<String> = (0..64).map(|i| format!("b:{i:02}")).collect();
    for k in &bkeys {
        for bit in 0..8192usize {
            if bit % 3 != 0 {
                let _ = store.setbit(k, bit as u64, true);
            }
        }
    }
    // HLLs
    let hkeys: Vec<String> = (0..64).map(|i| format!("p:{i:02}")).collect();
    for k in &hkeys {
        let elems: Vec<String> = (0..10_000).map(|e| format!("elem{e:06}")).collect();
        let elems: Vec<&str> = elems.iter().map(|s| s.as_str()).collect();
        let _ = store.pfadd(k, &elems);
    }

    let mut g = group!(c, "store_bitmap_hll");
    let mask = bkeys.len() - 1;
    let mut i = 0usize;
    let mut bit = 0usize;

    g.throughput(Throughput::Elements(1));
    g.bench_function("setbit", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            bit = (bit + 1) & 8191;
            black_box(store.setbit(&bkeys[i], bit as u64, true))
        })
    });
    g.bench_function("getbit", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            bit = (bit + 1) & 8191;
            black_box(store.getbit(&bkeys[i], bit as u64))
        })
    });
    g.bench_function("bitcount_full", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.bitcount(&bkeys[i], 0, -1, false))
        })
    });
    g.bench_function("bitcount_range_byte", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.bitcount(&bkeys[i], 0, 255, false))
        })
    });
    g.bench_function("bitcount_range_bit", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.bitcount(&bkeys[i], 0, 255, true))
        })
    });
    g.bench_function("bitpos_0", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.bitpos(&bkeys[i], 0, 0, -1, false, false))
        })
    });
    g.bench_function("bitop_and", |b| {
        b.iter_batched(
            || { store.del("tmp:bdst"); },
            |_| black_box(store.bitop(BitOp::And, "tmp:bdst", &["b:00", "b:01"])),
            BatchSize::SmallInput)
    });
    g.bench_function("bitop_or", |b| {
        b.iter_batched(
            || { store.del("tmp:bdst"); },
            |_| black_box(store.bitop(BitOp::Or, "tmp:bdst", &["b:00", "b:01"])),
            BatchSize::SmallInput)
    });
    g.bench_function("pfadd_1", |b| {
        b.iter(|| {
            i = (i + 7919) & hkeys.len() - 1;
            black_box(store.pfadd(&hkeys[i], &["bench-elem"]))
        })
    });
    g.bench_function("pfcount_1", |b| {
        b.iter(|| {
            i = (i + 7919) & hkeys.len() - 1;
            black_box(store.pfcount(&[&hkeys[i]]))
        })
    });
    g.bench_function("pfcount_4", |b| {
        b.iter(|| black_box(store.pfcount(&["p:00", "p:01", "p:02", "p:03"])))
    });
    g.bench_function("pfmerge", |b| {
        b.iter_batched(
            || { store.del("tmp:pfdst"); },
            |_| black_box(store.pfmerge("tmp:pfdst", &["p:00", "p:01"])),
            BatchSize::SmallInput)
    });
    // direct HllData kernels
    let mut h1 = HllData::new();
    let mut h2 = HllData::new();
    for e in 0..10_000u64 {
        h1.add(format!("a{e}").as_bytes());
        h2.add(format!("b{e}").as_bytes());
    }
    g.bench_function("hll_data_add_1k", |b| {
        b.iter(|| {
            let mut h = h1.clone();
            for e in 0..1000u64 {
                black_box(h.add(format!("z{e}").as_bytes()));
            }
            black_box(h.count())
        })
    });
    g.bench_function("hll_data_count", |b| b.iter(|| black_box(h1.count())));
    g.bench_function("hll_data_merge", |b| {
        b.iter(|| {
            let mut h = h1.clone();
            h.merge(&h2);
            black_box(h.count())
        })
    });
    g.finish();
}

fn bench_geo_json(c: &mut Criterion) {
    let store = new_store();
    let gkeys = fill_geo(&store);
    let gmask = gkeys.len() - 1;
    let jkeys = fill_json(&store);
    let jmask = jkeys.len() - 1;
    let doc = json_doc();
    let mut g = group!(c, "store_geo_json");
    let mut out = Vec::with_capacity(8192);
    let mut gi = 0usize;
    let mut ji = 0usize;
    let members: Vec<String> = (0..G_MEMBERS).map(|m| format!("m{m:06}")).collect();
    let members: Vec<&str> = members.iter().map(|s| s.as_str()).collect();

    // geo
    g.bench_function("geoadd_update", |b| {
        b.iter(|| {
            gi = (gi + 7919) & gmask;
            black_box(store.geoadd(&gkeys[gi], &[(13.4, 52.4, "m000000")], false, false, false))
        })
    });
    g.bench_function("geoadd_256", |b| {
        b.iter(|| {
            gi = (gi + 7919) & gmask;
            let items: Vec<(f64, f64, &str)> = members
                .iter()
                .enumerate()
                .map(|(m, s)| (13.0 + m as f64 * 0.001, 52.0 + m as f64 * 0.001, *s))
                .collect();
            black_box(store.geoadd(&gkeys[gi], &items, false, false, false))
        })
    });
    g.bench_function("geopos_1", |b| {
        b.iter(|| {
            gi = (gi + 7919) & gmask;
            black_box(store.geopos(&gkeys[gi], &["m000000"]))
        })
    });
    g.bench_function("geodist", |b| {
        b.iter(|| {
            gi = (gi + 7919) & gmask;
            black_box(store.geodist(&gkeys[gi], "m000000", "m000010", GeoUnit::Km))
        })
    });
    g.bench_function("geohash_1", |b| {
        b.iter(|| {
            gi = (gi + 7919) & gmask;
            black_box(store.geohash(&gkeys[gi], &["m000000"]))
        })
    });
    g.bench_function("geosearch_radius_asc_10", |b| {
        b.iter(|| {
            gi = (gi + 7919) & gmask;
            let q = GeoSearchQuery {
                center: GeoCenter::LonLat(13.0, 52.0),
                shape: GeoShape::Radius(50.0, GeoUnit::Km),
                asc: true,
                count: 10,
            };
            black_box(store.geosearch(&gkeys[gi], q))
        })
    });
    g.bench_function("geosearch_member_10", |b| {
        b.iter(|| {
            gi = (gi + 7919) & gmask;
            let q = GeoSearchQuery {
                center: GeoCenter::Member("m000000".to_owned()),
                shape: GeoShape::Radius(50.0, GeoUnit::Km),
                asc: true,
                count: 10,
            };
            black_box(store.geosearch(&gkeys[gi], q))
        })
    });
    g.bench_function("geosearchstore", |b| {
        b.iter_batched(
            || { store.del("tmp:gdst"); },
            |_| {
                let q = GeoSearchQuery {
                    center: GeoCenter::LonLat(13.0, 52.0),
                    shape: GeoShape::Radius(50.0, GeoUnit::Km),
                    asc: true,
                    count: 10,
                };
                black_box(store.geosearchstore("tmp:gdst", "g:000000", q, false))
            },
            BatchSize::SmallInput)
    });

    // json
    g.bench_function("json_set_root", |b| {
        b.iter(|| {
            ji = (ji + 7919) & jmask;
            black_box(store.json_set(&jkeys[ji], "$", &doc, false, false))
        })
    });
    g.bench_function("json_get_root", |b| {
        b.iter(|| {
            ji = (ji + 7919) & jmask;
            black_box(store.json_get(&jkeys[ji], &["$"]))
        })
    });
    g.bench_function("json_get_to_buf_path", |b| {
        b.iter(|| {
            ji = (ji + 7919) & jmask;
            out.clear();
            black_box(store.json_get_to_buf(&jkeys[ji], &["$.user"], &mut out))
        })
    });
    g.bench_function("json_type", |b| {
        b.iter(|| {
            ji = (ji + 7919) & jmask;
            black_box(store.json_type(&jkeys[ji], "$.user"))
        })
    });
    g.bench_function("json_strlen", |b| {
        b.iter(|| {
            ji = (ji + 7919) & jmask;
            black_box(store.json_strlen(&jkeys[ji], "$.user.name"))
        })
    });
    g.bench_function("json_arrlen", |b| {
        b.iter(|| {
            ji = (ji + 7919) & jmask;
            black_box(store.json_arrlen(&jkeys[ji], "$.scores"))
        })
    });
    g.bench_function("json_objkeys", |b| {
        b.iter(|| {
            ji = (ji + 7919) & jmask;
            black_box(store.json_objkeys(&jkeys[ji], "$.user"))
        })
    });
    g.bench_function("json_objlen", |b| {
        b.iter(|| {
            ji = (ji + 7919) & jmask;
            black_box(store.json_objlen(&jkeys[ji], "$.user"))
        })
    });
    g.bench_function("json_numincrby", |b| {
        b.iter(|| {
            ji = (ji + 7919) & jmask;
            black_box(store.json_numincrby(&jkeys[ji], "$.user.age", 1.0))
        })
    });
    g.bench_function("json_arrappend", |b| {
        b.iter_batched(
            || {
                ji = (ji + 7919) & jmask;
                let _ = store.json_set(&jkeys[ji], "$", &doc, false, false);
                ji
            },
            |idx| black_box(store.json_arrappend(&jkeys[idx], "$.tags", &["delta"])),
            BatchSize::SmallInput)
    });
    g.bench_function("json_arrindex", |b| {
        b.iter(|| {
            ji = (ji + 7919) & jmask;
            black_box(store.json_arrindex(&jkeys[ji], "$.tags", "beta", 0, -1))
        })
    });
    g.bench_function("json_arrpop", |b| {
        b.iter_batched(
            || {
                ji = (ji + 7919) & jmask;
                let _ = store.json_set(&jkeys[ji], "$", &doc, false, false);
                ji
            },
            |idx| black_box(store.json_arrpop(&jkeys[idx], "$.tags", -1)),
            BatchSize::SmallInput)
    });
    g.bench_function("json_toggle", |b| {
        b.iter_batched(
            || {
                ji = (ji + 7919) & jmask;
                let _ = store.json_set(&jkeys[ji], "$", &doc, false, false);
                ji
            },
            |idx| black_box(store.json_toggle(&jkeys[idx], "$.user.active")),
            BatchSize::SmallInput)
    });
    g.bench_function("json_clear", |b| {
        b.iter_batched(
            || {
                ji = (ji + 7919) & jmask;
                let _ = store.json_set(&jkeys[ji], "$", &doc, false, false);
                ji
            },
            |idx| black_box(store.json_clear(&jkeys[idx], "$.scores")),
            BatchSize::SmallInput)
    });
    g.bench_function("json_del_path", |b| {
        b.iter_batched(
            || {
                ji = (ji + 7919) & jmask;
                let _ = store.json_set(&jkeys[ji], "$", &doc, false, false);
                ji
            },
            |idx| black_box(store.json_del(&jkeys[idx], "$.nested")),
            BatchSize::SmallInput)
    });
    g.finish();
}

fn bench_stream_ops(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_streams(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "store_stream");
    let mut i = 0usize;
    let fields = [("f0", VAL), ("f1", VAL)];

    g.throughput(Throughput::Elements(1));
    g.bench_function("xadd_auto", |b| {
        b.iter_batched(
            || { store.del("tmp:stream"); },
            |_| black_box(store.xadd("tmp:stream", "*", &fields, None, false)),
            BatchSize::SmallInput)
    });
    g.bench_function("xadd_explicit_id", |b| {
        b.iter_batched(
            || { store.del("tmp:stream2"); },
            |_| black_box(store.xadd_id("tmp:stream2", "2-1", &fields, None, false)),
            BatchSize::SmallInput)
    });
    g.bench_function("xadd_trim_maxlen", |b| {
        b.iter(|| {
            let t = Trim {
                by: TrimBy::MaxLen(1000),
                approx: true,
                limit: 100,
            };
            black_box(store.xadd("tmp:trim", "*", &fields, Some(t), false))
        })
    });
    g.bench_function("xadd_batch_100", |b| {
        b.iter_batched(
            || { store.del("tmp:batch"); },
            |_| {
                black_box(store.xadd_batch("tmp:batch", 100, |s, n| {
                    s.append(
                        fyro_db::storage::stream::StreamId::new(1, (n + 1) as u64),
                        &fields,
                    );
                    Ok(())
                }))
            },
            BatchSize::SmallInput)
    });
    g.bench_function("xlen", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.xlen(&keys[i]))
        })
    });
    g.bench_function("xrange_100", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.xrange(&keys[i], "-", "+", 100))
        })
    });
    g.bench_function("xrevrange_100", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            black_box(store.xrevrange(&keys[i], "+", "-", 100))
        })
    });
    g.bench_function("xread_after_100", |b| {
        b.iter(|| {
            black_box(store.xread_after(
                "x:00",
                fyro_db::storage::stream::StreamId::MIN,
                100,
            ))
        })
    });
    g.bench_function("xtrim_maxlen", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            let t = Trim {
                by: TrimBy::MaxLen(100_000),
                approx: false,
                limit: 0,
            };
            black_box(store.xtrim(&keys[i], t))
        })
    });
    g.bench_function("xdel_1", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                let _ = store.xadd_id(&keys[i], "99-99", &fields, None, false);
                i
            },
            |idx| black_box(store.xdel(&keys[idx], &["99-99"])),
            BatchSize::SmallInput)
    });
    g.bench_function("xgroup_create", |b| {
        b.iter_batched(
            || {
                let _ = store.xgroup_destroy("x:00", "tmp:grp");
            },
            |_| black_box(store.xgroup_create("x:00", "tmp:grp", "0-0", false)),
            BatchSize::SmallInput)
    });
    g.bench_function("xgroup_setid", |b| {
        b.iter(|| {
            black_box(store.xgroup_setid("x:00", "g1", "0-0"))
        })
    });
    g.bench_function("xreadgroup_new_100", |b| {
        b.iter_batched(
            || {
                let _ = store.xgroup_setid("x:00", "g1", "0-0");
            },
            |_| {
                black_box(store.xreadgroup("x:00", "g1", "c1", None, 100, false))
            },
            BatchSize::SmallInput)
    });
    g.bench_function("xack_100", |b| {
        b.iter_batched(
            || {
                let _ = store.xgroup_setid("x:00", "g1", "0-0");
                let _ = store.xreadgroup("x:00", "g1", "c1", None, 100, false);
            },
            |_| {
                let ids: Vec<String> = (1..=100).map(|n| format!("1-{n}")).collect();
                let ids: Vec<&str> = ids.iter().map(|s| s.as_str()).collect();
                black_box(store.xack("x:00", "g1", &ids))
            },
            BatchSize::SmallInput)
    });
    g.bench_function("xautoclaim_100", |b| {
        b.iter_batched(
            || {
                let _ = store.xgroup_setid("x:00", "g1", "0-0");
                let _ = store.xreadgroup("x:00", "g1", "c1", None, 100, false);
            },
            |_| {
                black_box(store.xautoclaim(
                    "x:00",
                    "g1",
                    "c2",
                    0,
                    fyro_db::storage::stream::StreamId::MIN,
                    100,
                    false,
                ))
            },
            BatchSize::SmallInput)
    });
    g.bench_function("xpending_summary", |b| {
        b.iter_batched(
            || {
                let _ = store.xgroup_setid("x:00", "g1", "0-0");
                let _ = store.xreadgroup("x:00", "g1", "c1", None, 100, false);
            },
            |_| black_box(store.xpending_summary("x:00", "g1")),
            BatchSize::SmallInput)
    });
    g.bench_function("xinfo_stream", |b| {
        b.iter(|| black_box(store.xinfo_stream("x:00")))
    });
    g.bench_function("xinfo_groups", |b| {
        b.iter(|| black_box(store.xinfo_groups("x:00")))
    });
    g.finish();
}

criterion_group!(
    benches,
    bench_string_ops,
    bench_hash_ops,
    bench_list_ops,
    bench_set_ops,
    bench_zset_ops,
    bench_keys_ttl,
    bench_bitmap_hll,
    bench_geo_json,
    bench_stream_ops
);
criterion_main!(benches);
