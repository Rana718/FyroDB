//! End-to-end command benchmarks: every command dispatches through
//! `commands::execute` exactly as the worker would, so each datapoint
//! includes dispatch + arg parsing + storage + RESP encoding.
//! Run with: cargo bench --bench commands

use criterion::{BatchSize, Criterion, criterion_group, criterion_main};
use fyro_db::commands;
use fyro_db::storage::store::Store;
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
const B_KEYS: usize = 64;
const B_BITS: usize = 8_192;
const HLL_KEYS: usize = 64;
const HLL_ELEMS: usize = 10_000;
const J_KEYS: usize = 1_000;
const G_KEYS: usize = 1_000;
const G_MEMBERS: usize = 256;
const X_KEYS: usize = 64;
const X_ENTRIES: usize = 2_000;
const FT_DOCS: usize = 1_000;

fn new_store() -> Arc<Store> {
    Arc::new(Store::with_config(8, 500_000))
}

fn run(store: &Arc<Store>, out: &mut Vec<u8>, parts: &[&str]) -> u8 {
    out.clear();
    commands::execute(parts, store, out);
    0
}

macro_rules! group {
    ($c:expr, $name:expr) => {{
        let mut g = $c.benchmark_group($name);
        g.measurement_time(Duration::from_secs(2));
        g.warm_up_time(Duration::from_millis(500));
        g.sample_size(30);
        g
    }};
}

/// Warn once on stderr if a risky command's args produce an error reply, so
/// a typo in bench args doesn't silently benchmark an error path.
fn sanity(store: &Arc<Store>) {
    use std::sync::Once;
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let mut out = Vec::new();
        let cases: &[&[&str]] = &[
            &["FT.INFO", "ftidx"],
            &["FT.SEARCH", "ftidx", "*", "LIMIT", "0", "5", "NOCONTENT"],
            &["FT.AGGREGATE", "ftidx", "*"],
            &["GEOSEARCH", "g:000000", "FROMLONLAT", "13.0", "52.0", "BYRADIUS", "50", "km", "ASC", "COUNT", "10"],
            &["BITFIELD", "b:00", "GET", "u8", "0"],
            &["OBJECT", "ENCODING", "s:000000"],
        ];
        for parts in cases {
            run(store, &mut out, parts);
            if out.first() == Some(&b'-') {
                eprintln!(
                    "SANITY WARN: {:?} -> {}",
                    parts,
                    String::from_utf8_lossy(&out).trim()
                );
            }
        }
    });
}

// ---------- state builders (all through the same execute path) ----------

fn fill_strings(store: &Arc<Store>) -> Vec<String> {
    let mut out = Vec::new();
    let keys: Vec<String> = (0..STR_KEYS).map(|i| format!("s:{i:06}")).collect();
    for k in &keys {
        run(store, &mut out, &["SET", k, VAL]);
    }
    keys
}

fn fill_hashes(store: &Arc<Store>) -> Vec<String> {
    let mut out = Vec::new();
    let fields: Vec<String> = (0..H_FIELDS).map(|f| format!("f{f}")).collect();
    let elems: Vec<&str> = fields.iter().map(|s| s.as_str()).collect();
    let keys: Vec<String> = (0..H_KEYS).map(|i| format!("h:{i:06}")).collect();
    for k in &keys {
        let mut parts: Vec<&str> = Vec::with_capacity(2 + 2 * H_FIELDS);
        parts.push("HMSET");
        parts.push(k);
        for e in &elems {
            parts.push(e);
            parts.push(VAL);
        }
        run(store, &mut out, &parts);
    }
    keys
}

fn fill_lists(store: &Arc<Store>) -> Vec<String> {
    let mut out = Vec::new();
    let elems: Vec<String> = (0..L_LEN).map(|e| format!("e{e:06}")).collect();
    let elems: Vec<&str> = elems.iter().map(|s| s.as_str()).collect();
    let keys: Vec<String> = (0..L_KEYS).map(|i| format!("l:{i:06}")).collect();
    for k in &keys {
        let mut parts: Vec<&str> = Vec::with_capacity(1 + L_LEN);
        parts.push("RPUSH");
        parts.push(k);
        parts.extend_from_slice(&elems);
        run(store, &mut out, &parts);
    }
    keys
}

fn fill_sets(store: &Arc<Store>) -> Vec<String> {
    let mut out = Vec::new();
    let members: Vec<String> = (0..S_MEMBERS).map(|m| format!("m{m:06}")).collect();
    let members: Vec<&str> = members.iter().map(|s| s.as_str()).collect();
    let keys: Vec<String> = (0..S_KEYS).map(|i| format!("s:{i:06}")).collect();
    for k in &keys {
        let mut parts: Vec<&str> = Vec::with_capacity(1 + S_MEMBERS);
        parts.push("SADD");
        parts.push(k);
        parts.extend_from_slice(&members);
        run(store, &mut out, &parts);
    }
    keys
}

fn fill_zsets(store: &Arc<Store>) -> Vec<String> {
    let mut out = Vec::new();
    let scores: Vec<String> = (0..Z_MEMBERS).map(|m| format!("{m}")).collect();
    let members: Vec<String> = (0..Z_MEMBERS).map(|m| format!("m{m:06}")).collect();
    let keys: Vec<String> = (0..Z_KEYS).map(|i| format!("z:{i:06}")).collect();
    for k in &keys {
        let mut parts: Vec<&str> = Vec::with_capacity(1 + 2 * Z_MEMBERS);
        parts.push("ZADD");
        parts.push(k);
        for m in 0..Z_MEMBERS {
            parts.push(&scores[m]);
            parts.push(&members[m]);
        }
        run(store, &mut out, &parts);
    }
    keys
}

fn fill_bitmaps(store: &Arc<Store>) -> Vec<String> {
    let mut out = Vec::new();
    let bits: Vec<String> = (0..B_BITS).map(|b| b.to_string()).collect();
    let keys: Vec<String> = (0..B_KEYS).map(|i| format!("b:{i:02}")).collect();
    for k in &keys {
        for bit in 0..B_BITS {
            if bit % 3 != 0 {
                run(store, &mut out, &["SETBIT", k, &bits[bit], "1"]);
            }
        }
    }
    keys
}

fn fill_hlls(store: &Arc<Store>) -> Vec<String> {
    let mut out = Vec::new();
    let elems: Vec<String> = (0..HLL_ELEMS).map(|e| format!("elem{e:06}")).collect();
    let elems: Vec<&str> = elems.iter().map(|s| s.as_str()).collect();
    let keys: Vec<String> = (0..HLL_KEYS).map(|i| format!("p:{i:02}")).collect();
    for k in &keys {
        let mut parts: Vec<&str> = Vec::with_capacity(1 + HLL_ELEMS);
        parts.push("PFADD");
        parts.push(k);
        parts.extend_from_slice(&elems);
        run(store, &mut out, &parts);
    }
    keys
}

fn json_doc() -> String {
    r#"{"user":{"name":"alice","age":30,"active":true},"tags":["alpha","beta","gamma"],"scores":[10,20,30,40],"nested":{"deep":{"x":1,"y":2}}}"#.to_owned()
}

fn fill_json(store: &Arc<Store>) -> Vec<String> {
    let mut out = Vec::new();
    let doc = json_doc();
    let doc = Box::leak(doc.into_boxed_str());
    let keys: Vec<String> = (0..J_KEYS).map(|i| format!("j:{i:06}")).collect();
    for k in &keys {
        run(store, &mut out, &["JSON.SET", k, "$", doc]);
    }
    keys
}

fn fill_geo(store: &Arc<Store>) -> Vec<String> {
    let mut out = Vec::new();
    let lons: Vec<String> = (0..G_MEMBERS)
        .map(|m| format!("{:.4}", 13.0 + m as f64 * 0.001))
        .collect();
    let lats: Vec<String> = (0..G_MEMBERS)
        .map(|m| format!("{:.4}", 52.0 + m as f64 * 0.001))
        .collect();
    let members: Vec<String> = (0..G_MEMBERS).map(|m| format!("m{m:06}")).collect();
    let keys: Vec<String> = (0..G_KEYS).map(|i| format!("g:{i:06}")).collect();
    for k in &keys {
        let mut parts: Vec<&str> = Vec::with_capacity(1 + 3 * G_MEMBERS);
        parts.push("GEOADD");
        parts.push(k);
        for m in 0..G_MEMBERS {
            parts.push(&lons[m]);
            parts.push(&lats[m]);
            parts.push(&members[m]);
        }
        run(store, &mut out, &parts);
    }
    keys
}

fn fill_streams(store: &Arc<Store>) -> Vec<String> {
    let mut out = Vec::new();
    let keys: Vec<String> = (0..X_KEYS).map(|i| format!("x:{i:02}")).collect();
    for k in &keys {
        for e in 1..=X_ENTRIES {
            run(store, &mut out, &["XADD", k, &format!("1-{e}"), "f0", VAL]);
        }
        run(store, &mut out, &["XGROUP", "CREATE", k, "g1", "0-0"]);
    }
    keys
}

fn fill_ft(store: &Arc<Store>) {
    let mut out = Vec::new();
    run(
        store,
        &mut out,
        &[
            "FT.CREATE",
            "ftidx",
            "ON",
            "HASH",
            "PREFIX",
            "1",
            "d:",
            "SCHEMA",
            "cat",
            "TAG",
            "body",
            "TEXT",
            "views",
            "NUMERIC",
        ],
    );
    for i in 0..FT_DOCS {
        run(
            store,
            &mut out,
            &[
                "HSET",
                &format!("d:{i:06}"),
                "cat",
                &format!("t{}", i % 8),
                "body",
                &format!("doc about topic {} with words", i % 16),
                "views",
                &format!("{}", i * 7),
            ],
        );
    }
}

// ---------- groups ----------

fn bench_connection(c: &mut Criterion) {
    let store = new_store();
    fill_strings(&store);
    let mut g = group!(c, "cmd_connection");
    let mut out = Vec::with_capacity(4096);
    let echo = "some-echo-payload-32-bytes-long!!";
    g.bench_function("ping", |b| {
        b.iter(|| run(&store, &mut out, &["PING"]))
    });
    g.bench_function("echo_32b", |b| {
        b.iter(|| run(&store, &mut out, &["ECHO", echo]))
    });
    g.bench_function("time", |b| b.iter(|| run(&store, &mut out, &["TIME"])));
    g.bench_function("hello", |b| b.iter(|| run(&store, &mut out, &["HELLO", "2"])));
    g.bench_function("select", |b| {
        b.iter(|| run(&store, &mut out, &["SELECT", "0"]))
    });
    g.bench_function("reset", |b| b.iter(|| run(&store, &mut out, &["RESET"])));
    g.bench_function("auth_no_acl", |b| {
        b.iter(|| run(&store, &mut out, &["AUTH", "u", "p"]))
    });
    g.bench_function("dbsize", |b| {
        b.iter(|| run(&store, &mut out, &["DBSIZE"]))
    });
    g.bench_function("type_hit", |b| {
        b.iter(|| run(&store, &mut out, &["TYPE", "s:000000"]))
    });
    g.bench_function("type_miss", |b| {
        b.iter(|| run(&store, &mut out, &["TYPE", "nope"]))
    });
    g.bench_function("command_count", |b| {
        b.iter(|| run(&store, &mut out, &["COMMAND", "COUNT"]))
    });
    g.bench_function("info", |b| b.iter(|| run(&store, &mut out, &["INFO"])));
    g.bench_function("object_encoding", |b| {
        b.iter(|| run(&store, &mut out, &["OBJECT", "ENCODING", "s:000000"]))
    });
    g.finish();
}

fn bench_string_cmds(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_strings(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "cmd_string");
    let mut out = Vec::with_capacity(4096);
    let mut scratch = Vec::with_capacity(4096);
    let mut i = 0usize;

    g.bench_function("get_hit", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["GET", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("get_miss", |b| {
        b.iter(|| run(&store, &mut out, &["GET", "missing:key"]))
    });
    g.bench_function("set_overwrite", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["SET", &keys[i], "fedcba9876543210"]);
            black_box(&out);
        })
    });
    g.bench_function("set_nx_fail", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["SET", &keys[i], "x", "NX"]);
            black_box(&out);
        })
    });
    g.bench_function("set_xx_hit", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["SET", &keys[i], "x", "XX"]);
            black_box(&out);
        })
    });
    g.bench_function("set_ex", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["SET", &keys[i], "x", "EX", "3600"]);
            black_box(&out);
        })
    });
    g.bench_function("set_px", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["SET", &keys[i], "x", "PX", "60000"]);
            black_box(&out);
        })
    });
    g.bench_function("set_get_flag", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["SET", &keys[i], "x", "GET"]);
            black_box(&out);
        })
    });
    g.bench_function("setnx_fresh", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "fresh:snx"]),
            |_| run(&store, &mut out, &["SETNX", "fresh:snx", VAL]),
            BatchSize::SmallInput)
    });
    g.bench_function("setex", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["SETEX", &keys[i], "3600", VAL]);
            black_box(&out);
        })
    });
    g.bench_function("psetex", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["PSETEX", &keys[i], "60000", VAL]);
            black_box(&out);
        })
    });
    g.bench_function("getdel", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["SET", &keys[i], VAL]);
                i
            },
            |idx| run(&store, &mut out, &["GETDEL", &keys[idx]]),
            BatchSize::SmallInput)
    });
    g.bench_function("getset", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["GETSET", &keys[i], "next-value"]);
            black_box(&out);
        })
    });
    g.bench_function("getex", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["GETEX", &keys[i], "EX", "3600"]);
            black_box(&out);
        })
    });
    let mget_keys: Vec<String> = (0..10)
        .map(|k| keys[(k * 997) & mask].clone())
        .collect();
    g.bench_function("mget_10", |b| {
        b.iter(|| {
            let mut parts: Vec<&str> = vec!["MGET"];
            parts.extend(mget_keys.iter().map(|s| s.as_str()));
            run(&store, &mut out, &parts);
            black_box(&out);
        })
    });
    let mset_variants: Vec<Vec<String>> = (0..8)
        .map(|v| {
            let mut vs = vec!["MSET".to_owned()];
            for k in 0..10 {
                vs.push(format!("m:{v}:{k}"));
                vs.push(VAL.to_owned());
            }
            vs
        })
        .collect();
    g.bench_function("mset_10", |b| {
        b.iter(|| {
            let v = (i + 1) & 7;
            i = v;
            let parts: Vec<&str> = mset_variants[v].iter().map(|s| s.as_str()).collect();
            run(&store, &mut out, &parts);
            black_box(&out);
        })
    });
    g.bench_function("incr", |b| {
        b.iter(|| {
            run(&store, &mut out, &["INCR", "counter:shared"]);
            black_box(&out);
        })
    });
    g.bench_function("decr", |b| {
        b.iter(|| {
            run(&store, &mut out, &["DECR", "counter:shared"]);
            black_box(&out);
        })
    });
    g.bench_function("incrby_10", |b| {
        b.iter(|| {
            run(&store, &mut out, &["INCRBY", "counter:shared", "10"]);
            black_box(&out);
        })
    });
    g.bench_function("incrbyfloat", |b| {
        b.iter(|| {
            run(&store, &mut out, &["INCRBYFLOAT", "counter:float", "0.1"]);
            black_box(&out);
        })
    });
    g.bench_function("append", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["SET", "str:append", VAL]),
            |_| run(&store, &mut out, &["APPEND", "str:append", VAL]),
            BatchSize::SmallInput)
    });
    g.bench_function("strlen", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["STRLEN", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("getrange", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["GETRANGE", &keys[i], "0", "7"]);
            black_box(&out);
        })
    });
    g.bench_function("substr", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["SUBSTR", &keys[i], "0", "7"]);
            black_box(&out);
        })
    });
    g.bench_function("setrange", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["SET", "str:setrange", VAL]),
            |_| run(&store, &mut out, &["SETRANGE", "str:setrange", "4", "XY"]),
            BatchSize::SmallInput)
    });
    g.bench_function("lcs", |b| {
        b.iter(|| {
            run(&store, &mut out, &["LCS", "s:000000", "s:000001"]);
            black_box(&out);
        })
    });
    g.finish();
}

fn bench_keys_cmds(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_strings(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "cmd_keys");
    let mut out = Vec::with_capacity(4096);
    let mut scratch = Vec::with_capacity(4096);
    let mut i = 0usize;

    g.bench_function("del_1", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["SET", &keys[i], VAL]);
                i
            },
            |idx| run(&store, &mut out, &["DEL", &keys[idx]]),
            BatchSize::SmallInput)
    });
    g.bench_function("unlink_1", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["SET", &keys[i], VAL]);
                i
            },
            |idx| run(&store, &mut out, &["UNLINK", &keys[idx]]),
            BatchSize::SmallInput)
    });
    g.bench_function("del_10", |b| {
        b.iter_batched(
            || {
                let mut idxs = Vec::with_capacity(10);
                let mut parts: Vec<&str> = vec!["SET"];
                for _ in 0..10 {
                    i = (i + 7919) & mask;
                    idxs.push(i);
                    parts.push(&keys[i]);
                    parts.push(VAL);
                }
                run(&store, &mut scratch, &parts);
                idxs
            },
            |idxs| {
                let mut parts: Vec<&str> = vec!["DEL"];
                parts.extend(idxs.iter().map(|&ix| keys[ix].as_str()));
                run(&store, &mut out, &parts);
            },
            BatchSize::SmallInput)
    });
    g.bench_function("exists_1", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["EXISTS", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("exists_5", |b| {
        b.iter(|| {
            let mut parts: Vec<&str> = vec!["EXISTS"];
            for _ in 0..5 {
                i = (i + 7919) & mask;
                parts.push(&keys[i]);
            }
            run(&store, &mut out, &parts);
            black_box(&out);
        })
    });
    g.bench_function("ttl", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["TTL", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("pttl", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["PTTL", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("expire", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["EXPIRE", &keys[i], "3600"]);
            black_box(&out);
        })
    });
    g.bench_function("pexpire", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["PEXPIRE", &keys[i], "6000000"]);
            black_box(&out);
        })
    });
    g.bench_function("expireat", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["EXPIREAT", &keys[i], "4102444800"]);
            black_box(&out);
        })
    });
    g.bench_function("expiretime", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["EXPIRETIME", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("persist", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["SETEX", &keys[i], "3600", VAL]);
                i
            },
            |idx| run(&store, &mut out, &["PERSIST", &keys[idx]]),
            BatchSize::SmallInput)
    });
    g.bench_function("rename", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["SET", &keys[i], VAL]);
                run(&store, &mut scratch, &["DEL", "renamed:dst"]);
                i
            },
            |idx| run(&store, &mut out, &["RENAME", &keys[idx], "renamed:dst"]),
            BatchSize::SmallInput)
    });
    g.bench_function("renamenx", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["SET", &keys[i], VAL]);
                run(&store, &mut scratch, &["DEL", "renamed:dst"]);
                i
            },
            |idx| run(&store, &mut out, &["RENAMENX", &keys[idx], "renamed:dst"]),
            BatchSize::SmallInput)
    });
    g.bench_function("copy", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["DEL", "copied:dst"]);
                i
            },
            |idx| run(&store, &mut out, &["COPY", &keys[idx], "copied:dst"]),
            BatchSize::SmallInput)
    });
    g.bench_function("randomkey", |b| {
        b.iter(|| run(&store, &mut out, &["RANDOMKEY"]))
    });
    g.bench_function("keys_prefix_star", |b| {
        b.iter(|| run(&store, &mut out, &["KEYS", "*"]))
    });
    g.bench_function("keys_prefix_narrow", |b| {
        b.iter(|| run(&store, &mut out, &["KEYS", "s:*"]))
    });
    g.bench_function("scan_100", |b| {
        b.iter(|| run(&store, &mut out, &["SCAN", "0", "COUNT", "100"]))
    });
    g.bench_function("scan_match_100", |b| {
        b.iter(|| run(&store, &mut out, &["SCAN", "0", "COUNT", "100", "MATCH", "s:*"]))
    });
    g.bench_function("touch_1", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["TOUCH", &keys[i]]);
            black_box(&out);
        })
    });
    g.finish();
}

fn bench_hash_cmds(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_hashes(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "cmd_hash");
    let mut out = Vec::with_capacity(8192);
    let mut scratch = Vec::with_capacity(8192);
    let mut i = 0usize;
    let mut f = 0usize;
    let fields: Vec<String> = (0..8).map(|k| format!("hk{k}")).collect();

    g.bench_function("hset_overwrite", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["HSET", &keys[i], "f0", "new-value"]);
            black_box(&out);
        })
    });
    g.bench_function("hset_new_field", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["HDEL", &keys[i], "tmp:field"]);
                i
            },
            |idx| run(&store, &mut out, &["HSET", &keys[idx], "tmp:field", VAL]),
            BatchSize::SmallInput)
    });
    g.bench_function("hsetnx_new", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["HDEL", &keys[i], "tmp:field"]);
                i
            },
            |idx| run(&store, &mut out, &["HSETNX", &keys[idx], "tmp:field", VAL]),
            BatchSize::SmallInput)
    });
    g.bench_function("hsetnx_fail", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["HSETNX", &keys[i], "f0", VAL]);
            black_box(&out);
        })
    });
    g.bench_function("hget", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            f = (f + 1) & (H_FIELDS - 1);
            run(&store, &mut out, &["HGET", &keys[i], &format!("f{f}")]);
            black_box(&out);
        })
    });
    g.bench_function("hget_miss", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["HGET", &keys[i], "nope"]);
            black_box(&out);
        })
    });
    let hmget_fields: Vec<String> = (0..8).map(|k| format!("f{k}")).collect();
    g.bench_function("hmget_8", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            let mut parts: Vec<&str> = vec!["HMGET", &keys[i]];
            parts.extend(hmget_fields.iter().map(|s| s.as_str()));
            run(&store, &mut out, &parts);
            black_box(&out);
        })
    });
    g.bench_function("hmset_8", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            let mut parts: Vec<&str> = vec!["HMSET", &keys[i]];
            for fld in &fields {
                parts.push(fld);
                parts.push(VAL);
            }
            run(&store, &mut out, &parts);
            black_box(&out);
        })
    });
    g.bench_function("hgetall_64", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["HGETALL", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("hdel", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["HSET", &keys[i], "tmp:field", VAL]);
                i
            },
            |idx| run(&store, &mut out, &["HDEL", &keys[idx], "tmp:field"]),
            BatchSize::SmallInput)
    });
    g.bench_function("hexists", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["HEXISTS", &keys[i], "f0"]);
            black_box(&out);
        })
    });
    g.bench_function("hlen", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["HLEN", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("hkeys_64", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["HKEYS", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("hvals_64", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["HVALS", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("hincrby", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["HINCRBY", &keys[i], "ctr", "1"]);
            black_box(&out);
        })
    });
    g.bench_function("hincrbyfloat", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["HINCRBYFLOAT", &keys[i], "fctr", "0.1"]);
            black_box(&out);
        })
    });
    g.bench_function("hrandfield_1", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["HRANDFIELD", &keys[i], "1"]);
            black_box(&out);
        })
    });
    g.bench_function("hrandfield_8_withvalues", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["HRANDFIELD", &keys[i], "8", "WITHVALUES"]);
            black_box(&out);
        })
    });
    g.bench_function("hscan_100", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["HSCAN", &keys[i], "0", "COUNT", "100"]);
            black_box(&out);
        })
    });
    g.finish();
}

fn bench_list_cmds(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_lists(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "cmd_list");
    let mut out = Vec::with_capacity(8192);
    let mut scratch = Vec::with_capacity(8192);
    let mut i = 0usize;
    let push10: Vec<String> = (0..10).map(|k| format!("p{k:06}")).collect();
    let list_elems: Vec<String> = (0..L_LEN).map(|e| format!("e{e:06}")).collect();

    g.bench_function("lpush_1", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:list"]),
            |_| run(&store, &mut out, &["LPUSH", "tmp:list", VAL]),
            BatchSize::SmallInput)
    });
    g.bench_function("lpush_10", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:list"]),
            |_| {
                let mut parts: Vec<&str> = vec!["LPUSH", "tmp:list"];
                parts.extend(push10.iter().map(|s| s.as_str()));
                run(&store, &mut out, &parts);
            },
            BatchSize::SmallInput)
    });
    g.bench_function("rpush_1", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:list"]),
            |_| run(&store, &mut out, &["RPUSH", "tmp:list", VAL]),
            BatchSize::SmallInput)
    });
    g.bench_function("rpush_10", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:list"]),
            |_| {
                let mut parts: Vec<&str> = vec!["RPUSH", "tmp:list"];
                parts.extend(push10.iter().map(|s| s.as_str()));
                run(&store, &mut out, &parts);
            },
            BatchSize::SmallInput)
    });
    g.bench_function("lpop_1", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["RPUSH", "tmp:pop", VAL]),
            |_| run(&store, &mut out, &["LPOP", "tmp:pop"]),
            BatchSize::SmallInput)
    });
    g.bench_function("rpop_1", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["RPUSH", "tmp:pop", VAL]),
            |_| run(&store, &mut out, &["RPOP", "tmp:pop"]),
            BatchSize::SmallInput)
    });
    g.bench_function("llen_1000", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["LLEN", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("lindex_mid", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["LINDEX", &keys[i], "500"]);
            black_box(&out);
        })
    });
    g.bench_function("lset_mid", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["LSET", &keys[i], "500", "updated"]);
            black_box(&out);
        })
    });
    g.bench_function("lrange_100", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["LRANGE", &keys[i], "0", "99"]);
            black_box(&out);
        })
    });
    g.bench_function("lrange_all_1000", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["LRANGE", &keys[i], "0", "-1"]);
            black_box(&out);
        })
    });
    g.bench_function("ltrim_500", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["DEL", &keys[i]]);
                let mut parts: Vec<&str> = vec!["RPUSH", &keys[i]];
                for e in &list_elems {
                    parts.push(e);
                }
                run(&store, &mut scratch, &parts);
                i
            },
            |idx| run(&store, &mut out, &["LTRIM", &keys[idx], "0", "499"]),
            BatchSize::SmallInput)
    });
    g.bench_function("lrem_1", |b| {
        b.iter_batched(
            || {run(&store, &mut scratch, &["DEL", "tmp:rem"]);
                run(&store, &mut scratch, &["RPUSH", "tmp:rem", "a", "b", "c"]);
 0
 },
            |_| run(&store, &mut out, &["LREM", "tmp:rem", "1", "b"]),
            BatchSize::SmallInput)
    });
    g.bench_function("linsert", |b| {
        b.iter_batched(
            || {run(&store, &mut scratch, &["DEL", "tmp:ins"]);
                run(&store, &mut scratch, &["RPUSH", "tmp:ins", "a", "c"]);
 0
 },
            |_| {
                run(
                    &store,
                    &mut out,
                    &["LINSERT", "tmp:ins", "BEFORE", "c", "b"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("lpos", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["LPOS", &keys[i], "e000500"]);
            black_box(&out);
        })
    });
    g.bench_function("lmove", |b| {
        b.iter_batched(
            || {run(&store, &mut scratch, &["DEL", "tmp:mv1"]);
                run(&store, &mut scratch, &["DEL", "tmp:mv2"]);
                run(&store, &mut scratch, &["RPUSH", "tmp:mv1", VAL]);
 0
 },
            |_| {
                run(
                    &store,
                    &mut out,
                    &["LMOVE", "tmp:mv1", "tmp:mv2", "LEFT", "RIGHT"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("rpoplpush", |b| {
        b.iter_batched(
            || {run(&store, &mut scratch, &["DEL", "tmp:mv1"]);
                run(&store, &mut scratch, &["DEL", "tmp:mv2"]);
                run(&store, &mut scratch, &["RPUSH", "tmp:mv1", VAL]);
 0
 },
            |_| run(&store, &mut out, &["RPOPLPUSH", "tmp:mv1", "tmp:mv2"]),
            BatchSize::SmallInput)
    });
    g.finish();
}

fn bench_set_cmds(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_sets(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "cmd_set");
    let mut out = Vec::with_capacity(8192);
    let mut scratch = Vec::with_capacity(8192);
    let mut i = 0usize;
    let add10: Vec<String> = (0..10).map(|k| format!("n{k:06}")).collect();

    g.bench_function("sadd_1_new", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["SREM", &keys[i], "tmp:member"]);
                i
            },
            |idx| run(&store, &mut out, &["SADD", &keys[idx], "tmp:member"]),
            BatchSize::SmallInput)
    });
    g.bench_function("sadd_1_existing", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["SADD", &keys[i], "m000000"]);
            black_box(&out);
        })
    });
    g.bench_function("sadd_10", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                let mut parts: Vec<&str> = vec!["SREM", &keys[i]];
                parts.extend(add10.iter().map(|s| s.as_str()));
                run(&store, &mut scratch, &parts);
                i
            },
            |idx| {
                let mut parts: Vec<&str> = vec!["SADD", &keys[idx]];
                parts.extend(add10.iter().map(|s| s.as_str()));
                run(&store, &mut out, &parts);
            },
            BatchSize::SmallInput)
    });
    g.bench_function("srem_1", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["SADD", &keys[i], "tmp:member"]);
                i
            },
            |idx| run(&store, &mut out, &["SREM", &keys[idx], "tmp:member"]),
            BatchSize::SmallInput)
    });
    g.bench_function("sismember", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["SISMEMBER", &keys[i], "m000000"]);
            black_box(&out);
        })
    });
    let smis: Vec<String> = (0..8).map(|k| format!("m{k:06}")).collect();
    g.bench_function("smismember_8", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            let mut parts: Vec<&str> = vec!["SMISMEMBER", &keys[i]];
            parts.extend(smis.iter().map(|s| s.as_str()));
            run(&store, &mut out, &parts);
            black_box(&out);
        })
    });
    g.bench_function("smembers_256", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["SMEMBERS", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("scard", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["SCARD", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("spop_1", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["SADD", &keys[i], "tmp:member"]);
                i
            },
            |idx| run(&store, &mut out, &["SPOP", &keys[idx]]),
            BatchSize::SmallInput)
    });
    g.bench_function("srandmember_5", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["SRANDMEMBER", &keys[i], "5"]);
            black_box(&out);
        })
    });
    g.bench_function("smove", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["SADD", &keys[i], "tmp:member"]);
                run(&store, &mut scratch, &["SREM", "tmp:dst", "tmp:member"]);
                i
            },
            |idx| {
                run(
                    &store,
                    &mut out,
                    &["SMOVE", &keys[idx], "tmp:dst", "tmp:member"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("sunion_256", |b| {
        b.iter(|| run(&store, &mut out, &["SUNION", "s:000000", "s:000001"]))
    });
    g.bench_function("sinter_256", |b| {
        b.iter(|| run(&store, &mut out, &["SINTER", "s:000000", "s:000001"]))
    });
    g.bench_function("sdiff_256", |b| {
        b.iter(|| run(&store, &mut out, &["SDIFF", "s:000000", "s:000001"]))
    });
    g.bench_function("sunionstore", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:udst"]),
            |_| {
                run(
                    &store,
                    &mut out,
                    &["SUNIONSTORE", "tmp:udst", "s:000000", "s:000001"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("sinterstore", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:idst"]),
            |_| {
                run(
                    &store,
                    &mut out,
                    &["SINTERSTORE", "tmp:idst", "s:000000", "s:000001"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("sdiffstore", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:ddst"]),
            |_| {
                run(
                    &store,
                    &mut out,
                    &["SDIFFSTORE", "tmp:ddst", "s:000000", "s:000001"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("sintercard", |b| {
        b.iter(|| {
            run(
                &store,
                &mut out,
                &["SINTERCARD", "2", "s:000000", "s:000001", "LIMIT", "0"],
            )
        })
    });
    g.bench_function("sscan_100", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["SSCAN", &keys[i], "0", "COUNT", "100"]);
            black_box(&out);
        })
    });
    g.finish();
}

fn bench_zset_cmds(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_zsets(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "cmd_zset");
    let mut out = Vec::with_capacity(8192);
    let mut scratch = Vec::with_capacity(8192);
    let mut i = 0usize;

    g.bench_function("zadd_update", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["ZADD", &keys[i], "1.5", "m000000"]);
            black_box(&out);
        })
    });
    g.bench_function("zadd_new", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["ZREM", &keys[i], "tmp:member"]);
                i
            },
            |idx| run(&store, &mut out, &["ZADD", &keys[idx], "9.5", "tmp:member"]),
            BatchSize::SmallInput)
    });
    g.bench_function("zrem", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["ZADD", &keys[i], "9.5", "tmp:member"]);
                i
            },
            |idx| run(&store, &mut out, &["ZREM", &keys[idx], "tmp:member"]),
            BatchSize::SmallInput)
    });
    g.bench_function("zscore", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["ZSCORE", &keys[i], "m000000"]);
            black_box(&out);
        })
    });
    let zms: Vec<String> = (0..8).map(|k| format!("m{k:06}")).collect();
    g.bench_function("zmscore_8", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            let mut parts: Vec<&str> = vec!["ZMSCORE", &keys[i]];
            parts.extend(zms.iter().map(|s| s.as_str()));
            run(&store, &mut out, &parts);
            black_box(&out);
        })
    });
    g.bench_function("zrank", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["ZRANK", &keys[i], "m000100"]);
            black_box(&out);
        })
    });
    g.bench_function("zrevrank", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["ZREVRANK", &keys[i], "m000100"]);
            black_box(&out);
        })
    });
    g.bench_function("zcard", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["ZCARD", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("zcount", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["ZCOUNT", &keys[i], "0", "1000"]);
            black_box(&out);
        })
    });
    g.bench_function("zincrby", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["ZINCRBY", &keys[i], "1", "m000000"]);
            black_box(&out);
        })
    });
    g.bench_function("zrange_100", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["ZRANGE", &keys[i], "0", "99"]);
            black_box(&out);
        })
    });
    g.bench_function("zrevrange_100", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["ZREVRANGE", &keys[i], "0", "99"]);
            black_box(&out);
        })
    });
    g.bench_function("zrangebyscore_50", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(
                &store,
                &mut out,
                &["ZRANGEBYSCORE", &keys[i], "0", "100", "LIMIT", "0", "50"],
            );
            black_box(&out);
        })
    });
    g.bench_function("zrangebylex_50", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(
                &store,
                &mut out,
                &["ZRANGEBYLEX", &keys[i], "[m000000", "[m000049"],
            );
            black_box(&out);
        })
    });
    g.bench_function("zrangestore_100", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:zdst"]),
            |_| {
                run(
                    &store,
                    &mut out,
                    &["ZRANGESTORE", "tmp:zdst", "z:000000", "0", "99"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("zpopmin_1", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["ZADD", &keys[i], "0.5", "tmp:member"]);
                i
            },
            |idx| run(&store, &mut out, &["ZPOPMIN", &keys[idx]]),
            BatchSize::SmallInput)
    });
    g.bench_function("zpopmax_1", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["ZADD", &keys[i], "99999", "tmp:member"]);
                i
            },
            |idx| run(&store, &mut out, &["ZPOPMAX", &keys[idx]]),
            BatchSize::SmallInput)
    });
    g.bench_function("zrandmember_5", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["ZRANDMEMBER", &keys[i], "5"]);
            black_box(&out);
        })
    });
    g.bench_function("zunion_2x256", |b| {
        b.iter(|| run(&store, &mut out, &["ZUNION", "2", "z:000000", "z:000001"]))
    });
    g.bench_function("zinter_2x256", |b| {
        b.iter(|| run(&store, &mut out, &["ZINTER", "2", "z:000000", "z:000001"]))
    });
    g.bench_function("zdiff_2x256", |b| {
        b.iter(|| run(&store, &mut out, &["ZDIFF", "2", "z:000000", "z:000001"]))
    });
    g.bench_function("zunionstore", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:zudst"]),
            |_| {
                run(
                    &store,
                    &mut out,
                    &["ZUNIONSTORE", "tmp:zudst", "2", "z:000000", "z:000001"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("zinterstore", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:zidst"]),
            |_| {
                run(
                    &store,
                    &mut out,
                    &["ZINTERSTORE", "tmp:zidst", "2", "z:000000", "z:000001"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("zdiffstore", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:zddst"]),
            |_| {
                run(
                    &store,
                    &mut out,
                    &["ZDIFFSTORE", "tmp:zddst", "2", "z:000000", "z:000001"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("zscan_100", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["ZSCAN", &keys[i], "0", "COUNT", "100"]);
            black_box(&out);
        })
    });
    g.finish();
}

fn bench_bitmap_cmds(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_bitmaps(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "cmd_bitmap");
    let mut out = Vec::with_capacity(4096);
    let mut scratch = Vec::with_capacity(4096);
    let mut i = 0usize;
    let mut bit = 0usize;
    let bits: Vec<String> = (0..B_BITS).map(|b| b.to_string()).collect();

    g.bench_function("setbit", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            bit = (bit + 1) & (B_BITS - 1);
            run(&store, &mut out, &["SETBIT", &keys[i], &bits[bit], "1"]);
            black_box(&out);
        })
    });
    g.bench_function("getbit", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            bit = (bit + 1) & (B_BITS - 1);
            run(&store, &mut out, &["GETBIT", &keys[i], &bits[bit]]);
            black_box(&out);
        })
    });
    g.bench_function("bitcount_full", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["BITCOUNT", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("bitcount_range", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["BITCOUNT", &keys[i], "0", "255"]);
            black_box(&out);
        })
    });
    g.bench_function("bitpos_0", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["BITPOS", &keys[i], "0"]);
            black_box(&out);
        })
    });
    g.bench_function("bitop_and_1k", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:bdst"]),
            |_| run(&store, &mut out, &["BITOP", "AND", "tmp:bdst", "b:00", "b:01"]),
            BatchSize::SmallInput)
    });
    g.bench_function("bitop_or_1k", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:bdst"]),
            |_| run(&store, &mut out, &["BITOP", "OR", "tmp:bdst", "b:00", "b:01"]),
            BatchSize::SmallInput)
    });
    g.bench_function("bitfield_get", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["BITFIELD", &keys[i], "GET", "u8", "0"]);
            black_box(&out);
        })
    });
    g.bench_function("bitfield_set", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(
                &store,
                &mut out,
                &["BITFIELD", &keys[i], "SET", "u8", "0", "42"],
            );
            black_box(&out);
        })
    });
    g.finish();
}

fn bench_hll_cmds(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_hlls(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "cmd_hll");
    let mut out = Vec::with_capacity(4096);
    let mut scratch = Vec::with_capacity(4096);
    let mut i = 0usize;
    let mut e = 0u64;

    g.bench_function("pfadd_1", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            e = e.wrapping_add(1);
            run(&store, &mut out, &["PFADD", &keys[i], &format!("e{e}")]);
            black_box(&out);
        })
    });
    g.bench_function("pfadd_dup", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["PFADD", &keys[i], "dup-elem"]);
            black_box(&out);
        })
    });
    g.bench_function("pfcount_1", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["PFCOUNT", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("pfcount_4", |b| {
        b.iter(|| {
            run(
                &store,
                &mut out,
                &["PFCOUNT", "p:00", "p:01", "p:02", "p:03"],
            );
            black_box(&out);
        })
    });
    g.bench_function("pfmerge", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:pfdst"]),
            |_| run(&store, &mut out, &["PFMERGE", "tmp:pfdst", "p:00", "p:01"]),
            BatchSize::SmallInput)
    });
    g.finish();
}

fn bench_json_cmds(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_json(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "cmd_json");
    let mut out = Vec::with_capacity(8192);
    let mut scratch = Vec::with_capacity(8192);
    let mut i = 0usize;
    let doc = json_doc();

    g.bench_function("json_set_root", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["JSON.SET", &keys[i], "$", &doc]);
            black_box(&out);
        })
    });
    g.bench_function("json_get_root", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["JSON.GET", &keys[i], "$"]);
            black_box(&out);
        })
    });
    g.bench_function("json_get_path", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["JSON.GET", &keys[i], "$.user"]);
            black_box(&out);
        })
    });
    g.bench_function("json_get_array_path", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["JSON.GET", &keys[i], "$.tags[*]"]);
            black_box(&out);
        })
    });
    g.bench_function("json_type", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["JSON.TYPE", &keys[i], "$.user"]);
            black_box(&out);
        })
    });
    g.bench_function("json_strlen", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["JSON.STRLEN", &keys[i], "$.user.name"]);
            black_box(&out);
        })
    });
    g.bench_function("json_arrlen", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["JSON.ARRLEN", &keys[i], "$.scores"]);
            black_box(&out);
        })
    });
    g.bench_function("json_objlen", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["JSON.OBJLEN", &keys[i], "$.user"]);
            black_box(&out);
        })
    });
    g.bench_function("json_objkeys", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["JSON.OBJKEYS", &keys[i], "$.user"]);
            black_box(&out);
        })
    });
    g.bench_function("json_numincrby", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(
                &store,
                &mut out,
                &["JSON.NUMINCRBY", &keys[i], "$.user.age", "1"],
            );
            black_box(&out);
        })
    });
    g.bench_function("json_nummultby", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(
                &store,
                &mut out,
                &["JSON.NUMMULTBY", &keys[i], "$.user.age", "1"],
            );
            black_box(&out);
        })
    });
    g.bench_function("json_arrappend", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["JSON.SET", &keys[i], "$", &doc]);
                i
            },
            |idx| {
                run(
                    &store,
                    &mut out,
                    &["JSON.ARRAPPEND", &keys[idx], "$.tags", "delta"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("json_arrindex", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(
                &store,
                &mut out,
                &["JSON.ARRINDEX", &keys[i], "$.tags", "beta"],
            );
            black_box(&out);
        })
    });
    g.bench_function("json_arrinsert", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["JSON.SET", &keys[i], "$", &doc]);
                i
            },
            |idx| {
                run(
                    &store,
                    &mut out,
                    &["JSON.ARRINSERT", &keys[idx], "$.tags", "0", "start"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("json_arrpop", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["JSON.SET", &keys[i], "$", &doc]);
                i
            },
            |idx| run(&store, &mut out, &["JSON.ARRPOP", &keys[idx], "$.tags"]),
            BatchSize::SmallInput)
    });
    g.bench_function("json_arrtrim", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["JSON.SET", &keys[i], "$", &doc]);
                i
            },
            |idx| {
                run(
                    &store,
                    &mut out,
                    &["JSON.ARRTRIM", &keys[idx], "$.tags", "0", "1"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("json_strappend", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["JSON.SET", &keys[i], "$", &doc]);
                i
            },
            |idx| {
                run(
                    &store,
                    &mut out,
                    &["JSON.STRAPPEND", &keys[idx], "$.user.name", "!"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("json_toggle", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["JSON.SET", &keys[i], "$", &doc]);
                i
            },
            |idx| run(&store, &mut out, &["JSON.TOGGLE", &keys[idx], "$.user.active"]),
            BatchSize::SmallInput)
    });
    g.bench_function("json_clear", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["JSON.SET", &keys[i], "$", &doc]);
                i
            },
            |idx| run(&store, &mut out, &["JSON.CLEAR", &keys[idx], "$.scores"]),
            BatchSize::SmallInput)
    });
    g.bench_function("json_del_path", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["JSON.SET", &keys[i], "$", &doc]);
                i
            },
            |idx| run(&store, &mut out, &["JSON.DEL", &keys[idx], "$.nested"]),
            BatchSize::SmallInput)
    });
    g.bench_function("json_forget_path", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["JSON.SET", &keys[i], "$", &doc]);
                i
            },
            |idx| run(&store, &mut out, &["JSON.FORGET", &keys[idx], "$.nested"]),
            BatchSize::SmallInput)
    });
    g.bench_function("json_resp", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["JSON.RESP", &keys[i], "$"]);
            black_box(&out);
        })
    });
    g.finish();
}

fn bench_geo_cmds(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_geo(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "cmd_geo");
    let mut out = Vec::with_capacity(8192);
    let mut scratch = Vec::with_capacity(8192);
    let mut i = 0usize;
    let mut m = 0usize;
    let members: Vec<String> = (0..G_MEMBERS).map(|m| format!("m{m:06}")).collect();

    g.bench_function("geoadd_update", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            m = (m + 1) & (G_MEMBERS - 1);
            run(
                &store,
                &mut out,
                &["GEOADD", &keys[i], "13.4000", "52.4000", &members[m]],
            );
            black_box(&out);
        })
    });
    g.bench_function("geoadd_new", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["ZREM", &keys[i], "tmp:member"]);
                i
            },
            |idx| {
                run(
                    &store,
                    &mut out,
                    &["GEOADD", &keys[idx], "13.9000", "52.9000", "tmp:member"],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("geopos", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["GEOPOS", &keys[i], "m000000"]);
            black_box(&out);
        })
    });
    g.bench_function("geodist", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(
                &store,
                &mut out,
                &["GEODIST", &keys[i], "m000000", "m000010", "km"],
            );
            black_box(&out);
        })
    });
    g.bench_function("geohash", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["GEOHASH", &keys[i], "m000000"]);
            black_box(&out);
        })
    });
    g.bench_function("geosearch_fromlonlat_10", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(
                &store,
                &mut out,
                &[
                    "GEOSEARCH",
                    &keys[i],
                    "FROMLONLAT",
                    "13.0",
                    "52.0",
                    "BYRADIUS",
                    "50",
                    "km",
                    "ASC",
                    "COUNT",
                    "10",
                ],
            );
            black_box(&out);
        })
    });
    g.bench_function("geosearch_member_10", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(
                &store,
                &mut out,
                &[
                    "GEOSEARCH",
                    &keys[i],
                    "FROMMEMBER",
                    "m000000",
                    "BYRADIUS",
                    "50",
                    "km",
                    "ASC",
                    "COUNT",
                    "10",
                ],
            );
            black_box(&out);
        })
    });
    g.bench_function("geosearchstore", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:gdst"]),
            |_| {
                run(
                    &store,
                    &mut out,
                    &[
                        "GEOSEARCHSTORE",
                        "tmp:gdst",
                        "g:000000",
                        "FROMLONLAT",
                        "13.0",
                        "52.0",
                        "BYRADIUS",
                        "50",
                        "km",
                        "ASC",
                        "COUNT",
                        "10",
                    ],
                )
            },
            BatchSize::SmallInput)
    });
    g.finish();
}

fn bench_stream_cmds(c: &mut Criterion) {
    let store = new_store();
    let keys = fill_streams(&store);
    let mask = keys.len() - 1;
    let mut g = group!(c, "cmd_stream");
    let mut out = Vec::with_capacity(8192);
    let mut scratch = Vec::with_capacity(8192);
    let mut i = 0usize;

    g.bench_function("xadd_auto_id", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:stream"]),
            |_| run(&store, &mut out, &["XADD", "tmp:stream", "*", "f0", VAL]),
            BatchSize::SmallInput)
    });
    g.bench_function("xadd_explicit_id", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["DEL", "tmp:stream2"]),
            |_| run(&store, &mut out, &["XADD", "tmp:stream2", "2-1", "f0", VAL]),
            BatchSize::SmallInput)
    });
    g.bench_function("xadd_trim_maxlen", |b| {
        b.iter(|| {
            run(
                &store,
                &mut out,
                &["XADD", "tmp:trim", "MAXLEN", "~", "1000", "*", "f0", VAL],
            );
            black_box(&out);
        })
    });
    g.bench_function("xlen", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["XLEN", &keys[i]]);
            black_box(&out);
        })
    });
    g.bench_function("xrange_100", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(
                &store,
                &mut out,
                &["XRANGE", &keys[i], "-", "+", "COUNT", "100"],
            );
            black_box(&out);
        })
    });
    g.bench_function("xrevrange_100", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(
                &store,
                &mut out,
                &["XREVRANGE", &keys[i], "+", "-", "COUNT", "100"],
            );
            black_box(&out);
        })
    });
    g.bench_function("xread_1_stream", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(
                &store,
                &mut out,
                &["XREAD", "COUNT", "100", "STREAMS", &keys[i], "0-0"],
            );
            black_box(&out);
        })
    });
    g.bench_function("xread_4_streams", |b| {
        b.iter(|| {
            run(
                &store,
                &mut out,
                &[
                    "XREAD",
                    "COUNT",
                    "100",
                    "STREAMS",
                    "x:00",
                    "x:01",
                    "x:02",
                    "x:03",
                    "0-0",
                    "0-0",
                    "0-0",
                    "0-0",
                ],
            );
            black_box(&out);
        })
    });
    g.bench_function("xdel_1", |b| {
        b.iter_batched(
            || {
                i = (i + 7919) & mask;
                run(&store, &mut scratch, &["XADD", &keys[i], "99-99", "f0", VAL]);
                i
            },
            |idx| run(&store, &mut out, &["XDEL", &keys[idx], "99-99"]),
            BatchSize::SmallInput)
    });
    g.bench_function("xtrim_maxlen", |b| {
        b.iter(|| {
            i = (i + 7919) & mask;
            run(&store, &mut out, &["XTRIM", &keys[i], "MAXLEN", "100000"]);
            black_box(&out);
        })
    });
    g.bench_function("xgroup_create", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["XGROUP", "DESTROY", "x:00", "tmp:grp"]),
            |_| {
                run(
                    &store,
                    &mut out,
                    &["XGROUP", "CREATE", "x:00", "tmp:grp", "0-0"],
                )
            },
            BatchSize::SmallInput)
    });
    // reset the group cursor each iteration so ">" always re-delivers the
    // first 100 entries (SETID keeps the group other benches use intact)
    g.bench_function("xreadgroup_100", |b| {
        b.iter_batched(
            || {run(
                    &store,
                    &mut scratch,
                    &["XGROUP", "SETID", "x:00", "g1", "0-0"],
                );
 0
 },
            |_| {
                run(
                    &store,
                    &mut out,
                    &[
                        "XREADGROUP",
                        "GROUP",
                        "g1",
                        "c1",
                        "COUNT",
                        "100",
                        "STREAMS",
                        "x:00",
                        ">",
                    ],
                );
                black_box(&out);
            },
            BatchSize::SmallInput)
    });
    // isolated group so claim/pending state can't interfere with g1 benches
    g.bench_function("xautoclaim_100", |b| {
        b.iter_batched(
            || {run(&store, &mut scratch, &["XGROUP", "DESTROY", "x:00", "g2"]);
                run(&store, &mut scratch, &["XGROUP", "CREATE", "x:00", "g2", "0-0"]);
                run(
                    &store,
                    &mut scratch,
                    &[
                        "XREADGROUP",
                        "GROUP",
                        "g2",
                        "c1",
                        "COUNT",
                        "100",
                        "STREAMS",
                        "x:00",
                        ">",
                    ],
                );
 0
 },
            |_| {
                run(
                    &store,
                    &mut out,
                    &["XAUTOCLAIM", "x:00", "g2", "c2", "0", "0-0", "COUNT", "100"],
                );
                black_box(&out);
            },
            BatchSize::SmallInput)
    });
    g.bench_function("xpending_100", |b| {
        b.iter_batched(
            || {run(&store, &mut scratch, &["XGROUP", "DESTROY", "x:00", "g3"]);
                run(&store, &mut scratch, &["XGROUP", "CREATE", "x:00", "g3", "0-0"]);
                run(
                    &store,
                    &mut scratch,
                    &[
                        "XREADGROUP",
                        "GROUP",
                        "g3",
                        "c1",
                        "COUNT",
                        "100",
                        "STREAMS",
                        "x:00",
                        ">",
                    ],
                );
 0
 },
            |_| {
                run(
                    &store,
                    &mut out,
                    &["XPENDING", "x:00", "g3", "-", "+", "100"],
                );
                black_box(&out);
            },
            BatchSize::SmallInput)
    });
    g.bench_function("xinfo_groups", |b| {
        b.iter(|| run(&store, &mut out, &["XINFO", "GROUPS", "x:00"]))
    });
    g.bench_function("xinfo_stream", |b| {
        b.iter(|| run(&store, &mut out, &["XINFO", "STREAM", "x:00"]))
    });
    g.finish();
}

fn bench_tx_and_ft(c: &mut Criterion) {
    let store = new_store();
    fill_strings(&store);
    fill_ft(&store);
    sanity(&store);
    let mut g = group!(c, "cmd_tx_ft");
    let mut out = Vec::with_capacity(8192);
    let mut scratch = Vec::with_capacity(8192);

    g.bench_function("multi", |b| b.iter(|| run(&store, &mut out, &["MULTI"])));
    g.bench_function("discard", |b| {
        b.iter(|| {
            run(&store, &mut scratch, &["MULTI"]);
            run(&store, &mut out, &["DISCARD"]);
        })
    });
    g.bench_function("watch_unwatch", |b| {
        b.iter(|| {
            run(&store, &mut out, &["WATCH", "s:000000"]);
            run(&store, &mut out, &["UNWATCH"]);
        })
    });
    g.bench_function("ft_info", |b| {
        b.iter(|| run(&store, &mut out, &["FT.INFO", "ftidx"]))
    });
    g.bench_function("ft_aliaslist", |b| {
        b.iter(|| run(&store, &mut out, &["FT.ALIASLIST"]))
    });
    g.bench_function("ft_search_all_limit20", |b| {
        b.iter(|| {
            run(
                &store,
                &mut out,
                &["FT.SEARCH", "ftidx", "*", "LIMIT", "0", "20", "NOCONTENT"],
            );
            black_box(&out);
        })
    });
    g.bench_function("ft_search_tag_filter", |b| {
        b.iter(|| {
            run(
                &store,
                &mut out,
                &[
                    "FT.SEARCH",
                    "ftidx",
                    "@cat:{t1}",
                    "LIMIT",
                    "0",
                    "20",
                    "NOCONTENT",
                ],
            );
            black_box(&out);
        })
    });
    g.bench_function("ft_search_text", |b| {
        b.iter(|| {
            run(
                &store,
                &mut out,
                &[
                    "FT.SEARCH",
                    "ftidx",
                    "topic words",
                    "LIMIT",
                    "0",
                    "20",
                    "NOCONTENT",
                ],
            );
            black_box(&out);
        })
    });
    g.bench_function("ft_search_numeric_range", |b| {
        b.iter(|| {
            run(
                &store,
                &mut out,
                &[
                    "FT.SEARCH",
                    "ftidx",
                    "@views:[0 1000]",
                    "LIMIT",
                    "0",
                    "20",
                    "NOCONTENT",
                ],
            );
            black_box(&out);
        })
    });
    g.bench_function("ft_aggregate_star", |b| {
        b.iter(|| run(&store, &mut out, &["FT.AGGREGATE", "ftidx", "*"]));
    });
    g.bench_function("ft_create_drop", |b| {
        b.iter_batched(
            || run(&store, &mut scratch, &["FT.DROPINDEX", "tmp:idx"]),
            |_| {
                run(
                    &store,
                    &mut out,
                    &[
                        "FT.CREATE",
                        "tmp:idx",
                        "ON",
                        "HASH",
                        "PREFIX",
                        "1",
                        "d:",
                        "SCHEMA",
                        "cat",
                        "TAG",
                    ],
                )
            },
            BatchSize::SmallInput)
    });
    g.bench_function("ft_module_list", |b| {
        b.iter(|| run(&store, &mut out, &["MODULE", "LIST"]))
    });
    g.finish();
}

criterion_group!(
    benches,
    bench_connection,
    bench_string_cmds,
    bench_keys_cmds,
    bench_hash_cmds,
    bench_list_cmds,
    bench_set_cmds,
    bench_zset_cmds,
    bench_bitmap_cmds,
    bench_hll_cmds,
    bench_json_cmds,
    bench_geo_cmds,
    bench_stream_cmds,
    bench_tx_and_ft
);
criterion_main!(benches);
