//! Value-type benchmarks: SmallStr, ListValue, QuickList, ZSetData,
//! HashInner/SetInner, JsonValue, and StoreValue construction/clone costs.
//! Run with: cargo bench --bench values

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use fyro_db::storage::value::{
    HashInner, JsonValue, ListValue, QuickList, SetInner, SmallStr, StoreValue, ZSetData,
};
use std::hint::black_box;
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

const INLINE_VAL: &str = "0123456789abcdef"; // 16 bytes -> heap (>15 inline cap)
const SMALL_VAL: &str = "short"; // 5 bytes -> inline
const HEAP_VAL: &str = "user:12345678:profile:extension-data";

fn build_list(n: usize) -> ListValue {
    let items: Vec<&str> = (0..n).map(|i| &*Box::leak(format!("e{i:06}").into_boxed_str())).collect();
    ListValue::from_strs(items)
}

fn build_qlist(n: usize) -> QuickList {
    let items: Vec<&str> = (0..n).map(|i| &*Box::leak(format!("e{i:06}").into_boxed_str())).collect();
    QuickList::from_strs(items)
}

fn build_zset(n: usize) -> ZSetData {
    let mut z = ZSetData::with_capacity(n);
    for i in 0..n {
        let m: &str = Box::leak(format!("m{i:06}").into_boxed_str());
        z.insert(i as f64, m);
    }
    z
}

fn build_hash(n: usize) -> HashInner {
    let mut h = HashInner::new();
    for i in 0..n {
        let f: String = format!("f{i}");
        h.insert(f, SMALL_VAL.to_owned());
    }
    h
}

fn build_set(n: usize) -> SetInner {
    let members: Vec<String> = (0..n).map(|i| format!("m{i:06}")).collect();
    SetInner::from_strings(members)
}

fn bench_small_str(c: &mut Criterion) {
    let mut g = group!(c, "small_str");
    let mut out = Vec::with_capacity(256);
    let s_inline = SmallStr::new(SMALL_VAL);
    let s_heap = SmallStr::new(HEAP_VAL);
    let s16 = SmallStr::new(INLINE_VAL);

    g.throughput(Throughput::Elements(1));
    g.bench_function("new_inline", |b| b.iter(|| black_box(SmallStr::new(SMALL_VAL))));
    g.bench_function("new_heap", |b| {
        b.iter(|| black_box(SmallStr::new(HEAP_VAL)))
    });
    g.bench_function("new_16b_boundary", |b| {
        b.iter(|| black_box(SmallStr::new(INLINE_VAL)))
    });
    g.bench_function("from_string_heap", |b| {
        b.iter(|| black_box(SmallStr::from_string(HEAP_VAL.to_owned())))
    });
    g.bench_function("from_int", |b| b.iter(|| black_box(SmallStr::from_int(-123456789))));
    g.bench_function("as_str_inline", |b| b.iter(|| black_box(s_inline.as_str())));
    g.bench_function("as_str_heap", |b| b.iter(|| black_box(s_heap.as_str())));
    g.bench_function("as_bytes_heap", |b| b.iter(|| black_box(s_heap.as_bytes())));
    g.bench_function("len", |b| b.iter(|| black_box(s_heap.len())));
    g.bench_function("into_string_heap", |b| {
        b.iter_batched(
            || SmallStr::new(HEAP_VAL),
            |s| black_box(s.into_string()),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("clone_inline", |b| b.iter(|| black_box(s_inline.clone())));
    g.bench_function("clone_heap", |b| b.iter(|| black_box(s_heap.clone())));
    g.bench_function("overwrite_str_inline", |b| {
        b.iter_batched(
            || SmallStr::new(SMALL_VAL),
            |mut s| black_box(s.overwrite_str(SMALL_VAL)),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("overwrite_str_grow_to_heap", |b| {
        b.iter_batched(
            || SmallStr::new(SMALL_VAL),
            |mut s| black_box(s.overwrite_str(HEAP_VAL)),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("push_str_inline", |b| {
        b.iter_batched(
            || SmallStr::new(SMALL_VAL),
            |mut s| black_box(s.push_str("!!")),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("write_resp_16b", |b| {
        b.iter(|| {
            out.clear();
            black_box(s16.write_resp(&mut out));
        })
    });
    g.bench_function("from_slice_1kb", |b| {
        let bytes = vec![b'x'; 1024];
        b.iter(|| black_box(SmallStr::from_slice(&bytes)))
    });
    g.bench_function("from_bytes_1kb", |b| {
        b.iter_batched(
            || vec![b'x'; 1024],
            |bytes| black_box(SmallStr::from_bytes(bytes)),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("ensure_len_1kb", |b| {
        b.iter_batched(
            || SmallStr::new("seed"),
            |mut s| {
                black_box(s.ensure_len(1024));
                s
            },
            BatchSize::SmallInput,
        )
    });
    g.finish();
}

fn bench_list_value(c: &mut Criterion) {
    let mut g = group!(c, "list_value");
    let base = build_list(1000);

    g.throughput(Throughput::Elements(1000));
    g.bench_function("from_strs_1000", |b| {
        let items: Vec<String> = (0..1000).map(|i| format!("e{i:06}")).collect();
        let items: Vec<&str> = items.iter().map(|s| s.as_str()).collect();
        b.iter(|| black_box(ListValue::from_strs(items.iter().copied())))
    });
    g.bench_function("clone_1000", |b| b.iter(|| black_box(base.clone())));
    g.bench_function("memory_bytes_1000", |b| b.iter(|| black_box(base.memory_bytes())));
    g.bench_function("iter_full_1000", |b| {
        b.iter(|| {
            let mut n = 0usize;
            for v in base.iter() {
                black_box(v);
                n += 1;
            }
            black_box(n)
        })
    });
    g.bench_function("range_100", |b| {
        b.iter(|| {
            let mut n = 0usize;
            for v in base.range(0, 100) {
                black_box(v);
                n += 1;
            }
            black_box(n)
        })
    });
    g.bench_function("get_mid", |b| b.iter(|| black_box(base.get(500))));
    g.bench_function("position", |b| b.iter(|| black_box(base.position("e000500"))));
    g.bench_function("len", |b| b.iter(|| black_box(base.len())));

    g.throughput(Throughput::Elements(1));
    g.bench_function("push_back", |b| {
        b.iter_batched(
            || build_list(1000),
            |mut l| {
                for _ in 0..10 {
                    black_box(l.push_back(SMALL_VAL));
                }
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("push_front", |b| {
        b.iter_batched(
            || build_list(1000),
            |mut l| {
                for _ in 0..10 {
                    black_box(l.push_front(SMALL_VAL));
                }
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("pop_front_10", |b| {
        b.iter_batched(
            || build_list(1000),
            |mut l| {
                for _ in 0..10 {
                    black_box(l.pop_front());
                }
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("pop_back_10", |b| {
        b.iter_batched(
            || build_list(1000),
            |mut l| {
                for _ in 0..10 {
                    black_box(l.pop_back());
                }
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("pop_front_with_10", |b| {
        b.iter_batched(
            || build_list(1000),
            |mut l| {
                for _ in 0..10 {
                    black_box(l.pop_front_with(|s| s.len()));
                }
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("set_mid", |b| {
        b.iter_batched(
            || build_list(1000),
            |mut l| black_box(l.set(500, "updated")),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("insert_mid", |b| {
        b.iter_batched(
            || build_list(1000),
            |mut l| {
                black_box(l.insert(500, "inserted"));
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("remove_matching_1", |b| {
        b.iter_batched(
            || build_list(1000),
            |mut l| black_box(l.remove_matching("e000500", 1, false)),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("trim_to_500", |b| {
        b.iter_batched(
            || build_list(1000),
            |mut l| {
                black_box(l.trim(0, 500));
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("shrink_to_fit_1000", |b| {
        b.iter_batched(
            || build_list(1000),
            |mut l| {
                black_box(l.shrink_to_fit());
            },
            BatchSize::SmallInput,
        )
    });
    g.finish();
}

fn bench_quicklist(c: &mut Criterion) {
    let mut g = group!(c, "quicklist");
    let base = build_qlist(1000);

    g.throughput(Throughput::Elements(1000));
    g.bench_function("from_strs_1000", |b| {
        let items: Vec<String> = (0..1000).map(|i| format!("e{i:06}")).collect();
        let items: Vec<&str> = items.iter().map(|s| s.as_str()).collect();
        b.iter(|| black_box(QuickList::from_strs(items.iter().copied())))
    });
    g.bench_function("clone_1000", |b| b.iter(|| black_box(base.clone())));
    g.bench_function("memory_bytes_1000", |b| {
        b.iter(|| black_box(base.memory_bytes()))
    });
    g.bench_function("iter_full_1000", |b| {
        b.iter(|| {
            let mut n = 0usize;
            for v in base.iter() {
                black_box(v);
                n += 1;
            }
            black_box(n)
        })
    });
    g.bench_function("get_mid", |b| b.iter(|| black_box(base.get(500))));
    g.bench_function("position", |b| b.iter(|| black_box(base.position("e000500"))));

    g.throughput(Throughput::Elements(1));
    g.bench_function("push_back", |b| {
        b.iter_batched(
            || build_qlist(1000),
            |mut l| {
                for _ in 0..10 {
                    black_box(l.push_back(SMALL_VAL));
                }
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("pop_front_10", |b| {
        b.iter_batched(
            || build_qlist(1000),
            |mut l| {
                for _ in 0..10 {
                    black_box(l.pop_front());
                }
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("pop_back_10", |b| {
        b.iter_batched(
            || build_qlist(1000),
            |mut l| {
                for _ in 0..10 {
                    black_box(l.pop_back());
                }
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("set_mid", |b| {
        b.iter_batched(
            || build_qlist(1000),
            |mut l| black_box(l.set(500, "updated")),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("insert_mid", |b| {
        b.iter_batched(
            || build_qlist(1000),
            |mut l| {
                black_box(l.insert(500, "inserted"));
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("remove_matching_1", |b| {
        b.iter_batched(
            || build_qlist(1000),
            |mut l| black_box(l.remove_matching("e000500", 1, false)),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("trim_to_500", |b| {
        b.iter_batched(
            || build_qlist(1000),
            |mut l| {
                black_box(l.trim(0, 500));
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("shrink_to_fit_1000", |b| {
        b.iter_batched(
            || build_qlist(1000),
            |mut l| {
                black_box(l.shrink_to_fit());
            },
            BatchSize::SmallInput,
        )
    });
    g.finish();
}

fn bench_zset_data(c: &mut Criterion) {
    let mut g = group!(c, "zset_data");
    let base = build_zset(256);

    g.throughput(Throughput::Elements(256));
    g.bench_function("with_capacity_insert_256", |b| {
        b.iter_batched(
            || ZSetData::with_capacity(256),
            |mut z| {
                for i in 0..256u64 {
                    let m: &str = Box::leak(format!("m{i:06}").into_boxed_str());
                    black_box(z.insert(i as f64, m));
                }
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("insert_existing", |b| {
        b.iter_batched(
            || build_zset(256),
            |mut z| black_box(z.insert(1.5, "m000000")),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("clone_256", |b| b.iter(|| black_box(base.clone())));
    g.bench_function("iter_full_256", |b| {
        b.iter(|| {
            let mut n = 0usize;
            for e in base.iter() {
                black_box(e.score);
                n += 1;
            }
            black_box(n)
        })
    });
    g.throughput(Throughput::Elements(1));
    g.bench_function("get_score", |b| b.iter(|| black_box(base.get_score("m000128"))));
    g.bench_function("contains", |b| b.iter(|| black_box(base.contains("m000128"))));
    g.bench_function("rank", |b| b.iter(|| black_box(base.rank("m000128"))));
    g.bench_function("rev_rank", |b| b.iter(|| black_box(base.rev_rank("m000128"))));
    g.bench_function("get_by_rank", |b| b.iter(|| black_box(base.get(128))));
    g.bench_function("range_by_rank_100", |b| {
        b.iter(|| {
            let mut n = 0usize;
            for e in base.range_by_rank(0, 99) {
                black_box(e.score);
                n += 1;
            }
            black_box(n)
        })
    });
    g.bench_function("range_by_score_50", |b| {
        b.iter(|| {
            let mut n = 0usize;
            for e in base.range_by_score(0.0, 50.0) {
                black_box(e.score);
                n += 1;
            }
            black_box(n)
        })
    });
    g.bench_function("rev_range_by_score_50", |b| {
        b.iter(|| black_box(base.rev_range_by_score(0.0, 50.0).len()))
    });
    g.bench_function("count_in_score_range", |b| {
        b.iter(|| black_box(base.count_in_score_range(0.0, 50.0)))
    });
    g.bench_function("count_lex_range", |b| {
        b.iter(|| black_box(base.count_lex_range("[m000000", "[m000049", false, false)))
    });
    g.bench_function("lex_range_50", |b| {
        b.iter(|| {
            let mut n = 0usize;
            for e in base.lex_range("[m000000", "[m000049", false, false) {
                black_box(e.score);
                n += 1;
            }
            black_box(n)
        })
    });
    g.bench_function("random_members_5", |b| {
        b.iter(|| black_box(base.random_members(5, false).len()))
    });
    g.bench_function("members_iter", |b| {
        b.iter(|| {
            let mut n = 0usize;
            for m in base.members() {
                black_box(m.as_str());
                n += 1;
            }
            black_box(n)
        })
    });
    g.bench_function("remove", |b| {
        b.iter_batched(
            || build_zset(256),
            |mut z| black_box(z.remove("m000128")),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("pop_min", |b| {
        b.iter_batched(
            || build_zset(256),
            |mut z| black_box(z.pop_min()),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("pop_max", |b| {
        b.iter_batched(
            || build_zset(256),
            |mut z| black_box(z.pop_max()),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("incr", |b| {
        b.iter_batched(
            || build_zset(256),
            |mut z| black_box(z.incr("m000128", 1.0)),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("remove_range_by_rank_100", |b| {
        b.iter_batched(
            || build_zset(256),
            |mut z| black_box(z.remove_range_by_rank(0, 99)),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("remove_range_by_score_50", |b| {
        b.iter_batched(
            || build_zset(256),
            |mut z| black_box(z.remove_range_by_score(0.0, 50.0)),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("shrink_to_fit_256", |b| {
        b.iter_batched(
            || build_zset(256),
            |mut z| {
                black_box(z.shrink_to_fit());
            },
            BatchSize::SmallInput,
        )
    });
    g.finish();
}

fn bench_hash_set_inner(c: &mut Criterion) {
    let mut g = group!(c, "hash_set_inner");
    let hbase = build_hash(64);
    let sbase = build_set(256);
    let mut i = 0u64;

    g.throughput(Throughput::Elements(1));
    g.bench_function("hash_get", |b| {
        b.iter(|| {
            i = (i + 7919) & 63;
            black_box(hbase.get(&format!("f{i}")))
        })
    });
    g.bench_function("hash_insert_existing", |b| {
        b.iter(|| black_box(hbase.clone().insert("f0".to_owned(), "v".to_owned())))
    });
    g.bench_function("hash_insert_small_existing", |b| {
        b.iter_batched(
            || build_hash(64),
            |mut h| black_box(h.insert_small(SmallStr::new("f0"), SmallStr::new("v"))),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("hash_insert_new_grow", |b| {
        b.iter_batched(
            || build_hash(64),
            |mut h| {
                for n in 64..128 {
                    black_box(h.insert(format!("g{n}"), "v".to_owned()));
                }
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("hash_remove", |b| {
        b.iter_batched(
            || build_hash(64),
            |mut h| black_box(h.remove("f0")),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("hash_len", |b| b.iter(|| black_box(hbase.len())));
    g.bench_function("hash_contains", |b| b.iter(|| black_box(hbase.contains_key("f0"))));
    g.bench_function("hash_iter_64", |b| {
        b.iter(|| {
            let mut n = 0usize;
            for (k, v) in hbase.iter() {
                black_box((k.as_str(), v.as_str()));
                n += 1;
            }
            black_box(n)
        })
    });
    g.bench_function("hash_keys_alloc", |b| b.iter(|| black_box(hbase.keys().len())));
    g.bench_function("set_contains", |b| {
        b.iter(|| {
            i = (i + 7919) & 255;
            black_box(sbase.contains(&format!("m{i:06}")))
        })
    });
    g.bench_function("set_insert_existing", |b| {
        b.iter_batched(
            || build_set(256),
            |mut s| black_box(s.insert_str("m000000")),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("set_remove", |b| {
        b.iter_batched(
            || build_set(256),
            |mut s| black_box(s.remove("m000000")),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("set_iter_256", |b| {
        b.iter(|| {
            let mut n = 0usize;
            for m in sbase.iter() {
                black_box(m.matches("m000000"));
                n += 1;
            }
            black_box(n)
        })
    });
    g.bench_function("set_from_strings_256", |b| {
        let members: Vec<String> = (0..256).map(|i| format!("m{i:06}")).collect();
        b.iter(|| black_box(SetInner::from_strings(members.clone())))
    });
    g.finish();
}

fn bench_json_value(c: &mut Criterion) {
    let mut g = group!(c, "json_value");
    let doc = r#"{"user":{"name":"alice","age":30,"active":true},"tags":["alpha","beta","gamma"],"scores":[10,20,30,40],"nested":{"deep":{"x":1,"y":2}}}"#;
    let parsed = JsonValue::parse(doc).expect("valid doc");

    g.throughput(Throughput::Bytes(doc.len() as u64));
    g.bench_function("parse_1kb_doc", |b| b.iter(|| black_box(JsonValue::parse(doc))));
    g.throughput(Throughput::Elements(1));
    g.bench_function("get_path_user", |b| {
        b.iter(|| black_box(parsed.get_path("$.user")))
    });
    g.bench_function("get_path_deep", |b| {
        b.iter(|| black_box(parsed.get_path("$.nested.deep.x")))
    });
    g.bench_function("get_path_array", |b| {
        b.iter(|| black_box(parsed.get_path("$.tags[1]")))
    });
    g.bench_function("get_path_mut", |b| {
        b.iter_batched(
            || JsonValue::parse(doc).unwrap(),
            |mut v| {
                let found = v.get_path_mut("$.user.age").is_some();
                black_box(found);
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("set_path_scalar", |b| {
        b.iter_batched(
            || JsonValue::parse(doc).unwrap(),
            |mut v| {
                black_box(v.set_path("$.user.age", JsonValue::parse("31").unwrap()));
            },
            BatchSize::SmallInput,
        )
    });
    g.bench_function("del_path", |b| {
        b.iter_batched(
            || JsonValue::parse(doc).unwrap(),
            |mut v| black_box(v.del_path("$.nested")),
            BatchSize::SmallInput,
        )
    });
    g.bench_function("type_name", |b| b.iter(|| black_box(parsed.type_name())));
    g.bench_function("to_resp_string_root", |b| {
        b.iter(|| black_box(parsed.to_resp_string()))
    });
    let user = parsed.get_path("$.user").unwrap();
    g.bench_function("to_resp_string_obj", |b| {
        b.iter(|| black_box(user.to_resp_string()))
    });
    g.finish();
}

fn bench_store_value(c: &mut Criterion) {
    let mut g = group!(c, "store_value");
    g.throughput(Throughput::Elements(1));
    g.bench_function("construct_string", |b| {
        b.iter(|| black_box(StoreValue::string(SMALL_VAL.to_owned())))
    });
    g.bench_function("string_with_expiry", |b| {
        b.iter(|| {
            black_box(StoreValue::string_with_expiry(
                SMALL_VAL.to_owned(),
                Some(std::time::Instant::now() + Duration::from_secs(60)),
            ))
        })
    });
    g.bench_function("is_expired_check", |b| {
        let v = StoreValue::string_with_expiry(
            SMALL_VAL.to_owned(),
            Some(std::time::Instant::now() + Duration::from_secs(3600)),
        );
        b.iter(|| black_box(v.is_expired()))
    });
    g.bench_function("compact_allocations_string", |b| {
        b.iter_batched(
            || StoreValue::string(SMALL_VAL.to_owned()),
            |mut v| {
                black_box(v.compact_allocations());
            },
            BatchSize::SmallInput,
        )
    });
    g.finish();
}

criterion_group!(
    benches,
    bench_small_str,
    bench_list_value,
    bench_quicklist,
    bench_zset_data,
    bench_hash_set_inner,
    bench_json_value,
    bench_store_value
);
criterion_main!(benches);
