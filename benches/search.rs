//! Search-layer benchmarks: text tokenization, query parsing, schema
//! parsing, index metadata, dirty-set hooks, and numeric range matching.
//! (Full FT.SEARCH execution incl. filter resolution + HNSW is covered by
//! the `cmd_tx_ft` group in `commands.rs` and HNSW in `core.rs`.)
//! Run with: cargo bench --bench search

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use fyro_db::search::hooks::DirtySet;
use fyro_db::search::query::{Cond, NumericRange, numeric_match, parse_query};
use fyro_db::search::{IndexDef, StorageKind, canonical_dtype, parse_field_defs};
use fyro_db::search::{is_stopword, query_term, tokens};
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

fn index_def() -> IndexDef {
    let fields =
        parse_field_defs(&["cat", "TAG", "body", "TEXT", "views", "NUMERIC"]).expect("valid");
    IndexDef {
        name: "idx".to_owned(),
        prefixes: vec!["d:".to_owned()],
        storage: StorageKind::Hash,
        fields,
        created_at_ms: 0,
        num_docs: std::sync::atomic::AtomicU64::new(0),
    }
}

fn bench_tokens(c: &mut Criterion) {
    let mut g = group!(c, "search_tokens");
    let texts: Vec<String> = (0..1_000)
        .map(|i| format!("the quick brown fox {i} jumped over lazy dogs"))
        .collect();
    let mut i = 0usize;

    g.throughput(Throughput::Elements(8));
    g.bench_function("tokens_8_words", |b| {
        b.iter(|| {
            i = (i + 7919) % texts.len();
            let mut n = 0usize;
            for t in tokens(&texts[i]) {
                black_box(&t);
                n += 1;
            }
            black_box(n)
        })
    });
    g.bench_function("query_term", |b| {
        b.iter(|| {
            i = (i + 7919) % texts.len();
            black_box(query_term("running"))
        })
    });
    g.bench_function("is_stopword", |b| {
        b.iter(|| {
            black_box(is_stopword("the"));
            black_box(is_stopword("quick"));
        })
    });
    g.bench_function("tokens_long_1kb", |b| {
        let text = "word ".repeat(200);
        b.iter(|| {
            let mut n = 0usize;
            for t in tokens(&text) {
                black_box(&t);
                n += 1;
            }
            black_box(n)
        })
    });
    g.finish();
}

fn bench_parse_query(c: &mut Criterion) {
    let def = index_def();
    let mut g = group!(c, "search_parse_query");

    let queries: [(&str, &str); 7] = [
        ("parse_all", "*"),
        ("parse_tag", "@cat:{t1}"),
        ("parse_tag_multi", "@cat:{t1|t2|t3}"),
        ("parse_numeric", "@views:[0 1000]"),
        ("parse_numeric_open", "@views:[0 +inf]"),
        ("parse_text", "topic words"),
        ("parse_conjunction", "@cat:{t1} @views:[0 100] topic"),
    ];
    for (name, q) in queries {
        g.bench_function(name, |b| b.iter(|| black_box(parse_query(&def, q))));
    }
    g.bench_function("parse_knn_placeholder", |b| {
        b.iter(|| black_box(parse_query(&def, "*=>[KNN 10 @e $v AS score]")))
    });
    g.finish();
}

fn bench_schema(c: &mut Criterion) {
    let mut g = group!(c, "search_schema");
    let schema_short: Vec<&str> = vec!["cat", "TAG"];
    let schema_full: Vec<&str> = vec![
        "cat", "TAG",
        "body", "TEXT",
        "views", "NUMERIC",
        "e", "VECTOR", "FLAT", "6", "TYPE", "FLOAT32", "DIM", "128", "DISTANCE_METRIC", "L2",
    ];

    g.throughput(Throughput::Elements(2));
    g.bench_function("parse_field_defs_2", |b| {
        b.iter(|| black_box(parse_field_defs(&schema_short)))
    });
    g.throughput(Throughput::Elements(6));
    g.bench_function("parse_field_defs_6", |b| {
        b.iter(|| black_box(parse_field_defs(&schema_full)))
    });

    let def = index_def();
    g.throughput(Throughput::Elements(1));
    g.bench_function("index_matches_key_hit", |b| {
        b.iter(|| black_box(def.matches_key("d:000123")))
    });
    g.bench_function("index_matches_key_miss", |b| {
        b.iter(|| black_box(def.matches_key("x:000123")))
    });
    g.bench_function("index_field_lookup", |b| {
        b.iter(|| black_box(def.field("cat")))
    });
    g.bench_function("canonical_dtype", |b| {
        b.iter(|| black_box(canonical_dtype("float32")))
    });
    g.finish();
}

fn bench_numeric_match(c: &mut Criterion) {
    let mut g = group!(c, "search_numeric");
    let range = NumericRange {
        min: 0.0,
        min_excl: false,
        max: 1000.0,
        max_excl: false,
        has_min: true,
        has_max: true,
    };
    let vals: Vec<f64> = (0..1000).map(|v| (v * 7919 % 2000) as f64).collect();
    let mut i = 0usize;
    g.throughput(Throughput::Elements(1));
    g.bench_function("numeric_match_closed", |b| {
        b.iter(|| {
            i = (i + 1) % vals.len();
            black_box(numeric_match(&range, vals[i]))
        })
    });
    let open = NumericRange {
        min: 0.0,
        min_excl: false,
        max: 0.0,
        max_excl: false,
        has_min: true,
        has_max: false,
    };
    g.bench_function("numeric_match_min_only", |b| {
        b.iter(|| {
            i = (i + 1) % vals.len();
            black_box(numeric_match(&open, vals[i]))
        })
    });
    g.bench_function("range_matches_method", |b| {
        b.iter(|| {
            i = (i + 1) % vals.len();
            black_box(range.matches(vals[i]))
        })
    });
    g.finish();
}

fn bench_state_and_hooks(c: &mut Criterion) {
    let mut g = group!(c, "search_state_hooks");
    let state = fyro_db::search::SearchState::new();
    let def = index_def();

    g.throughput(Throughput::Elements(1));
    g.bench_function("state_create_index", |b| {
        b.iter_batched(
            || (),
            |()| {
                let _ = state.create(clone_def(&def));
            },
            BatchSize::PerIteration,
        )
    });
    let _ = state.create(clone_def(&def));
    g.bench_function("state_exists", |b| b.iter(|| black_box(state.exists("idx"))));
    g.bench_function("state_with_def", |b| {
        b.iter(|| {
            black_box(state.with_def("idx", |d| d.fields.len()))
        })
    });
    g.bench_function("state_def_arc", |b| b.iter(|| black_box(state.def_arc("idx"))));
    g.bench_function("state_list_names", |b| {
        b.iter(|| black_box(state.list_names()))
    });
    g.bench_function("state_version", |b| b.iter(|| black_box(state.version())));
    g.bench_function("state_alias_add_del", |b| {
        b.iter_batched(
            || {
                let _ = state.alias_del("a1");
            },
            |()| {
                let _ = state.alias_add("a1", "idx", true);
                let _ = state.alias_del("a1");
            },
            BatchSize::PerIteration,
        )
    });
    g.bench_function("state_alias_list", |b| {
        b.iter(|| black_box(state.alias_list()))
    });
    g.bench_function("cursor_create_put_read_del", |b| {
        b.iter(|| {
            let id = state.cursor_create();
            state.cursor_put(id, Vec::new());
            let _ = state.cursor_read(id, 10);
            black_box(state.cursor_del(id))
        })
    });

    // dirty-set (the map observer's pending-key set)
    let dirty = DirtySet::default();
    g.bench_function("dirty_mark", |b| {
        b.iter(|| {
            for n in 0..100 {
                dirty.mark(&format!("d:{n:06}"));
            }
            black_box(dirty.drain())
        })
    });
    g.bench_function("dirty_drain_empty", |b| b.iter(|| black_box(dirty.drain())));
    g.bench_function("dirty_mark_all", |b| {
        b.iter(|| {
            dirty.mark_all();
            black_box(dirty.drain())
        })
    });
    g.bench_function("dirty_is_clean", |b| b.iter(|| black_box(dirty.is_clean())));
    g.finish();
}

fn clone_def(def: &IndexDef) -> IndexDef {
    IndexDef {
        name: def.name.clone(),
        prefixes: def.prefixes.clone(),
        storage: def.storage,
        fields: def.fields.clone(),
        created_at_ms: def.created_at_ms,
        num_docs: std::sync::atomic::AtomicU64::new(0),
    }
}

// Cond construction is exercised via parse_query; a direct resolve() bench
// needs a populated FilterIndex, covered end-to-end by FT.SEARCH benches.

#[allow(dead_code)]
fn cond_build_helper() -> Cond {
    Cond::And(
        Box::new(Cond::Tag {
            field: "cat".to_owned(),
            any: vec!["t1".to_owned()],
        }),
        Box::new(Cond::Numeric {
            field: "views".to_owned(),
            range: NumericRange {
                min: 0.0,
                min_excl: false,
                max: 100.0,
                max_excl: false,
                has_min: true,
                has_max: true,
            },
        }),
    )
}

criterion_group!(
    benches,
    bench_tokens,
    bench_parse_query,
    bench_schema,
    bench_numeric_match,
    bench_state_and_hooks
);
criterion_main!(benches);
