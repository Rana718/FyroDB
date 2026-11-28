//! RESP wire-format benchmarks: request parser, response encoders, RESP3
//! writers, and the shared glob/float helpers. Run with: cargo bench --bench resp

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};
use fyro_db::utils::parser::{ParseResult, RespParser};
use fyro_db::utils::resp;
use fyro_db::utils::resp3;
use fyro_db::utils::util::{format_float, glob_match};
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

/// Fresh parser with `wire` loaded, mirroring the core bench setup.
fn make_parser(wire: &[u8]) -> RespParser {
    let mut p = RespParser::new();
    let _ = p.read_buf();
    while p.rbuf.len() < wire.len() + 1024 {
        p.rbuf.resize(p.rbuf.len() * 2 + 4096, 0);
    }
    p.rbuf[..wire.len()].copy_from_slice(&wire);
    p.did_fill(wire.len());
    p
}

fn parse_all(p: &mut RespParser) -> usize {
    let mut n = 0;
    while let ParseResult::Complete = p.parse_one() {
        n += p.parts_raw.len();
    }
    n
}

fn wire_sets(count: usize, val: &str) -> Vec<u8> {
    let mut wire = Vec::new();
    for i in 0..count {
        let key = format!("key:{i}");
        wire.extend_from_slice(
            format!(
                "*3\r\n$3\r\nSET\r\n${}\r\n{key}\r\n${}\r\n{val}\r\n",
                key.len(),
                val.len()
            )
            .as_bytes(),
        );
    }
    wire
}

fn wire_gets(count: usize) -> Vec<u8> {
    let mut wire = Vec::new();
    for i in 0..count {
        let key = format!("key:{i}");
        wire.extend_from_slice(format!("*2\r\n$3\r\nGET\r\n${}\r\n{key}\r\n", key.len()).as_bytes());
    }
    wire
}

fn wire_hset_64() -> Vec<u8> {
    let mut wire = Vec::new();
    wire.extend_from_slice(format!("*{}\r\n", 2 + 2 * 64).as_bytes());
    wire.extend_from_slice(b"$4\r\nHSET\r\n$4\r\nhkey\r\n");
    for f in 0..64 {
        wire.extend_from_slice(format!("$3\r\nf{f}\r\n$8\r\nval{f:05}\r\n").as_bytes());
    }
    wire
}

fn bench_parse(c: &mut Criterion) {
    let mut g = group!(c, "resp_parse");

    let one = wire_sets(1, "0123456789abcdef");
    g.throughput(Throughput::Elements(1));
    g.bench_function("single_set", |b| {
        b.iter_batched(
            || make_parser(&one),
            |mut p| black_box(parse_all(&mut p)),
            BatchSize::SmallInput,
        )
    });

    for (name, wire) in [
        ("pipeline_64_set", wire_sets(64, "0123456789abcdef")),
        ("pipeline_128_set", wire_sets(128, "0123456789abcdef")),
        ("pipeline_128_get", wire_gets(128)),
    ] {
        let n = wire.len();
        g.throughput(Throughput::Bytes(n as u64));
        g.bench_function(name, |b| {
            b.iter_batched(
                || make_parser(&wire),
                |mut p| black_box(parse_all(&mut p)),
                BatchSize::LargeInput,
            )
        });
    }

    let big = wire_sets(8, &"v".repeat(1024));
    g.throughput(Throughput::Bytes(big.len() as u64));
    g.bench_function("pipeline_8_value_1kb", |b| {
        b.iter_batched(
            || make_parser(&big),
            |mut p| black_box(parse_all(&mut p)),
            BatchSize::LargeInput,
        )
    });

    let hset = wire_hset_64();
    g.throughput(Throughput::Elements(1));
    g.bench_function("hset_64_fields", |b| {
        b.iter_batched(
            || make_parser(&hset),
            |mut p| black_box(parse_all(&mut p)),
            BatchSize::SmallInput,
        )
    });

    // Same 128-command pipeline delivered in 16-byte chunks: measures the
    // incremental re-scan cost on top of the one-shot parser.
    let wire = wire_sets(128, "0123456789abcdef");
    g.throughput(Throughput::Bytes(wire.len() as u64));
    g.bench_function("pipeline_128_chunked_16b", |b| {
        b.iter_batched(
            || {
                let mut p = RespParser::new();
                let _ = p.read_buf();
                while p.rbuf.len() < wire.len() + 1024 {
                    p.rbuf.resize(p.rbuf.len() * 2 + 4096, 0);
                }
                p
            },
            |mut p| {
                let mut n = 0;
                for chunk in wire.chunks(16) {
                    let buf = p.read_buf();
                    buf[..chunk.len()].copy_from_slice(chunk);
                    p.did_fill(chunk.len());
                    while let ParseResult::Complete = p.parse_one() {
                        n += p.parts_raw.len();
                    }
                }
                black_box(n)
            },
            BatchSize::LargeInput,
        )
    });
    g.finish();
}

fn bench_encode(c: &mut Criterion) {
    let mut g = group!(c, "resp_encode");
    let mut out = Vec::with_capacity(8192);
    let small = "0123456789abcdef";
    let big = "x".repeat(1024);
    let strs: Vec<String> = (0..100).map(|i| format!("member:{i}")).collect();

    g.throughput(Throughput::Elements(1));
    g.bench_function("write_ok", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_ok(&mut out));
        })
    });
    g.bench_function("write_err_32b", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_err(&mut out, "ERR some error message here"));
        })
    });
    g.throughput(Throughput::Bytes(small.len() as u64));
    g.bench_function("write_bulk_16b", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_bulk(&mut out, small));
        })
    });
    g.throughput(Throughput::Bytes(1024));
    g.bench_function("write_bulk_1kb", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_bulk(&mut out, &big));
        })
    });
    g.bench_function("write_bulk_bytes_1kb", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_bulk_bytes(&mut out, big.as_bytes()));
        })
    });
    g.throughput(Throughput::Elements(1));
    g.bench_function("write_integer", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_integer(&mut out, -123456789));
        })
    });
    g.bench_function("write_usize", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_usize(&mut out, 987654321));
        })
    });
    g.bench_function("write_i64", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_i64(&mut out, -9876543210));
        })
    });
    g.bench_function("write_boolean", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_boolean(&mut out, true));
        })
    });
    g.bench_function("write_opt_bulk_some", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_opt_bulk(&mut out, Some(small.to_owned())));
        })
    });
    g.bench_function("write_opt_bulk_none", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_opt_bulk(&mut out, None));
        })
    });

    let arr: Vec<String> = strs.clone();
    g.throughput(Throughput::Elements(100));
    g.bench_function("write_array_100x16b", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_array(&mut out, &arr));
        })
    });
    let opts: Vec<Option<String>> = (0..100)
        .map(|i| if i % 3 == 0 { None } else { Some(format!("v{i}")) })
        .collect();
    g.bench_function("write_opt_array_100", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_opt_array(&mut out, &opts));
        })
    });
    g.bench_function("write_array_header", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_array_header(&mut out, 100));
        })
    });
    g.bench_function("write_wrong_args", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp::write_wrong_args(&mut out, "set"));
        })
    });

    let floats = ["3.14", "-0.125", "1e10", "0.1", "123456.789", "abc"];
    let mut fi = 0usize;
    g.throughput(Throughput::Elements(1));
    g.bench_function("fast_parse_f64", |b| {
        b.iter(|| {
            fi = (fi + 1) % floats.len();
            black_box(resp::fast_parse_f64(floats[fi]))
        })
    });
    g.bench_function("fast_parse_f64_bytes", |b| {
        b.iter(|| {
            fi = (fi + 1) % floats.len();
            black_box(resp::fast_parse_f64_bytes(floats[fi].as_bytes()))
        })
    });
    g.finish();
}

fn bench_glob_float(c: &mut Criterion) {
    let mut g = group!(c, "resp_util");
    let inputs: Vec<String> = (0..1000).map(|i| format!("s:{i:06}")).collect();
    let mut i = 0usize;

    for pat in ["s:*", "user:*:profile", "*mid*", "s:0000??", "s:000000"] {
        g.bench_function(format!("glob_match_{pat}"), |b| {
            b.iter(|| {
                i = (i + 7919) % inputs.len();
                black_box(glob_match(pat, &inputs[i]))
            })
        });
    }

    let floats = [0.1, 1.5, -2.25, 1234.5678, 1e-5, 0.0, f64::MAX, 123456789.123456789];
    let mut fi = 0usize;
    g.bench_function("format_float", |b| {
        b.iter(|| {
            fi = (fi + 1) & 7;
            black_box(format_float(floats[fi]))
        })
    });
    g.finish();
}

fn bench_resp3(c: &mut Criterion) {
    let mut g = group!(c, "resp3_encode");
    let mut out = Vec::with_capacity(4096);
    let data = "some verbatim payload bytes";

    g.throughput(Throughput::Elements(1));
    g.bench_function("write_null", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp3::write_null(&mut out));
        })
    });
    g.bench_function("write_boolean_r3", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp3::write_boolean_r3(&mut out, true));
        })
    });
    g.bench_function("write_double", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp3::write_double(&mut out, 3.14159));
        })
    });
    g.bench_function("write_big_number", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp3::write_big_number(&mut out, "12345678901234567890"));
        })
    });
    g.bench_function("write_verbatim_string", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp3::write_verbatim_string(&mut out, "txt", data));
        })
    });
    g.bench_function("write_map_header", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp3::write_map_header(&mut out, 64));
        })
    });
    g.bench_function("write_set_header", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp3::write_set_header(&mut out, 64));
        })
    });
    g.bench_function("write_push_header", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp3::write_push_header(&mut out, 2));
        })
    });
    g.bench_function("write_attribute_header", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp3::write_attribute_header(&mut out, 2));
        })
    });
    g.bench_function("write_hello_resp3", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp3::write_hello_resp3(&mut out));
        })
    });
    g.bench_function("write_integer_r3", |b| {
        b.iter(|| {
            out.clear();
            black_box(resp3::write_integer(&mut out, -42));
        })
    });
    g.finish();
}

criterion_group!(benches, bench_parse, bench_encode, bench_glob_float, bench_resp3);
criterion_main!(benches);
