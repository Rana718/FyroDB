//! fyro-vector kernel benchmarks: the pieces not already covered by
//! `core.rs` (which benches dot/l2 and HNSW) — norm/self-dot kernels, the
//! integer/popc kernels, element-type decode, and the distance helpers.
//! Run with: cargo bench --bench vector

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use fyro_db::search::{
    DistanceMetric, QueryDist, cosine_bytes, cosine_f32, distance, distance_bytes, ip_f32,
};
use fyro_db::storage::simd;
use fyro_db::storage::simd::convert::ElemType;
use std::hint::black_box;
use std::time::Duration;

fn f32_as_bytes(v: &[f32]) -> &[u8] {
    // benches can't depend on bytemuck directly; same layout cast
    unsafe { std::slice::from_raw_parts(v.as_ptr().cast::<u8>(), v.len() * 4) }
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

fn lcg(seed: &mut u64) -> f32 {
    *seed = seed
        .wrapping_mul(6364136223846793005)
        .wrapping_add(1442695040888963407);
    ((*seed >> 40) as f32 / (1u64 << 24) as f32) * 2.0 - 1.0
}

fn vecs(dim: usize, seed: u64) -> (Vec<f32>, Vec<f32>) {
    let mut s = seed;
    let a: Vec<f32> = (0..dim).map(|_| lcg(&mut s)).collect();
    let b: Vec<f32> = (0..dim).map(|_| lcg(&mut s)).collect();
    (a, b)
}

fn bench_kernels(c: &mut Criterion) {
    let mut g = group!(c, "vector_kernels");
    for dim in [128usize, 768] {
        let (va, vb) = vecs(dim, 11);
        g.throughput(Throughput::Bytes((dim * 4) as u64));
        g.bench_with_input(BenchmarkId::new("dot_self_f32", dim), &dim, |b, _| {
            b.iter(|| black_box(simd::dot_self_f32(black_box(&va), black_box(&vb))))
        });
        g.bench_with_input(BenchmarkId::new("norm_sq_f32", dim), &dim, |b, _| {
            b.iter(|| black_box(simd::norm_sq_f32(black_box(&va))))
        });
        g.bench_with_input(BenchmarkId::new("l2sq_f32", dim), &dim, |b, _| {
            b.iter(|| black_box(simd::l2sq_f32(black_box(&va), black_box(&vb))))
        });

        // integer / popcount kernels operate on different byte widths
        let ai8: Vec<i8> = va.iter().map(|x| (*x * 127.0) as i8).collect();
        let bi8: Vec<i8> = vb.iter().map(|x| (*x * 127.0) as i8).collect();
        g.throughput(Throughput::Bytes(dim as u64));
        g.bench_with_input(BenchmarkId::new("dot_i8_scalar", dim), &dim, |b, _| {
            b.iter(|| black_box(simd::dot_i8_scalar(black_box(&ai8), black_box(&bi8))))
        });

        let nplanes = dim / 64;
        let words = nplanes;
        let code: Vec<u64> = (0..words)
            .map(|p| (p as u64).wrapping_mul(0x9E3779B97F4A7C15))
            .collect();
        let planes: Vec<u64> = (0..nplanes * words)
            .map(|p| (p as u64).wrapping_add(1).wrapping_mul(0xBF58476D1CE4E5B9))
            .collect();
        g.bench_with_input(BenchmarkId::new("plane_popcount", dim), &dim, |b, _| {
            b.iter(|| {
                black_box(simd::plane_popcount_scalar(
                    black_box(&code),
                    black_box(&planes),
                    nplanes,
                ))
            })
        });
    }
    let (_, _) = vecs(1, 1);
    let mut bits: Vec<u8> = Vec::new();
    let (va, _) = vecs(128, 13);
    for v in &va {
        bits.extend_from_slice(&v.to_le_bytes());
    }
    let bytes_128 = bits;
    let dims = 128usize;
    let byte_counts: [(ElemType, usize); 5] = [
        (ElemType::Float32, 4),
        (ElemType::Float16, 2),
        (ElemType::BFloat16, 2),
        (ElemType::Int8, 1),
        (ElemType::UInt8, 1),
    ];
    for (ety, width) in byte_counts {
        g.throughput(Throughput::Bytes((dims * width) as u64));
        g.bench_function(format!("decode_{:?}_128d", ety), |b| {
            b.iter(|| black_box(ety.decode(black_box(&bytes_128), dims)))
        });
    }
    g.throughput(Throughput::Elements(1));
    let f16samples: Vec<u16> = (0..256).map(|k| ((k as f32) * 0.01).to_bits() as u16).collect();
    g.bench_function("f16_to_f32_batch_256", |b| {
        b.iter(|| {
            let mut n = 0f32;
            for h in &f16samples {
                n += simd::convert::f16_to_f32(*h);
            }
            black_box(n)
        })
    });
    g.bench_function("isa_name", |b| b.iter(|| black_box(simd::isa().name())));
    g.finish();
}
fn bench_distance(c: &mut Criterion) {
    let mut g = group!(c, "vector_distance");
    for dim in [128usize, 768] {
        let (va, vb) = vecs(dim, 23);
        let a_bytes: &[u8] = f32_as_bytes(&va);
        let b_bytes: &[u8] = f32_as_bytes(&vb);
        g.throughput(Throughput::Bytes((dim * 4) as u64));
        g.bench_with_input(BenchmarkId::new("cosine_f32", dim), &dim, |b, _| {
            b.iter(|| black_box(cosine_f32(black_box(&va), black_box(&vb))))
        });
        g.bench_with_input(BenchmarkId::new("ip_f32", dim), &dim, |b, _| {
            b.iter(|| black_box(ip_f32(black_box(&va), black_box(&vb))))
        });
        g.throughput(Throughput::Bytes((dim * 4) as u64));
        g.bench_with_input(BenchmarkId::new("cosine_bytes", dim), &dim, |b, _| {
            b.iter(|| black_box(cosine_bytes(black_box(a_bytes), black_box(b_bytes))))
        });
        for metric in [DistanceMetric::L2, DistanceMetric::Cosine, DistanceMetric::Ip] {
            g.bench_with_input(
                BenchmarkId::new("distance_dispatch", format!("{dim}_{metric:?}")),
                &dim,
                |b, _| {
                    b.iter(|| {
                        black_box(distance(
                            black_box(metric),
                            black_box(&va),
                            black_box(&vb),
                        ))
                    })
                },
            );
            g.bench_with_input(
                BenchmarkId::new("distance_bytes_dispatch", format!("{dim}_{metric:?}")),
                &dim,
                |b, _| {
                    b.iter(|| {
                        black_box(distance_bytes(
                            black_box(metric),
                            black_box(a_bytes),
                            black_box(b_bytes),
                        ))
                    })
                },
            );
        }
        let qd = QueryDist::new(DistanceMetric::Cosine, &va);
        g.bench_with_input(
            BenchmarkId::new("query_dist_cosine", dim),
            &dim,
            |b, _| {
                b.iter(|| black_box(qd.distance(black_box(&va), black_box(&vb))))
            },
        );
        g.bench_with_input(
            BenchmarkId::new("query_dist_cosine_bytes", dim),
            &dim,
            |b, _| {
                b.iter(|| black_box(qd.distance_bytes(black_box(a_bytes), black_box(b_bytes))))
            },
        );
    }
    g.finish();
}

criterion_group!(benches, bench_kernels, bench_distance);
criterion_main!(benches);
