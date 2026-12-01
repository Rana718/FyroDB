//! Before/after benchmarks for audit_v2_bench (N1-N21 optimization targets).

use fyro_db::commands;
use fyro_db::search::DistanceMetric;
use fyro_db::storage::geo::{GeoCenter, GeoSearchQuery, GeoShape, GeoUnit};
use fyro_db::storage::hnsw::HnswGraph;
use fyro_db::storage::store::Store;
use fyro_dbcache::query::compute_fingerprint;
use fyro_dbcache::row::{ColumnInfo, DbResultSet, DbRow, DbValue};
use fyro_dbcache::{DbCacheManager, MemoryStorage};
use rust_zmalloc::Zmalloc;
use std::hint::black_box;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

#[global_allocator]
static GLOBAL: Zmalloc = Zmalloc;

fn make_store() -> Arc<Store> {
   Arc::new(Store::with_config(16, 1_000_000))
}

fn exec(store: &Arc<Store>, parts: &[&str], out: &mut Vec<u8>) {
   out.clear();
   commands::execute(parts, store, out);
   assert!(
      !out.starts_with(b"-"),
      "cmd {:?} err: {}",
      parts.first(),
      String::from_utf8_lossy(out)
   );
}

fn live_alloc() -> usize {
   customhash::force_collect();
   rust_zmalloc::stats().allocated
}

fn report(name: &str, ops: usize, elapsed: Duration, alloc_delta: isize) {
   let secs = elapsed.as_secs_f64().max(1e-9);
   let rate = ops as f64 / secs;
   let us_op = (secs * 1e6) / ops.max(1) as f64;
   println!(
      "  {:<42} {:>8.2} ms | {:>10.1} op/s | {:>8.2} us/op | mem {:>+7.2} MB",
      name,
      secs * 1000.0,
      rate,
      us_op,
      alloc_delta as f64 / (1024.0 * 1024.0),
   );
}

fn bench_n1_lua_multi_script() {
   let store = make_store();
   let mut out = Vec::with_capacity(256);
   let scripts: Vec<String> = (0..16)
      .map(|i| format!("local s = 0\nfor k = 1, 10 do s = s + k + {i} end\nreturn s"))
      .collect();
   let mut shas = Vec::with_capacity(16);
   for s in &scripts {
      exec(&store, &["SCRIPT", "LOAD", s], &mut out);
      let resp = String::from_utf8(out.clone()).unwrap();
      let sha = resp
         .trim_start_matches("$40\r\n")
         .trim_end_matches("\r\n")
         .to_string();
      shas.push(sha);
   }
   for s in &shas {
      exec(&store, &["EVALSHA", s, "0"], &mut out);
   }
   let ops = 20_000;
   let mut next_new = 0usize;
   let t = Instant::now();
   for i in 0..ops {
      if i % 20 == 0 {
         next_new += 1;
         let fresh = format!("local x = {next_new}\nreturn x + 7");
         exec(&store, &["EVAL", &fresh, "0"], &mut out);
      } else {
         exec(&store, &["EVALSHA", &shas[i % shas.len()], "0"], &mut out);
      }
   }
   report("N1 EVALSHA+new EVAL interleaved 20k", ops, t.elapsed(), 0);
}

fn bench_n2_n3_n18_search() {
   let store = make_store();
   let mut out = Vec::with_capacity(4096);
   exec(
      &store,
      &[
         "FT.CREATE",
         "idx",
         "ON",
         "HASH",
         "PREFIX",
         "1",
         "doc:",
         "SCHEMA",
         "tag",
         "TAG",
         "body",
         "TEXT",
         "price",
         "NUMERIC",
      ],
      &mut out,
   );
   for i in 0..5_000 {
      let key = format!("doc:{i}");
      let tag = format!("t{}", i % 20);
      let body = if i % 10 == 0 {
         "alpha beta gamma rust search engine fast"
      } else {
         "delta epsilon zeta storage engine index"
      };
      let price = format!("{}", (i * 17) % 1000);
      exec(
         &store,
         &["HSET", &key, "tag", &tag, "body", body, "price", &price],
         &mut out,
      );
   }
   // Warm inverted index once before adding an unrelated TTL key.
   exec(
      &store,
      &[
         "FT.SEARCH",
         "idx",
         "@tag:{t0} @body:alpha",
         "NOCONTENT",
         "LIMIT",
         "0",
         "10",
      ],
      &mut out,
   );
   exec(
      &store,
      &["SET", "unrelated:ttl", "1", "EX", "3600"],
      &mut out,
   );

   let ops = 200;
   let t = Instant::now();
   for i in 0..ops {
      let q = format!("@tag:{{t{}}} @body:alpha", (i % 10) * 2);
      exec(
         &store,
         &["FT.SEARCH", "idx", &q, "NOCONTENT", "LIMIT", "0", "10"],
         &mut out,
      );
   }
   report(
      "N2 FT.SEARCH (5k docs + 1 TTL key) x200",
      ops,
      t.elapsed(),
      0,
   );

   exec(&store, &["DEL", "unrelated:ttl"], &mut out);
   let ops_bm25 = 500;
   let t_bm = Instant::now();
   for _ in 0..ops_bm25 {
      exec(
         &store,
         &[
            "FT.SEARCH",
            "idx",
            "@body:alpha beta gamma rust",
            "NOCONTENT",
            "LIMIT",
            "0",
            "10",
         ],
         &mut out,
      );
   }
   report(
      "N3 FT.SEARCH 4-term BM25 (5k docs) x500",
      ops_bm25,
      t_bm.elapsed(),
      0,
   );

   let ops_agg = 100;
   let t_agg = Instant::now();
   for _ in 0..ops_agg {
      exec(
         &store,
         &[
            "FT.AGGREGATE",
            "idx",
            "*",
            "LOAD",
            "1",
            "@price",
            "SORTBY",
            "2",
            "@price",
            "DESC",
            "LIMIT",
            "0",
            "10",
         ],
         &mut out,
      );
   }
   report(
      "N18 FT.AGGREGATE * SORTBY 5k x100",
      ops_agg,
      t_agg.elapsed(),
      0,
   );
}

fn bench_n4_zinterstore() {
   let store = make_store();
   let mut out = Vec::with_capacity(256);
   for k in ["z:a", "z:b"] {
      for i in 0..8_000 {
         let m = format!("m:{i}");
         let s = format!("{}", i % 500);
         exec(&store, &["ZADD", k, &s, &m], &mut out);
      }
   }
   let ops = 10;
   let t = Instant::now();
   for _ in 0..ops {
      exec(
         &store,
         &["ZINTERSTORE", "z:dst", "2", "z:a", "z:b"],
         &mut out,
      );
   }
   report("N4 ZINTERSTORE 8k x 8k x10", ops, t.elapsed(), 0);

   for i in 0..100 {
      let m = format!("m:{i}");
      exec(&store, &["ZADD", "z:small", "1", &m], &mut out);
   }
   let ops_s = 100;
   let t_s = Instant::now();
   for _ in 0..ops_s {
      exec(
         &store,
         &["ZINTERSTORE", "z:dst2", "2", "z:a", "z:small"],
         &mut out,
      );
   }
   report("N4 ZINTERSTORE 8k x 100 x100", ops_s, t_s.elapsed(), 0);
}

fn bench_n5_n21_intset_sunioncard() {
   let store = make_store();
   let mut out = Vec::with_capacity(256);
   let members: Vec<String> = (0..12_000)
      .map(|i| ((i * 7919) % 100_000).to_string())
      .collect();
   let t = Instant::now();
   for m in &members {
      exec(&store, &["SADD", "iset:a", m], &mut out);
   }
   report("N5 SADD 12k shuffled ints", 12_000, t.elapsed(), 0);

   for i in 0..2_000 {
      exec(&store, &["SADD", "iset:b", &i.to_string()], &mut out);
   }
   let ops_c = 500;
   let t_c = Instant::now();
   for _ in 0..ops_c {
      exec(&store, &["SUNIONCARD", "2", "iset:a", "iset:b"], &mut out);
   }
   report(
      "N21 SUNIONCARD int sets [12k, 2k] x500",
      ops_c,
      t_c.elapsed(),
      0,
   );
}

fn bench_n6_smallstr_append_setbit_hash() {
   let store = make_store();
   let mut out = Vec::with_capacity(256);
   let ops_app = 1_500;
   let t_a = Instant::now();
   for _ in 0..ops_app {
      exec(
         &store,
         &["APPEND", "grow:app", "0123456789abcdef0123456789abcdef"],
         &mut out,
      );
   }
   report("N6 APPEND 32B -> 48KiB x1500", ops_app, t_a.elapsed(), 0);

   let ops_sb = 2_000;
   let t_s = Instant::now();
   for i in 0..ops_sb {
      let bit = (i * 256).to_string();
      exec(&store, &["SETBIT", "grow:bm", &bit, "1"], &mut out);
   }
   report("N6 SETBIT sparse 0->64KiB x2000", ops_sb, t_s.elapsed(), 0);

   let keys: Vec<String> = (0..10_000)
      .map(|i| format!("key:long:utf8:prefix:{i:08}"))
      .collect();
   for k in &keys {
      store.set_string(k, "val", 0);
   }
   let probe_ops = 1_000_000;
   let t_h = Instant::now();
   for i in 0..probe_ops {
      out.clear();
      black_box(store.get_to_buf(&keys[i % keys.len()], &mut out));
   }
   report(
      "N6 SmallStr get_to_buf 29B key 1M",
      probe_ops,
      t_h.elapsed(),
      0,
   );
}

fn bench_n7_geo() {
   let store = make_store();
   let mut seed = 123456789u64;
   let mut pts = Vec::with_capacity(10_000);
   let members: Vec<String> = (0..10_000).map(|i| format!("city:{i}")).collect();
   for member in &members {
      seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
      let lon = (((seed >> 32) as f64) / (u32::MAX as f64)) * 340.0 - 170.0;
      seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
      let lat = (((seed >> 32) as f64) / (u32::MAX as f64)) * 150.0 - 75.0;
      pts.push((lon, lat, member.as_str()));
   }
   store
      .geoadd("geo:world", &pts, false, false, false)
      .unwrap();

   let ops = 400;
   let t = Instant::now();
   for i in 0..ops {
      let (lon, lat, _) = pts[i % pts.len()];
      let q = GeoSearchQuery {
         center: GeoCenter::LonLat(lon, lat),
         shape: GeoShape::Radius(25.0, GeoUnit::Km),
         asc: true,
         count: 10,
      };
      black_box(store.geosearch("geo:world", q).unwrap());
   }
   report(
      "N7 GEOSEARCH 10k radius 25km K=10 x400",
      ops,
      t.elapsed(),
      0,
   );
}

fn bench_n8_hll() {
   let store = make_store();
   let mut out = Vec::with_capacity(64);
   let a0 = live_alloc();
   for i in 0..1_000 {
      let k = format!("hll:{i}");
      exec(&store, &["PFADD", &k, "only_one"], &mut out);
   }
   let a1 = live_alloc();
   let mem_delta = a1 as isize - a0 as isize;
   let ops = 20_000;
   let t = Instant::now();
   for _ in 0..ops {
      exec(&store, &["PFCOUNT", "hll:0"], &mut out);
   }
   report(
      "N8 PFCOUNT 1k HLLs(1 elem) x20k",
      ops,
      t.elapsed(),
      mem_delta,
   );
}

fn bench_n9_n11_contention_mget() {
   let store = Arc::new(Store::with_config(64, 500_000));
   let mut out = Vec::with_capacity(256);
   for i in 0..10_000 {
      store.set_string(&format!("k:{i}"), "0123456789abcdef", 0);
   }
   let mget_ops = 100_000;
   let t_m = Instant::now();
   for _ in 0..mget_ops {
      exec(
         &store,
         &[
            "MGET", "k:1", "k:2", "k:3", "k:4", "k:5", "k:6", "k:7", "k:8",
         ],
         &mut out,
      );
   }
   report("N9 MGET 8 keys x100k", mget_ops, t_m.elapsed(), 0);

   store.set_string("ttl:keep", "1", u64::MAX / 2);
   let stop = Arc::new(AtomicBool::new(false));
   let t = Instant::now();
   let total_ops: usize = std::thread::scope(|sc| {
      let exp_stop = Arc::clone(&stop);
      let exp_store = Arc::clone(&store);
      let sweeper = sc.spawn(move || {
         let mut sh = 0usize;
         while !exp_stop.load(Ordering::Relaxed) {
            exp_store.cleanup_expired_shard(sh % 64, 0, 256);
            sh += 1;
            std::thread::yield_now();
         }
      });
      let mut handles = Vec::new();
      for tid in 0..4 {
         let s = Arc::clone(&store);
         handles.push(sc.spawn(move || {
            let mut buf = Vec::with_capacity(128);
            let per = 40_000;
            for i in 0..per {
               let idx = (tid * 997 + i) % 10_000;
               if i % 10 == 0 {
                  exec(
                     &s,
                     &["SET", &format!("k:{idx}"), "fedcba9876543210"],
                     &mut buf,
                  );
               } else if i % 20 == 1 {
                  exec(
                     &s,
                     &[
                        "MSET",
                        &format!("k:{idx}"),
                        "a",
                        &format!("k:{}", (idx + 1) % 10_000),
                        "b",
                     ],
                     &mut buf,
                  );
               } else {
                  exec(&s, &["GET", &format!("k:{idx}")], &mut buf);
               }
            }
            per
         }));
      }
      let sum: usize = handles.into_iter().map(|h| h.join().unwrap()).sum();
      stop.store(true, Ordering::Relaxed);
      sweeper.join().unwrap();
      sum
   });
   report(
      "N9/N11 4T mixed GET/SET/MSET + exp",
      total_ops,
      t.elapsed(),
      0,
   );
}

fn bench_n12_dbcache() {
   let a0 = live_alloc();
   let storage = Arc::new(MemoryStorage::default());
   let mgr = Arc::new(DbCacheManager::new(storage));
   let rs = DbResultSet {
      columns: vec![ColumnInfo {
         name: "id".into(),
         type_oid: 23,
      }],
      rows: vec![DbRow {
         values: vec![DbValue::Text("42".into())],
      }],
      rows_affected: 1,
   };
   let tables = vec!["users".to_string()];
   let hot_fp = compute_fingerprint("SELECT id FROM users WHERE id = 1");
   mgr.store_cached_query("q", &tables, hot_fp, &rs, 60_000);
   let ops = 200_000;
   let t = Instant::now();
   for i in 0..ops {
      if i % 200 == 0 {
         let fill_fp = compute_fingerprint(&format!("SELECT id FROM orders WHERE id = {i}"));
         mgr.store_cached_query("q", &["orders".to_string()], fill_fp, &rs, 60_000);
      }
      black_box(mgr.get_encoded("q", "users", hot_fp));
   }
   let a1 = live_alloc();
   report(
      "N12 dbcache get_encoded w/ fills x200k",
      ops,
      t.elapsed(),
      a1 as isize - a0 as isize,
   );
}

fn bench_n14_n15_stream_json() {
   let store = make_store();
   let mut out = Vec::with_capacity(16 * 1024);
   for i in 1..=300 {
      let id = format!("{i}-0");
      exec(
         &store,
         &[
            "XADD", "st:rng", &id, "f1", "val1", "f2", "val2", "f3", "val3",
         ],
         &mut out,
      );
   }
   let ops_st = 2_000;
   let t_st = Instant::now();
   for _ in 0..ops_st {
      exec(
         &store,
         &["XRANGE", "st:rng", "-", "+", "COUNT", "50"],
         &mut out,
      );
   }
   report(
      "N14 XRANGE COUNT 50 (3 fields) x2k",
      ops_st,
      t_st.elapsed(),
      0,
   );

   let mut json = String::from("{");
   for i in 0..64 {
      if i > 0 {
         json.push(',');
      }
      json.push_str(&format!(
         "\"k{i}\":{{\"sub\":\"hello world {i}\",\"num\":{i}}}"
      ));
   }
   json.push('}');
   exec(&store, &["JSON.SET", "j:doc", ".", &json], &mut out);
   let ops_j = 5_000;
   let t_j = Instant::now();
   for _ in 0..ops_j {
      exec(&store, &["JSON.GET", "j:doc", "$.k32.num"], &mut out);
      exec(&store, &["JSON.SET", "j:doc", "$.k32.num", "999"], &mut out);
   }
   report(
      "N15 JSON.GET+JSON.SET (64-key doc) x5k",
      ops_j * 2,
      t_j.elapsed(),
      0,
   );
}

fn bench_n19_n21_cosine_volatile_crc() {
   let mut s = 42u64;
   let mut lcg = || {
      s = s
         .wrapping_mul(6364136223846793005)
         .wrapping_add(1442695040888963407);
      ((s >> 40) as f32 / (1u64 << 24) as f32) * 2.0 - 1.0
   };
   let n = 10_000;
   let dim = 128;
   let vecs: Vec<Vec<f32>> = (0..n).map(|_| (0..dim).map(|_| lcg()).collect()).collect();
   let t_b = Instant::now();
   let g = HnswGraph::new(DistanceMetric::Cosine, dim, 16, 200);
   let ids: Vec<usize> = (0..n).collect();
   for (i, v) in vecs.iter().enumerate() {
      g.prepare(i, v);
   }
   g.build_links(&ids, num_cpus::get(), &mut |_| {});
   report("N19 Cosine HNSW build 10k 128d", n, t_b.elapsed(), 0);

   let ops_h = 2_000;
   let t_s = Instant::now();
   for i in 0..ops_h {
      black_box(g.search(&vecs[i % vecs.len()], 10, 64));
   }
   report(
      "N19 Cosine HNSW search 10k (ef=64) x2k",
      ops_h,
      t_s.elapsed(),
      0,
   );

   let store = make_store();
   let mut out = Vec::with_capacity(256);
   for i in 0..1_000 {
      exec(
         &store,
         &[
            "HSETEX",
            "vh:1",
            "EX",
            "3600",
            "FIELDS",
            "1",
            &format!("f:{i}"),
            "v",
         ],
         &mut out,
      );
   }
   let ops_vh = 20_000;
   let t_vh = Instant::now();
   for _ in 0..ops_vh {
      exec(&store, &["HLEN", "vh:1"], &mut out);
   }
   report(
      "N21 VolatileHash HLEN (1k fields) x20k",
      ops_vh,
      t_vh.elapsed(),
      0,
   );

   let ops_l = 10_000;
   for i in 0..ops_l {
      exec(&store, &["LPUSH", "bl:q", &format!("v{i}")], &mut out);
   }
   let t_bl = Instant::now();
   for _ in 0..ops_l {
      exec(&store, &["LPOP", "bl:q"], &mut out);
   }
   report("N13 List LPOP 10k baseline", ops_l, t_bl.elapsed(), 0);
}

fn main() {
   println!("================================================================================");
   println!("              FyroDB Audit v2 Targeted Micro-Benchmark Suite                    ");
   println!("================================================================================");
   bench_n1_lua_multi_script();
   bench_n2_n3_n18_search();
   bench_n4_zinterstore();
   bench_n5_n21_intset_sunioncard();
   bench_n6_smallstr_append_setbit_hash();
   bench_n7_geo();
   bench_n8_hll();
   bench_n9_n11_contention_mget();
   bench_n12_dbcache();
   bench_n14_n15_stream_json();
   bench_n19_n21_cosine_volatile_crc();
}
