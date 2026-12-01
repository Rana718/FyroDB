// Micro-benchmarks and memory deltas for post-0.6.0 extension and AI commands.

use fyro_db::commands;
use fyro_db::storage::store::{Store, rss_bytes};
use fyro_semcache::openai::SseCollector;
use fyro_semcache::{HashEmbedder, SemCacheConfig, SemanticCache};
use rust_zmalloc::Zmalloc;
use std::hint::black_box;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[global_allocator]
static GLOBAL: Zmalloc = Zmalloc;

fn run(store: &Arc<Store>, parts: &[&str], out: &mut Vec<u8>) {
   out.clear();
   commands::execute(parts, store, out);
}

fn mb(bytes: usize) -> f64 {
   bytes as f64 / (1024.0 * 1024.0)
}

fn zmalloc_live() -> usize {
   customhash::force_collect();
   rust_zmalloc::stats().allocated
}

fn report(name: &str, ops: usize, elapsed: Duration, alloc_delta: isize, rss_delta: isize) {
   let secs = elapsed.as_secs_f64().max(1e-9);
   let rate = ops as f64 / secs;
   let us_op = (secs * 1e6) / ops.max(1) as f64;
   println!(
      "  {:<40} {:>8.2} ms | {:>9.1} k/s | {:>7.2} us/op | zmalloc {:>+7.2} MB | rss {:>+7.2} MB",
      name,
      secs * 1000.0,
      rate / 1000.0,
      us_op,
      alloc_delta as f64 / (1024.0 * 1024.0),
      rss_delta as f64 / (1024.0 * 1024.0),
   );
}

fn make_vec_str(seed: usize, dims: usize) -> String {
   let mut s = String::with_capacity(dims * 8);
   for d in 0..dims {
      if d > 0 {
         s.push(',');
      }
      let v = (((seed * 31 + d * 17) % 1000) as f32) / 500.0 - 1.0;
      s.push_str(&format!("{v:.3}"));
   }
   s
}

fn bench_hash_ttl() {
   let store = Arc::new(Store::new());
   let mut out = Vec::with_capacity(256);
   let fields: Vec<String> = (0..1_000).map(|i| format!("f:{i}")).collect();
   let a0 = zmalloc_live();
   let r0 = rss_bytes();
   let t0 = Instant::now();
   for k_idx in 0..10 {
      let key = format!("ht:{k_idx}");
      for f in &fields {
         run(
            &store,
            &["HSETEX", &key, "EX", "3600", "FIELDS", "1", f, "val"],
            &mut out,
         );
      }
   }
   assert!(!out.starts_with(b"-"), "{}", String::from_utf8_lossy(&out));
   let a1 = zmalloc_live();
   let r1 = rss_bytes();
   report(
      "HSETEX 10k fields",
      10_000,
      t0.elapsed(),
      a1 as isize - a0 as isize,
      r1 as isize - r0 as isize,
   );

   let t1 = Instant::now();
   for i in 0..500 {
      let key = format!("ht:{}", i % 10);
      run(&store, &["HGETALL", &key], &mut out);
   }
   assert!(!out.starts_with(b"-"));
   report("HGETALL volatile 1k-field x500", 500, t1.elapsed(), 0, 0);
}

fn bench_vset() {
   let vecs: Vec<String> = (0..1_500).map(|i| make_vec_str(i, 128)).collect();
   let elems: Vec<String> = (0..1_500).map(|i| format!("e:{i}")).collect();
   let attrs: Vec<String> = (0..1_500)
      .map(|i| {
         format!(
            r#"{{"cat":"{}","n":{i}}}"#,
            if i % 20 == 0 { "a" } else { "b" }
         )
      })
      .collect();
   let mut out = Vec::with_capacity(512);

   for (label, quant) in [
      ("VADD 1500x128d NOQUANT", "NOQUANT"),
      ("VADD 1500x128d Q8", "Q8"),
   ] {
      let store = Arc::new(Store::new());
      let a0 = zmalloc_live();
      let r0 = rss_bytes();
      let t0 = Instant::now();
      for i in 0..1_500 {
         run(
            &store,
            &[
               "VADD", "vs", &vecs[i], &elems[i], quant, "SETATTR", &attrs[i],
            ],
            &mut out,
         );
         assert!(
            !out.starts_with(b"-"),
            "vadd err: {}",
            String::from_utf8_lossy(&out)
         );
      }
      let a1 = zmalloc_live();
      let r1 = rss_bytes();
      report(
         label,
         1_500,
         t0.elapsed(),
         a1 as isize - a0 as isize,
         r1 as isize - r0 as isize,
      );

      if quant == "Q8" {
         let t_u = Instant::now();
         for i in 0..200 {
            run(
               &store,
               &["VSIM", "vs", "ELE", &elems[i % 100], "COUNT", "10"],
               &mut out,
            );
         }
         assert!(!out.starts_with(b"-"));
         report("VSIM unfiltered Q8 x200", 200, t_u.elapsed(), 0, 0);

         let t_f = Instant::now();
         for i in 0..200 {
            run(
               &store,
               &[
                  "VSIM",
                  "vs",
                  "ELE",
                  &elems[i % 100],
                  "COUNT",
                  "10",
                  "FILTER",
                  ".cat == \"a\"",
               ],
               &mut out,
            );
         }
         assert!(
            !out.starts_with(b"-"),
            "vsim filter err: {}",
            String::from_utf8_lossy(&out)
         );
         report("VSIM filtered Q8 x200", 200, t_f.elapsed(), 0, 0);
      }
   }
}

fn bench_sketches() {
   let store = Arc::new(Store::new());
   let mut out = Vec::with_capacity(256);
   let keys: Vec<String> = (0..20_000).map(|i| format!("item:{i}")).collect();

   run(&store, &["BF.RESERVE", "bf", "0.01", "50000"], &mut out);
   let a0 = zmalloc_live();
   let t0 = Instant::now();
   for k in &keys {
      run(&store, &["BF.ADD", "bf", k], &mut out);
   }
   let a1 = zmalloc_live();
   report(
      "BF.ADD 20k",
      20_000,
      t0.elapsed(),
      a1 as isize - a0 as isize,
      0,
   );

   let t1 = Instant::now();
   for k in &keys {
      run(&store, &["BF.EXISTS", "bf", k], &mut out);
   }
   report("BF.EXISTS 20k", 20_000, t1.elapsed(), 0, 0);

   run(&store, &["CF.RESERVE", "cf", "1024"], &mut out);
   let mut cf_ok = 0usize;
   let a_cf0 = zmalloc_live();
   let t_cf = Instant::now();
   for i in 0..50_000 {
      let item = format!("ck:{i}");
      run(&store, &["CF.ADD", "cf", &item], &mut out);
      if out == b":1\r\n" {
         cf_ok += 1;
      } else {
         break;
      }
   }
   let a_cf1 = zmalloc_live();
   report(
      &format!("CF.ADD scale (fit={cf_ok})"),
      cf_ok.max(1),
      t_cf.elapsed(),
      a_cf1 as isize - a_cf0 as isize,
      0,
   );

   for src in ["cm1", "cm2", "cm3", "cm4"] {
      run(&store, &["CMS.INITBYDIM", src, "32768", "5"], &mut out);
   }
   let t_cms = Instant::now();
   for key in keys.iter().take(10_000) {
      run(&store, &["CMS.INCRBY", "cm1", key, "1"], &mut out);
   }
   report("CMS.INCRBY 10k", 10_000, t_cms.elapsed(), 0, 0);

   let a2 = zmalloc_live();
   let t_m = Instant::now();
   for _ in 0..30 {
      run(
         &store,
         &["CMS.MERGE", "cm_dst", "4", "cm1", "cm2", "cm3", "cm4"],
         &mut out,
      );
   }
   let a3 = zmalloc_live();
   report(
      "CMS.MERGE 4x(32kx5) x30",
      30,
      t_m.elapsed(),
      a3 as isize - a2 as isize,
      0,
   );

   // Force bucket collision against a moderately heavy count so decay loop runs.
   run(
      &store,
      &["TOPK.RESERVE", "tk", "5", "1", "7", "0.9"],
      &mut out,
   );
   assert_eq!(&out, b"+OK\r\n");
   run(
      &store,
      &["TOPK.INCRBY", "tk", "heavy_holder", "80"],
      &mut out,
   );
   let t_tk = Instant::now();
   for i in 0..200 {
      let k = format!("chal:{i}");
      run(&store, &["TOPK.INCRBY", "tk", &k, "65000"], &mut out);
   }
   report("TOPK.INCRBY +65k colliding x200", 200, t_tk.elapsed(), 0, 0);
}

fn bench_batch_stream() {
   let store = Arc::new(Store::new());
   let mut out = Vec::with_capacity(256);

   let vals: Vec<String> = (0..5_000).map(|i| format!("v:{i}")).collect();
   let mut sadd_huge: Vec<&str> = Vec::with_capacity(5_002);
   sadd_huge.extend_from_slice(&["SADD", "s:huge"]);
   for v in &vals {
      sadd_huge.push(v);
   }
   run(&store, &sadd_huge, &mut out);
   run(&store, &["SADD", "s:tiny", "v:1", "v:2"], &mut out);

   let t_su = Instant::now();
   for _ in 0..500 {
      run(&store, &["SUNIONCARD", "2", "s:tiny", "s:huge"], &mut out);
   }
   report("SUNIONCARD [2, 5k] x500", 500, t_su.elapsed(), 0, 0);

   let t_lm = Instant::now();
   for i in 0..10_000 {
      run(&store, &["LPUSH", "l:src", &vals[i % 100]], &mut out);
      run(
         &store,
         &["LMOVEM", "l:src", "l:dst", "LEFT", "RIGHT", "1"],
         &mut out,
      );
   }
   report("LPUSH+LMOVEM 10k", 10_000, t_lm.elapsed(), 0, 0);

   // Seed 2,000 nacked stream items and consume 300x COUNT 1.
   let mut ids = Vec::with_capacity(2_000);
   for i in 1..=2_000u64 {
      let id = format!("{i}-0");
      run(&store, &["XADD", "st", &id, "f", "v"], &mut out);
      ids.push(id);
   }
   run(&store, &["XGROUP", "CREATE", "st", "grp", "0"], &mut out);
   run(
      &store,
      &[
         "XREADGROUP",
         "GROUP",
         "grp",
         "c1",
         "COUNT",
         "2000",
         "STREAMS",
         "st",
         ">",
      ],
      &mut out,
   );
   let mut nack_cmd: Vec<&str> = vec!["XNACK", "st", "grp", "c1"];
   for id in &ids {
      nack_cmd.push(id);
   }
   run(&store, &nack_cmd, &mut out);
   let t_xn = Instant::now();
   for _ in 0..300 {
      run(
         &store,
         &[
            "XREADGROUP",
            "GROUP",
            "grp",
            "c2",
            "COUNT",
            "1",
            "STREAMS",
            "st",
            ">",
         ],
         &mut out,
      );
   }
   report("XREADGROUP nacked COUNT 1 x300", 300, t_xn.elapsed(), 0, 0);
}

fn bench_ai_commands() {
   let store = Arc::new(Store::new());
   let mut out = Vec::with_capacity(1024);

   let t_thr = Instant::now();
   for _ in 0..20_000 {
      run(
         &store,
         &[
            "AI.THROTTLE",
            "tenant:1",
            "RPM",
            "100000",
            "TPM",
            "10000000",
            "TOKENS",
            "50",
         ],
         &mut out,
      );
   }
   report("AI.THROTTLE 20k checks", 20_000, t_thr.elapsed(), 0, 0);

   let a0 = zmalloc_live();
   let t_dry = Instant::now();
   for i in 0..5_000 {
      let tenant = format!("dry:{i}");
      run(
         &store,
         &["AI.THROTTLE", &tenant, "RPM", "100", "DRYRUN"],
         &mut out,
      );
   }
   let a1 = zmalloc_live();
   report(
      "AI.THROTTLE 5k unique DRYRUN",
      5_000,
      t_dry.elapsed(),
      a1 as isize - a0 as isize,
      0,
   );

   let t_id = Instant::now();
   for i in 0..10_000 {
      let key = format!("idem:{i}");
      run(&store, &["AI.IDEMPOTENT", &key, "TTL", "60"], &mut out);
      run(&store, &["AI.IDEMPOTENT.COMPLETE", &key, "ok"], &mut out);
      run(&store, &["AI.IDEMPOTENT.RELEASE", &key], &mut out);
   }
   report(
      "AI.IDEMPOTENT acq+comp+rel 10k",
      10_000,
      t_id.elapsed(),
      0,
      0,
   );

   for i in 0..20_000 {
      let k = format!("bg:{i}");
      store.set_string(&k, "x", 0);
   }
   let schema = r#"{"type":"object","required":["a","tags"],"properties":{"a":{"type":"integer"},"tags":{"type":"array","uniqueItems":true}}}"#;
   run(&store, &["AI.SCHEMA.SET", "tool", schema], &mut out);
   let doc = r#"{"a":1,"tags":["t1","t2","t3","t4","t5","t6","t7","t8","t9","t10","t11","t12","t13","t14","t15","t16","t17","t18","t19","t20"]}"#;

   let t_val = Instant::now();
   for i in 0..5_000 {
      let rk = format!("res:{i}");
      run(&store, &["AI.TOOLRESULT.SET", &rk, "tool", doc], &mut out);
   }
   report("AI.TOOLRESULT.SET 5k", 5_000, t_val.elapsed(), 0, 0);

   let t_list = Instant::now();
   for _ in 0..200 {
      run(&store, &["AI.SCHEMA.LIST"], &mut out);
   }
   report(
      "AI.SCHEMA.LIST (20k bg keys) x200",
      200,
      t_list.elapsed(),
      0,
      0,
   );

   for i in 0..20 {
      run(
         &store,
         &[
            "AI.MEMORY.APPEND",
            "s1",
            "user",
            &format!("turn {i}"),
            "WINDOW",
            "20",
         ],
         &mut out,
      );
   }
   for i in 0..200 {
      run(
         &store,
         &[
            "AI.MEMORY.REMEMBER",
            "s1",
            &format!("f:{i}"),
            &format!("fact number {i} password reset"),
         ],
         &mut out,
      );
   }
   let t_mem = Instant::now();
   for _ in 0..500 {
      run(
         &store,
         &[
            "AI.MEMORY.CONTEXT",
            "s1",
            "TEXT",
            "password",
            "K",
            "5",
            "TURNS",
            "20",
            "FORMAT",
            "JSON",
         ],
         &mut out,
      );
   }
   report("AI.MEMORY.CONTEXT JSON x500", 500, t_mem.elapsed(), 0, 0);

   let t_task = Instant::now();
   for i in 0..2_000 {
      let id = format!("t:{i}");
      run(
         &store,
         &["AI.TASK.PUSH", "b1", "payload", "PRIORITY", "5", "ID", &id],
         &mut out,
      );
      run(
         &store,
         &["AI.TASK.CLAIM", "b1", "w1", "LEASE", "10000"],
         &mut out,
      );
      run(
         &store,
         &["AI.TASK.ACK", "b1", &id, "CONSUMER", "w1"],
         &mut out,
      );
   }
   report("AI.TASK push+claim+ack 2k", 2_000, t_task.elapsed(), 0, 0);
}

fn bench_semcache() {
   let emb = HashEmbedder::new(384);
   let prompt =
      "How do I reset my production Kubernetes ingress TLS certificate before expiration?";
   let t_emb = Instant::now();
   for _ in 0..10_000 {
      black_box(emb.embed_text(prompt));
   }
   report(
      "HashEmbedder::embed_text 10k",
      10_000,
      t_emb.elapsed(),
      0,
      0,
   );

   let cfg = SemCacheConfig {
      ttl: Duration::from_millis(1),
      max_entries: 64,
      ..Default::default()
   };
   let cache = SemanticCache::new(cfg);
   let v = vec![0.1f32; 384];
   let a0 = zmalloc_live();
   let r0 = rss_bytes();
   let t_sc = Instant::now();
   for turn in 0..500u64 {
      cache.store_vector("acme", turn, prompt, &v, vec![b'x'; 256], None);
   }
   std::thread::sleep(Duration::from_millis(5));
   let swept = cache.sweep();
   let a1 = zmalloc_live();
   let r1 = rss_bytes();
   let snap = cache.stats();
   report(
      &format!("SemCache 500 scopes swp={swept} pt={}", snap.partitions),
      500,
      t_sc.elapsed(),
      a1 as isize - a0 as isize,
      r1 as isize - r0 as isize,
   );

   let fifo = SemanticCache::new(SemCacheConfig {
      ttl: Duration::from_secs(3600),
      max_entries: 50,
      ..Default::default()
   });
   let a2 = zmalloc_live();
   let t_fifo = Instant::now();
   for i in 0..2_000 {
      let p = format!("unique prompt {i}");
      fifo.store_vector("t", 0, &p, &v, vec![b'y'; 128], None);
   }
   fifo.sweep();
   let a3 = zmalloc_live();
   report(
      "SemCache 2k FIFO churn (max=50)",
      2_000,
      t_fifo.elapsed(),
      a3 as isize - a2 as isize,
      0,
   );

   let mut sse_blob = Vec::new();
   for i in 0..400 {
      sse_blob.extend_from_slice(
         format!("data: {{\"id\":\"x\",\"choices\":[{{\"index\":0,\"delta\":{{\"content\":\"tok{i} \"}}}}]}}\n\n").as_bytes(),
      );
   }
   sse_blob.extend_from_slice(b"data: [DONE]\n\n");
   let t_sse = Instant::now();
   for _ in 0..100 {
      let mut col = SseCollector::default();
      for chunk in sse_blob.chunks(64) {
         col.feed(chunk);
      }
      black_box(col.into_completion());
   }
   report("SseCollector 400-line x100", 100, t_sse.elapsed(), 0, 0);
}

fn main() {
   println!(
      "Baseline live zmalloc: {:.2} MB, RSS: {:.2} MB",
      mb(zmalloc_live()),
      mb(rss_bytes())
   );
   println!("\n[1] Hash Field TTL");
   bench_hash_ttl();
   println!("\n[2] Vector Sets");
   bench_vset();
   println!("\n[3] Probabilistic Sketches");
   bench_sketches();
   println!("\n[4] Batch & Streams");
   bench_batch_stream();
   println!("\n[5] AI.* Commands");
   bench_ai_commands();
   println!("\n[6] fyro-semcache");
   bench_semcache();
}
