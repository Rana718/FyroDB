use fyro_db::{
   pubsub::PubSub,
   storage::{
      rdb,
      store::{self, Policy, Store},
   },
   utils::util::parse_memory_size,
   worker::{check_address, claim_address, run_worker, set_max_clients, stop_workers},
};
use rust_zmalloc::Zmalloc;
use std::env;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[global_allocator]
static GLOBAL: Zmalloc = Zmalloc;

#[cfg(feature = "profiling")]
static PROFILER: parking_lot::Mutex<Option<pprof::ProfilerGuard<'static>>> =
   parking_lot::Mutex::new(None);

#[cfg(feature = "profiling")]
fn start_profiler() {
   if env::var_os("FYRODB_PPROF").is_some() {
      let guard = pprof::ProfilerGuardBuilder::default()
         .frequency(997)
         .blocklist(&["libc", "libgcc", "pthread", "vdso"])
         .build();
      *PROFILER.lock() = guard.ok();
   }
}

#[cfg(feature = "profiling")]
fn write_profile() {
   use std::io::Write;
   let Some(guard) = PROFILER.lock().take() else {
      return;
   };
   let Ok(path) = env::var("FYRODB_PPROF") else {
      return;
   };
   let Ok(report) = guard.report().build() else {
      return;
   };
   let Ok(mut f) = std::fs::File::create(&path) else {
      return;
   };
   for (frames, count) in report.data.iter() {
      let mut line = frames.thread_name.clone();
      for frame in frames.frames.iter().rev() {
         for sym in frame.iter().rev() {
            line.push(';');
            line.push_str(&sym.name());
            if let (Some(file), Some(no)) = (sym.filename.as_ref(), sym.lineno) {
               let file = file.to_string_lossy();
               let short = file.rsplit('/').take(2).collect::<Vec<_>>();
               line.push_str(&format!(
                  "@{}/{}:{no}",
                  short.get(1).unwrap_or(&""),
                  short[0]
               ));
            }
         }
      }
      let _ = writeln!(f, "{line} {count}");
   }
}

fn main() {
   #[cfg(feature = "bench-tools")]
   if env::var("FYRODB_NULL_STORE").is_ok_and(|v| v == "1" || v == "true" || v == "yes") {
      fyro_db::handler::conn::set_null_store(true);
      println!("  NULL_STORE=enabled (TCP network & parser benchmark mode)");
   }
   #[cfg(feature = "bench-tools")]
   if env::var("FYRODB_RAW_ARRIVAL").is_ok_and(|v| v == "1" || v == "true" || v == "yes") {
      fyro_db::handler::conn::set_raw_arrival_only(true);
      println!("  RAW_ARRIVAL=enabled (pure network-to-parser ingress benchmark mode)");
   }
   let config = Config::from_env();
   let serves = config.dbcache.mode != fyro_dbcache::DbProxyMode::CacheOnly;
   if serves {
      check_address(config.port, &config.bind);
   }
   rust_zmalloc::configure_allocator();
   #[cfg(feature = "profiling")]
   start_profiler();

   unsafe {
      let mut mask: libc::sigset_t = std::mem::zeroed();
      libc::sigemptyset(&mut mask);
      libc::sigaddset(&mut mask, libc::SIGTERM);
      libc::sigaddset(&mut mask, libc::SIGINT);
      libc::pthread_sigmask(libc::SIG_BLOCK, &mask, std::ptr::null_mut());
   }

   let workers = config.workers;
   let affinity = fyro_db::utils::affinity::from_env(workers);
   let search_cores = affinity.search.clone().or_else(|| affinity.workers.clone());
   fyro_db::search::configure_pool(Some(workers), search_cores);
   let store = Arc::new(Store::with_shard_capacity(
      config.shards,
      config.max_keys,
      config.workers,
      config.shard_capacity,
      config.maxmemory.0,
   ));
   let pubsub = PubSub::new();

   set_max_clients(config.max_clients);
   fyro_db::handler::conn::set_output_limit(config.output_limit);
   raise_file_limit(config.max_clients);

   load_snapshot(&store, &config.rdb_path);
   open_aof(&store, &config.rdb_path);
   // Vector fields without a persisted graph (or from a v2 snapshot)
   // rebuild in the background; FT.INFO reports progress meanwhile.
   store.search_state().rebuild_missing(&store);
   store.load_replication_metadata(&config.rdb_path);
   store.load_cluster_metadata(&config.rdb_path);
   let (maxmemory, policy, samples) = config.maxmemory;
   store.set_maxmemory(maxmemory, policy, samples);

   let peer_manager = if store.cluster.enabled {
      let cluster_state = store.cluster_state();
      match fyro_db::cluster::start_listener(
         (*store.cluster).clone(),
         cluster_state.clone(),
         Arc::clone(&store),
      ) {
         Ok(_) => {
            println!(
               "  cluster=enabled node_id={} listen={}",
               store.cluster.local_id, store.cluster.listen_address
            );
            let manager = Arc::new(fyro_db::cluster::start_peer_manager(
               &store.cluster,
               cluster_state.clone(),
            ));
            store.install_peer_manager(Arc::clone(&manager));
            fyro_db::cluster::start_health_monitor(
               (*store.cluster).clone(),
               Arc::clone(&manager),
               Arc::clone(&store),
               cluster_state,
            );
            Some(manager)
         }
         Err(error) => {
            eprintln!("fyrodb: failed to start cluster listener: {error}");
            std::process::exit(1);
         }
      }
   } else {
      None
   };

   if let Some(manager) = peer_manager {
      fyro_db::cluster::start_replication(
         store.cluster.local_id.clone(),
         store.cluster.suspect_timeout,
         manager,
         Arc::clone(&store),
      );
   }

   if config.bind.starts_with("unix:") || config.bind.starts_with("unix://") {
      println!("fyrodb running on {} ({workers} workers)", config.bind);
   } else {
      println!(
         "fyrodb running on {}:{} ({workers} workers)",
         config.bind, config.port
      );
   }
   match config.output_limit {
      0 => println!("  client_output_limit=off"),
      limit => println!("  client_output_limit={}MB", limit >> 20),
   }
   println!(
      "  max_keys={} shards={} max_clients={} rdb_path={} rdb_interval={}s",
      if config.max_keys == usize::MAX {
         "unlimited".to_owned()
      } else {
         config.max_keys.to_string()
      },
      config.shards,
      config.max_clients,
      config.rdb_path,
      config.rdb_interval.as_secs()
   );
   if maxmemory != 0 {
      println!("  maxmemory={maxmemory} policy={}", policy.name());
   }
   if config.auth.is_some() {
      println!("  auth=enabled");
   }

   if config.dbcache.enabled {
      let storage: Arc<dyn fyro_dbcache::DbCacheStorage> = store.clone();
      let cache_mgr = Arc::new(fyro_dbcache::DbCacheManager::with_limits(
         storage,
         fyro_dbcache::CacheLimits {
            max_keys: config.dbcache.cache_max_keys,
            ttl_jitter_pct: config.dbcache.ttl_jitter_pct,
            sync_interval_ms: config.dbcache.sync_interval_ms,
         },
      ));
      store.install_dbcache_manager(Arc::clone(&cache_mgr));
      if config.dbcache.flush_on_start {
         let dropped = cache_mgr.flush_all(&config.dbcache.key_prefix);
         if dropped > 0 {
            println!("  dbcache=flushed {dropped} persisted entries");
         }
      } else {
         let rebuilt = cache_mgr.rebuild_tracker(&config.dbcache.key_prefix);
         if rebuilt > 0 {
            println!("  dbcache=rebuilt invalidation index ({rebuilt} entries)");
         }
      }
      if let Err(e) = fyro_dbcache::start_proxy_listener(config.dbcache.clone(), cache_mgr) {
         eprintln!("fyrodb: failed to start dbcache proxy: {e}");
         if config.dbcache.mode == fyro_dbcache::DbProxyMode::CacheOnly {
            std::process::exit(1);
         }
      } else {
         println!(
            "  dbcache=enabled listen={} mode={:?}",
            config.dbcache.listen_addr, config.dbcache.mode
         );
         println!("  dbcache proxy_url={}", config.dbcache.client_url());
         println!(
            "  dbcache default_ttl={}s pool_idle_max={} pool_idle={}ms auth_users={} bus={}",
            config.dbcache.default_ttl_ms / 1000,
            config.dbcache.pool_max_idle,
            config.dbcache.pool_idle_timeout_ms,
            config.dbcache.auth_users.len(),
            config.dbcache.bus_path.as_deref().unwrap_or("off"),
         );
      }
   }

   start_semantic_cache(&store);
   if serves {
      claim_address(config.port, &config.bind);
   }

   std::thread::scope(|scope| {
      let store_ref: &Arc<Store> = &store;
      let pubsub_ref: &PubSub = &pubsub;

      std::thread::Builder::new()
         .name("fyrodb-expiry".into())
         .stack_size(64 * 1024)
         .spawn_scoped(scope, || expiry_loop(store_ref))
         .expect("failed to spawn expiry thread");
      std::thread::Builder::new()
         .name("fyrodb-rdb-saver".into())
         .stack_size(64 * 1024)
         .spawn_scoped(scope, || {
            let aof_growth = env_u64("FYRODB_AOF_REWRITE_MB", 64).saturating_mul(1 << 20);
            rdb::background_save_loop(store_ref, &config.rdb_path, config.rdb_interval, aof_growth)
         })
         .expect("failed to spawn RDB saver thread");
      if store_ref.cluster.enabled {
         std::thread::Builder::new()
            .name("fyrodb-journal".into())
            .stack_size(64 * 1024)
            .spawn_scoped(scope, || store_ref.keep_journal())
            .expect("failed to spawn journal thread");
      }
      std::thread::Builder::new()
         .name("fyrodb-signal".into())
         .stack_size(64 * 1024)
         .spawn_scoped(scope, || signal_loop(store_ref, &config.rdb_path))
         .expect("failed to spawn signal thread");

      if !serves {
         println!(
            "  cache_only=enabled (Redis port {} suspended)",
            config.port
         );
         loop {
            std::thread::sleep(Duration::from_secs(3600));
         }
      }

      let auth: Option<&str> = config.auth.as_deref();
      let port = config.port;
      let bind: &str = &config.bind;
      let worker_cores = affinity.workers.clone();
      if let Some(c) = &worker_cores {
         println!("  worker_cores={c:?} search_cores={:?}", affinity.search);
      }
      for worker_index in 0..workers {
         let core = worker_cores.as_ref().map(|c| c[worker_index % c.len()]);
         // Debug builds use much larger frames than release, so keep a safety
         // margin unless the operator sizes the stack explicitly.
         let stack_size = env::var("FYRODB_WORKER_STACK_KB")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .map_or(
               if cfg!(debug_assertions) {
                  1024 * 1024
               } else {
                  128 * 1024
               },
               |kb| kb.saturating_mul(1024),
            );
         std::thread::Builder::new()
            .name("fyrodb-worker".into())
            .stack_size(stack_size)
            .spawn_scoped(scope, move || {
               if let Some(core) = core {
                  fyro_db::utils::affinity::pin_current(core);
               }
               run_worker(store_ref, pubsub_ref, port, bind, auth, worker_index)
            })
            .expect("failed to spawn worker");
      }
   });
}

/// Starts the OpenAI-compatible HTTP semcache proxy only when configured;
/// `AI.CACHE.*` commands initialize the in-process cache lazily on first use.
fn start_semantic_cache(store: &Arc<Store>) {
   let config = fyro_semcache::SemCacheConfig::from_env();
   if !config.enabled {
      return;
   }
   match fyro_semcache::start(config.clone()) {
      Ok(cache) => {
         store.ai().install_semcache(cache);
         println!(
            "  semcache=enabled io={:?} loops={} upstream_workers={} listen={} upstream={}://{}{} threshold={} ttl={}s embedder={:?}",
            config.io_mode,
            config.event_loops,
            config.upstream_workers,
            config.listen_addr,
            if config.upstream.tls { "https" } else { "http" },
            config.upstream.authority(),
            config.upstream.base_path,
            config.threshold,
            config.ttl.as_secs(),
            config.embedder,
         );
      }
      Err(e) => eprintln!("fyrodb: failed to start semantic cache proxy: {e}"),
   }
}

struct Config {
   port: u16,
   workers: usize,
   shards: usize,
   shard_capacity: Option<usize>,
   max_keys: usize,
   /// Bytes (0 for no limit), policy and samples.
   maxmemory: (usize, Policy, usize),
   max_clients: usize,
   output_limit: usize,
   rdb_path: String,
   rdb_interval: Duration,
   /// `None` asks for no password. Never empty.
   auth: Option<String>,
   bind: String,
   dbcache: fyro_dbcache::DbCacheConfig,
}

impl Config {
   fn from_env() -> Self {
      let mut workers = env_usize("FYRODB_WORKERS", 0);
      let mut port = env_u16("FYRODB_PORT", 8000);
      // Set but unusable must not pass for unset, which listens on every interface without a
      // password: a value that is not UTF-8 reads as empty, and empty is refused below.
      let set = |name| env::var_os(name).map(|v| v.into_string().unwrap_or_default());
      let mut bind = set("FYRODB_UNIX_SOCKET")
         .map(|path| format!("unix:{path}"))
         .or_else(|| set("FYRODB_BIND"))
         .unwrap_or_else(|| "0.0.0.0".to_string());
      let mut auth = set("FYRODB_AUTH");
      let mut dbcache = fyro_dbcache::DbCacheConfig::from_env();
      let args: Vec<String> = env::args().collect();
      let mut i = 1;
      while i < args.len() {
         // The address and password flags also count with no value after them,
         // as an unquoted empty shell variable leaves them: it reads as empty.
         match args[i].as_str() {
            "--bind" | "-b" => {
               bind = args.get(i + 1).cloned().unwrap_or_default();
               i += 1;
            }
            "--unix-socket" | "--unixsocket" => {
               bind = format!("unix:{}", args.get(i + 1).map_or("", String::as_str));
               i += 1;
            }
            "--workers" | "-w" if i + 1 < args.len() => {
               if let Ok(w) = args[i + 1].parse::<usize>() {
                  workers = w;
               }
               i += 1;
            }
            "--port" | "-p" if i + 1 < args.len() => {
               if let Ok(p) = args[i + 1].parse::<u16>() {
                  port = p;
               }
               i += 1;
            }
            "--requirepass" | "--auth" | "-a" => {
               auth = Some(args.get(i + 1).cloned().unwrap_or_default());
               i += 1;
            }
            "--db-upstream" if i + 1 < args.len() => {
               // Replaces the URL from the environment, and its user with it.
               dbcache.enabled = true;
               dbcache.upstream_addr = Some(args[i + 1].clone());
               i += 1;
            }
            "--db-trust" => {
               dbcache.trust_auth = true;
            }
            "--cache-only" => {
               dbcache.enabled = true;
               dbcache.mode = fyro_dbcache::DbProxyMode::CacheOnly;
            }
            "--db-port" if i + 1 < args.len() => {
               dbcache.enabled = true;
               // The port only: the address stays the configured one.
               if let Ok(p) = args[i + 1].parse::<u16>()
                  && let Some((bind, _)) = dbcache.listen_addr.rsplit_once(':')
               {
                  dbcache.listen_addr = format!("{bind}:{p}");
               }
               i += 1;
            }
            "--db-ttl" | "--db-cache-ttl" if i + 1 < args.len() => {
               if let Some(ttl) = parse_ttl_duration(&args[i + 1]) {
                  dbcache.default_ttl_ms = ttl;
               }
               i += 1;
            }
            _ => {}
         }
         i += 1;
      }
      let address = bind
         .strip_prefix("unix://")
         .or_else(|| bind.strip_prefix("unix:"))
         .unwrap_or(&bind);
      if address.trim().is_empty() {
         eprintln!(
            "fyrodb: the address in FYRODB_BIND, FYRODB_UNIX_SOCKET, --bind or --unix-socket is \
             empty or not UTF-8. Give it an address, or remove it to listen on 0.0.0.0."
         );
         std::process::exit(1);
      }
      if auth.as_deref() == Some("") {
         eprintln!(
            "fyrodb: the password in FYRODB_AUTH or --requirepass is empty or not UTF-8. Give it \
             a value, or remove it to run without a password."
         );
         std::process::exit(1);
      }
      let workers = if workers == 0 {
         fyro_vector::pool::allowed_cores().len().max(1)
      } else {
         workers
      };
      let shards = env_usize("FYRODB_SHARDS", 0);
      let shards = if shards == 0 {
         (workers * 32).max(512).next_power_of_two()
      } else {
         shards.next_power_of_two()
      };
      let max_keys = match env_usize("FYRODB_MAX_KEYS", 0) {
         0 => usize::MAX,
         configured => configured,
      };

      Config {
         port,
         workers,
         shards,
         shard_capacity: Some(env_usize("FYRODB_SHARD_CAPACITY", 0)).filter(|&slots| slots != 0),
         max_keys,
         maxmemory: maxmemory_settings(&args),
         max_clients: env_usize("FYRODB_MAX_CLIENTS", 10_000),
         output_limit: env::var("FYRODB_CLIENT_OUTPUT_LIMIT_MB")
            .ok()
            .and_then(|mb| mb.parse::<usize>().ok())
            .map_or_else(default_output_limit, |mb| mb.saturating_mul(1024 * 1024)),
         rdb_path: env::var("FYRODB_RDB_PATH").unwrap_or_else(|_| "fyrodb.rdb".to_string()),
         rdb_interval: Duration::from_secs(env_u64("FYRODB_RDB_INTERVAL", 300)),
         auth,
         bind,
         dbcache,
      }
   }
}

/// The value of `flag`, or else of the environment variable `name`. A limit that is
/// missing its value or that `parse` refuses must not be ignored.
fn setting<T>(
   args: &[String],
   flag: &str,
   name: &str,
   parse: impl Fn(&str) -> Option<T>,
) -> Option<T> {
   let given = match args.iter().rposition(|arg| arg == flag) {
      Some(at) => args.get(at + 1).cloned().unwrap_or_default(),
      None => env::var_os(name)?.to_string_lossy().into_owned(),
   };
   let parsed = parse(&given);
   if parsed.is_none() {
      eprintln!("fyrodb: {given:?} is not a valid value for {flag} or {name}");
      std::process::exit(1);
   }
   parsed
}

fn maxmemory_settings(args: &[String]) -> (usize, Policy, usize) {
   let samples = |s: &str| s.parse().ok().filter(|n| (1..=64).contains(n));
   (
      setting(args, "--maxmemory", "FYRODB_MAXMEMORY", parse_memory_size).unwrap_or(0),
      setting(
         args,
         "--maxmemory-policy",
         "FYRODB_MAXMEMORY_POLICY",
         Policy::parse,
      )
      .unwrap_or(Policy::NoEviction),
      setting(
         args,
         "--maxmemory-samples",
         "FYRODB_MAXMEMORY_SAMPLES",
         samples,
      )
      .unwrap_or(5),
   )
}

/// A quarter of the memory this server may use, so that one client that does
/// not read its replies cannot take all of it; no limit when that is unknown.
fn default_output_limit() -> usize {
   output_limit_for(fyro_db::storage::store::memory_limit_bytes())
}

fn output_limit_for(memory: Option<usize>) -> usize {
   const LEAST: usize = 32 * 1024 * 1024;
   memory.map_or(0, |limit| (limit / 4).max(LEAST))
}

fn env_u16(key: &str, default: u16) -> u16 {
   env::var(key)
      .ok()
      .and_then(|v| v.parse().ok())
      .unwrap_or(default)
}

fn env_usize(key: &str, default: usize) -> usize {
   env::var(key)
      .ok()
      .and_then(|v| v.parse().ok())
      .unwrap_or(default)
}

fn env_u64(key: &str, default: u64) -> u64 {
   env::var(key)
      .ok()
      .and_then(|v| v.parse().ok())
      .unwrap_or(default)
}

/// Every client needs a descriptor, and files, pollers and peers some more.
fn raise_file_limit(max_clients: usize) {
   let wanted = max_clients as u64 + 1024;
   let mut limit = libc::rlimit {
      rlim_cur: 0,
      rlim_max: 0,
   };
   // SAFETY: plain calls on a local struct.
   unsafe {
      if libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) == 0 && limit.rlim_cur < wanted as _ {
         limit.rlim_cur = limit.rlim_max.min(wanted as _);
         libc::setrlimit(libc::RLIMIT_NOFILE, &limit);
      }
   }
}

fn recover_requested() -> bool {
   env::var("FYRODB_RECOVER").is_ok_and(|v| matches!(v.as_str(), "1" | "yes" | "true"))
}

/// A server that started without its data would overwrite the damaged file.
fn refuse_to_start(what: &str, path: &str, error: &std::io::Error) -> ! {
   eprintln!("fyrodb: cannot load {what} {path}: {error}");
   eprintln!(
      "fyrodb: not starting, so the data is not overwritten. Move it away to start empty, \
       or set FYRODB_RECOVER=1 to keep a copy and load what is readable."
   );
   std::process::exit(1);
}

fn keep_copy(what: &str, path: &str) {
   let stamp = fyro_db::storage::value::now_ms();
   if let Err(e) = std::fs::copy(path, format!("{path}.damaged-{stamp}")) {
      refuse_to_start(what, path, &e);
   }
}

fn load_snapshot(store: &Store, path: &str) {
   let Err(e) = rdb::load(store, path) else {
      return;
   };
   if !recover_requested() {
      refuse_to_start("snapshot", path, &e);
   }
   keep_copy("snapshot", path);
   store.flush();
   // What is lost here, a primary has to send again.
   let _ = std::fs::remove_file(format!("{path}.repl"));
   let _ = std::fs::remove_file(format!("{path}.logpos"));
   let read = rdb::salvage(store, path);
   eprintln!(
      "fyrodb: snapshot {path} is damaged ({e}); {} keys recovered, {}",
      store.dbsize(),
      match read {
         Ok(_) => "read to the end".to_string(),
         Err(e) => format!("stopped at: {e}"),
      }
   );
}

fn open_aof(store: &Store, rdb_path: &str) {
   use fyro_db::storage::persistence::aof;
   let on = env::var("FYRODB_AOF").is_ok_and(|v| matches!(v.as_str(), "1" | "yes" | "true"));
   if !on {
      return;
   }
   let dir = env::var("FYRODB_AOF_DIR").map_or_else(
      |_| {
         std::path::Path::new(rdb_path)
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(std::path::Path::new("."))
            .join("aof")
      },
      std::path::PathBuf::from,
   );
   let fsync = match env::var("FYRODB_AOF_FSYNC").as_deref() {
      Ok("always") => aof::Fsync::Always,
      Ok("no") => aof::Fsync::No,
      _ => aof::Fsync::EverySec,
   };
   let recover = recover_requested();
   if recover && let Ok(files) = std::fs::read_dir(&dir) {
      for path in files.flatten().map(|f| f.path()) {
         if path.extension().is_some_and(|x| x == "log") || path.ends_with("aof-sizes") {
            keep_copy("aof", &path.to_string_lossy());
         }
      }
   }
   match aof::open(store, &dir, fsync, recover) {
      Ok(n) => eprintln!(
         "fyrodb: aof enabled at {} ({fsync:?}), replayed {n} records",
         dir.display()
      ),
      Err(e) => refuse_to_start("aof", &dir.to_string_lossy(), &e),
   }
}

fn expiry_loop(store: &Arc<Store>) {
   const TICK: Duration = Duration::from_millis(100);
   const TICK_BUDGET: Duration = Duration::from_millis(25);
   // Small chunks keep map write-epoch blocking short during reads.
   const CHUNK_SLOTS: usize = 1_024;
   const TICK_SLOTS: usize = 32_768;
   const DEFRAG_BUDGET: usize = 512;

   let shards = store.map_shard_count();
   let mut shard = 0usize;
   let mut slot = 0usize;
   let mut live_ttls = 0usize;
   let mut shard_removed = 0usize;
   let mut generation = store.ttl_generation();
   let mut capacities = vec![0usize; shards];
   let mut defrag_shard = 0usize;
   let mut defrag_slot = 0usize;
   let mut last_key_count = store.dbsize();
   let mut tick = 0u64;
   let mut rest = Duration::ZERO;
   let mut rest_until = Instant::now();
   let mut cycle_seen = 0usize;
   let mut cycle_removed = 0usize;
   let compact_if_shrunk = |last: &mut usize| {
      let cur = store.dbsize();
      if cur < *last {
         for s in 0..shards {
            store.compact_shard(s);
         }
         customhash::force_collect();
      }
      *last = cur;
   };
   loop {
      std::thread::sleep(TICK);
      tick += 1;
      rust_zmalloc::maybe_reserve_arenas();
      store.background_maintenance(tick);
      store.eviction_tick();
      if tick.is_multiple_of(10) {
         customhash::force_collect();
         rust_zmalloc::purge();
      }
      if tick.is_multiple_of(600) {
         let used = rust_zmalloc::used_memory();
         let rss = store::rss_bytes();
         if rss > used.saturating_add(used / 5) && rss.saturating_sub(used) >= 10 * 1024 * 1024 {
            let (next_slot, capacity, rebuilt) =
               store.defragment_shard_range(defrag_shard, defrag_slot, DEFRAG_BUDGET);
            if next_slot >= capacity {
               defrag_slot = 0;
               defrag_shard = (defrag_shard + 1) % shards;
            } else {
               defrag_slot = next_slot;
            }
            if rebuilt != 0 {
               customhash::force_collect_quiescent();
            }
         }
         store::purge_allocator_if_fragmented();
      }
      if tick.is_multiple_of(1200) {
         store.compact_underutilized();
         store::purge_allocator_if_fragmented();
      }
      if !store.has_ttl_keys() {
         shard = 0;
         slot = 0;
         live_ttls = 0;
         generation = store.ttl_generation();
         if tick.is_multiple_of(10) {
            compact_if_shrunk(&mut last_key_count);
         }
         continue;
      }
      if Instant::now() < rest_until {
         continue;
      }
      let started = Instant::now();
      let mut tick_slots = 0usize;
      // Cap to one full keyspace pass per tick so rest cooldowns take effect.
      let mut wrapped = false;
      loop {
         tick_slots += CHUNK_SLOTS;
         let (chunk_live, next_slot, capacity, removed) =
            store.cleanup_expired_shard(shard, slot, CHUNK_SLOTS);
         shard_removed += removed;
         if slot == 0 {
            capacities[shard] = capacity;
         } else if capacities[shard] != capacity {
            shard = 0;
            slot = 0;
            live_ttls = 0;
            generation = store.ttl_generation();
            break;
         }
         live_ttls += chunk_live;
         cycle_seen += chunk_live + removed;
         cycle_removed += removed;
         if next_slot < capacity {
            slot = next_slot;
         } else {
            if shard_removed != 0 {
               store.compact_shard(shard);
               customhash::force_collect_quiescent();
               store::purge_allocator_if_fragmented();
               shard_removed = 0;
            }
            slot = 0;
            shard += 1;
            if shard >= shards {
               shard = 0;
               wrapped = true;
               if cycle_removed * 100 < cycle_seen {
                  rest = (rest * 2).clamp(Duration::from_secs(1), Duration::from_secs(8));
                  rest_until = Instant::now() + rest;
               } else {
                  rest = Duration::ZERO;
               }
               cycle_seen = 0;
               cycle_removed = 0;
               store.finish_ttl_scan(generation, live_ttls);
               compact_if_shrunk(&mut last_key_count);
               live_ttls = 0;
               generation = store.ttl_generation();
            }
         }
         let seen = chunk_live + removed;
         let hot = seen > 0 && removed * 10 > seen;
         if hot {
            rest = Duration::ZERO;
            rest_until = Instant::now();
         }
         if wrapped
            || (!hot && tick_slots >= TICK_SLOTS)
            || started.elapsed() >= TICK_BUDGET
            || !store.has_ttl_keys()
         {
            break;
         }
      }
   }
}

fn signal_loop(store: &Arc<Store>, rdb_path: &str) {
   let mut sig = 0i32;
   unsafe {
      let mut mask: libc::sigset_t = std::mem::zeroed();
      libc::sigemptyset(&mut mask);
      libc::sigaddset(&mut mask, libc::SIGTERM);
      libc::sigaddset(&mut mask, libc::SIGINT);
      libc::sigwait(&mask, &mut sig);
   }
   eprintln!("fyrodb: received signal {sig}, shutting down...");
   #[cfg(feature = "profiling")]
   let _ = std::thread::Builder::new()
      .stack_size(64 << 20)
      .spawn(write_profile)
      .map(|h| h.join());
   // A write confirmed after the save began would be lost. The limit leaves time to save
   // before the 10 seconds that Docker gives.
   if !stop_workers(store, Duration::from_secs(5)) {
      eprintln!("fyrodb: a command still runs after 5 seconds, saving anyway");
   }
   if store.cluster.enabled {
      // For the last writes to reach the replicas.
      std::thread::sleep(Duration::from_millis(100));
   }
   match rdb::save(store, rdb_path) {
      Ok(()) => store.note_clean_shutdown(),
      Err(e) => eprintln!("fyrodb: save failed: {e}"),
   }
   eprintln!("fyrodb: shutdown complete");
   std::process::exit(0);
}

fn parse_ttl_duration(val: &str) -> Option<u64> {
   let trimmed = val.trim();
   if let Some(s) = trimmed.strip_suffix("ms") {
      s.trim().parse::<u64>().ok()
   } else if let Some(s) = trimmed.strip_suffix('s') {
      s.trim().parse::<u64>().ok().map(|v| v * 1000)
   } else if let Some(s) = trimmed.strip_suffix('m') {
      s.trim().parse::<u64>().ok().map(|v| v * 60 * 1000)
   } else if let Some(s) = trimmed.strip_suffix('h') {
      s.trim().parse::<u64>().ok().map(|v| v * 3600 * 1000)
   } else if let Ok(v) = trimmed.parse::<u64>() {
      if v >= 10_000 { Some(v) } else { Some(v * 1000) }
   } else {
      None
   }
}

mod libc {
   pub use ::libc::*;
}

#[cfg(test)]
mod tests {
   use super::output_limit_for;

   #[test]
   fn unread_replies_may_take_a_quarter_of_the_memory() {
      const MB: usize = 1024 * 1024;
      assert_eq!(output_limit_for(Some(1024 * MB)), 256 * MB);
      assert_eq!(output_limit_for(Some(64 * MB)), 32 * MB, "room for a reply");
      assert_eq!(output_limit_for(None), 0, "no limit when unknown");
      let memory = fyro_db::storage::store::memory_limit_bytes();
      #[cfg(target_os = "linux")]
      assert!(memory.is_some_and(|limit| limit > MB));
      let _ = memory;
   }
}
