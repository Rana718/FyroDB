//! Writes that bypass the proxy must be found by polling the upstream counters.
//!
//! The last test needs a real PostgreSQL and skips without one:
//!
//! ```text
//! docker run -d --rm --name pg -e POSTGRES_PASSWORD=secret -p 127.0.0.1:55432:5432 postgres:16
//! FYRODB_TEST_PG_URL='postgres://postgres:secret@127.0.0.1:55432/postgres?sslmode=disable' \
//!   cargo test --release -p fyro-dbcache --test external_sync -- --nocapture
//! ```

use fyro_dbcache::protocol::{
   encode_command_complete, encode_row_description, encode_startup, put_message,
};
use fyro_dbcache::{
   AuthUsers, CacheLimits, ColumnInfo, DbCacheConfig, DbCacheManager, DbCacheStorage, DbValue,
   MemoryStorage, ReplyStop, UpstreamConnection, UpstreamTarget, start_proxy_listener,
};
use std::collections::HashMap;
#[cfg(unix)]
use std::io::BufRead;
use std::io::{BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
#[cfg(unix)]
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const ANSWER: u8 = 0;
const HANG: u8 = 1;
const FAIL: u8 = 2;
const INTERVAL_MS: u64 = 50;
/// Longer than the proxy's one-second throttle on catalog reloads.
const CATALOG_PAUSE: Duration = Duration::from_millis(1_100);
/// The fake's tables beside `users` and `orders`.
const TABLES: [&str; 4] = ["a", "b", "a\"b", "Éléments"];

/// Real-database tests share one PostgreSQL, where the DDL and statistics resets
/// of one would disturb the cache of another.
static POSTGRES: Mutex<()> = Mutex::new(());

#[derive(Default)]
struct Upstream {
   value: Mutex<String>,
   users_updates: AtomicU64,
   users_dropped: AtomicBool,
   updates: Mutex<HashMap<&'static str, u64>>,
   /// The table view `v` reads, once committed.
   view_base: Mutex<String>,
   view_version: AtomicU64,
   statistics_epoch: AtomicU64,
   selects: AtomicUsize,
   /// How often a session was asked who it is.
   probes: AtomicUsize,
   polls: AtomicUsize,
   poll_mode: AtomicU8,
}

fn fake_postgres() -> (String, Arc<Upstream>) {
   let listener = TcpListener::bind("127.0.0.1:0").unwrap();
   let url = format!(
      "postgres://app:secret@{}/db?sslmode=disable",
      listener.local_addr().unwrap()
   );
   let state = Arc::new(Upstream::default());
   *state.value.lock().unwrap() = "old".to_string();
   *state.view_base.lock().unwrap() = "a".to_string();
   let shared = Arc::clone(&state);
   thread::spawn(move || {
      for stream in listener.incoming().flatten() {
         let state = Arc::clone(&shared);
         thread::spawn(move || serve(stream, &state));
      }
   });
   (url, state)
}

fn rows(out: &mut Vec<u8>, rows: &[Vec<String>], width: usize) {
   let columns: Vec<ColumnInfo> = (0..width)
      .map(|index| ColumnInfo {
         name: format!("c{index}"),
         type_oid: 25,
      })
      .collect();
   out.extend_from_slice(&encode_row_description(&columns));
   for row in rows {
      let mut body = (row.len() as i16).to_be_bytes().to_vec();
      for value in row {
         body.extend_from_slice(&(value.len() as i32).to_be_bytes());
         body.extend_from_slice(value.as_bytes());
      }
      out.push(b'D');
      out.extend_from_slice(&(body.len() as i32 + 4).to_be_bytes());
      out.extend_from_slice(&body);
   }
   out.extend_from_slice(&encode_command_complete(&format!("SELECT {}", rows.len())));
}

fn serve(stream: TcpStream, state: &Upstream) {
   let mut out = stream.try_clone().unwrap();
   let mut reader = BufReader::new(stream);
   let mut length = [0u8; 4];
   if reader.read_exact(&mut length).is_err() {
      return;
   }
   let mut startup = vec![0u8; i32::from_be_bytes(length) as usize - 4];
   if reader.read_exact(&mut startup).is_err() {
      return;
   }
   // AuthenticationOk, then ReadyForQuery.
   if out.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I").is_err() {
      return;
   }
   let mut in_transaction = false;
   let mut uncommitted_view = None;
   loop {
      let mut header = [0u8; 5];
      if reader.read_exact(&mut header).is_err() || header[0] != b'Q' {
         return;
      }
      let length = i32::from_be_bytes(header[1..].try_into().unwrap()) as usize - 4;
      let mut body = vec![0u8; length];
      if reader.read_exact(&mut body).is_err() {
         return;
      }
      let text = String::from_utf8_lossy(&body[..length - 1]).into_owned();
      let sql = text.to_ascii_lowercase();
      let mut reply = Vec::new();
      if sql.contains("pg_stat_get_tuples_inserted") {
         state.polls.fetch_add(1, Ordering::SeqCst);
         match state.poll_mode.load(Ordering::SeqCst) {
            HANG => continue,
            FAIL => reply.extend_from_slice(b"E\0\0\0\x0cSERROR\0\0"),
            _ => {
               let updates = state.users_updates.load(Ordering::SeqCst).to_string();
               let epoch = state.statistics_epoch.load(Ordering::SeqCst).to_string();
               // As PostgreSQL would for a query that folds names itself.
               let folds = sql.contains("lower(p.relname)");
               let table = |name: &str, updates: &str, hash: &str| {
                  let name = if folds {
                     name.to_lowercase()
                  } else {
                     name.to_string()
                  };
                  [name.as_str(), "0", updates, "0", hash]
                     .map(String::from)
                     .to_vec()
               };
               let view = state.view_version.load(Ordering::SeqCst).to_string();
               let mut counted = vec![
                  table("orders", "0", "1"),
                  table("v", "0", &view),
                  table("", "0", &epoch),
               ];
               if !state.users_dropped.load(Ordering::SeqCst) {
                  counted.push(table("users", &updates, "1"));
               }
               let moved = state.updates.lock().unwrap().clone();
               for name in TABLES {
                  let updates = moved.get(name).copied().unwrap_or(0).to_string();
                  counted.push(table(name, &updates, "1"));
               }
               rows(&mut reply, &counted, 5);
            }
         }
      } else if sql.starts_with("select name from") {
         state.selects.fetch_add(1, Ordering::SeqCst);
         let value = state.value.lock().unwrap().clone();
         rows(&mut reply, &[vec![value]], 1);
      } else if sql.starts_with("select current_setting") {
         state.probes.fetch_add(1, Ordering::SeqCst);
         rows(&mut reply, &[vec!["public".to_string()]], 1);
      } else if sql.contains("from pg_rewrite r") {
         let mut base = state.view_base.lock().unwrap().clone();
         // `regclass` spells a name as SQL would need it written.
         if sql.contains("regclass::text") && base.contains('"') {
            base = format!("\"{}\"", base.replace('"', "\"\""));
         }
         let view = ["v".to_string(), "select 1".to_string(), base];
         rows(&mut reply, &[view.to_vec()], 3);
      } else if sql.starts_with("select") {
         rows(&mut reply, &[], 3);
      } else {
         if sql == "begin" {
            in_transaction = true;
         } else if let Some(base) =
            text.strip_prefix("CREATE OR REPLACE VIEW v AS SELECT name FROM ")
         {
            uncommitted_view = Some(base.to_string());
         } else if sql == "commit" {
            in_transaction = false;
         }
         if !in_transaction && let Some(base) = uncommitted_view.take() {
            *state.view_base.lock().unwrap() = base;
         }
         reply.extend_from_slice(&encode_command_complete("SET"));
      }
      reply.extend_from_slice(if in_transaction {
         b"Z\0\0\0\x05T"
      } else {
         b"Z\0\0\0\x05I"
      });
      if out.write_all(&reply).is_err() {
         return;
      }
   }
}

fn start_proxy(upstream: &str, interval_ms: u64) -> (String, Arc<DbCacheManager>) {
   start_proxy_with(upstream, interval_ms, |_| {})
}

fn start_proxy_with(
   upstream: &str,
   interval_ms: u64,
   configure: impl FnOnce(&mut DbCacheConfig),
) -> (String, Arc<DbCacheManager>) {
   let storage = Arc::new(MemoryStorage::default());
   start_proxy_on(storage, upstream, interval_ms, configure)
}

fn start_proxy_on(
   storage: Arc<dyn DbCacheStorage>,
   upstream: &str,
   interval_ms: u64,
   configure: impl FnOnce(&mut DbCacheConfig),
) -> (String, Arc<DbCacheManager>) {
   let target = UpstreamTarget::parse(upstream);
   let (user, password) = (target.user.unwrap(), target.password.unwrap());
   let database = target.database.unwrap();
   let port = TcpListener::bind("127.0.0.1:0")
      .unwrap()
      .local_addr()
      .unwrap()
      .port();
   let manager = Arc::new(DbCacheManager::with_limits(
      storage,
      CacheLimits {
         sync_interval_ms: interval_ms,
         ..CacheLimits::default()
      },
   ));
   let mut config = DbCacheConfig {
      enabled: true,
      upstream_addr: Some(upstream.to_string()),
      listen_addr: format!("127.0.0.1:{port}"),
      sync_interval_ms: interval_ms,
      auth_users: AuthUsers::from_pairs([(&user, &password)]),
      bus_path: None,
      ..DbCacheConfig::default()
   };
   configure(&mut config);
   start_proxy_listener(config, Arc::clone(&manager)).unwrap();
   (
      format!("postgres://{user}:{password}@127.0.0.1:{port}/{database}?sslmode=disable"),
      manager,
   )
}

struct Client(UpstreamConnection);

impl Client {
   fn connect(url: &str) -> Self {
      Self::connect_with(url, &[])
   }

   /// With further startup parameters.
   fn connect_with(url: &str, parameters: &[(&str, &str)]) -> Self {
      let target = UpstreamTarget::parse(url);
      let (user, password) = (target.user.unwrap(), target.password.unwrap());
      let mut startup = vec![
         ("user".to_string(), user.clone()),
         ("database".to_string(), target.database.unwrap()),
      ];
      startup.extend(
         parameters
            .iter()
            .map(|(name, value)| (name.to_string(), value.to_string())),
      );
      let startup = encode_startup(&startup);
      Self(UpstreamConnection::connect_authenticated(url, &startup, &user, &password).unwrap())
   }

   /// The first column of every row.
   fn query(&mut self, sql: &str) -> Vec<String> {
      self
         .try_query(sql)
         .unwrap_or_else(|| panic!("refused: {sql}"))
   }

   /// `None` when the server answers with an error.
   fn try_query(&mut self, sql: &str) -> Option<Vec<String>> {
      let result = self.0.execute_select(sql).ok()?;
      let rows = result
         .rows
         .iter()
         .map(|row| match &row.values[0] {
            DbValue::Text(text) => text.clone(),
            other => panic!("unexpected value {other:?}"),
         })
         .collect();
      Some(rows)
   }
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) -> Duration {
   let started = Instant::now();
   while !done() {
      assert!(
         started.elapsed() < Duration::from_secs(20),
         "timed out: {what}"
      );
      thread::sleep(Duration::from_millis(10));
   }
   started.elapsed()
}

/// Waits until the proxy may reload its catalog, reads `sql` into the cache and
/// checks that it is served from there.
fn cache(client: &mut Client, upstream: &Upstream, sql: &str) -> Vec<String> {
   thread::sleep(CATALOG_PAUSE);
   client.query(sql);
   let selects = upstream.selects.load(Ordering::SeqCst);
   let rows = client.query(sql);
   assert_eq!(
      upstream.selects.load(Ordering::SeqCst),
      selects,
      "not cached: {sql}"
   );
   rows
}

/// Moves the data and the counters of `table`, as a direct write would.
fn external_write(upstream: &Upstream, table: &'static str, value: &str) {
   *upstream.value.lock().unwrap() = value.to_string();
   *upstream.updates.lock().unwrap().entry(table).or_insert(0) += 1;
}

/// Caches `read`, writes to `table` behind the proxy and expects the new value.
fn follows_writes(table: &'static str, view_base: &str, read: &str) {
   let (url, upstream) = fake_postgres();
   *upstream.view_base.lock().unwrap() = view_base.to_string();
   let (proxy, manager) = start_proxy(&url, INTERVAL_MS);
   let mut client = Client::connect(&proxy);
   client.query(read);
   wait_until("the first snapshot", || manager.external_baseline_ready());
   assert_eq!(cache(&mut client, &upstream, read), ["old"]);
   external_write(&upstream, table, "new");
   wait_until(read, || client.query(read) == ["new"]);
}

#[test]
fn a_view_follows_a_table_whose_name_holds_a_quote() {
   follows_writes("a\"b", "a\"b", "SELECT name FROM v");
}

#[test]
fn a_table_with_a_non_ascii_name_is_followed() {
   follows_writes("Éléments", "a", "SELECT name FROM \"Éléments\"");
}

#[test]
fn a_view_redefined_before_the_first_snapshot_is_reloaded() {
   let (url, upstream) = fake_postgres();
   upstream.poll_mode.store(FAIL, Ordering::SeqCst);
   let (proxy, manager) = start_proxy(&url, INTERVAL_MS);
   let mut client = Client::connect(&proxy);
   let read = "SELECT name FROM v";
   assert_eq!(client.query(read), ["old"]);

   // Redefined directly while no poll has succeeded: the first snapshot already
   // shows the new definition, so nothing ever reads as changed.
   *upstream.view_base.lock().unwrap() = "b".to_string();
   upstream.view_version.store(1, Ordering::SeqCst);
   upstream.poll_mode.store(ANSWER, Ordering::SeqCst);
   wait_until("the first snapshot", || manager.external_baseline_ready());
   assert_eq!(cache(&mut client, &upstream, read), ["old"]);

   external_write(&upstream, "b", "new");
   wait_until("a write to the new base", || client.query(read) == ["new"]);
}

#[test]
fn a_catalog_reloaded_before_a_ddl_commit_is_reloaded_again() {
   let (url, upstream) = fake_postgres();
   // No polling: only the proxy's own view of the DDL can help.
   let (proxy, _) = start_proxy(&url, 0);
   let mut writer = Client::connect(&proxy);
   let mut reader = Client::connect(&proxy);
   let read = "SELECT name FROM v";

   writer.query("BEGIN");
   writer.query("CREATE OR REPLACE VIEW v AS SELECT name FROM b");
   // Another session reloads now and still sees the old definition.
   thread::sleep(CATALOG_PAUSE);
   reader.query("SELECT name FROM users");
   writer.query("COMMIT");

   assert_eq!(cache(&mut reader, &upstream, read), ["old"]);
   *upstream.value.lock().unwrap() = "new".to_string();
   reader.query("UPDATE b SET name = 'new'");
   assert_eq!(reader.query(read), ["new"]);
}

/// `EXECUTE` is a reason to ask who the session is only once it may hold a
/// prepared statement that switches, and a simple `SET` prepares none.
#[test]
fn a_lone_set_role_leaves_execute_without_a_probe() {
   let (url, upstream) = fake_postgres();
   let (proxy, _) = start_proxy(&url, 0);
   let mut client = Client::connect(&proxy);
   // The proxy asks as the session starts, after the client may be on its way.
   client.query("SELECT name FROM users");
   // The next message is when the session is asked again.
   let mut probed_by = |sql: &str| {
      let before = upstream.probes.load(Ordering::SeqCst);
      client.query(sql);
      client.query("SELECT name FROM users");
      upstream.probes.load(Ordering::SeqCst) - before
   };
   assert_eq!(probed_by("SET ROLE reader"), 1);
   assert_eq!(probed_by("EXECUTE kept"), 0);
   assert_eq!(
      probed_by("PREPARE kept AS SELECT set_config('role', 'reader', false)"),
      1
   );
   assert_eq!(probed_by("EXECUTE kept"), 1);
}

/// A process relying on another's polling keeps its own view definitions, so it
/// must hear that they changed and not only which tables did.
#[cfg(unix)]
#[test]
fn a_view_redefined_outside_is_retired_by_every_process_on_the_bus() {
   let (url, upstream) = fake_postgres();
   let path = Broker::path("busview");
   std::fs::create_dir(path.parent().unwrap()).unwrap();
   let on_the_bus = |interval_ms: u64| {
      let (proxy, manager) = start_proxy_with(&url, interval_ms, |config| {
         config.bus_path = Some(path.to_str().unwrap().to_string());
      });
      wait_until("the bus", || {
         manager.metrics().bus_connected.load(Ordering::Relaxed)
      });
      (Client::connect(&proxy), manager)
   };
   let (mut polling, polling_manager) = on_the_bus(INTERVAL_MS);
   // No polling of its own: only the bus can tell it.
   let (mut listening, listening_manager) = on_the_bus(0);
   // Hears what a process from before the change would.
   let older = UnixStream::connect(&path).unwrap();
   older
      .set_read_timeout(Some(Duration::from_secs(10)))
      .unwrap();
   let mut older = BufReader::new(older);

   // Something cached keeps the other polling.
   polling.query("SELECT name FROM users");
   wait_until("the first snapshot", || {
      polling_manager.external_baseline_ready()
   });
   cache(&mut polling, &upstream, "SELECT name FROM users");
   let read = "SELECT name FROM v";
   assert_eq!(cache(&mut listening, &upstream, read), ["old"]);

   *upstream.view_base.lock().unwrap() = "b".to_string();
   upstream.view_version.store(1, Ordering::SeqCst);
   wait_until("the redefinition", || {
      listening_manager.tracked_key_count() == 0
   });
   let mut line = String::new();
   while !line.contains("\"v\"") {
      line.clear();
      assert_ne!(older.read_line(&mut line).unwrap(), 0);
   }
   // Which it reads as a flush, retiring its definitions too.
   assert!(line.contains("\"flush\":true"), "{line}");

   assert_eq!(cache(&mut listening, &upstream, read), ["old"]);
   external_write(&upstream, "b", "new");
   wait_until("a write to the new base", || {
      listening.query(read) == ["new"]
   });
   std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

/// A snapshot taken after a view was redefined shows nothing to report: it is
/// the first look. The poller says so on the bus once, so a process that relies
/// on it drops what it cached against the old definitions, and not at the polls
/// that find nothing new.
#[cfg(unix)]
#[test]
fn the_first_snapshot_reconciles_a_peer_on_the_bus_once() {
   let (url, upstream) = fake_postgres();
   // No poll succeeds until the redefinition has committed.
   upstream.poll_mode.store(FAIL, Ordering::SeqCst);
   let path = Broker::path("busfirst");
   std::fs::create_dir(path.parent().unwrap()).unwrap();
   let on_the_bus = |interval_ms: u64| {
      let (proxy, manager) = start_proxy_with(&url, interval_ms, |config| {
         config.bus_path = Some(path.to_str().unwrap().to_string());
      });
      wait_until("the bus", || {
         manager.metrics().bus_connected.load(Ordering::Relaxed)
      });
      (Client::connect(&proxy), manager)
   };
   let (mut polling, polling_manager) = on_the_bus(INTERVAL_MS);
   // No polling of its own: only the bus can tell it.
   let (mut listening, listening_manager) = on_the_bus(0);

   polling.query("SELECT name FROM users");
   let read = "SELECT name FROM v";
   assert_eq!(cache(&mut listening, &upstream, read), ["old"]);
   assert!(listening_manager.tracked_key_count() > 0);
   assert!(!polling_manager.external_baseline_ready());

   *upstream.view_base.lock().unwrap() = "b".to_string();
   upstream.view_version.store(1, Ordering::SeqCst);
   upstream.poll_mode.store(ANSWER, Ordering::SeqCst);
   wait_until("the first snapshot", || {
      polling_manager.external_baseline_ready()
   });
   // What it cached against the old definition goes.
   wait_until("the old result to go", || {
      listening_manager.tracked_key_count() == 0
   });
   let received = || {
      listening_manager
         .metrics()
         .bus_messages_received
         .load(Ordering::Relaxed)
   };
   assert_eq!(received(), 1);
   // And only that. The poller dropped its own results at the first snapshot,
   // and polls again only while it holds something, so it caches again, and
   // the polls that follow, which find nothing new, say nothing.
   cache(&mut polling, &upstream, "SELECT name FROM users");
   assert!(polling_manager.tracked_key_count() > 0);
   let polls = upstream.polls.load(Ordering::SeqCst);
   wait_until("more polls", || {
      upstream.polls.load(Ordering::SeqCst) >= polls + 8
   });
   assert_eq!(received(), 1, "an unchanged poll flushed the bus");

   // Its definitions were retired too: a refill reads the new base, so a write
   // there reaches it.
   assert_eq!(cache(&mut listening, &upstream, read), ["old"]);
   external_write(&upstream, "b", "new");
   wait_until("a write to the new base", || {
      listening.query(read) == ["new"]
   });
   std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

/// Two processes that both poll each flush once at their own first snapshot
/// and hear each other's: the flush they receive does not make them flush again.
#[cfg(unix)]
#[test]
fn two_pollers_on_one_bus_do_not_flush_each_other_in_turn() {
   let (url, upstream) = fake_postgres();
   let path = Broker::path("bustwo");
   std::fs::create_dir(path.parent().unwrap()).unwrap();
   let on_the_bus = || {
      let (proxy, manager) = start_proxy_with(&url, INTERVAL_MS, |config| {
         config.bus_path = Some(path.to_str().unwrap().to_string());
      });
      wait_until("the bus", || {
         manager.metrics().bus_connected.load(Ordering::Relaxed)
      });
      (Client::connect(&proxy), manager)
   };
   let (mut first, first_manager) = on_the_bus();
   let (mut second, second_manager) = on_the_bus();
   let users = "SELECT name FROM users";
   // Each flush the other sends drops what it holds, and it polls only while it
   // holds something: both keep caching until both have taken their snapshot.
   wait_until("both first snapshots", || {
      first.query(users);
      second.query(users);
      first_manager.external_baseline_ready() && second_manager.external_baseline_ready()
   });
   // Both have to hold something to keep polling, after the flushes.
   thread::sleep(CATALOG_PAUSE);
   cache(&mut first, &upstream, users);
   cache(&mut second, &upstream, users);
   let received = |manager: &DbCacheManager| {
      manager
         .metrics()
         .bus_messages_received
         .load(Ordering::Relaxed)
   };
   let settled = (received(&first_manager), received(&second_manager));
   assert!(settled.0 <= 1 && settled.1 <= 1, "{settled:?}");
   let polls = upstream.polls.load(Ordering::SeqCst);
   wait_until("many more polls", || {
      upstream.polls.load(Ordering::SeqCst) >= polls + 12
   });
   assert_eq!(
      (received(&first_manager), received(&second_manager)),
      settled,
      "the flushes went round again"
   );
   std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

/// A bus whose directory does not exist yet: the process can neither reach a
/// broker nor become one. Another process's broker appears there when `release`
/// moves its directory in.
#[cfg(unix)]
struct HeldBus {
   /// Where the held process will look.
   path: std::path::PathBuf,
   /// Where the other process, which hosts the bus, is.
   hosted: std::path::PathBuf,
}

#[cfg(unix)]
impl HeldBus {
   fn new(tag: &str) -> Self {
      let hosted = Broker::path(&format!("{tag}b"));
      std::fs::create_dir(hosted.parent().unwrap()).unwrap();
      Self {
         path: Broker::path(&format!("{tag}a")),
         hosted,
      }
   }

   /// What the process hosting the bus listens on.
   fn hosting(&self) -> String {
      self.hosted.to_str().unwrap().to_string()
   }

   /// What the held process is configured with.
   fn holding(&self) -> String {
      self.path.to_str().unwrap().to_string()
   }

   /// The held process's path now reaches the broker.
   fn release(&self) {
      std::fs::rename(self.hosted.parent().unwrap(), self.path.parent().unwrap()).unwrap();
   }
}

/// The poller's first snapshot, taken while it cannot yet reach the bus, is
/// not lost: the flush it could not send goes out when it joins, once, without
/// any further change in the database.
#[cfg(unix)]
#[test]
fn a_first_snapshot_flush_that_cannot_be_sent_goes_out_at_the_first_join() {
   let (url, upstream) = fake_postgres();
   let bus = HeldBus::new("holdfake");
   let (proxy_b, manager_b) = start_proxy_with(&url, 0, |config| {
      config.bus_path = Some(bus.hosting());
   });
   wait_until("the bus", || {
      manager_b.metrics().bus_connected.load(Ordering::Relaxed)
   });
   let (proxy_a, manager_a) = start_proxy_with(&url, INTERVAL_MS, |config| {
      config.bus_path = Some(bus.holding());
   });
   let mut peer = Client::connect(&proxy_b);
   let mut poller = Client::connect(&proxy_a);
   let users = "SELECT name FROM users";
   let read = "SELECT name FROM v";
   assert_eq!(cache(&mut peer, &upstream, read), ["old"]);

   // Redefined before the poller's first poll, which starts with something cached.
   *upstream.view_base.lock().unwrap() = "b".to_string();
   upstream.view_version.store(1, Ordering::SeqCst);
   poller.query(users);
   wait_until("the first snapshot", || manager_a.external_baseline_ready());
   // It is not on the bus, and the peer has heard nothing.
   assert!(!manager_a.metrics().bus_connected.load(Ordering::Relaxed));
   assert!(manager_b.tracked_key_count() > 0);

   bus.release();
   wait_until("the poller to join", || {
      manager_a.metrics().bus_connected.load(Ordering::Relaxed)
   });
   // Without another change: its result goes, and its definitions with it.
   wait_until("the old result to go", || {
      manager_b.tracked_key_count() == 0
   });
   let received = || {
      manager_b
         .metrics()
         .bus_messages_received
         .load(Ordering::Relaxed)
   };
   assert_eq!(received(), 1);
   // Joining flushed the poller's own caches too (it identifies its sessions
   // again), and it polls only while it holds something.
   cache(&mut poller, &upstream, users);
   let polls = upstream.polls.load(Ordering::SeqCst);
   wait_until("more polls", || {
      upstream.polls.load(Ordering::SeqCst) >= polls + 8
   });
   assert_eq!(received(), 1, "the flush was sent again");
   assert_eq!(cache(&mut peer, &upstream, read), ["old"]);
   external_write(&upstream, "b", "new");
   wait_until("a write to the new base", || peer.query(read) == ["new"]);
   std::fs::remove_dir_all(bus.path.parent().unwrap()).unwrap();
}

#[test]
fn a_write_that_bypasses_the_proxy_reaches_the_next_select() {
   let (url, upstream) = fake_postgres();
   let (proxy, manager) = start_proxy(&url, INTERVAL_MS);
   let mut client = Client::connect(&proxy);
   let users = "SELECT name FROM users";
   let orders = "SELECT name FROM orders";

   client.query(users);
   wait_until("the first snapshot", || manager.external_baseline_ready());
   assert_eq!(cache(&mut client, &upstream, users), ["old"]);
   assert_eq!(cache(&mut client, &upstream, orders), ["old"]);

   // The data moves but no counter does yet: both stay cached across polls.
   *upstream.value.lock().unwrap() = "new".to_string();
   let selects = upstream.selects.load(Ordering::SeqCst);
   let polls = upstream.polls.load(Ordering::SeqCst);
   wait_until("two more polls", || {
      upstream.polls.load(Ordering::SeqCst) >= polls + 2
   });
   assert_eq!(client.query(users), ["old"]);
   assert_eq!(upstream.selects.load(Ordering::SeqCst), selects);

   upstream.users_updates.store(1, Ordering::SeqCst);
   wait_until("the external write", || client.query(users) == ["new"]);
   assert_eq!(client.query(orders), ["old"], "orders did not change");
   assert_eq!(
      manager
         .metrics()
         .external_invalidations
         .load(Ordering::Relaxed),
      1
   );
}

#[test]
fn polling_needs_cached_keys_and_a_non_zero_interval() {
   let (url, upstream) = fake_postgres();
   let (proxy, _) = start_proxy(&url, INTERVAL_MS);
   let _idle = Client::connect(&proxy);
   thread::sleep(Duration::from_millis(INTERVAL_MS * 6));
   assert_eq!(
      upstream.polls.load(Ordering::SeqCst),
      0,
      "nothing is cached"
   );

   let (url, upstream) = fake_postgres();
   let (proxy, manager) = start_proxy(&url, 0);
   Client::connect(&proxy).query("SELECT name FROM users");
   assert_eq!(manager.tracked_key_count(), 1);
   thread::sleep(Duration::from_millis(INTERVAL_MS * 6));
   assert_eq!(upstream.polls.load(Ordering::SeqCst), 0, "disabled");
}

#[test]
fn a_hung_upstream_gets_one_poll_and_cache_hits_continue() {
   let (url, upstream) = fake_postgres();
   upstream.poll_mode.store(HANG, Ordering::SeqCst);
   let (proxy, _) = start_proxy(&url, INTERVAL_MS);
   let mut client = Client::connect(&proxy);
   client.query("SELECT name FROM users");
   wait_until("a poll", || upstream.polls.load(Ordering::SeqCst) == 1);
   thread::sleep(Duration::from_millis(INTERVAL_MS * 10));
   assert_eq!(upstream.polls.load(Ordering::SeqCst), 1);

   let started = Instant::now();
   for _ in 0..100 {
      assert_eq!(client.query("SELECT name FROM users"), ["old"]);
   }
   assert!(started.elapsed() < Duration::from_secs(5));
   assert_eq!(upstream.selects.load(Ordering::SeqCst), 1);
}

#[test]
fn failing_polls_back_off_and_recover() {
   let (url, upstream) = fake_postgres();
   upstream.poll_mode.store(FAIL, Ordering::SeqCst);
   let (proxy, manager) = start_proxy(&url, INTERVAL_MS);
   Client::connect(&proxy).query("SELECT name FROM users");
   thread::sleep(Duration::from_millis(1_000));
   let attempts = upstream.polls.load(Ordering::SeqCst);
   // 50, 100, 200 and 400 ms apart; a fixed interval would make about 17.
   assert!((2..=6).contains(&attempts), "{attempts} attempts");
   assert!(!manager.external_baseline_ready());

   upstream.poll_mode.store(ANSWER, Ordering::SeqCst);
   wait_until("recovery", || manager.external_baseline_ready());
}

#[test]
fn a_table_dropped_before_the_first_snapshot_is_not_served_from_cache() {
   let (url, upstream) = fake_postgres();
   upstream.poll_mode.store(FAIL, Ordering::SeqCst);
   let (proxy, manager) = start_proxy(&url, INTERVAL_MS);
   let mut client = Client::connect(&proxy);
   assert_eq!(client.query("SELECT name FROM users"), ["old"]);

   // Dropped while no poll has succeeded yet: no snapshot ever lists it.
   *upstream.value.lock().unwrap() = "gone".to_string();
   upstream.users_dropped.store(true, Ordering::SeqCst);
   upstream.poll_mode.store(ANSWER, Ordering::SeqCst);
   wait_until("the first snapshot", || manager.external_baseline_ready());
   wait_until("the drop", || {
      client.query("SELECT name FROM users") == ["gone"]
   });
}

#[test]
fn a_statistics_reset_that_restores_the_counts_drops_the_cache() {
   let (url, upstream) = fake_postgres();
   let (proxy, manager) = start_proxy(&url, INTERVAL_MS);
   let mut client = Client::connect(&proxy);
   client.query("SELECT name FROM users");
   wait_until("the first snapshot", || manager.external_baseline_ready());
   let users = cache(&mut client, &upstream, "SELECT name FROM users");
   assert_eq!(users, ["old"]);

   // A write, but the counts read as before: only the reset itself shows.
   *upstream.value.lock().unwrap() = "new".to_string();
   upstream.statistics_epoch.store(1, Ordering::SeqCst);
   wait_until("the reset", || {
      client.query("SELECT name FROM users") == ["new"]
   });
}

/// Stands between a proxy and PostgreSQL and, while closed, holds back the
/// poll queries, so a test decides which states the poller gets to see.
struct Gate {
   url: String,
   state: Arc<GateState>,
}

#[derive(Default)]
struct GateState {
   closed: AtomicBool,
   /// A poll has arrived and is waiting for the gate to open.
   held: AtomicBool,
   /// Polls let through to PostgreSQL.
   admitted: AtomicUsize,
}

impl Gate {
   fn new(upstream: &str) -> Self {
      let target = UpstreamTarget::parse(upstream);
      let address = upstream
         .split('@')
         .next_back()
         .and_then(|rest| rest.split('/').next())
         .unwrap()
         .to_string();
      let listener = TcpListener::bind("127.0.0.1:0").unwrap();
      let url = format!(
         "postgres://{}:{}@{}/{}?sslmode=disable",
         target.user.unwrap(),
         target.password.unwrap(),
         listener.local_addr().unwrap(),
         target.database.unwrap()
      );
      let state = Arc::new(GateState::default());
      let shared = Arc::clone(&state);
      thread::spawn(move || {
         for client in listener.incoming().flatten() {
            let server = TcpStream::connect(&address).unwrap();
            let (mut from_server, mut to_client) =
               (server.try_clone().unwrap(), client.try_clone().unwrap());
            thread::spawn(move || {
               let _ = std::io::copy(&mut from_server, &mut to_client);
               let _ = to_client.shutdown(std::net::Shutdown::Both);
            });
            let state = Arc::clone(&shared);
            thread::spawn(move || Self::forward(client, server, &state));
         }
      });
      Self { url, state }
   }

   /// Relays the client's messages one whole one at a time, however the reads
   /// split them.
   fn forward(client: TcpStream, mut server: TcpStream, state: &GateState) {
      let poll = b"pg_stat_get_tuples_inserted";
      let mut client = BufReader::new(client);
      // The startup message has no type byte; every later one does.
      let mut typed = false;
      loop {
         let mut message = vec![0; if typed { 5 } else { 4 }];
         if client.read_exact(&mut message).is_err() {
            break;
         }
         let header = message.len();
         let length = i32::from_be_bytes(message[header - 4..].try_into().unwrap()) as usize;
         message.resize(header + length - 4, 0);
         if client.read_exact(&mut message[header..]).is_err() {
            break;
         }
         if typed && message[0] == b'Q' && message.windows(poll.len()).any(|at| at == poll) {
            while state.closed.load(Ordering::SeqCst) {
               state.held.store(true, Ordering::SeqCst);
               thread::sleep(Duration::from_millis(10));
            }
            state.held.store(false, Ordering::SeqCst);
            state.admitted.fetch_add(1, Ordering::SeqCst);
         }
         typed = true;
         if server.write_all(&message).is_err() {
            break;
         }
      }
      let _ = server.shutdown(std::net::Shutdown::Both);
   }

   /// Closes the gate, drops what is cached and reads `warm` until a poll is
   /// held: every earlier one has then been applied, and everything done before
   /// `open` happens before PostgreSQL sees the next. Returns how many polls
   /// have been let through.
   fn close(&self, manager: &DbCacheManager, client: &mut Client, warm: &str) -> usize {
      self.state.closed.store(true, Ordering::SeqCst);
      manager.flush_all("db:");
      // A poll is due only while something is cached.
      wait_until("a held poll", || {
         client.query(warm);
         self.state.held.load(Ordering::SeqCst)
      });
      self.state.admitted.load(Ordering::SeqCst)
   }

   /// Admits the held poll and waits until it has dropped something.
   fn open(&self, manager: &DbCacheManager, admitted: usize) {
      assert!(self.state.held.load(Ordering::SeqCst), "no poll is held");
      assert_eq!(
         self.state.admitted.load(Ordering::SeqCst),
         admitted,
         "a poll got through the closed gate"
      );
      let invalidations = || {
         manager
            .metrics()
            .external_invalidations
            .load(Ordering::Relaxed)
      };
      let before = invalidations();
      self.state.closed.store(false, Ordering::SeqCst);
      wait_until("the held poll", || invalidations() != before);
   }
}

#[test]
fn the_poll_gate_holds_a_poll_split_across_reads() {
   let listener = TcpListener::bind("127.0.0.1:0").unwrap();
   let gate = Gate::new(&format!(
      "postgres://app:secret@{}/db?sslmode=disable",
      listener.local_addr().unwrap()
   ));
   gate.state.closed.store(true, Ordering::SeqCst);
   let address = gate.url.split(['@', '/']).nth(3).unwrap();
   let mut client = TcpStream::connect(address).unwrap();
   client.set_nodelay(true).unwrap();
   let startup = encode_startup(&[("user".to_string(), "app".to_string())]);
   client.write_all(&startup).unwrap();
   let (mut server, _) = listener.accept().unwrap();
   server.read_exact(&mut vec![0; startup.len()]).unwrap();

   let mut poll = Vec::new();
   put_message(&mut poll, b'Q', b"SELECT pg_stat_get_tuples_inserted(1)\0");
   let (first, second) = poll.split_at(25);
   client.write_all(first).unwrap();
   thread::sleep(Duration::from_millis(50));
   client.write_all(second).unwrap();
   wait_until("a held poll", || gate.state.held.load(Ordering::SeqCst));
   let mut received = vec![0; poll.len()];
   server
      .set_read_timeout(Some(Duration::from_millis(200)))
      .unwrap();
   assert!(
      server.read(&mut received).is_err(),
      "part of it got through"
   );
   gate.state.closed.store(false, Ordering::SeqCst);
   server
      .set_read_timeout(Some(Duration::from_secs(5)))
      .unwrap();
   server.read_exact(&mut received).unwrap();
   assert_eq!(received, poll);
}

/// The database for a real-PostgreSQL test, held so that they run one at a time.
fn postgres() -> Option<(String, std::sync::MutexGuard<'static, ()>)> {
   let Ok(url) = std::env::var("FYRODB_TEST_PG_URL") else {
      eprintln!("skipped: set FYRODB_TEST_PG_URL to run against a real PostgreSQL");
      return None;
   };
   let alone = POSTGRES.lock().unwrap_or_else(|failed| failed.into_inner());
   Some((url, alone))
}

/// Maintenance must leave the catalog alone: a retired catalog stops new results
/// from being cached until a session has reloaded it.
#[test]
fn postgres_maintenance_does_not_retire_the_catalog() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_keep_{}", std::process::id());
   let (table, view) = (format!("{name}_t"), format!("{name}_v"));
   let (parted, part) = (format!("{name}_p"), format!("{name}_p1"));
   let (former, child) = (format!("{name}_former"), format!("{name}_child"));
   let extra = format!("{name}_extra");
   let (schema, renamed) = (format!("{name}_s"), format!("{name}_s2"));
   let (role, group) = (format!("{name}_role"), format!("{name}_group"));
   let newcomer = format!("{name}_new");
   let target = UpstreamTarget::parse(&url);
   let (user, database) = (target.user.unwrap(), target.database.unwrap());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP VIEW IF EXISTS {view}"));
   direct.query(&format!("DROP TABLE IF EXISTS {table}, {parted}, {former}"));
   direct.query(&format!(
      "DROP SCHEMA IF EXISTS {schema}, {renamed} CASCADE"
   ));
   for sql in [
      format!("CREATE TABLE {table} (id int PRIMARY KEY, name text)"),
      format!("INSERT INTO {table} VALUES (1, 'a')"),
      format!("CREATE VIEW {view} AS SELECT name FROM {table}"),
      format!("CREATE TABLE {parted} (id int) PARTITION BY LIST (id)"),
      format!("CREATE TABLE {part} PARTITION OF {parted} DEFAULT"),
      // `relhassubclass` stays set until the next ANALYZE rewrites the row.
      format!("CREATE TABLE {former} (a int)"),
      format!("CREATE TABLE {child} () INHERITS ({former})"),
      format!("DROP TABLE {child}"),
      format!("CREATE SCHEMA {schema}"),
      format!("CREATE TABLE {schema}.inside (a int)"),
      format!("CREATE ROLE {role}"),
      format!("CREATE ROLE {group}"),
   ] {
      direct.query(&sql);
   }
   thread::sleep(Duration::from_millis(1_500));

   let (proxy, manager) = start_proxy(&url, 250);
   let mut client = Client::connect(&proxy);
   let read = format!("SELECT name FROM {table}");
   client.query(&read);
   wait_until("the first snapshot", || manager.external_baseline_ready());
   // A reload happens on the first query after a retirement, at most once a
   // second; it is what shows that one happened.
   let mut reloads = || {
      thread::sleep(CATALOG_PAUSE);
      client.query(&read);
      manager.catalog_generation()
   };
   reloads();

   let mut after = |sql: &str| {
      let loaded = reloads();
      let invalidated = manager
         .metrics()
         .external_invalidations
         .load(Ordering::Relaxed);
      Client::connect(&url).query(sql);
      let retired = reloads() != loaded;
      let invalidated = manager
         .metrics()
         .external_invalidations
         .load(Ordering::Relaxed)
         - invalidated;
      (retired, invalidated)
   };
   // Maintenance that does rewrite a catalog row costs a reload, although it
   // says nothing new. The former parent goes first: `ANALYZE` of the whole
   // database would rewrite it too.
   for sql in [
      format!("ANALYZE {former}"),
      format!("ALTER TABLE {table} ALTER COLUMN name SET STATISTICS 100"),
      format!("ALTER TABLE {table} SET (autovacuum_enabled = false)"),
   ] {
      let (retired, invalidated) = after(&sql);
      assert!(retired && invalidated > 0, "{sql}: {retired} {invalidated}");
   }
   for sql in [
      format!("ANALYZE {table}"),
      format!("VACUUM {table}"),
      format!("VACUUM (ANALYZE, FREEZE) {table}"),
      format!("ANALYZE {parted}"),
      "ANALYZE".to_string(),
      "VACUUM".to_string(),
      // Changes how rows are found or kept, not what a query returns.
      format!("CREATE INDEX ON {table} (name)"),
      // Nothing that exists is read differently, or by anyone else.
      format!("ALTER DEFAULT PRIVILEGES IN SCHEMA {schema} GRANT SELECT ON TABLES TO {role}"),
      format!("COMMENT ON TABLE {table} IS 'a comment'"),
   ] {
      assert_eq!(after(&sql), (false, 0), "{sql}");
   }
   for sql in [
      format!("ALTER TABLE {table} ADD COLUMN extra int"),
      format!("ALTER TABLE {table} RENAME COLUMN extra TO other"),
      format!("ALTER TABLE {table} ALTER COLUMN other TYPE bigint"),
      format!("ALTER TABLE {table} DROP COLUMN other"),
      format!("TRUNCATE {table}"),
      // Rewrites the table's file, which reads the same as a TRUNCATE.
      format!("VACUUM FULL {table}"),
      format!("CREATE OR REPLACE VIEW {view} AS SELECT name FROM {table} WHERE id > 0"),
      format!("ALTER VIEW {view} SET (security_barrier = true)"),
      format!("GRANT SELECT ON {table} TO PUBLIC"),
      format!("GRANT SELECT (name) ON {view} TO PUBLIC"),
      format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"),
      format!("ALTER TABLE {parted} DETACH PARTITION {part}"),
      format!("CREATE TABLE {extra} (a int)"),
      format!("DROP TABLE {extra}"),
      format!("ALTER SCHEMA {schema} RENAME TO {renamed}"),
      format!("GRANT USAGE ON SCHEMA {renamed} TO PUBLIC"),
      format!("ALTER SCHEMA {renamed} OWNER TO {role}"),
      format!("CREATE POLICY everyone ON {table} USING (true)"),
      format!("ALTER POLICY everyone ON {table} USING (id > 0)"),
      format!("DROP POLICY everyone ON {table}"),
      format!("GRANT {group} TO {role}"),
      format!("REVOKE {group} FROM {role}"),
      format!("ALTER ROLE {role} BYPASSRLS"),
      format!("ALTER ROLE {role} NOBYPASSRLS"),
      format!("ALTER DATABASE {database} OWNER TO {role}"),
      format!("ALTER DATABASE {database} OWNER TO {user}"),
      format!("ALTER TABLE {table} OWNER TO {role}"),
      format!("ALTER TABLE {table} OWNER TO {user}"),
      format!("ALTER ROLE {role} SUPERUSER"),
      format!("ALTER ROLE {role} NOSUPERUSER"),
      format!("ALTER ROLE {role} NOINHERIT"),
      format!("ALTER TABLE {table} FORCE ROW LEVEL SECURITY"),
      // Any change to a role drops everything, not only the changes that matter.
      format!("CREATE ROLE {newcomer}"),
      format!("ALTER ROLE {role} PASSWORD 'changed'"),
      format!("ALTER ROLE {role} SET statement_timeout = 1000"),
      "SELECT pg_catalog.pg_reload_conf()".to_string(),
   ] {
      let (retired, invalidated) = after(&sql);
      assert!(retired && invalidated > 0, "{sql}: {retired} {invalidated}");
   }
   for change in [
      "ALTER SYSTEM SET log_min_duration_statement = 12345",
      "ALTER SYSTEM RESET log_min_duration_statement",
   ] {
      Client::connect(&url).query(change);
      let (retired, invalidated) = after("SELECT pg_catalog.pg_reload_conf()");
      assert!(
         retired && invalidated > 0,
         "{change}: {retired} {invalidated}"
      );
   }
   direct.query(&format!("DROP VIEW {view}"));
   direct.query(&format!("DROP TABLE {table}, {parted}, {part}, {former}"));
   direct.query(&format!("DROP SCHEMA {renamed} CASCADE"));
   direct.query(&format!("DROP ROLE {role}, {group}, {newcomer}"));
}

#[cfg(unix)]
type ProxyOnBus = (String, Arc<DbCacheManager>);

/// Two processes on one bus, one of them polling: the first snapshot the poller
/// takes is the first look at changes made before it, and the other process must
/// hear of them.
#[cfg(unix)]
fn two_on_a_bus(
   url: &str,
   other_url: &str,
   tag: &str,
) -> (ProxyOnBus, ProxyOnBus, std::path::PathBuf) {
   let path = Broker::path(tag);
   std::fs::create_dir(path.parent().unwrap()).unwrap();
   let on_the_bus = |upstream: &str, interval_ms: u64| {
      let (proxy, manager) = start_proxy_with(upstream, interval_ms, |config| {
         config.bus_path = Some(path.to_str().unwrap().to_string());
      });
      wait_until("the bus", || {
         manager.metrics().bus_connected.load(Ordering::Relaxed)
      });
      (proxy, manager)
   };
   // The listener has no polling of its own; the poller starts to poll once
   // something is cached with it.
   let listening = on_the_bus(url, 0);
   let polling = on_the_bus(other_url, INTERVAL_MS);
   (listening, polling, path)
}

/// A view redefined before the first poll: a process that relies on the poller
/// drops what it cached against the old definition, and a write to the new base
/// reaches what it caches next.
#[cfg(unix)]
#[test]
fn postgres_a_view_redefined_before_the_first_poll_reaches_a_peer_on_the_bus() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_fp_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!(
      "DROP VIEW IF EXISTS {name}_v; DROP TABLE IF EXISTS {name}_a, {name}_b, {name}_c"
   ));
   for (table, value) in [("a", "from a"), ("b", "from b"), ("c", "other")] {
      direct.query(&format!("CREATE TABLE {name}_{table} (id int, body text)"));
      direct.query(&format!("INSERT INTO {name}_{table} VALUES (1, '{value}')"));
   }
   direct.query(&format!(
      "CREATE VIEW {name}_v AS SELECT id, body FROM {name}_a"
   ));
   let (listening, polling, path) = two_on_a_bus(&url, &url, "pgfirst");
   let mut peer = Client::connect(&listening.0);
   let mut poller = Client::connect(&polling.0);
   let read = format!("SELECT body FROM {name}_v WHERE id = 1");
   assert_eq!(cached_read(&mut peer, &listening.1, &read), ["from a"]);
   assert!(!polling.1.external_baseline_ready());

   // Redefined directly, before the poller's first snapshot, which is taken
   // only when something is cached with it.
   direct.query(&format!(
      "CREATE OR REPLACE VIEW {name}_v AS SELECT id, body FROM {name}_b"
   ));
   assert_eq!(
      cached_read(
         &mut poller,
         &polling.1,
         &format!("SELECT body FROM {name}_c")
      ),
      ["other"]
   );
   wait_until("the first snapshot", || polling.1.external_baseline_ready());
   wait_until("the old result to go", || {
      listening.1.tracked_key_count() == 0
   });
   // The poller dropped its own results at the first snapshot, and polls again
   // only once it caches something.
   let other = format!("SELECT body FROM {name}_c");
   assert_eq!(cached_read(&mut poller, &polling.1, &other), ["other"]);
   assert_eq!(cached_read(&mut peer, &listening.1, &read), ["from b"]);
   // The refill is registered against the new base, which the poller sees written.
   direct.query(&format!("UPDATE {name}_b SET body = 'from b again'"));
   wait_until("a write to the new base", || {
      peer.query(&read) == ["from b again"]
   });
   direct.query(&format!(
      "DROP VIEW {name}_v; DROP TABLE {name}_a, {name}_b, {name}_c"
   ));
   std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

/// A privilege revoked before the first poll: what a process that relies on the
/// poller cached for the role it had is not served again.
#[cfg(unix)]
#[test]
fn postgres_a_privilege_revoked_before_the_first_poll_reaches_a_peer_on_the_bus() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_rv_{}", std::process::id());
   let login = format!("{name}_login");
   let target = UpstreamTarget::parse(&url);
   let password = target.password.clone().unwrap();
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}_t, {name}_c"));
   direct.query(&format!("DROP ROLE IF EXISTS {login}"));
   direct.query(&format!("CREATE ROLE {login} LOGIN PASSWORD '{password}'"));
   for (table, value) in [("t", "secret"), ("c", "other")] {
      direct.query(&format!("CREATE TABLE {name}_{table} (id int, body text)"));
      direct.query(&format!("INSERT INTO {name}_{table} VALUES (1, '{value}')"));
      direct.query(&format!("GRANT SELECT ON {name}_{table} TO {login}"));
   }
   let as_login = url.replacen(
      &format!("//{}:", target.user.clone().unwrap()),
      &format!("//{login}:"),
      1,
   );
   let (listening, polling, path) = two_on_a_bus(&as_login, &as_login, "pgrevoke");
   let mut peer = Client::connect(&listening.0);
   let mut poller = Client::connect(&polling.0);
   let read = format!("SELECT body FROM {name}_t WHERE id = 1");
   assert_eq!(cached_read(&mut peer, &listening.1, &read), ["secret"]);
   assert_eq!(
      served_from_cache(&mut peer, &listening.1, &read),
      ["secret"]
   );
   assert!(!polling.1.external_baseline_ready());

   direct.query(&format!("REVOKE SELECT ON {name}_t FROM {login}"));
   assert_eq!(
      cached_read(
         &mut poller,
         &polling.1,
         &format!("SELECT body FROM {name}_c")
      ),
      ["other"]
   );
   wait_until("the first snapshot", || polling.1.external_baseline_ready());
   wait_until("the permitted result to go", || {
      peer.try_query(&read).is_none()
   });
   direct.query(&format!("DROP TABLE {name}_t, {name}_c"));
   direct.query(&format!("DROP ROLE {login}"));
   std::fs::remove_dir_all(path.parent().unwrap()).unwrap();
}

/// The poller's first snapshot, taken before it can reach the bus, is
/// delivered when it joins: a view redefined before it reaches the peer without
/// any further change.
#[cfg(unix)]
#[test]
fn postgres_a_first_snapshot_before_the_join_reaches_the_peer_at_the_join() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_hj_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!(
      "DROP VIEW IF EXISTS {name}_v; DROP TABLE IF EXISTS {name}_a, {name}_b, {name}_c"
   ));
   for (table, value) in [("a", "from a"), ("b", "from b"), ("c", "other")] {
      direct.query(&format!("CREATE TABLE {name}_{table} (id int, body text)"));
      direct.query(&format!("INSERT INTO {name}_{table} VALUES (1, '{value}')"));
   }
   direct.query(&format!(
      "CREATE VIEW {name}_v AS SELECT id, body FROM {name}_a"
   ));
   let bus = HeldBus::new("pgholdv");
   let (proxy_b, manager_b) = start_proxy_with(&url, 0, |config| {
      config.bus_path = Some(bus.hosting());
   });
   wait_until("the bus", || {
      manager_b.metrics().bus_connected.load(Ordering::Relaxed)
   });
   let (proxy_a, manager_a) = start_proxy_with(&url, INTERVAL_MS, |config| {
      config.bus_path = Some(bus.holding());
   });
   let mut peer = Client::connect(&proxy_b);
   let mut poller = Client::connect(&proxy_a);
   let read = format!("SELECT body FROM {name}_v WHERE id = 1");
   let other = format!("SELECT body FROM {name}_c");
   assert_eq!(cached_read(&mut peer, &manager_b, &read), ["from a"]);

   direct.query(&format!(
      "CREATE OR REPLACE VIEW {name}_v AS SELECT id, body FROM {name}_b"
   ));
   assert_eq!(cached_read(&mut poller, &manager_a, &other), ["other"]);
   wait_until("the first snapshot", || manager_a.external_baseline_ready());
   assert!(!manager_a.metrics().bus_connected.load(Ordering::Relaxed));
   assert!(manager_b.tracked_key_count() > 0);

   bus.release();
   wait_until("the old result to go", || {
      manager_b.tracked_key_count() == 0
   });
   // The poller flushed its own caches as it joined; it polls while it holds something.
   assert_eq!(cached_read(&mut poller, &manager_a, &other), ["other"]);
   assert_eq!(cached_read(&mut peer, &manager_b, &read), ["from b"]);
   direct.query(&format!("UPDATE {name}_b SET body = 'from b again'"));
   wait_until("a write to the new base", || {
      peer.query(&read) == ["from b again"]
   });
   direct.query(&format!(
      "DROP VIEW {name}_v; DROP TABLE {name}_a, {name}_b, {name}_c"
   ));
   std::fs::remove_dir_all(bus.path.parent().unwrap()).unwrap();
}

/// The same for a privilege revoked before the first snapshot.
#[cfg(unix)]
#[test]
fn postgres_a_revoke_before_the_first_snapshot_and_the_join_reaches_the_peer() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_hr_{}", std::process::id());
   let login = format!("{name}_login");
   let target = UpstreamTarget::parse(&url);
   let password = target.password.clone().unwrap();
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}_t, {name}_c"));
   direct.query(&format!("DROP ROLE IF EXISTS {login}"));
   direct.query(&format!("CREATE ROLE {login} LOGIN PASSWORD '{password}'"));
   for (table, value) in [("t", "secret"), ("c", "other")] {
      direct.query(&format!("CREATE TABLE {name}_{table} (id int, body text)"));
      direct.query(&format!("INSERT INTO {name}_{table} VALUES (1, '{value}')"));
      direct.query(&format!("GRANT SELECT ON {name}_{table} TO {login}"));
   }
   let as_login = url.replacen(
      &format!("//{}:", target.user.clone().unwrap()),
      &format!("//{login}:"),
      1,
   );
   let bus = HeldBus::new("pgholdr");
   let (proxy_b, manager_b) = start_proxy_with(&as_login, 0, |config| {
      config.bus_path = Some(bus.hosting());
   });
   wait_until("the bus", || {
      manager_b.metrics().bus_connected.load(Ordering::Relaxed)
   });
   let (proxy_a, manager_a) = start_proxy_with(&as_login, INTERVAL_MS, |config| {
      config.bus_path = Some(bus.holding());
   });
   let mut peer = Client::connect(&proxy_b);
   let mut poller = Client::connect(&proxy_a);
   let read = format!("SELECT body FROM {name}_t WHERE id = 1");
   assert_eq!(cached_read(&mut peer, &manager_b, &read), ["secret"]);
   assert_eq!(served_from_cache(&mut peer, &manager_b, &read), ["secret"]);

   direct.query(&format!("REVOKE SELECT ON {name}_t FROM {login}"));
   let other = format!("SELECT body FROM {name}_c");
   assert_eq!(cached_read(&mut poller, &manager_a, &other), ["other"]);
   wait_until("the first snapshot", || manager_a.external_baseline_ready());
   assert!(!manager_a.metrics().bus_connected.load(Ordering::Relaxed));
   // Still served: nothing has told it.
   assert_eq!(served_from_cache(&mut peer, &manager_b, &read), ["secret"]);

   bus.release();
   wait_until("the permitted result to go", || {
      peer.try_query(&read).is_none()
   });
   direct.query(&format!("DROP TABLE {name}_t, {name}_c"));
   direct.query(&format!("DROP ROLE {login}"));
   std::fs::remove_dir_all(bus.path.parent().unwrap()).unwrap();
}

/// Reads `sql` until the proxy serves it from its cache, and proves that it does.
fn cached_read(client: &mut Client, manager: &DbCacheManager, sql: &str) -> Vec<String> {
   // Lets statistics settle and the catalog reload after the previous change.
   thread::sleep(Duration::from_millis(1_500));
   let mut rows = client.query(sql);
   let metrics = manager.metrics();
   wait_until("a cache hit", || {
      // A session's thread counts its hits 64 at a time, so as many reads of a
      // cached result must move the counter. A read that only goes upstream
      // moves neither counter, so unchanged misses alone would prove nothing.
      let misses = metrics.misses.load(Ordering::Relaxed);
      let hits = metrics.hits.load(Ordering::Relaxed);
      for _ in 0..64 {
         rows = client.query(sql);
      }
      metrics.misses.load(Ordering::Relaxed) == misses
         && metrics.hits.load(Ordering::Relaxed) >= hits + 64
   });
   rows
}

/// Reads `sql` over and over without one miss, so every read, the first too, is
/// served from an entry some session had already filled.
fn served_from_cache(client: &mut Client, manager: &DbCacheManager, sql: &str) -> Vec<String> {
   let metrics = manager.metrics();
   let misses = metrics.misses.load(Ordering::Relaxed);
   let hits = metrics.hits.load(Ordering::Relaxed);
   let mut rows = Vec::new();
   for _ in 0..64 {
      rows = client.query(sql);
   }
   assert_eq!(metrics.misses.load(Ordering::Relaxed), misses, "{sql}");
   assert!(metrics.hits.load(Ordering::Relaxed) >= hits + 64, "{sql}");
   rows
}

/// The server's `server_version_num`.
fn server_version(client: &mut Client) -> u32 {
   client.query("SHOW server_version_num")[0].parse().unwrap()
}

/// Swapping two schemas' names changes what a qualified query reads while every
/// table keeps its identity, file, columns, grants and counters.
#[test]
fn postgres_swapped_and_renamed_schemas_are_followed() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_swap_{}", std::process::id());
   let (left, right) = (format!("{name}_l"), format!("{name}_r"));
   let spare = format!("{name}_x");
   let mut direct = Client::connect(&url);
   direct.query(&format!(
      "DROP SCHEMA IF EXISTS {left}, {right}, {spare} CASCADE"
   ));
   for (schema, row) in [(&left, "left"), (&right, "right")] {
      direct.query(&format!("CREATE SCHEMA {schema}"));
      direct.query(&format!("CREATE TABLE {schema}.t (name text)"));
      Client::connect(&url).query(&format!("INSERT INTO {schema}.t VALUES ('{row}')"));
   }
   thread::sleep(Duration::from_millis(1_500));

   let (proxy, manager) = start_proxy(&url, 250);
   let mut client = Client::connect(&proxy);
   let read = format!("SELECT name FROM {left}.t");
   wait_until("the first snapshot", || {
      client.query(&read);
      manager.external_baseline_ready()
   });
   assert_eq!(cached_read(&mut client, &manager, &read), ["left"]);
   Client::connect(&url).query(&format!(
      "ALTER SCHEMA {left} RENAME TO {spare}; ALTER SCHEMA {right} RENAME TO {left}; \
       ALTER SCHEMA {spare} RENAME TO {right}"
   ));
   wait_until("the swap", || client.query(&read) == ["right"]);

   assert_eq!(cached_read(&mut client, &manager, &read), ["right"]);
   Client::connect(&url).query(&format!("ALTER SCHEMA {left} RENAME TO {spare}"));
   wait_until("the rename", || client.try_query(&read).is_none());
   direct.query(&format!("DROP SCHEMA {spare}, {right} CASCADE"));
}

/// Changes that alter what a query returns, or who may run it, without writing
/// to a table or altering one.
#[test]
fn postgres_changes_around_a_table_are_followed() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_around_{}", std::process::id());
   let (left, right) = (format!("{name}_l"), format!("{name}_r"));
   let other = format!("{name}_o");
   let (reader, group) = (format!("{name}_reader"), format!("{name}_group"));
   let owner = UpstreamTarget::parse(&url).user.unwrap();
   let mut direct = Client::connect(&url);
   let mut run = |sql: &str| {
      direct.query(sql);
   };
   run(&format!(
      "DROP SCHEMA IF EXISTS {left}, {right}, {other} CASCADE"
   ));
   for schema in [&left, &right] {
      run(&format!("CREATE SCHEMA {schema}"));
      run(&format!("CREATE TABLE {schema}.t (name text)"));
   }
   run(&format!("CREATE SCHEMA {other}"));
   run(&format!("CREATE TABLE {other}.pets (name text)"));
   run(&format!("CREATE TABLE {other}.events (at timestamptz)"));
   // One password for both, so the helpers can log in as either.
   let password = UpstreamTarget::parse(&url).password.unwrap();
   run(&format!("CREATE ROLE {reader} LOGIN PASSWORD '{password}'"));
   run(&format!("CREATE ROLE {group}"));
   Client::connect(&url).query(&format!(
      "INSERT INTO {left}.t VALUES ('left'); INSERT INTO {right}.t VALUES ('right'); \
       INSERT INTO {other}.pets VALUES ('cat'), ('dog'); \
       INSERT INTO {other}.events VALUES ('2026-01-01 00:00:00+00')"
   ));
   run(&format!(
      "GRANT USAGE ON SCHEMA {left}, {right}, {other} TO {reader}"
   ));
   run(&format!(
      "GRANT SELECT ON {left}.t, {right}.t TO {reader}; \
       GRANT SELECT ON {other}.pets TO {group}; GRANT {group} TO {reader}"
   ));
   thread::sleep(Duration::from_millis(1_500));

   let as_reader = |proxy: &str| {
      Client::connect(&proxy.replacen(&format!("//{owner}:"), &format!("//{reader}:"), 1))
   };

   // A role's `search_path` is part of the cache key: a new upstream session
   // reads under the new one.
   {
      let (proxy, manager) = start_proxy_with(&url, 250, |config| {
         config.pool_max_idle = 0;
         config.auth_users.insert(&reader, &password);
      });
      let read = "SELECT name FROM t";
      run(&format!("ALTER ROLE {reader} SET search_path = {left}"));
      assert_eq!(
         cached_read(&mut as_reader(&proxy), &manager, read),
         ["left"]
      );
      run(&format!("ALTER ROLE {reader} SET search_path = {right}"));
      assert_eq!(as_reader(&proxy).query(read), ["right"]);
      run(&format!("ALTER ROLE {reader} RESET search_path"));
   }

   let (proxy, manager) = start_proxy_with(&url, 250, |config| {
      config.auth_users.insert(&reader, &password);
   });
   let mut admin = Client::connect(&proxy);
   let mut reading = as_reader(&proxy);
   admin.query(&format!("SELECT name FROM {left}.t"));
   wait_until("the first snapshot", || manager.external_baseline_ready());
   let left_rows = format!("SELECT name FROM {left}.t");
   let pets = format!("SELECT name FROM {other}.pets ORDER BY name");
   let change = |client: &mut Client, read: &str, before: &[&str], sql: &str, after: &[&str]| {
      assert_eq!(cached_read(client, &manager, read), before, "before {sql}");
      Client::connect(&url).query(sql);
      // An empty `after` expects the read to be refused.
      let expected = (!after.is_empty()).then(|| after.to_vec());
      let delay = wait_until(sql, || {
         client
            .try_query(read)
            .as_ref()
            .map(|rows| rows.iter().map(String::as_str).collect::<Vec<_>>())
            == expected
      });
      eprintln!("{delay:>10.2?}  {sql}");
   };

   change(
      &mut reading,
      &pets,
      &["cat", "dog"],
      &format!("REVOKE {group} FROM {reader}"),
      &[],
   );
   change(
      &mut reading,
      &left_rows,
      &["left"],
      &format!("REVOKE USAGE ON SCHEMA {left} FROM {reader}"),
      &[],
   );
   // Owning the schema grants its use; handing it back takes that away.
   run(&format!("ALTER SCHEMA {left} OWNER TO {reader}"));
   change(
      &mut reading,
      &left_rows,
      &["left"],
      &format!("ALTER SCHEMA {left} OWNER TO {owner}"),
      &[],
   );
   run(&format!(
      "GRANT SELECT ON {other}.pets TO {reader}; \
       ALTER TABLE {other}.pets ENABLE ROW LEVEL SECURITY; \
       CREATE POLICY one_pet ON {other}.pets USING (name = 'cat')"
   ));
   change(
      &mut reading,
      &pets,
      &["cat"],
      &format!("ALTER POLICY one_pet ON {other}.pets USING (name = 'dog')"),
      &["dog"],
   );
   run(&format!("ALTER ROLE {reader} BYPASSRLS"));
   change(
      &mut reading,
      &pets,
      &["cat", "dog"],
      &format!("ALTER ROLE {reader} NOBYPASSRLS"),
      &["dog"],
   );

   run("ALTER SYSTEM RESET timezone");
   let events = format!("SELECT at::text FROM {other}.events");
   assert_eq!(
      cached_read(&mut admin, &manager, &events),
      ["2026-01-01 00:00:00+00"]
   );
   run("ALTER SYSTEM SET timezone = 'Asia/Kolkata'");
   change(
      &mut admin,
      &events,
      &["2026-01-01 00:00:00+00"],
      "SELECT pg_catalog.pg_reload_conf()",
      &["2026-01-01 05:30:00+05:30"],
   );
   run("ALTER SYSTEM RESET timezone");
   run("SELECT pg_catalog.pg_reload_conf()");

   run(&format!("DROP SCHEMA {left}, {right}, {other} CASCADE"));
   run(&format!("DROP ROLE {reader}, {group}"));
}

/// A change that is undone leaves the catalog fields as they were. If the result
/// was cached in between, only something that cannot repeat shows it.
#[test]
fn postgres_changes_that_are_undone_are_still_seen() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_undo_{}", std::process::id());
   let (reader, group) = (format!("{name}_reader"), format!("{name}_group"));
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   let mut direct = Client::connect(&url);
   for sql in [
      format!("DROP SCHEMA IF EXISTS {name} CASCADE"),
      format!("CREATE SCHEMA {name}"),
      format!("CREATE TABLE {name}.t (name text)"),
      format!("CREATE TABLE {name}.parent (name text) PARTITION BY LIST (name)"),
      format!("CREATE TABLE {name}.part (name text)"),
      format!("CREATE ROLE {reader} LOGIN PASSWORD '{password}'"),
      format!("CREATE ROLE {group}"),
      format!("GRANT USAGE ON SCHEMA {name} TO {reader}"),
      format!("GRANT SELECT ON {name}.t TO {group}"),
      // Leaves an explicit grant list behind, which later revokes restore.
      format!("GRANT SELECT ON {name}.t TO {reader}; REVOKE SELECT ON {name}.t FROM {reader}"),
   ] {
      direct.query(&sql);
   }
   Client::connect(&url).query(&format!(
      "INSERT INTO {name}.t VALUES ('row'); INSERT INTO {name}.part VALUES ('extra')"
   ));
   thread::sleep(Duration::from_millis(1_500));

   let gate = Gate::new(&url);
   let (proxy, manager) = start_proxy_with(&gate.url, 250, |config| {
      config.auth_users.insert(&reader, &password);
   });
   let reader_url = proxy.replacen(&format!("//{owner}:"), &format!("//{reader}:"), 1);
   let mut reading = Client::connect(&reader_url);
   let mut admin = Client::connect(&proxy);
   let read = format!("SELECT name FROM {name}.t");
   let parts = format!("SELECT name FROM {name}.parent");
   // Read until then: the first catalog load drops what was cached before it.
   wait_until("the first snapshot", || {
      admin.query(&read);
      manager.external_baseline_ready()
   });

   for (grant, revoke) in [
      (
         format!("GRANT SELECT ON {name}.t TO {reader}"),
         format!("REVOKE SELECT ON {name}.t FROM {reader}"),
      ),
      (
         format!("GRANT {group} TO {reader}"),
         format!("REVOKE {group} FROM {reader}"),
      ),
   ] {
      // No poll is answered between the grant and its reversal.
      let admitted = gate.close(&manager, &mut admin, &read);
      Client::connect(&url).query(&grant);
      assert_eq!(cached_read(&mut reading, &manager, &read), ["row"]);
      Client::connect(&url).query(&revoke);
      gate.open(&manager, admitted);
      wait_until(&revoke, || reading.try_query(&read).is_none());
   }

   // A partition attached and detached again leaves the parent's sums as before.
   let admitted = gate.close(&manager, &mut admin, &read);
   let attach = format!("ALTER TABLE {name}.parent ATTACH PARTITION {name}.part DEFAULT");
   Client::connect(&url).query(&attach);
   assert_eq!(cached_read(&mut admin, &manager, &parts), ["extra"]);
   Client::connect(&url).query(&format!(
      "ALTER TABLE {name}.parent DETACH PARTITION {name}.part"
   ));
   gate.open(&manager, admitted);
   wait_until("the detach", || admin.query(&parts).is_empty());

   direct.query(&format!("DROP SCHEMA {name} CASCADE"));
   direct.query(&format!("DROP ROLE {reader}, {group}"));
}

/// A catalog loaded while a table is renamed says a view reads the new name. The
/// rename being undone must retire it, or writes to the table never reach the
/// view's results again.
#[test]
fn postgres_a_catalog_loaded_during_an_undone_rename_is_retired() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_back_{}", std::process::id());
   let (a, b, view) = (format!("{name}_a"), format!("{name}_b"), name.clone());
   let other = format!("{name}_other");
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP VIEW IF EXISTS {view}"));
   direct.query(&format!("DROP TABLE IF EXISTS {a}, {b}, {other}"));
   direct.query(&format!("CREATE TABLE {other} (id text)"));
   direct.query(&format!("CREATE TABLE {a} (id int)"));
   direct.query(&format!("CREATE VIEW {view} AS SELECT id::text FROM {a}"));
   Client::connect(&url).query(&format!("INSERT INTO {a} VALUES (1)"));
   thread::sleep(Duration::from_millis(1_500));

   let gate = Gate::new(&url);
   let (proxy, manager) = start_proxy(&gate.url, 250);
   let mut client = Client::connect(&proxy);
   let read = format!("SELECT id FROM {view}");
   wait_until("the first snapshot", || {
      client.query(&read);
      manager.external_baseline_ready()
   });
   assert_eq!(cached_read(&mut client, &manager, &read), ["1"]);

   let warm = format!("SELECT id FROM {other}");
   let admitted = gate.close(&manager, &mut client, &warm);
   Client::connect(&url).query(&format!("ALTER TABLE {a} RENAME TO {b}"));
   // As a catalog that has just been retired, or never loaded, would.
   manager.mark_catalog_stale();
   assert_eq!(cached_read(&mut client, &manager, &read), ["1"]);
   Client::connect(&url).query(&format!("ALTER TABLE {b} RENAME TO {a}"));
   gate.open(&manager, admitted);

   assert_eq!(cached_read(&mut client, &manager, &read), ["1"]);
   Client::connect(&url).query(&format!("UPDATE {a} SET id = 2"));
   wait_until("the write", || client.query(&read) == ["2"]);
   direct.query(&format!("DROP VIEW {view}"));
   direct.query(&format!("DROP TABLE {a}, {other}"));
}

/// A session keeps its role when roles are renamed, so it is someone else
/// afterwards. Neither what it reads next nor a pooled connection it left behind
/// may be handed to whoever now has its old name.
#[test]
fn postgres_sessions_are_identified_again_after_roles_are_swapped() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_who_{}", std::process::id());
   let (alice, bob) = (format!("{name}_alice"), format!("{name}_bob"));
   let spare = format!("{name}_x");
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   let mut direct = Client::connect(&url);
   for sql in [
      format!("DROP TABLE IF EXISTS {name}"),
      format!("CREATE ROLE {alice} LOGIN PASSWORD '{password}'"),
      format!("CREATE ROLE {bob} LOGIN PASSWORD '{password}'"),
      format!("CREATE TABLE {name} (owner_name text, body text)"),
      format!("INSERT INTO {name} VALUES ('{alice}', 'alice row'), ('{bob}', 'bob row')"),
      format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
      format!("CREATE POLICY own ON {name} USING (owner_name = current_user)"),
      format!("GRANT SELECT ON {name} TO {alice}, {bob}"),
   ] {
      direct.query(&sql);
   }
   thread::sleep(Duration::from_millis(1_500));
   let swap = format!(
      "ALTER ROLE {alice} RENAME TO {spare}; ALTER ROLE {bob} RENAME TO {alice}; \
       ALTER ROLE {spare} RENAME TO {bob}"
   );
   let read = format!("SELECT body FROM {name}");

   // Without and with idle connections kept for the next client.
   for pooled in [false, true] {
      let (proxy, manager) = start_proxy_with(&url, 250, |config| {
         if !pooled {
            config.pool_max_idle = 0;
         }
         config.auth_users.insert(&alice, &password);
         config.auth_users.insert(&bob, &password);
      });
      let as_alice = proxy.replacen(&format!("//{owner}:"), &format!("//{alice}:"), 1);
      let mut first = Client::connect(&as_alice);
      wait_until("the first snapshot", || {
         first.query(&read);
         manager.external_baseline_ready()
      });
      assert_eq!(cached_read(&mut first, &manager, &read), ["alice row"]);
      if pooled {
         assert_eq!(Client::connect(&as_alice).query(&read), ["alice row"]);
         wait_until("the pooled connection", || {
            manager.metrics().pool_idle.load(Ordering::Relaxed) > 0
         });
      }

      Client::connect(&url).query(&swap);
      wait_until("the flush", || manager.tracked_key_count() == 0);
      // `first` is still the same role, under bob's name now.
      assert_eq!(cached_read(&mut first, &manager, &read), ["bob row"]);
      assert_eq!(
         Client::connect(&as_alice).query(&read),
         ["alice row"],
         "pooled: {pooled}"
      );
      Client::connect(&url).query(&swap);
   }
   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP ROLE {alice}, {bob}"));
}

/// Changes a server-wide setting and puts it back even if the test fails, or
/// every later test would run under it.
struct ServerSetting(Client, &'static str);

impl ServerSetting {
   fn set(&mut self, change: &str) {
      self.0.query(&format!("ALTER SYSTEM {change}"));
      self.0.query("SELECT pg_catalog.pg_reload_conf()");
   }
}

impl Drop for ServerSetting {
   fn drop(&mut self) {
      self.set(&format!("RESET {}", self.1));
   }
}

/// A reload changes the settings of the sessions already open.
#[test]
fn postgres_sessions_are_identified_again_after_a_reload() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_reload_{}", std::process::id());
   let (left, right) = (format!("{name}_l"), format!("{name}_r"));
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP SCHEMA IF EXISTS {left}, {right} CASCADE"));
   for (schema, row) in [(&left, "left"), (&right, "right")] {
      direct.query(&format!("CREATE SCHEMA {schema}"));
      direct.query(&format!("CREATE TABLE {schema}.{name} (body text)"));
      Client::connect(&url).query(&format!("INSERT INTO {schema}.{name} VALUES ('{row}')"));
   }
   let mut server = ServerSetting(Client::connect(&url), "search_path");
   server.set(&format!("SET search_path = {left}"));
   thread::sleep(Duration::from_millis(1_500));

   let (proxy, manager) = start_proxy_with(&url, 250, |config| config.pool_max_idle = 0);
   let read = format!("SELECT body FROM {name}");
   let mut open = Client::connect(&proxy);
   wait_until("the first snapshot", || {
      open.query(&read);
      manager.external_baseline_ready()
   });
   assert_eq!(cached_read(&mut open, &manager, &read), ["left"]);
   server.set(&format!("SET search_path = {right}"));
   wait_until("the flush", || manager.tracked_key_count() == 0);
   assert_eq!(cached_read(&mut open, &manager, &read), ["right"]);
   let options = format!("-c search_path={left}");
   let mut asking_left = Client::connect_with(&proxy, &[("options", &options)]);
   assert_eq!(asking_left.query(&read), ["left"]);

   drop(server);
   direct.query(&format!("DROP SCHEMA {left}, {right} CASCADE"));
}

/// Custom settings do not show when a session is probed, so identifying it again
/// must not lose what it set.
#[test]
fn postgres_identifying_a_session_again_keeps_what_it_set() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_kept_{}", std::process::id());
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   let mut direct = Client::connect(&url);
   for sql in [
      format!("DROP TABLE IF EXISTS {name}"),
      format!("CREATE ROLE {name}_role LOGIN PASSWORD '{password}'"),
      format!("CREATE TABLE {name} (tenant text, body text)"),
      format!("INSERT INTO {name} VALUES ('one', 'secret of one')"),
      format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
      format!("CREATE POLICY own ON {name} USING (tenant = current_setting('app.tenant', true))"),
      format!("GRANT SELECT ON {name} TO {name}_role"),
   ] {
      direct.query(&sql);
   }
   thread::sleep(Duration::from_millis(1_500));

   let (proxy, manager) = start_proxy_with(&url, 250, |config| {
      config.auth_users.insert(&format!("{name}_role"), &password);
   });
   let as_role = proxy.replacen(&format!("//{owner}:"), &format!("//{name}_role:"), 1);
   let read = format!("SELECT body FROM {name}");
   let mut tenant = Client::connect(&as_role);
   tenant.query("SET app.tenant = 'one'");
   wait_until("the first snapshot", || {
      tenant.query(&read);
      manager.external_baseline_ready()
   });
   assert_eq!(cached_read(&mut tenant, &manager, &read), ["secret of one"]);
   Client::connect(&url).query("SELECT pg_catalog.pg_reload_conf()");
   wait_until("the flush", || manager.tracked_key_count() == 0);
   assert_eq!(cached_read(&mut tenant, &manager, &read), ["secret of one"]);
   assert!(Client::connect(&as_role).query(&read).is_empty());
   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP ROLE {name}_role"));
}

/// Drivers keep the unnamed statement from one `Sync` to the next. The proxy's
/// own queries in between must not cost them it.
#[test]
fn postgres_an_unnamed_statement_survives_identifying_the_session_again() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_unnamed_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("CREATE TABLE {name} (body text)"));
   thread::sleep(Duration::from_millis(1_500));

   let (proxy, manager) = start_proxy(&url, 250);
   let read = format!("SELECT body FROM {name}");
   let mut reader = Client::connect(&proxy);
   wait_until("the first snapshot", || {
      reader.query(&read);
      manager.external_baseline_ready()
   });
   cached_read(&mut reader, &manager, &read);

   let mut extended = Client::connect(&proxy);
   let mut send = |messages: &[(u8, &[u8])]| {
      let mut frames = Vec::new();
      for (tag, body) in messages {
         put_message(&mut frames, *tag, body);
      }
      put_message(&mut frames, b'S', &[]);
      extended.0.send_raw(&frames).unwrap();
      extended.0.flush().unwrap();
      let outcome = extended
         .0
         .relay_until(&mut Vec::new(), ReplyStop::Sync, false)
         .unwrap();
      assert!(!outcome.error, "the statement is gone");
   };
   // Not cacheable, so it is prepared upstream straight away.
   send(&[(b'P', b"\0SELECT pg_catalog.clock_timestamp()::text\0\0\0")]);
   Client::connect(&url).query("SELECT pg_catalog.pg_reload_conf()");
   wait_until("the flush", || manager.tracked_key_count() == 0);
   send(&[(b'B', b"\0\0\0\0\0\0\0\0"), (b'E', b"\0\0\0\0\0")]);
   direct.query(&format!("DROP TABLE {name}"));
}

/// `SET ROLE` changes who a session acts as, not who logged in: policies still
/// see `session_user` and `system_user`.
#[test]
fn postgres_logins_that_take_on_the_same_role_are_told_apart() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_as_{}", std::process::id());
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   let role = |suffix: &str| format!("{name}_{suffix}");
   let [alice, bob, one, two, reader] = ["alice", "bob", "one", "two", "reader"].map(role);
   let (by_session, by_login) = (format!("{name}_session"), format!("{name}_login"));
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {by_session}, {by_login}"));
   direct.query(&format!("CREATE ROLE {reader}"));
   for (user, kind) in [
      (&alice, ""),
      (&bob, ""),
      (&one, "SUPERUSER"),
      (&two, "SUPERUSER"),
   ] {
      direct.query(&format!(
         "CREATE ROLE {user} {kind} LOGIN PASSWORD '{password}'"
      ));
   }
   direct.query(&format!("GRANT {reader} TO {alice}, {bob}"));
   let has_system_user = server_version(&mut direct) >= 160_000;
   let by_login_identity = if has_system_user {
      "split_part(system_user, ':', 2)"
   } else {
      "session_user::text"
   };
   for (table, identity, users) in [
      (&by_session, "session_user::text", [&alice, &bob]),
      (&by_login, by_login_identity, [&one, &two]),
   ] {
      for sql in [
         format!("CREATE TABLE {table} (owner_name text, body text)"),
         format!(
            "INSERT INTO {table} VALUES ('{}', 'first'), ('{}', 'second')",
            users[0], users[1]
         ),
         format!("ALTER TABLE {table} ENABLE ROW LEVEL SECURITY"),
         format!("CREATE POLICY own ON {table} USING (owner_name = {identity})"),
         format!("GRANT SELECT ON {table} TO {reader}"),
      ] {
         direct.query(&sql);
      }
   }
   thread::sleep(Duration::from_millis(1_500));

   let (proxy, manager) = start_proxy_with(&url, 250, |config| {
      for user in [&alice, &bob, &one, &two] {
         config.auth_users.insert(user, &password);
      }
   });
   let login = |user: &str| {
      Client::connect(&proxy.replacen(&format!("//{owner}:"), &format!("//{user}:"), 1))
   };
   let read = format!("SELECT body FROM {by_session}");
   let (mut first, mut second) = (login(&alice), login(&bob));
   first.query(&format!("SET ROLE {reader}"));
   second.query(&format!("SET ROLE {reader}"));
   wait_until("the first snapshot", || {
      first.query(&read);
      manager.external_baseline_ready()
   });
   assert_eq!(cached_read(&mut first, &manager, &read), ["first"]);
   assert_eq!(cached_read(&mut second, &manager, &read), ["second"]);
   Client::connect(&url).query("SELECT pg_catalog.pg_reload_conf()");
   wait_until("the flush", || manager.tracked_key_count() == 0);
   assert_eq!(cached_read(&mut first, &manager, &read), ["first"]);
   assert_eq!(second.query(&read), ["second"]);
   assert_eq!(cached_read(&mut second, &manager, &read), ["second"]);

   // Superusers acting as the same user differ only in `system_user`.
   if !has_system_user {
      direct.query(&format!("DROP TABLE {by_session}, {by_login}"));
      direct.query(&format!("DROP ROLE {alice}, {bob}, {one}, {two}, {reader}"));
      return;
   }
   let read = format!("SELECT body FROM {by_login}");
   let (mut first, mut second) = (login(&one), login(&two));
   first.query(&format!("SET SESSION AUTHORIZATION {reader}"));
   second.query(&format!("SET SESSION AUTHORIZATION {reader}"));
   assert_eq!(cached_read(&mut first, &manager, &read), ["first"]);
   assert_eq!(cached_read(&mut second, &manager, &read), ["second"]);
   Client::connect(&url).query("SELECT pg_catalog.pg_reload_conf()");
   wait_until("the second flush", || manager.tracked_key_count() == 0);
   assert_eq!(cached_read(&mut first, &manager, &read), ["first"]);
   assert_eq!(second.query(&read), ["second"]);
   assert_eq!(cached_read(&mut second, &manager, &read), ["second"]);
   // The same login, not switched, shares nothing with the switched session.
   assert_eq!(login(&one).query(&read), ["first", "second"]);

   direct.query(&format!("DROP TABLE {by_session}, {by_login}"));
   direct.query(&format!("DROP ROLE {alice}, {bob}, {one}, {two}, {reader}"));
}

/// A policy can read any built-in setting; the ones that commonly change what a
/// query returns are part of the cache key.
#[test]
fn postgres_built_in_settings_are_part_of_the_key() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_set_{}", std::process::id());
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   let role = format!("{name}_role");
   let settings = [
      ("lc_monetary", "C"),
      ("lc_time", "POSIX"),
      ("timezone_abbreviations", "India"),
      ("xmlbinary", "hex"),
      ("xmloption", "document"),
      ("transform_null_equals", "on"),
      ("array_nulls", "off"),
      ("quote_all_identifiers", "on"),
      ("gin_fuzzy_search_limit", "5"),
   ];
   let mut direct = Client::connect(&url);
   for sql in [
      format!("DROP TABLE IF EXISTS {name}"),
      format!("CREATE ROLE {role} LOGIN PASSWORD '{password}'"),
      format!("CREATE TABLE {name} (setting text, value text)"),
      format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
      format!("CREATE POLICY own ON {name} USING (value = current_setting(setting))"),
      format!("GRANT SELECT ON {name} TO {role}"),
   ] {
      direct.query(&sql);
   }
   for (setting, value) in settings
      .into_iter()
      .chain([("application_name", "one"), ("application_name", "two")])
   {
      direct.query(&format!(
         "INSERT INTO {name} VALUES ('{setting}', '{value}')"
      ));
   }
   thread::sleep(Duration::from_millis(1_500));

   let (proxy, manager) = start_proxy_with(&url, 250, |config| {
      config.auth_users.insert(&role, &password);
   });
   let as_role = proxy.replacen(&format!("//{owner}:"), &format!("//{role}:"), 1);
   let read = |setting: &str| format!("SELECT value FROM {name} WHERE setting = '{setting}'");
   let mut plain = Client::connect(&as_role);
   wait_until("the first snapshot", || {
      plain.query(&read("lc_time"));
      manager.external_baseline_ready()
   });
   for (setting, value) in settings {
      let read = read(setting);
      assert!(cached_read(&mut plain, &manager, &read).is_empty());
      let options = format!("-c {setting}={value}");
      let mut other = Client::connect_with(&as_role, &[("options", &options)]);
      assert_eq!(other.query(&read), [value], "{setting}");
   }

   // Clients of different names, and of none, come and go in turn; a pooled
   // upstream session serves only its own name.
   let read = read("application_name");
   drop(plain);
   let (proxy_two, manager_two) = start_proxy_with(&url, 250, |config| {
      config.auth_users.insert(&role, &password);
   });
   let as_role_two = proxy_two.replacen(&format!("//{owner}:"), &format!("//{role}:"), 1);
   let session = |name: Option<&str>| {
      let parameters: Vec<_> = name
         .iter()
         .map(|name| ("application_name", *name))
         .collect();
      let mut client = Client::connect_with(&as_role_two, &parameters);
      let rows = cached_read(&mut client, &manager_two, &read);
      drop(client);
      wait_until("the pooled connection", || {
         manager_two.metrics().pool_idle.load(Ordering::Relaxed) > 0
      });
      rows
   };
   let mut opening = Client::connect_with(&as_role_two, &[("application_name", "one")]);
   wait_until("the first snapshot", || {
      opening.query(&read);
      manager_two.external_baseline_ready()
   });
   // Opened before the first poll, so it is not kept; the next one is.
   drop(opening);
   assert_eq!(session(Some("one")), ["one"]);
   assert_eq!(session(Some("two")), ["two"]);
   assert!(session(None).is_empty());
   assert_eq!(session(Some("one")), ["one"]);

   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP ROLE {role}"));
}

/// Storage that holds one hit after the session has made its fingerprint and
/// before it has the entry: `is_local` is asked for first.
#[derive(Default)]
struct PausedLookup {
   inner: MemoryStorage,
   armed: AtomicBool,
   held: AtomicBool,
   released: AtomicBool,
}

impl DbCacheStorage for PausedLookup {
   fn get(&self, key: &str) -> Option<String> {
      self.inner.get(key)
   }

   fn set(&self, key: &str, value: &str, ttl_ms: u64) {
      self.inner.set(key, value, ttl_ms);
   }

   fn del(&self, key: &str) -> bool {
      self.inner.del(key)
   }

   fn exists(&self, key: &str) -> bool {
      self.inner.exists(key)
   }

   fn get_with_expiry(&self, key: &str) -> Option<(String, u64)> {
      self.inner.get_with_expiry(key)
   }

   fn scan_prefix(&self, prefix: &str) -> Vec<(String, Option<String>)> {
      self.inner.scan_prefix(prefix)
   }

   fn is_local(&self) -> bool {
      if self.armed.swap(false, Ordering::SeqCst) {
         self.held.store(true, Ordering::SeqCst);
         while !self.released.load(Ordering::SeqCst) {
            thread::sleep(Duration::from_millis(5));
         }
      }
      false
   }
}

/// A lookup already under way when a session stops being who it was must not
/// take what a new session of its old name has cached since.
#[test]
fn postgres_a_session_is_checked_again_once_it_has_the_result() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_late_{}", std::process::id());
   let (alice, bob) = (format!("{name}_alice"), format!("{name}_bob"));
   let spare = format!("{name}_x");
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   let mut direct = Client::connect(&url);
   for sql in [
      format!("DROP TABLE IF EXISTS {name}"),
      format!("CREATE ROLE {alice} LOGIN PASSWORD '{password}'"),
      format!("CREATE ROLE {bob} LOGIN PASSWORD '{password}'"),
      format!("CREATE TABLE {name} (owner_name text, body text)"),
      format!("INSERT INTO {name} VALUES ('{alice}', 'alice row'), ('{bob}', 'bob row')"),
      format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
      format!("CREATE POLICY own ON {name} USING (owner_name = current_user)"),
      format!("GRANT SELECT ON {name} TO {alice}, {bob}"),
   ] {
      direct.query(&sql);
   }
   thread::sleep(Duration::from_millis(1_500));

   let storage = Arc::new(PausedLookup::default());
   let (proxy, manager) = start_proxy_on(Arc::clone(&storage) as _, &url, 250, |config| {
      config.pool_max_idle = 0;
      config.auth_users.insert(&alice, &password);
      config.auth_users.insert(&bob, &password);
   });
   let as_alice = proxy.replacen(&format!("//{owner}:"), &format!("//{alice}:"), 1);
   let read = format!("SELECT body FROM {name}");
   let mut first = Client::connect(&as_alice);
   wait_until("the first snapshot", || {
      first.query(&read);
      manager.external_baseline_ready()
   });
   assert_eq!(cached_read(&mut first, &manager, &read), ["alice row"]);

   storage.armed.store(true, Ordering::SeqCst);
   let late = {
      let read = read.clone();
      thread::spawn(move || first.query(&read))
   };
   wait_until("the lookup", || storage.held.load(Ordering::SeqCst));
   Client::connect(&url).query(&format!(
      "ALTER ROLE {alice} RENAME TO {spare}; ALTER ROLE {bob} RENAME TO {alice}; \
       ALTER ROLE {spare} RENAME TO {bob}"
   ));
   wait_until("the flush", || manager.tracked_key_count() == 0);
   let mut newcomer = Client::connect(&as_alice);
   assert_eq!(cached_read(&mut newcomer, &manager, &read), ["alice row"]);
   storage.released.store(true, Ordering::SeqCst);
   // `first` is the same role as ever, which is now called bob.
   assert_eq!(late.join().unwrap(), ["bob row"]);

   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP ROLE {alice}, {bob}"));
}

/// Statements ahead of a failing one may have committed, settings included.
#[test]
fn postgres_a_setting_committed_before_an_error_is_noticed() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_part_{}", std::process::id());
   let (left, right) = (format!("{name}_l"), format!("{name}_r"));
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP SCHEMA IF EXISTS {left}, {right} CASCADE"));
   for (schema, row) in [(&left, "left"), (&right, "right")] {
      direct.query(&format!("CREATE SCHEMA {schema}"));
      direct.query(&format!("CREATE TABLE {schema}.{name} (body text)"));
      direct.query(&format!("INSERT INTO {schema}.{name} VALUES ('{row}')"));
   }

   let (proxy, manager) = start_proxy(&url, 0);
   let options = format!("-c search_path={left}");
   let connect = || Client::connect_with(&proxy, &[("options", &options)]);
   let (mut changing, mut other) = (connect(), connect());
   let read = format!("SELECT body FROM {name}");
   assert_eq!(cached_read(&mut other, &manager, &read), ["left"]);
   let batch = format!("BEGIN; SET search_path = {right}; COMMIT; SELECT 1/0");
   assert!(changing.try_query(&batch).is_none());
   assert_eq!(changing.query(&read), ["right"]);
   assert_eq!(cached_read(&mut changing, &manager, &read), ["right"]);
   assert_eq!(other.query(&read), ["left"]);
   direct.query(&format!("DROP SCHEMA {left}, {right} CASCADE"));
}

/// The server's `pg_hba.conf`, put back even if the test fails.
struct HbaFile {
   client: Client,
   path: String,
   rules: Vec<String>,
}

impl HbaFile {
   fn open(url: &str) -> Self {
      let mut client = Client::connect(url);
      let path = client.query("SHOW hba_file").remove(0);
      let contents = client
         .query(&format!("SELECT pg_catalog.pg_read_file('{path}')"))
         .remove(0);
      let rules = contents
         .lines()
         .filter(|line| !line.trim().is_empty() && !line.trim_start().starts_with('#'))
         .map(|line| line.replace('\t', " "))
         .collect();
      Self {
         client,
         path,
         rules,
      }
   }

   /// Writes `first` ahead of the rules the server started with, and reloads.
   fn prefer(&mut self, first: Option<&str>) {
      let rows: Vec<String> = first
         .into_iter()
         .chain(self.rules.iter().map(String::as_str))
         .map(|line| format!("('{}')", line.replace('\'', "''")))
         .collect();
      self.client.query(&format!(
         "COPY (VALUES {}) TO '{}'",
         rows.join(", "),
         self.path
      ));
      self.client.query("SELECT pg_catalog.pg_reload_conf()");
   }
}

impl Drop for HbaFile {
   fn drop(&mut self) {
      self.prefer(None);
   }
}

/// Two sessions of one login need not have authenticated the same way, and a
/// policy can read which through `system_user`.
#[test]
fn postgres_sessions_authenticated_differently_are_told_apart() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let mut direct = Client::connect(&url);
   if server_version(&mut direct) < 160_000 {
      eprintln!("skipped: `system_user` needs PostgreSQL 16");
      return;
   }
   let name = format!("fyro_auth_{}", std::process::id());
   let role = format!("{name}_role");
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   for sql in [
      format!("DROP TABLE IF EXISTS {name}"),
      format!("CREATE ROLE {role} LOGIN PASSWORD '{password}'"),
      format!("CREATE TABLE {name} (body text)"),
      format!("INSERT INTO {name} VALUES ('secret')"),
      format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
      format!("CREATE POLICY proven ON {name} USING (system_user IS NOT NULL)"),
      format!("GRANT SELECT ON {name} TO {role}"),
   ] {
      direct.query(&sql);
   }
   let mut hba = HbaFile::open(&url);
   hba.prefer(Some(&format!("host all {role} all trust")));
   thread::sleep(Duration::from_millis(1_500));

   let (proxy, manager) = start_proxy_with(&url, 250, |config| {
      config.pool_max_idle = 0;
      config.auth_users.insert(&role, &password);
   });
   let as_role = proxy.replacen(&format!("//{owner}:"), &format!("//{role}:"), 1);
   let read = format!("SELECT body FROM {name}");
   let mut trusted = Client::connect(&as_role);
   wait_until("the first snapshot", || {
      trusted.query(&read);
      manager.external_baseline_ready()
   });
   assert!(cached_read(&mut trusted, &manager, &read).is_empty());
   hba.prefer(None);
   wait_until("the flush", || manager.tracked_key_count() == 0);
   let mut proven = Client::connect(&as_role);
   assert_eq!(cached_read(&mut proven, &manager, &read), ["secret"]);
   assert!(trusted.query(&read).is_empty());
   assert!(cached_read(&mut trusted, &manager, &read).is_empty());

   drop(hba);
   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP ROLE {role}"));
}

/// Sessions keep the defaults they connected with, which a probe of their
/// current settings does not show and which `SET .. TO DEFAULT` brings back.
#[test]
fn postgres_sessions_identified_again_are_still_what_they_connected_as() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_from_{}", std::process::id());
   let [left, right, common] = ["l", "r", "c"].map(|suffix| format!("{name}_{suffix}"));
   let mut direct = Client::connect(&url);
   for (schema, row) in [(&left, "left"), (&right, "right"), (&common, "common")] {
      direct.query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"));
      direct.query(&format!("CREATE SCHEMA {schema}"));
      direct.query(&format!("CREATE TABLE {schema}.{name} (body text)"));
      Client::connect(&url).query(&format!("INSERT INTO {schema}.{name} VALUES ('{row}')"));
   }
   thread::sleep(Duration::from_millis(1_500));

   let (proxy, manager) = start_proxy(&url, 250);
   let connect = |schema: &str| {
      let options = format!("-c search_path={schema}");
      Client::connect_with(&proxy, &[("options", &options)])
   };
   let (mut one, mut two) = (connect(&left), connect(&right));
   // Sets nothing, ever.
   let mut idle = connect(&left);
   let read = format!("SELECT body FROM {name}");
   let set_common = format!("SET search_path = {common}");
   wait_until("the first snapshot", || {
      one.query(&read);
      manager.external_baseline_ready()
   });
   one.query(&set_common);
   two.query(&set_common);
   assert_eq!(cached_read(&mut one, &manager, &read), ["common"]);
   assert_eq!(cached_read(&mut two, &manager, &read), ["common"]);
   Client::connect(&url).query("SELECT pg_catalog.pg_reload_conf()");
   wait_until("the flush", || manager.tracked_key_count() == 0);

   // Unchanged since it connected, so a new session shares with it.
   assert_eq!(cached_read(&mut idle, &manager, &read), ["left"]);
   assert_eq!(
      served_from_cache(&mut connect(&left), &manager, &read),
      ["left"]
   );

   assert_eq!(cached_read(&mut one, &manager, &read), ["common"]);
   assert_eq!(cached_read(&mut two, &manager, &read), ["common"]);
   for restore in [
      "SET search_path TO DEFAULT",
      "RESET search_path",
      "DISCARD ALL",
   ] {
      one.query(restore);
      two.query(restore);
      assert_eq!(
         cached_read(&mut one, &manager, &read),
         ["left"],
         "{restore}"
      );
      assert_eq!(two.query(&read), ["right"], "{restore}");
      assert_eq!(
         cached_read(&mut two, &manager, &read),
         ["right"],
         "{restore}"
      );
      one.query(&set_common);
      two.query(&set_common);
   }

   // After `DISCARD ALL` a session reads as it connected, and shares again.
   one.query("DISCARD ALL");
   assert_eq!(cached_read(&mut one, &manager, &read), ["left"]);
   assert_eq!(
      served_from_cache(&mut connect(&left), &manager, &read),
      ["left"]
   );
   direct.query(&format!("DROP SCHEMA {left}, {right}, {common} CASCADE"));
}

/// `SET SESSION AUTHORIZATION DEFAULT` goes back to whoever logged in, which two
/// sessions acting as one user need not agree on.
#[test]
fn postgres_sessions_identified_again_still_know_who_logged_in() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_back_to_{}", std::process::id());
   let [one, two, reader] = ["one", "two", "reader"].map(|suffix| format!("{name}_{suffix}"));
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   let mut direct = Client::connect(&url);
   for sql in [
      format!("DROP TABLE IF EXISTS {name}"),
      format!("CREATE ROLE {one} SUPERUSER LOGIN PASSWORD '{password}'"),
      format!("CREATE ROLE {two} SUPERUSER LOGIN PASSWORD '{password}'"),
      format!("CREATE ROLE {reader}"),
      format!("CREATE TABLE {name} (owner_name text, body text)"),
      format!("INSERT INTO {name} VALUES ('{one}', 'first'), ('{two}', 'second')"),
      format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
      format!("CREATE POLICY own ON {name} USING (owner_name = session_user::text)"),
      format!("GRANT SELECT ON {name} TO {reader}"),
   ] {
      direct.query(&sql);
   }
   // Under `trust`, `system_user` is null for both.
   let mut hba = HbaFile::open(&url);
   hba.prefer(Some(&format!("host all {one},{two} all trust")));
   thread::sleep(Duration::from_millis(1_500));

   let (proxy, manager) = start_proxy_with(&url, 250, |config| {
      for user in [&one, &two] {
         config.auth_users.insert(user, &password);
      }
   });
   let login = |user: &str| {
      Client::connect(&proxy.replacen(&format!("//{owner}:"), &format!("//{user}:"), 1))
   };
   let read = format!("SELECT body FROM {name}");
   let (mut first, mut second) = (login(&one), login(&two));
   for client in [&mut first, &mut second] {
      client.query(&format!("SET SESSION AUTHORIZATION {reader}"));
   }
   wait_until("the first snapshot", || {
      first.query(&read);
      manager.external_baseline_ready()
   });
   assert!(cached_read(&mut first, &manager, &read).is_empty());
   assert!(cached_read(&mut second, &manager, &read).is_empty());
   Client::connect(&url).query("SELECT pg_catalog.pg_reload_conf()");
   wait_until("the flush", || manager.tracked_key_count() == 0);
   assert!(cached_read(&mut first, &manager, &read).is_empty());
   assert!(cached_read(&mut second, &manager, &read).is_empty());

   for client in [&mut first, &mut second] {
      client.query("SET SESSION AUTHORIZATION DEFAULT");
      client.query(&format!("SET ROLE {reader}"));
   }
   assert_eq!(cached_read(&mut first, &manager, &read), ["first"]);
   assert_eq!(second.query(&read), ["second"]);
   assert_eq!(cached_read(&mut second, &manager, &read), ["second"]);

   drop(hba);
   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP ROLE {one}, {two}, {reader}"));
}

/// A session goes back to the role it logged in as, which by then may have
/// another name, while its old name is a new role's.
#[test]
fn postgres_a_reused_login_name_is_not_taken_for_the_role_that_had_it() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_reuse_{}", std::process::id());
   let [app, old, reader] = ["app", "old", "reader"].map(|suffix| format!("{name}_{suffix}"));
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   let create_app = format!("CREATE ROLE {app} SUPERUSER LOGIN PASSWORD '{password}'");
   let mut direct = Client::connect(&url);
   for sql in [
      format!("DROP TABLE IF EXISTS {name}"),
      format!("CREATE ROLE {reader}"),
      create_app.clone(),
      format!("CREATE TABLE {name} (owner_name text, body text)"),
      format!("INSERT INTO {name} VALUES ('{app}', 'new'), ('{old}', 'old')"),
      format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
      format!("CREATE POLICY own ON {name} USING (owner_name = session_user::text)"),
      format!("GRANT SELECT ON {name} TO {reader}"),
   ] {
      direct.query(&sql);
   }
   thread::sleep(Duration::from_millis(1_500));

   let (proxy, manager) = start_proxy_with(&url, 250, |config| {
      config.pool_max_idle = 0;
      config.auth_users.insert(&app, &password);
   });
   let as_app = proxy.replacen(&format!("//{owner}:"), &format!("//{app}:"), 1);
   let read = format!("SELECT body FROM {name}");
   let mut first = Client::connect(&as_app);
   direct.query(&format!("ALTER ROLE {app} RENAME TO {old}"));
   direct.query(&create_app);
   let mut second = Client::connect(&as_app);
   for client in [&mut first, &mut second] {
      client.query(&format!("SET SESSION AUTHORIZATION {reader}"));
   }
   wait_until("the first snapshot", || {
      first.query(&read);
      manager.external_baseline_ready()
   });
   assert!(cached_read(&mut first, &manager, &read).is_empty());
   Client::connect(&url).query("SELECT pg_catalog.pg_reload_conf()");
   wait_until("the flush", || manager.tracked_key_count() == 0);
   assert!(cached_read(&mut first, &manager, &read).is_empty());
   assert!(cached_read(&mut second, &manager, &read).is_empty());

   for client in [&mut first, &mut second] {
      client.query("SET SESSION AUTHORIZATION DEFAULT");
      client.query(&format!("SET ROLE {reader}"));
   }
   assert_eq!(cached_read(&mut first, &manager, &read), ["old"]);
   assert_eq!(second.query(&read), ["new"]);
   assert_eq!(cached_read(&mut second, &manager, &read), ["new"]);

   drop((first, second));
   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP ROLE {app}, {old}, {reader}"));
}

/// So does a session whose `role` was set for it when it connected.
#[test]
fn postgres_a_reused_default_role_name_is_not_taken_for_the_role_that_had_it() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_rdef_{}", std::process::id());
   let [login, role, old] = ["login", "role", "old"].map(|suffix| format!("{name}_{suffix}"));
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   let create_role = [
      format!("CREATE ROLE {role}"),
      format!("GRANT {role} TO {login}"),
      format!("GRANT SELECT ON {name} TO {role}"),
   ];
   let mut direct = Client::connect(&url);
   for sql in [
      format!("DROP TABLE IF EXISTS {name}"),
      format!("CREATE TABLE {name} (owner_name text, body text)"),
      format!("INSERT INTO {name} VALUES ('{role}', 'new'), ('{old}', 'old')"),
      format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
      format!("CREATE POLICY own ON {name} USING (owner_name = current_user::text)"),
      format!("CREATE ROLE {login} LOGIN PASSWORD '{password}'"),
      format!("GRANT SELECT ON {name} TO {login}"),
   ]
   .into_iter()
   .chain(create_role.clone())
   {
      direct.query(&sql);
   }
   thread::sleep(Duration::from_millis(1_500));

   let (proxy, manager) = start_proxy_with(&url, 250, |config| {
      config.auth_users.insert(&login, &password);
   });
   let as_login = proxy.replacen(&format!("//{owner}:"), &format!("//{login}:"), 1);
   let options = format!("-c role={role}");
   let connect = || Client::connect_with(&as_login, &[("options", &options)]);
   let read = format!("SELECT body FROM {name}");
   let mut first = connect();
   direct.query(&format!("ALTER ROLE {role} RENAME TO {old}"));
   for sql in &create_role {
      direct.query(sql);
   }
   let mut second = connect();
   for client in [&mut first, &mut second] {
      client.query("SET ROLE NONE");
   }
   wait_until("the first snapshot", || {
      first.query(&read);
      manager.external_baseline_ready()
   });
   assert!(cached_read(&mut first, &manager, &read).is_empty());
   Client::connect(&url).query("SELECT pg_catalog.pg_reload_conf()");
   wait_until("the flush", || manager.tracked_key_count() == 0);
   assert!(cached_read(&mut first, &manager, &read).is_empty());
   assert!(cached_read(&mut second, &manager, &read).is_empty());

   for client in [&mut first, &mut second] {
      client.query("SET \"role\" TO DEFAULT");
   }
   assert_eq!(cached_read(&mut first, &manager, &read), ["old"]);
   assert_eq!(second.query(&read), ["new"]);
   assert_eq!(cached_read(&mut second, &manager, &read), ["new"]);

   drop((first, second));
   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP ROLE {login}, {role}, {old}"));
}

/// A temporary table hides the permanent one from its own session only.
#[test]
fn postgres_temporary_tables_are_not_shared_through_the_cache() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_temp_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("CREATE TABLE {name} (body text)"));
   direct.query(&format!("INSERT INTO {name} VALUES ('shared')"));

   let (proxy, manager) = start_proxy(&url, 0);
   let read = format!("SELECT body FROM {name}");
   for create in [
      format!("/* a comment */ CREATE TEMP TABLE {name} (body text)"),
      format!("SELECT 'old'::text AS body INTO TEMP {name} UNION ALL SELECT 'other'"),
      format!("SELECT 'old'::text AS body INTO \"pg_temp\".{name}"),
      // `insert` is a column here, not a statement.
      format!("SELECT 'old'::text AS body, 'x' insert INTO TEMP {name}"),
      format!("PREPARE p AS SELECT 'old'::text AS body INTO TEMP {name}; EXECUTE p"),
      format!("DO $$ BEGIN CREATE TEMP TABLE {name} (body text); END $$"),
      // No `TEMP` at all: the temporary schema is where this one creates.
      format!("SET search_path = pg_temp, public; CREATE TABLE {name} (body text)"),
      format!("CREATE TEMP TABLE {name} (body text)"),
      format!("CREATE TEMPORARY TABLE {name} AS SELECT 'old'::text AS body"),
      format!("CREATE TABLE pg_temp.{name} (body text)"),
      format!("SELECT 'old'::text AS body INTO TEMP {name}"),
      format!("CREATE TEMP VIEW {name} AS SELECT 'old'::text AS body"),
      format!("CREATE OR REPLACE TEMPORARY VIEW {name} AS SELECT 'old'::text AS body"),
   ] {
      let mut hiding = Client::connect(&proxy);
      let mut other = Client::connect(&proxy);
      hiding.query(&create);
      if !create.contains("VIEW") {
         hiding.query(&format!("DELETE FROM {name}"));
         hiding.query(&format!("INSERT INTO {name} VALUES ('old')"));
      }
      // The table is gone from the cache after each statement above.
      thread::sleep(CATALOG_PAUSE);
      assert_eq!(hiding.query(&read), ["old"], "{create}");
      assert_eq!(other.query(&read), ["shared"], "{create}");
      assert_eq!(other.query(&read), ["shared"], "{create}");
      assert_eq!(hiding.query(&read), ["old"], "{create}");
      manager.flush_all("db:");
   }

   // Without the temporary table the session is served from the cache again.
   let mut client = Client::connect(&proxy);
   client.query(&format!("CREATE TEMP TABLE {name} (body text)"));
   client.query("/* done with it */ DISCARD ALL;");
   assert_eq!(cached_read(&mut client, &manager, &read), ["shared"]);
   direct.query(&format!("DROP TABLE {name}"));
}

/// An error does not undo what an earlier part of the batch committed.
#[test]
fn postgres_a_temporary_table_committed_by_a_failed_batch_is_not_shared() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_failed_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("CREATE TABLE {name} (body text)"));
   direct.query(&format!("INSERT INTO {name} VALUES ('shared')"));

   let (proxy, _manager) = start_proxy(&url, 0);
   let read = format!("SELECT body FROM {name}");
   let (mut hiding, mut other) = (Client::connect(&proxy), Client::connect(&proxy));
   assert_eq!(other.query(&read), ["shared"]);
   let batch = format!(
      "BEGIN; CREATE TEMP TABLE {name} AS SELECT 'private'::text AS body; COMMIT; SELECT 1/0"
   );
   assert!(hiding.try_query(&batch).is_none());
   thread::sleep(CATALOG_PAUSE);
   assert_eq!(hiding.query(&read), ["private"]);
   assert_eq!(hiding.query(&read), ["private"]);
   assert_eq!(other.query(&read), ["shared"]);
   // The failed batch also gave it a key of its own. `RESET ALL` takes that
   // back and leaves the table, so only the temporary flag keeps them apart.
   for client in [&mut hiding, &mut other] {
      client.query("RESET ALL");
   }
   assert_eq!(hiding.query(&read), ["private"]);
   assert_eq!(other.query(&read), ["shared"]);
   assert_eq!(other.query(&read), ["shared"]);
   assert_eq!(hiding.query(&read), ["private"]);
   direct.query(&format!("DROP TABLE public.{name}"));
}

/// A `DISCARD ALL` that is only text inside another statement never ran.
#[test]
fn postgres_a_discard_all_inside_other_text_does_not_restore_caching() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_said_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("CREATE TABLE {name} (body text)"));
   direct.query(&format!("INSERT INTO {name} VALUES ('shared')"));

   let (proxy, _manager) = start_proxy(&url, 0);
   let read = format!("SELECT body FROM {name}");
   let (mut hiding, mut other) = (Client::connect(&proxy), Client::connect(&proxy));
   assert_eq!(other.query(&read), ["shared"]);
   hiding.query(&format!(
      "DO $$\nBEGIN\n  CREATE TEMP TABLE {name} AS SELECT 'private'::text AS body;\n  \
       /* Example reset command: ; DISCARD ALL; */\nEND;\n$$"
   ));
   thread::sleep(CATALOG_PAUSE);
   assert_eq!(hiding.query(&read), ["private"]);
   assert_eq!(hiding.query(&read), ["private"]);
   assert_eq!(other.query(&read), ["shared"]);
   direct.query(&format!("DROP TABLE public.{name}"));
}

/// Whatever resets a reused session must leave the client its own name.
#[test]
fn postgres_a_reset_gives_a_reused_client_its_own_application_name() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_reset_{}", std::process::id());
   let role = format!("{name}_role");
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   let mut direct = Client::connect(&url);
   for sql in [
      format!("DROP TABLE IF EXISTS {name}"),
      format!("CREATE ROLE {role} LOGIN PASSWORD '{password}'"),
      format!("CREATE TABLE {name} (audience text, body text)"),
      format!("INSERT INTO {name} VALUES ('tenant_a', 'for a'), ('tenant_b', 'for b')"),
      format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
      format!("CREATE POLICY own ON {name} USING (audience = current_setting('application_name'))"),
      format!("GRANT SELECT ON {name} TO {role}"),
   ] {
      direct.query(&sql);
   }

   let (proxy, manager) = start_proxy_with(&url, 0, |config| {
      config.auth_users.insert(&role, &password);
   });
   let as_role = proxy.replacen(&format!("//{owner}:"), &format!("//{role}:"), 1);
   let read = format!("SELECT body FROM {name}");
   let mut first = Client::connect_with(&as_role, &[("application_name", "tenant_a")]);
   assert_eq!(first.query(&read), ["for a"]);
   drop(first);
   wait_until("the pooled connection", || {
      manager.metrics().pool_idle.load(Ordering::Relaxed) > 0
   });
   let mut second = Client::connect_with(&as_role, &[("application_name", "tenant_b")]);
   assert_eq!(second.query(&read), ["for b"]);
   for reset in [
      "DISCARD ALL",
      "RESET application_name",
      "RESET ALL",
      "SET application_name TO DEFAULT",
   ] {
      second.query(reset);
      assert_eq!(second.query(&read), ["for b"], "{reset}");
   }
   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP ROLE {role}"));
}

/// The review's case: both sessions report the same `search_path`, and only one
/// of them has a temporary schema holding the table.
#[test]
fn postgres_a_table_created_through_the_search_path_is_not_shared() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_path_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("CREATE TABLE {name} (body text)"));
   direct.query(&format!("INSERT INTO {name} VALUES ('shared')"));

   let (proxy, _manager) = start_proxy(&url, 0);
   let read = format!("SELECT body FROM {name}");
   let (mut hiding, mut other) = (Client::connect(&proxy), Client::connect(&proxy));
   for client in [&mut hiding, &mut other] {
      client.query("SET search_path = pg_temp, public");
   }
   hiding.query(&format!(
      "CREATE TABLE {name} AS SELECT 'private'::text AS body"
   ));
   thread::sleep(CATALOG_PAUSE);
   assert_eq!(hiding.query(&read), ["private"]);
   assert_eq!(hiding.query(&read), ["private"]);
   assert_eq!(other.query(&read), ["shared"]);
   assert_eq!(hiding.query(&read), ["private"]);
   direct.query(&format!("DROP TABLE public.{name}"));
}

/// Prepared statements create temporary tables too.
#[test]
fn postgres_a_temporary_table_created_by_a_prepared_statement_is_not_shared() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_prepared_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("CREATE TABLE {name} (body text)"));
   direct.query(&format!("INSERT INTO {name} VALUES ('shared')"));

   let (proxy, _manager) = start_proxy(&url, 0);
   let read = format!("SELECT body FROM {name}");
   let (mut hiding, mut other) = (Client::connect(&proxy), Client::connect(&proxy));
   let mut frames = Vec::new();
   let parse = format!("\0CREATE TEMP TABLE {name} AS SELECT 'private'::text AS body\0\0\0");
   put_message(&mut frames, b'P', parse.as_bytes());
   put_message(&mut frames, b'B', b"\0\0\0\0\0\0\0\0");
   put_message(&mut frames, b'E', b"\0\0\0\0\0");
   put_message(&mut frames, b'S', &[]);
   hiding.0.send_raw(&frames).unwrap();
   hiding.0.flush().unwrap();
   let outcome = hiding
      .0
      .relay_until(&mut Vec::new(), ReplyStop::Sync, false)
      .unwrap();
   assert!(!outcome.error);
   thread::sleep(CATALOG_PAUSE);
   assert_eq!(other.query(&read), ["shared"]);
   assert_eq!(other.query(&read), ["shared"]);
   assert_eq!(hiding.query(&read), ["private"]);
   direct.query(&format!("DROP TABLE public.{name}"));
}

/// A client that sends no `application_name` has the server's default for it,
/// which a session opened by a client that sent one no longer holds.
#[test]
fn postgres_a_client_without_an_application_name_keeps_the_default() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_named_{}", std::process::id());
   let role = format!("{name}_role");
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   let mut direct = Client::connect(&url);
   for sql in [
      format!("DROP TABLE IF EXISTS {name}"),
      format!("CREATE ROLE {role} LOGIN PASSWORD '{password}'"),
      format!("ALTER ROLE {role} SET application_name = 'tenant_a'"),
      format!("CREATE TABLE {name} (audience text, body text)"),
      format!("INSERT INTO {name} VALUES ('tenant_a', 'for a'), ('', 'for nobody')"),
      format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
      format!("CREATE POLICY own ON {name} USING (audience = current_setting('application_name'))"),
      format!("GRANT SELECT ON {name} TO {role}"),
   ] {
      direct.query(&sql);
   }

   let (proxy, manager) = start_proxy_with(&url, 0, |config| {
      config.auth_users.insert(&role, &password);
   });
   let as_role = proxy.replacen(&format!("//{owner}:"), &format!("//{role}:"), 1);
   let read = format!("SELECT body FROM {name}");
   for parameters in [
      // Named as the default is, then not named at all.
      Some("tenant_a"),
      None,
      // And the empty name asked for is not the default.
      Some(""),
      None,
   ] {
      let parameters: Vec<_> = parameters
         .iter()
         .map(|name| ("application_name", *name))
         .collect();
      let expected = match parameters.first() {
         Some((_, "")) => "for nobody",
         _ => "for a",
      };
      let mut client = Client::connect_with(&as_role, &parameters);
      assert_eq!(client.query(&read), [expected], "{parameters:?}");
      drop(client);
      wait_until("the pooled connection", || {
         manager.metrics().pool_idle.load(Ordering::Relaxed) > 0
      });
   }
   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP ROLE {role}"));
}

/// A column may be called `into`; reading it creates nothing.
#[test]
fn postgres_a_column_named_into_keeps_the_session_caching() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_label_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("CREATE TABLE {name} (body text)"));
   direct.query(&format!("INSERT INTO {name} VALUES ('row')"));

   let (proxy, manager) = start_proxy(&url, 0);
   let mut client = Client::connect(&proxy);
   assert_eq!(
      client.query(&format!("SELECT body AS into FROM {name}")),
      ["row"]
   );
   let read = format!("SELECT body FROM {name}");
   assert_eq!(cached_read(&mut client, &manager, &read), ["row"]);
   direct.query(&format!("DROP TABLE {name}"));
}

/// Reads `sql` and checks that none of it comes from the cache or goes into it.
fn not_cached(client: &mut Client, manager: &DbCacheManager, sql: &str) -> Vec<String> {
   let metrics = manager.metrics();
   let misses = metrics.misses.load(Ordering::Relaxed);
   let hits = metrics.hits.load(Ordering::Relaxed);
   let mut rows = Vec::new();
   for _ in 0..64 {
      rows = client.query(sql);
   }
   assert_eq!(metrics.misses.load(Ordering::Relaxed), misses, "{sql}");
   assert_eq!(metrics.hits.load(Ordering::Relaxed), hits, "{sql}");
   rows
}

fn legacy_strings_server() -> Option<(String, std::sync::MutexGuard<'static, ()>)> {
   let (url, alone) = postgres()?;
   if server_version(&mut Client::connect(&url)) >= 190_000 {
      return None;
   }
   Some((url, alone))
}

#[test]
fn postgres_19_rejects_legacy_strings_through_the_proxy() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let mut direct = Client::connect(&url);
   if server_version(&mut direct) < 190_000 {
      return;
   }
   let (proxy, _manager) = start_proxy(&url, 0);
   let mut client = Client::connect(&proxy);
   for session in [&mut direct, &mut client] {
      assert!(
         session
            .try_query("SET standard_conforming_strings = off")
            .is_none()
      );
      assert_eq!(session.query("SHOW standard_conforming_strings"), ["on"]);
   }
}

/// With `standard_conforming_strings` off PostgreSQL reads this as creating a
/// temporary table; read the standard way, the `INTO` is inside a string.
fn hidden_temporary_table(name: &str) -> String {
   format!("SELECT 'O\\'Reilly' AS body INTO TEMP {name} WHERE 'D\\'Angelo' IS NOT NULL")
}

#[test]
fn postgres_a_session_reading_strings_the_legacy_way_is_not_cached() {
   let Some((url, _alone)) = legacy_strings_server() else {
      return;
   };
   let name = format!("fyro_legacy_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("CREATE TABLE {name} (body text)"));
   direct.query(&format!("INSERT INTO {name} VALUES ('shared')"));

   let (proxy, manager) = start_proxy(&url, 0);
   let read = format!("SELECT body FROM {name}");
   let off_at_connect =
      || Client::connect_with(&proxy, &[("options", "-c standard_conforming_strings=off")]);
   // However the setting comes to be off.
   for switch in [
      None,
      Some("SET standard_conforming_strings = off"),
      Some("SET \"standard_conforming_strings\" TO 'off'"),
      Some("SELECT set_config('standard_' || 'conforming_strings', 'off', false)"),
      Some("DO $$ BEGIN SET standard_conforming_strings = off; END $$"),
   ] {
      let mut other = Client::connect(&proxy);
      assert_eq!(cached_read(&mut other, &manager, &read), ["shared"]);
      let mut legacy = match switch {
         Some(switch) => {
            let mut client = Client::connect(&proxy);
            client.query(switch);
            client
         }
         None => off_at_connect(),
      };
      assert_eq!(not_cached(&mut legacy, &manager, &read), ["shared"]);
      legacy.query(&hidden_temporary_table(&name));
      assert_eq!(
         not_cached(&mut legacy, &manager, &read),
         ["O'Reilly"],
         "{switch:?}"
      );
      assert_eq!(cached_read(&mut other, &manager, &read), ["shared"]);
      // Switched back, it still holds what went unseen.
      legacy.query("SET standard_conforming_strings = on");
      assert_eq!(not_cached(&mut legacy, &manager, &read), ["O'Reilly"]);
   }

   // With nothing temporary left and the setting on again, it is served.
   let mut client = Client::connect(&proxy);
   client.query("SET standard_conforming_strings = off");
   client.query("DISCARD ALL");
   assert_eq!(cached_read(&mut client, &manager, &read), ["shared"]);
   direct.query(&format!("DROP TABLE {name}"));
}

/// Within a batch the setting is reported only at the end, and not at all if it
/// is back where it was by then.
#[test]
fn postgres_a_batch_that_reads_strings_the_legacy_way_is_noticed() {
   let Some((url, _alone)) = legacy_strings_server() else {
      return;
   };
   let name = format!("fyro_batch_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("CREATE TABLE {name} (body text)"));
   direct.query(&format!("INSERT INTO {name} VALUES ('shared')"));

   let (proxy, manager) = start_proxy(&url, 0);
   let read = format!("SELECT body FROM {name}");
   let (mut hiding, mut other) = (Client::connect(&proxy), Client::connect(&proxy));
   assert_eq!(cached_read(&mut other, &manager, &read), ["shared"]);
   assert!(pipeline(
      &mut hiding,
      &[
         "SET standard_conforming_strings = off",
         &hidden_temporary_table(&name),
         "SET standard_conforming_strings = on",
      ],
   ));
   assert_eq!(not_cached(&mut hiding, &manager, &read), ["O'Reilly"]);
   assert_eq!(cached_read(&mut other, &manager, &read), ["shared"]);

   // After a statement that may change a setting, the rest of a batch is
   // neither served nor stored.
   let misses = manager.metrics().misses.load(Ordering::Relaxed);
   let hits = manager.metrics().hits.load(Ordering::Relaxed);
   let mut statements = vec!["SET work_mem = '8MB'"];
   statements.extend([read.as_str(); 64]);
   assert!(pipeline(&mut Client::connect(&proxy), &statements));
   assert_eq!(manager.metrics().misses.load(Ordering::Relaxed), misses);
   assert_eq!(manager.metrics().hits.load(Ordering::Relaxed), hits);
   direct.query(&format!("DROP TABLE {name}"));
}

/// Read the legacy way, a statement can write what the proxy takes for text.
#[test]
fn postgres_a_write_inside_what_looks_like_a_string_is_not_missed() {
   let Some((url, _alone)) = legacy_strings_server() else {
      return;
   };
   let name = format!("fyro_unseen_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("CREATE TABLE {name} (body text)"));
   direct.query(&format!("INSERT INTO {name} VALUES ('old')"));

   // No polling: only the proxy's own reading of the statement can tell.
   let (proxy, manager) = start_proxy(&url, 0);
   let read = format!("SELECT body FROM {name}");
   let (mut reader, mut writer) = (Client::connect(&proxy), Client::connect(&proxy));
   writer.query("SET standard_conforming_strings = off");
   assert_eq!(cached_read(&mut reader, &manager, &read), ["old"]);
   writer.query(&format!(
      "SELECT 'a\\'' AS x; UPDATE {name} SET body = upper(body) --'"
   ));
   assert_eq!(reader.query(&read), ["OLD"]);

   direct.query(&format!("UPDATE {name} SET body = 'old'"));
   manager.flush_all("db:");
   assert_eq!(cached_read(&mut reader, &manager, &read), ["old"]);
   assert!(pipeline(
      &mut writer,
      &[&format!(
         "WITH u AS (SELECT 'a\\'' AS x), v AS (UPDATE {name} SET body = upper(body) RETURNING 1) \
          SELECT * FROM v --'"
      )],
   ));
   assert_eq!(reader.query(&read), ["OLD"]);
   direct.query(&format!("DROP TABLE {name}"));
}

/// A reload is taken up before the next statement is read, and reported only
/// with its reply, so nothing told the proxy how that statement would be read.
#[test]
fn postgres_the_first_statement_after_a_reload_to_legacy_strings_is_noticed() {
   let Some((url, _alone)) = legacy_strings_server() else {
      return;
   };
   let name = format!("fyro_late_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("CREATE TABLE {name} (body text)"));
   direct.query(&format!("INSERT INTO {name} VALUES ('old')"));
   let mut server = ServerSetting(Client::connect(&url), "standard_conforming_strings");
   // Backends take a reload up with their next message.
   let mut reload = |value: &str| {
      server.set(&format!("SET standard_conforming_strings = {value}"));
      thread::sleep(Duration::from_millis(1_500));
   };

   let read = format!("SELECT body FROM {name}");
   let hidden_write = format!("SELECT 'a\\'' AS x; UPDATE {name} SET body = upper(body) --'");
   let hidden_in_one = format!(
      "WITH u AS (SELECT 'a\\'' AS x), v AS (UPDATE {name} SET body = upper(body) RETURNING 1) \
       SELECT * FROM v --'"
   );
   let legacy_read = format!("SELECT 'a\\\\b' FROM {name}");
   // What the writer sends first after the reload, and whether it writes.
   for (first, batched, writes) in [
      (&hidden_write, false, true),
      (&hidden_in_one, true, true),
      (&legacy_read, false, false),
      (&legacy_read, true, false),
   ] {
      reload("on");
      direct.query(&format!("UPDATE {name} SET body = 'old'"));
      // No polling: only what the sessions are told can do it.
      let (proxy, manager) = start_proxy(&url, 0);
      let (mut reader, mut writer) = (Client::connect(&proxy), Client::connect(&proxy));
      assert_eq!(cached_read(&mut reader, &manager, &read), ["old"]);
      reload("off");
      if batched {
         assert!(pipeline(&mut writer, &[first]));
      } else {
         writer.query(first);
      }
      if writes {
         assert_eq!(direct.query(&read), ["OLD"], "not read the legacy way");
         assert_eq!(reader.query(&read), ["OLD"], "batched: {batched}");
      } else {
         assert_eq!(manager.tracked_key_count(), 0, "batched: {batched}");
      }
   }

   // A statement prepared then is still the legacy reading once the setting is
   // back on.
   reload("on");
   direct.query(&format!("UPDATE {name} SET body = 'old'"));
   let (proxy, manager) = start_proxy(&url, 0);
   let (mut reader, mut writer) = (Client::connect(&proxy), Client::connect(&proxy));
   assert_eq!(cached_read(&mut reader, &manager, &read), ["old"]);
   reload("off");
   let mut parse = b"late\0".to_vec();
   parse.extend_from_slice(hidden_in_one.as_bytes());
   parse.extend_from_slice(&[0, 0, 0]);
   assert!(batch(&mut writer, &[(b'P', &parse)]));
   reload("on");
   assert_eq!(cached_read(&mut reader, &manager, &read), ["old"]);
   // The writer's session hears of it too, so only the statement is left.
   writer.query("SELECT 1");
   assert!(batch(
      &mut writer,
      &[(b'B', b"\0late\0\0\0\0\0\0\0"), (b'E', &[0; 5])],
   ));
   assert_eq!(reader.query(&read), ["OLD"]);

   drop(server);
   direct.query(&format!("DROP TABLE {name}"));
}

/// Once the setting is on again nothing is read the legacy way, so a backslash
/// is no reason to drop what every other session has cached.
#[test]
fn postgres_strings_switched_back_stop_dropping_the_cache() {
   let Some((url, _alone)) = legacy_strings_server() else {
      return;
   };
   let name = format!("fyro_back_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("CREATE TABLE {name} (body text)"));
   direct.query(&format!("INSERT INTO {name} VALUES ('row')"));

   let (proxy, manager) = start_proxy(&url, 0);
   let read = format!("SELECT body FROM {name}");
   let backslash = "SELECT 'a\\b'";
   let mut once = Client::connect(&proxy);
   once.query("SET standard_conforming_strings = off");
   once.query("SET standard_conforming_strings = on");
   // Has never had it off, but sends a backslash behind a `SET` in one batch.
   let mut batching = Client::connect(&proxy);
   assert!(pipeline(
      &mut batching,
      &["SET work_mem = '8MB'", backslash]
   ));

   let mut other = Client::connect(&proxy);
   assert_eq!(cached_read(&mut other, &manager, &read), ["row"]);
   for session in [&mut once, &mut batching] {
      session.query(backslash);
      assert!(pipeline(session, &[backslash]));
      assert_eq!(served_from_cache(&mut other, &manager, &read), ["row"]);
   }
   // Within the batch it may really be off.
   assert!(pipeline(
      &mut batching,
      &["SET work_mem = '8MB'", backslash]
   ));
   assert_eq!(manager.tracked_key_count(), 0);
   direct.query(&format!("DROP TABLE {name}"));
}

/// Opening a transaction or a savepoint changes no setting, so a statement
/// prepared behind one in the same batch was read as the proxy reads it.
#[test]
fn postgres_opening_a_transaction_in_a_batch_is_no_reason_to_drop_the_cache() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_opens_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("CREATE TABLE {name} (body text)"));
   direct.query(&format!("INSERT INTO {name} VALUES ('row')"));

   let (proxy, manager) = start_proxy(&url, 0);
   let read = format!("SELECT body FROM {name}");
   let mut prepare = b"kept\0".to_vec();
   prepare.extend_from_slice(b"SELECT 'a\\b'\0\0\0");
   let run: [(u8, &[u8]); 2] = [(b'B', b"\0kept\0\0\0\0\0\0\0"), (b'E', &[0; 5])];
   // Comments change nothing about what a command is. The last of them could
   // change the setting.
   for (first, inside, harmless) in [
      ("BEGIN", false, true),
      ("/* trace */ BEGIN", false, true),
      ("-- trace\nBEGIN DEFERRABLE", false, true),
      (
         "START TRANSACTION ISOLATION LEVEL SERIALIZABLE",
         false,
         true,
      ),
      (
         "START /* trace */ TRANSACTION ISOLATION LEVEL SERIALIZABLE, READ ONLY, DEFERRABLE",
         false,
         true,
      ),
      ("SAVEPOINT here", true, true),
      ("/* trace */ SAVEPOINT here", true, true),
      (
         "-- trace\nSAVEPOINT/* of /* the */ request */here",
         true,
         true,
      ),
      (
         "/* of /* the */ request */ SAVEPOINT -- here\n here",
         true,
         true,
      ),
      ("/* trace */ SET work_mem = '8MB'", false, false),
   ] {
      let mut writer = Client::connect(&proxy);
      if inside {
         writer.query("BEGIN");
      }
      let mut opening = vec![0];
      opening.extend_from_slice(first.as_bytes());
      opening.extend_from_slice(&[0, 0, 0]);
      let mut messages: Vec<(u8, &[u8])> = vec![(b'P', &opening), (b'B', &[0; 8]), (b'E', &[0; 5])];
      messages.push((b'P', &prepare));
      messages.extend(run);
      // A savepoint is refused outside a transaction, so this one is open.
      assert!(batch(&mut writer, &messages), "{first}");
      writer.query("COMMIT");

      let mut other = Client::connect(&proxy);
      assert_eq!(cached_read(&mut other, &manager, &read), ["row"]);
      assert!(batch(&mut writer, &run), "{first}");
      if harmless {
         assert_eq!(served_from_cache(&mut other, &manager, &read), ["row"]);
      } else {
         assert_eq!(manager.tracked_key_count(), 0, "{first}");
         continue;
      }
      if !inside {
         // The transaction is known to be open: nothing after it in the batch
         // comes from the cache or goes into it.
         let metrics = manager.metrics();
         let misses = metrics.misses.load(Ordering::Relaxed);
         let hits = metrics.hits.load(Ordering::Relaxed);
         let mut statements = vec![first];
         statements.extend([read.as_str(); 64]);
         assert!(pipeline(&mut Client::connect(&proxy), &statements));
         assert_eq!(metrics.misses.load(Ordering::Relaxed), misses, "{first}");
         assert_eq!(metrics.hits.load(Ordering::Relaxed), hits, "{first}");
      }
   }
   direct.query(&format!("DROP TABLE {name}"));
}

/// With `standard_conforming_strings` off, a switch of role can sit inside what
/// the proxy takes for a string, so it never learns of it. Such a session uses
/// no cache, or it would go on reading the rows of the role it was.
#[test]
fn postgres_a_role_switch_hidden_by_legacy_strings_reads_no_cached_rows() {
   let Some((url, _alone)) = legacy_strings_server() else {
      return;
   };
   let name = format!("fyro_hidden_{}", std::process::id());
   let (login, reader) = (format!("{name}_login"), format!("{name}_reader"));
   let target = UpstreamTarget::parse(&url);
   let password = target.password.unwrap();
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("DROP ROLE IF EXISTS {login}, {reader}"));
   direct.query(&format!("CREATE ROLE {login} LOGIN PASSWORD '{password}'"));
   direct.query(&format!("CREATE ROLE {reader}"));
   direct.query(&format!("GRANT {reader} TO {login}"));
   direct.query(&format!("CREATE TABLE {name} (owner_name text, body text)"));
   direct.query(&format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"));
   direct.query(&format!(
      "CREATE POLICY own ON {name} USING (owner_name = current_user::text)"
   ));
   direct.query(&format!(
      "INSERT INTO {name} VALUES ('{login}', 'mine'), ('{reader}', 'theirs')"
   ));
   direct.query(&format!("GRANT SELECT ON {name} TO {login}, {reader}"));
   let as_login = url.replacen(
      &format!("//{}:", target.user.unwrap()),
      &format!("//{login}:"),
      1,
   );
   let mut server = ServerSetting(Client::connect(&url), "standard_conforming_strings");

   let read = format!("SELECT body FROM {name}");
   // Read the standard way, each switch is inside a string.
   let in_one_query = format!("SELECT 'O\\'Reilly'; SET ROLE {reader}; SELECT 'D\\'Angelo'");
   let in_one_statement = format!("SELECT 'a\\'' AS x, set_config ('role', '{reader}', false) --'");
   for (switch, batched, reloaded) in [
      (&in_one_query, false, false),
      (&in_one_statement, true, false),
      (&in_one_query, false, true),
      (&in_one_statement, true, true),
   ] {
      let case = format!("batched: {batched}, reloaded: {reloaded}");
      server.set("SET standard_conforming_strings = on");
      thread::sleep(Duration::from_millis(1_500));
      let (proxy, manager) = start_proxy(&as_login, 0);
      // The sessions are alike, and these rows are cached while strings are
      // standard.
      let mut standard = Client::connect(&proxy);
      assert_eq!(cached_read(&mut standard, &manager, &read), ["mine"]);
      let connect = || {
         if reloaded {
            Client::connect(&proxy)
         } else {
            Client::connect_with(&proxy, &[("options", "-c standard_conforming_strings=off")])
         }
      };
      let (mut switcher, mut unchanged) = (connect(), connect());
      assert_eq!(unchanged.query(&read), ["mine"], "{case}");
      assert_eq!(switcher.query(&read), ["mine"], "{case}");
      if reloaded {
         // Taken up with the switch itself.
         server.set("SET standard_conforming_strings = off");
         thread::sleep(Duration::from_millis(1_500));
      }
      if batched {
         assert!(pipeline(&mut switcher, &[switch]), "{case}");
      } else {
         switcher.query(switch);
      }
      assert_eq!(switcher.query(&read), ["theirs"], "{case}");
      assert_eq!(unchanged.query(&read), ["mine"], "{case}");
      assert_eq!(not_cached(&mut switcher, &manager, &read), ["theirs"]);
      // Nor once the setting is on again.
      switcher.query("SET standard_conforming_strings = on");
      assert_eq!(not_cached(&mut switcher, &manager, &read), ["theirs"]);
   }

   drop(server);
   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP ROLE {login}, {reader}"));
}

/// A column may be called `create` too.
#[test]
fn postgres_a_column_named_create_keeps_the_session_caching() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_explain_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!("CREATE TABLE {name} (body text)"));
   direct.query(&format!("INSERT INTO {name} VALUES ('row')"));

   let (proxy, manager) = start_proxy(&url, 0);
   let mut client = Client::connect(&proxy);
   client.query(&format!("EXPLAIN SELECT body AS create FROM {name}"));
   let read = format!("SELECT body FROM {name}");
   assert_eq!(cached_read(&mut client, &manager, &read), ["row"]);
   direct.query(&format!("DROP TABLE {name}"));
}

/// Upstream users are usually not superusers.
#[test]
fn postgres_a_plain_role_can_poll() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_plain_{}", std::process::id());
   let target = UpstreamTarget::parse(&url);
   let password = target.password.unwrap();
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {name}"));
   direct.query(&format!(
      "CREATE ROLE {name}_role LOGIN PASSWORD '{password}'"
   ));
   direct.query(&format!("CREATE TABLE {name} (name text)"));
   direct.query(&format!("GRANT SELECT ON {name} TO {name}_role"));
   Client::connect(&url).query(&format!("INSERT INTO {name} VALUES ('old')"));
   thread::sleep(Duration::from_millis(1_500));

   let as_role = url.replacen(
      &format!("//{}:", target.user.unwrap()),
      &format!("//{name}_role:"),
      1,
   );
   let (proxy, manager) = start_proxy(&as_role, 250);
   let mut client = Client::connect(&proxy);
   let read = format!("SELECT name FROM {name}");
   client.query(&read);
   wait_until("the first snapshot", || manager.external_baseline_ready());
   assert_eq!(cached_read(&mut client, &manager, &read), ["old"]);
   Client::connect(&url).query(&format!("UPDATE {name} SET name = 'new'"));
   wait_until("the write", || client.query(&read) == ["new"]);
   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP ROLE {name}_role"));
}

#[test]
fn postgres_view_redefined_before_the_first_poll_is_followed() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_early_{}", std::process::id());
   let (a, b, view) = (format!("{name}_a"), format!("{name}_b"), name.clone());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP VIEW IF EXISTS {view}"));
   direct.query(&format!("DROP TABLE IF EXISTS {a}, {b}"));
   direct.query(&format!("CREATE TABLE {a} (name text)"));
   direct.query(&format!("CREATE TABLE {b} (name text)"));
   direct.query(&format!("CREATE VIEW {view} AS SELECT name FROM {a}"));
   // Published at once by a session that ends. Counters arriving later would
   // invalidate the old base and hide a result registered against it.
   Client::connect(&url).query(&format!(
      "INSERT INTO {a} VALUES ('a'); INSERT INTO {b} VALUES ('b')"
   ));
   let counted = format!(
      "SELECT pg_stat_get_tuples_inserted('{a}'::regclass) \
          + pg_stat_get_tuples_inserted('{b}'::regclass)"
   );
   wait_until("the inserts to be counted", || {
      direct.query(&counted) == ["2"]
   });

   let (proxy, manager) = start_proxy(&url, 1_500);
   let mut client = Client::connect(&proxy);
   let read = format!("SELECT name FROM {view}");
   assert_eq!(client.query(&read), ["a"]);
   direct.query(&format!(
      "CREATE OR REPLACE VIEW {view} AS SELECT name FROM {b}"
   ));
   assert!(!manager.external_baseline_ready(), "redefined too late");
   wait_until("the first snapshot", || manager.external_baseline_ready());
   thread::sleep(CATALOG_PAUSE);
   assert_eq!(client.query(&read), ["b"]);
   assert_eq!(client.query(&read), ["b"]);

   Client::connect(&url).query(&format!("UPDATE {b} SET name = 'new'"));
   wait_until("a write to the new base", || client.query(&read) == ["new"]);
   direct.query(&format!("DROP VIEW {view}"));
   direct.query(&format!("DROP TABLE {a}, {b}"));
}

#[test]
fn postgres_drop_before_the_first_poll_is_seen() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let table = format!("fyro_drop_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {table}"));
   direct.query(&format!("CREATE TABLE {table} (name text)"));
   direct.query(&format!("INSERT INTO {table} VALUES ('old')"));

   let (proxy, manager) = start_proxy(&url, 1_500);
   let mut client = Client::connect(&proxy);
   let select = format!("SELECT name FROM {table}");
   assert_eq!(client.query(&select), ["old"]);
   direct.query(&format!("DROP TABLE {table}"));
   assert!(!manager.external_baseline_ready(), "dropped too late");
   wait_until("the first snapshot", || manager.external_baseline_ready());
   wait_until("the drop", || client.0.execute_select(&select).is_err());
}

/// One row is inserted before the reset and one after, both between two polls, so
/// the counts read the same. Runs inside the test below: a reset drops every
/// cache watching the database, which would disturb its cache-hit assertions.
fn statistics_reset_is_seen(url: &str, direct: &mut Client, table: &str) {
   direct.query(&format!("DROP TABLE IF EXISTS {table}"));
   direct.query(&format!("CREATE TABLE {table} (name text)"));
   // A session that ends publishes its counters at once.
   Client::connect(url).query(&format!("INSERT INTO {table} VALUES ('a')"));
   let counted = format!("SELECT pg_stat_get_tuples_inserted('{table}'::regclass)");
   wait_until("the first count", || direct.query(&counted) == ["1"]);

   let (proxy, manager) = start_proxy(url, 4_000);
   let mut client = Client::connect(&proxy);
   let select = format!("SELECT name FROM {table} ORDER BY name");
   client.query(&select);
   wait_until("the first snapshot", || manager.external_baseline_ready());
   assert_eq!(client.query(&select), ["a"]);
   let write = format!(
      "SELECT pg_stat_reset_single_table_counters('{table}'::regclass); \
       INSERT INTO {table} VALUES ('b')"
   );
   Client::connect(url).query(&write);
   wait_until("the second count", || direct.query(&counted) == ["1"]);
   let delay = wait_until("the reset", || client.query(&select) == ["a", "b"]);
   eprintln!("{delay:>10.2?}  reset to equal counts");
   direct.query(&format!("DROP TABLE {table}"));
}

#[test]
fn direct_postgres_writes_are_seen_through_the_proxy() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let table = format!("fyro_sync_{}", std::process::id());
   let parent = format!("{table}_parted");
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP TABLE IF EXISTS {table}, {parent}"));
   direct.query(&format!("CREATE TABLE {table} (name text)"));
   direct.query(&format!("INSERT INTO {table} VALUES ('old')"));
   direct.query(&format!(
      "CREATE TABLE {parent} (name text) PARTITION BY LIST (name)"
   ));
   direct.query(&format!(
      "CREATE TABLE {parent}_all PARTITION OF {parent} DEFAULT"
   ));

   let (proxy, manager) = start_proxy(&url, 250);
   let mut client = Client::connect(&proxy);
   let select = format!("SELECT name FROM {table} ORDER BY name");
   let count = format!("SELECT count(*) FROM {parent}");
   client.query(&select);
   wait_until("the first snapshot", || manager.external_baseline_ready());

   let mut check = |sql: &str, read: &str, before: &[&str], after: &[&str]| {
      assert_eq!(cached_read(&mut client, &manager, read), before);
      // A session of its own, as another application would have.
      Client::connect(&url).query(sql);
      let delay = wait_until(sql, || client.query(read) == after);
      eprintln!("{delay:>10.2?}  {sql}");
   };
   check(
      &format!("UPDATE {table} SET name = 'new'"),
      &select,
      &["old"],
      &["new"],
   );
   check(
      &format!("INSERT INTO {table} VALUES ('two')"),
      &select,
      &["new"],
      &["new", "two"],
   );
   check(
      &format!("DELETE FROM {table} WHERE name = 'two'"),
      &select,
      &["new", "two"],
      &["new"],
   );
   check(&format!("TRUNCATE {table}"), &select, &["new"], &[]);
   check(
      &format!("INSERT INTO {parent}_all VALUES ('p')"),
      &count,
      &["0"],
      &["1"],
   );

   let other = format!("{table}_other");
   direct.query(&format!("DROP TABLE IF EXISTS {other}"));
   direct.query(&format!("CREATE TABLE {other} (name text)"));
   direct.query(&format!("INSERT INTO {other} VALUES ('a'), ('b')"));

   // A view moved to another table follows that table from then on.
   let view = format!("{table}_view");
   let read = format!("SELECT name FROM {view}");
   direct.query(&format!("CREATE VIEW {view} AS SELECT name FROM {table}"));
   check(
      &format!("CREATE OR REPLACE VIEW {view} AS SELECT name FROM {other} WHERE name = 'b'"),
      &read,
      &[],
      &["b"],
   );
   check(
      &format!("UPDATE {other} SET name = 'c' WHERE name = 'b'"),
      &read,
      &["b"],
      &[],
   );
   direct.query(&format!("DROP VIEW {view}"));

   // Names that need quoting, read directly and through nested views.
   for (index, name) in ["a\"\"b", "dot.ted", "Éléments", "has space"]
      .iter()
      .enumerate()
   {
      let quoted = format!("\"{table}_{name}\"");
      let inner = format!("\"{table}_V{index}\"");
      let outer = format!("{table}_outer{index}");
      direct.query(&format!("CREATE TABLE {quoted} (name text)"));
      direct.query(&format!("INSERT INTO {quoted} VALUES ('old')"));
      direct.query(&format!("CREATE VIEW {inner} AS SELECT name FROM {quoted}"));
      direct.query(&format!("CREATE VIEW {outer} AS SELECT name FROM {inner}"));
      for (read, from, to) in [
         (format!("SELECT name FROM {quoted}"), "old", "new"),
         (format!("SELECT name FROM {outer}"), "new", "newer"),
      ] {
         check(
            &format!("UPDATE {quoted} SET name = '{to}'"),
            &read,
            &[from],
            &[to],
         );
      }
      direct.query(&format!("DROP VIEW {outer}, {inner}"));
      direct.query(&format!("DROP TABLE {quoted}"));
   }
   statistics_reset_is_seen(&url, &mut direct, &format!("{table}_equal"));
   direct.query(&format!("DROP TABLE {table}, {parent}, {other}"));
}

/// With the upstream URL's password, or with trust, a client must not be able to
/// log in as a role the proxy was not given.
#[test]
fn postgres_roles_the_proxy_does_not_know_are_refused() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let target = UpstreamTarget::parse(&url);
   let (user, password) = (target.user.unwrap(), target.password.unwrap());
   let database = target.database.unwrap();
   let other = format!("fyro_other_{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP ROLE IF EXISTS {other}"));
   // The same password stands in for `trust` in `pg_hba.conf`: PostgreSQL itself
   // lets the proxy log in as this role.
   direct.query(&format!(
      "CREATE ROLE {other} LOGIN SUPERUSER PASSWORD '{password}'"
   ));

   for trust in ["false", "true"] {
      let port = TcpListener::bind("127.0.0.1:0")
         .unwrap()
         .local_addr()
         .unwrap()
         .port();
      let config = DbCacheConfig::from_lookup(|name| match name {
         "FYRODB_PROXY_UPSTREAM_URL" => Some(url.clone()),
         "FYRODB_PROXY_BIND" => Some("127.0.0.1".to_string()),
         "FYRODB_PROXY_PORT" => Some(port.to_string()),
         "FYRODB_PROXY_TRUST_AUTH" => Some(trust.to_string()),
         "FYRODB_PROXY_SYNC_MS" => Some("0".to_string()),
         "FYRODB_PROXY_BUS" => Some("off".to_string()),
         _ => None,
      });
      let manager = Arc::new(DbCacheManager::new(Arc::new(MemoryStorage::default())));
      start_proxy_listener(config, manager).unwrap();
      let proxy =
         format!("postgres://{user}:{password}@127.0.0.1:{port}/{database}?sslmode=disable");
      let login = |params: &[(&str, &str)]| {
         let mut startup: Vec<(String, String)> = params
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect();
         startup.push(("database".to_string(), database.clone()));
         UpstreamConnection::connect_authenticated(
            &proxy,
            &encode_startup(&startup),
            params[0].1,
            &password,
         )
      };

      for params in [
         vec![("user", other.as_str())],
         vec![("user", other.as_str()), ("User", user.as_str())],
         vec![("user", "no_such_role")],
      ] {
         let Err(error) = login(&params) else {
            panic!("trust={trust}: {params:?} was let in");
         };
         // The client wraps the server's message in its own words.
         let refusal = format!(
            "password authentication failed for user \"{}\"",
            params[0].1
         );
         assert!(
            error.to_string().ends_with(&refusal),
            "trust={trust}: {error}"
         );
      }

      let mut known = Client(login(&[("user", &user)]).unwrap());
      assert_eq!(
         known.query("SELECT current_user"),
         std::slice::from_ref(&user)
      );
   }
   direct.query(&format!("DROP ROLE {other}"));
}

/// PostgreSQL takes the last `database` it reads, and quotes in its errors a
/// database name that does not exist.
#[test]
fn postgres_opens_the_database_the_pool_is_keyed_on() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let target = UpstreamTarget::parse(&url);
   let addr = target.addr();
   let (user, password) = (target.user.unwrap(), target.password.unwrap());
   let database = target.database.unwrap();
   // A name holding `@` and `:`, which libpq takes as it stands.
   let tenant = format!("fyro_sales@east:{}", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP DATABASE IF EXISTS \"{tenant}\""));
   direct.query(&format!("CREATE DATABASE \"{tenant}\""));

   let proxy = |upstream_database: &str| {
      let port = TcpListener::bind("127.0.0.1:0")
         .unwrap()
         .local_addr()
         .unwrap()
         .port();
      let config = DbCacheConfig {
         enabled: true,
         upstream_addr: Some(format!(
            "postgres://{user}:{password}@{addr}/{upstream_database}?sslmode=disable"
         )),
         listen_addr: format!("127.0.0.1:{port}"),
         sync_interval_ms: 0,
         bus_path: None,
         ..DbCacheConfig::default()
      };
      let manager = Arc::new(DbCacheManager::new(Arc::new(MemoryStorage::default())));
      start_proxy_listener(config, Arc::clone(&manager)).unwrap();
      let url = format!("postgres://{user}:{password}@127.0.0.1:{port}/{database}?sslmode=disable");
      (url, manager)
   };
   let login = |proxy: &str, databases: &[&str]| {
      let mut params = vec![("user".to_string(), user.clone())];
      params.extend(
         databases
            .iter()
            .map(|database| ("database".to_string(), database.to_string())),
      );
      UpstreamConnection::connect_authenticated(proxy, &encode_startup(&params), &user, &password)
   };
   let session = |connection: UpstreamConnection| {
      let mut client = Client(connection);
      (
         client.query("SELECT current_database()"),
         client.query("SELECT pg_backend_pid()::text"),
      )
   };

   let (shared, manager) = proxy(&tenant);
   let (database_one, backend_one) = session(login(&shared, &["ignored", &user]).unwrap());
   assert_eq!(database_one, std::slice::from_ref(&tenant));
   wait_until("the check-in", || {
      manager
         .metrics()
         .pool_idle
         .load(std::sync::atomic::Ordering::Relaxed)
         > 0
   });
   let (database_two, backend_two) = session(login(&shared, &[&tenant]).unwrap());
   assert_eq!(database_two, std::slice::from_ref(&tenant));
   assert_eq!(backend_one, backend_two, "the pooled session");

   // A database name that is really the end of a password.
   let (cut, _) = proxy("secret@db.internal");
   let Err(error) = login(&cut, &[&user]) else {
      panic!("let in");
   };
   let error = error.to_string();
   assert!(error.contains("SQLSTATE 3D000"), "{error}");
   assert!(!error.contains("secret"), "{error}");

   // The proxy's pooled sessions would block a plain drop.
   direct.query(&format!("DROP DATABASE \"{tenant}\" WITH (FORCE)"));
}

/// The ways of writing the upstream URL that must go on working.
#[test]
fn every_form_of_upstream_url_reaches_postgres() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let target = UpstreamTarget::parse(&url);
   let port = target.port;
   let addr = target.addr();
   let (user, password) = (target.user.unwrap(), target.password.unwrap());
   let database = target.database.unwrap();
   let odd = format!("fyro_a@b:{}/c", std::process::id());
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP DATABASE IF EXISTS \"{odd}\""));
   direct.query(&format!("CREATE DATABASE \"{odd}\""));

   for (upstream, expected) in [
      (
         format!("postgres://{user}:{password}@{addr}/{odd}?sslmode=disable"),
         &odd,
      ),
      (format!("postgresql://{user}:{password}@{addr}/{odd}"), &odd),
      (format!("{user}:{password}@{addr}/{odd}"), &odd),
      (
         format!("postgres://{user}:{password}@[::ffff:127.0.0.1]:{port}/{odd}"),
         &odd,
      ),
      // With no user or password, an `@` has to say `%40`.
      (
         format!("postgres://{addr}/{}", odd.replace('@', "%40")),
         &odd,
      ),
      (format!("{addr}/{}", odd.replace('@', "%40")), &odd),
      (addr.clone(), &user),
      (
         format!("postgres://{user}:{password}@[127.0.0.1]:{port}/{odd}"),
         &odd,
      ),
   ] {
      let listen = TcpListener::bind("127.0.0.1:0")
         .unwrap()
         .local_addr()
         .unwrap()
         .port();
      let config = DbCacheConfig {
         enabled: true,
         upstream_addr: Some(upstream.clone()),
         listen_addr: format!("127.0.0.1:{listen}"),
         sync_interval_ms: 0,
         bus_path: None,
         ..DbCacheConfig::default()
      };
      let manager = Arc::new(DbCacheManager::new(Arc::new(MemoryStorage::default())));
      start_proxy_listener(config, manager).unwrap_or_else(|error| panic!("{upstream}: {error}"));
      let proxy =
         format!("postgres://{user}:{password}@127.0.0.1:{listen}/{database}?sslmode=disable");
      // Asking for the database named like the user gets the URL's, if it has one.
      let startup = encode_startup(&[
         ("user".to_string(), user.clone()),
         ("database".to_string(), user.clone()),
      ]);
      let connection =
         UpstreamConnection::connect_authenticated(&proxy, &startup, &user, &password)
            .unwrap_or_else(|error| panic!("{upstream}: {error}"));
      assert_eq!(
         Client(connection).query("SELECT current_database()"),
         std::slice::from_ref(expected),
         "{upstream}"
      );
   }
   direct.query(&format!("DROP DATABASE \"{odd}\" WITH (FORCE)"));
}

/// A role named like a URL scheme, with a `:` in its password, and a database
/// whose name starts with `/`, on both listeners.
#[test]
fn a_scheme_named_role_and_a_slash_database_reach_postgres() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let addr = UpstreamTarget::parse(&url).addr();
   let database = format!("/fyro_sales_{}", std::process::id());
   let mut direct = Client::connect(&url);
   // Only a role this test made is dropped.
   if !direct
      .query("SELECT rolname FROM pg_roles WHERE rolname = 'jdbc'")
      .is_empty()
   {
      eprintln!("skipped: this server already has a role named jdbc");
      return;
   }
   direct.query("CREATE ROLE jdbc LOGIN PASSWORD 'pa:ss'");
   direct.query(&format!("CREATE DATABASE \"{database}\" OWNER jdbc"));

   for upstream in [
      format!("jdbc:pa:ss@{addr}/{database}"),
      format!("postgres://jdbc:pa:ss@{addr}/{database}?sslmode=disable"),
   ] {
      for mio in [false, true] {
         let listen = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
         let config = DbCacheConfig {
            enabled: true,
            upstream_addr: Some(upstream.clone()),
            listen_addr: format!("127.0.0.1:{listen}"),
            sync_interval_ms: 0,
            bus_path: None,
            proxy_workers: 1,
            ..DbCacheConfig::default()
         };
         let manager = Arc::new(DbCacheManager::new(Arc::new(MemoryStorage::default())));
         if mio {
            fyro_dbcache::start_proxy_listener_mio(config, manager).expect(&upstream);
         } else {
            start_proxy_listener(config, manager).expect(&upstream);
         }
         let proxy = format!("postgres://127.0.0.1:{listen}/jdbc?sslmode=disable");
         let startup = encode_startup(&[
            ("user".to_string(), "jdbc".to_string()),
            ("database".to_string(), "jdbc".to_string()),
         ]);
         let connection =
            UpstreamConnection::connect_authenticated(&proxy, &startup, "jdbc", "pa:ss")
               .unwrap_or_else(|error| panic!("{upstream} mio={mio}: {error}"));
         assert_eq!(
            Client(connection).query("SELECT current_database() || ' ' || current_user"),
            [format!("{database} jdbc")],
            "{upstream} mio={mio}"
         );
      }
   }
   direct.query(&format!("DROP DATABASE \"{database}\" WITH (FORCE)"));
   direct.query("DROP ROLE jdbc");
}

/// Runs `statements` as one batch of the extended protocol, and says whether the
/// server took them all.
fn pipeline(client: &mut Client, statements: &[&str]) -> bool {
   let parses: Vec<Vec<u8>> = statements
      .iter()
      .map(|sql| {
         let mut parse = vec![0];
         parse.extend_from_slice(sql.as_bytes());
         parse.extend_from_slice(&[0, 0, 0]);
         parse
      })
      .collect();
   let mut messages = Vec::new();
   for parse in &parses {
      messages.push((b'P', parse.as_slice()));
      messages.push((b'B', &[0; 8]));
      messages.push((b'E', &[0; 5]));
   }
   batch(client, &messages)
}

/// Sends `messages` and a `Sync`, and says whether the server took them all.
fn batch(client: &mut Client, messages: &[(u8, &[u8])]) -> bool {
   let mut frames = Vec::new();
   for (tag, body) in messages {
      put_message(&mut frames, *tag, body);
   }
   put_message(&mut frames, b'S', &[]);
   client.0.send_raw(&frames).unwrap();
   client.0.flush().unwrap();
   let outcome = client
      .0
      .relay_until(&mut Vec::new(), ReplyStop::Sync, false)
      .unwrap();
   !outcome.error
}

/// PostgreSQL remembers whether a login was a superuser when it logged in, and
/// `SET ROLE NONE` brings that back, so sessions that probe alike until then can
/// differ after it.
#[test]
fn postgres_a_role_switched_back_is_read_not_assumed() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_flag_{}", std::process::id());
   let [app, reader] = ["app", "reader"].map(|suffix| format!("{name}_{suffix}"));
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   let mut direct = Client::connect(&url);
   for sql in [
      format!("DROP TABLE IF EXISTS {name}"),
      format!("CREATE ROLE {app} SUPERUSER LOGIN PASSWORD '{password}'"),
      format!("CREATE ROLE {reader}"),
      format!("GRANT {reader} TO {app}"),
      format!("CREATE TABLE {name} (body text)"),
      format!("INSERT INTO {name} VALUES ('secret')"),
      format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
      format!("CREATE POLICY supers ON {name} USING (current_setting('is_superuser') = 'on')"),
      format!("GRANT SELECT ON {name} TO {app}, {reader}"),
   ] {
      direct.query(&sql);
   }
   thread::sleep(Duration::from_millis(1_500));

   let (proxy, manager) = start_proxy_with(&url, 250, |config| {
      config.auth_users.insert(&app, &password);
   });
   let as_app = proxy.replacen(&format!("//{owner}:"), &format!("//{app}:"), 1);
   let options = format!("-c role={reader}");
   let connect = || Client::connect_with(&as_app, &[("options", &options)]);
   let read = format!("SELECT body FROM {name}");
   let mut first = connect();
   wait_until("the first snapshot", || {
      first.query(&read);
      manager.external_baseline_ready()
   });
   assert!(cached_read(&mut first, &manager, &read).is_empty());
   let epoch = manager.context_epoch();
   direct.query(&format!("ALTER ROLE {app} NOSUPERUSER"));
   wait_until("the role change", || manager.context_epoch() != epoch);
   let mut second = connect();
   assert!(cached_read(&mut first, &manager, &read).is_empty());
   assert!(cached_read(&mut second, &manager, &read).is_empty());

   first.query("SET ROLE NONE");
   second.query("SET ROLE NONE");
   assert_eq!(cached_read(&mut first, &manager, &read), ["secret"]);
   assert!(second.query(&read).is_empty());
   assert!(cached_read(&mut second, &manager, &read).is_empty());

   drop((first, second));
   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP ROLE {app}, {reader}"));
}

#[test]
fn postgres_every_way_of_switching_roles_is_followed() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_switch_{}", std::process::id());
   let [app, reader, procedure] =
      ["app", "reader", "proc"].map(|suffix| format!("{name}_{suffix}"));
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   let mut direct = Client::connect(&url);
   for sql in [
      format!("DROP TABLE IF EXISTS {name}"),
      format!("CREATE ROLE {app} SUPERUSER LOGIN PASSWORD '{password}'"),
      format!("CREATE ROLE {reader}"),
      format!("CREATE TABLE {name} (owner_name text, body text)"),
      format!("INSERT INTO {name} VALUES ('{app}', 'mine'), ('{reader}', 'theirs')"),
      format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
      format!("CREATE POLICY own ON {name} USING (owner_name = current_user::text)"),
      format!("GRANT SELECT ON {name} TO {reader}"),
      format!(
         "CREATE PROCEDURE {procedure}() LANGUAGE plpgsql AS \
          $$ BEGIN EXECUTE 'SET RO' || 'LE {reader}'; END $$"
      ),
   ] {
      direct.query(&sql);
   }

   let (proxy, manager) = start_proxy_with(&url, 0, |config| {
      config.auth_users.insert(&app, &password);
   });
   let as_app = proxy.replacen(&format!("//{owner}:"), &format!("//{app}:"), 1);
   let read = format!("SELECT body FROM {name} ORDER BY 1");
   let (mine, theirs) = (vec!["mine", "theirs"], vec!["theirs"]);
   let mut client = Client::connect(&as_app);
   assert_eq!(cached_read(&mut client, &manager, &read), mine);
   let role = format!("SET ROLE {reader}");
   client.query(&role);
   assert_eq!(cached_read(&mut client, &manager, &read), theirs);
   client.query("RESET ROLE");

   // Each of these ends as `SET ROLE` does, so what that session filled serves.
   let block = format!("DO $$ BEGIN SET ROLE {reader}; END $$");
   let prepare = format!("PREPARE switch AS SELECT set_config('role', '{reader}', false)");
   client.query(&prepare);
   for (switch, back) in [
      (role.clone(), "RESET ROLE"),
      (format!("SET role TO {reader}"), "SET \"role\" TO DEFAULT"),
      (
         format!("/* a */ SeT sEsSiOn RoLe '{reader}'"),
         "SET ROLE NONE",
      ),
      (
         format!("BEGIN; SET ROLE {reader}; COMMIT"),
         "RESET \"Role\"",
      ),
      (
         format!("SELECT set_config('role', '{reader}', false)"),
         "RESET ROLE",
      ),
      ("EXECUTE switch".to_string(), "RESET ROLE"),
   ] {
      client.query(&switch);
      assert_eq!(
         served_from_cache(&mut client, &manager, &read),
         theirs,
         "{switch}"
      );
      client.query(back);
      assert_eq!(
         served_from_cache(&mut client, &manager, &read),
         mine,
         "{back}"
      );
   }
   assert!(pipeline(&mut client, &[&role]));
   assert_eq!(served_from_cache(&mut client, &manager, &read), theirs);
   assert!(pipeline(&mut client, &["RESET ROLE"]));
   assert_eq!(served_from_cache(&mut client, &manager, &read), mine);

   // A `DO` or `CALL` may also have left a temporary table, so after one the
   // session is served nothing from the cache.
   for switch in [&block, &format!("CALL {procedure}()")] {
      for piped in [false, true] {
         let mut coder = Client::connect(&as_app);
         if piped {
            assert!(pipeline(&mut coder, &[switch]));
         } else {
            coder.query(switch);
         }
         assert_eq!(not_cached(&mut coder, &manager, &read), theirs, "{switch}");
         coder.query("RESET ROLE");
         assert_eq!(not_cached(&mut coder, &manager, &read), mine, "{switch}");
      }
   }

   // A name written with escapes may be a custom setting's, so it stays apart.
   client.query(&format!("SET U&\"r\\006Fle\" = '{reader}'"));
   assert_eq!(client.query(&read), theirs);
   assert_eq!(cached_read(&mut client, &manager, &read), theirs);
   client.query("RESET ROLE");

   // A block can commit the switch and then fail.
   let failing = format!("DO $$ BEGIN SET ROLE {reader}; COMMIT; RAISE 'late'; END $$");
   assert_eq!(client.try_query(&failing), None);
   assert_eq!(client.query(&read), theirs);
   client.query("RESET ROLE");
   assert_eq!(client.query(&read), mine);
   assert!(!pipeline(&mut client, &[&failing]));
   assert_eq!(client.query(&read), theirs);
   client.query("RESET ROLE");

   let mut other = Client::connect(&as_app);
   let authorization = format!("SET SESSION AUTHORIZATION {reader}");
   other.query(&authorization);
   assert_eq!(cached_read(&mut other, &manager, &read), theirs);
   other.query("RESET SESSION AUTHORIZATION");
   assert_eq!(served_from_cache(&mut other, &manager, &read), mine);
   for (switch, back) in [
      (
         format!("SET session_authorization = '{reader}'"),
         "SET SESSION AUTHORIZATION DEFAULT",
      ),
      (authorization.clone(), "RESET session_authorization"),
   ] {
      other.query(&switch);
      assert_eq!(
         served_from_cache(&mut other, &manager, &read),
         theirs,
         "{switch}"
      );
      other.query(back);
      assert_eq!(
         served_from_cache(&mut other, &manager, &read),
         mine,
         "{back}"
      );
   }
   assert!(pipeline(&mut other, &[&authorization]));
   assert_eq!(served_from_cache(&mut other, &manager, &read), theirs);

   drop((client, other));
   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP PROCEDURE {procedure}"));
   direct.query(&format!("DROP ROLE {app}, {reader}"));
}

/// Custom settings do not show in a probe, so probing after a role switch must
/// not lose what else the session set.
#[test]
fn postgres_switching_roles_keeps_what_else_a_session_set() {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_tenant_{}", std::process::id());
   let [login, reader] = ["login", "reader"].map(|suffix| format!("{name}_{suffix}"));
   let target = UpstreamTarget::parse(&url);
   let (owner, password) = (target.user.unwrap(), target.password.unwrap());
   let mut direct = Client::connect(&url);
   for sql in [
      format!("DROP TABLE IF EXISTS {name}"),
      format!("CREATE ROLE {login} LOGIN PASSWORD '{password}'"),
      format!("CREATE ROLE {reader}"),
      format!("GRANT {reader} TO {login}"),
      format!("CREATE TABLE {name} (tenant text, body text)"),
      format!("INSERT INTO {name} VALUES ('a', 'one'), ('b', 'two')"),
      format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
      format!("CREATE POLICY own ON {name} USING (tenant = current_setting('app.tenant', true))"),
      format!("GRANT SELECT ON {name} TO {login}, {reader}"),
   ] {
      direct.query(&sql);
   }

   let (proxy, manager) = start_proxy_with(&url, 0, |config| {
      config.auth_users.insert(&login, &password);
   });
   let as_login = proxy.replacen(&format!("//{owner}:"), &format!("//{login}:"), 1);
   let read = format!("SELECT body FROM {name}");
   let role = format!("SET ROLE {reader}");
   for (tenant, row) in [("a", "one"), ("b", "two")] {
      let set = format!("SET app.tenant = '{tenant}'");
      let mut after = Client::connect(&as_login);
      assert!(pipeline(&mut after, &[&role, &set]));
      assert_eq!(cached_read(&mut after, &manager, &read), [row], "{tenant}");

      let mut before = Client::connect(&as_login);
      before.query(&set);
      before.query("RESET ROLE");
      assert_eq!(cached_read(&mut before, &manager, &read), [row], "{tenant}");
   }

   direct.query(&format!("DROP TABLE {name}"));
   direct.query(&format!("DROP ROLE {login}, {reader}"));
}

/// The test as the invalidation bus's broker: what the proxy publishes goes
/// nowhere, and it hears what the test says.
#[cfg(unix)]
struct Broker {
   listener: UnixListener,
   path: std::path::PathBuf,
}

#[cfg(unix)]
impl Broker {
   /// In a directory of its own, so that until there is a broker the proxy can
   /// neither reach one nor become one.
   fn path(tag: &str) -> std::path::PathBuf {
      let directory = std::env::temp_dir().join(format!("fyro_{tag}_{}", std::process::id()));
      let _ = std::fs::remove_dir_all(&directory);
      directory.join("bus.sock")
   }

   /// Appears at `path` already listening.
   fn new(path: &std::path::Path) -> Self {
      let directory = path.parent().unwrap();
      let staging = directory.with_extension("staging");
      let _ = std::fs::remove_dir_all(&staging);
      std::fs::create_dir(&staging).unwrap();
      let listener = UnixListener::bind(staging.join("bus.sock")).unwrap();
      listener.set_nonblocking(true).unwrap();
      std::fs::rename(&staging, directory).unwrap();
      Self {
         listener,
         path: path.to_path_buf(),
      }
   }

   /// The proxy's next connection.
   fn accept(&self) -> UnixStream {
      let mut stream = None;
      wait_until("the proxy on the bus", || {
         stream = self.listener.accept().ok();
         stream.is_some()
      });
      stream.unwrap().0
   }
}

#[cfg(unix)]
impl Drop for Broker {
   fn drop(&mut self) {
      let _ = std::fs::remove_dir_all(self.path.parent().unwrap());
   }
}

/// Changes a server setting of the sessions already open, has the proxy told of
/// it by the bus alone, and expects it to identify them all again. With `late`,
/// there is no broker to join until after the change.
#[cfg(unix)]
fn follows_the_bus(
   tag: &str,
   late: bool,
   tell: impl FnOnce(&std::path::Path, Option<(Broker, UnixStream)>) -> (Broker, UnixStream),
) {
   let Some((url, _alone)) = postgres() else {
      return;
   };
   let name = format!("fyro_{tag}_{}", std::process::id());
   let (left, right) = (format!("{name}_l"), format!("{name}_r"));
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP SCHEMA IF EXISTS {left}, {right} CASCADE"));
   for (schema, row) in [(&left, "left"), (&right, "right")] {
      direct.query(&format!("CREATE SCHEMA {schema}"));
      direct.query(&format!("CREATE TABLE {schema}.{name} (body text)"));
      direct.query(&format!("INSERT INTO {schema}.{name} VALUES ('{row}')"));
   }
   let mut server = ServerSetting(Client::connect(&url), "search_path");
   server.set(&format!("SET search_path = {left}"));
   thread::sleep(Duration::from_millis(1_500));

   let path = Broker::path(tag);
   let broker = (!late).then(|| Broker::new(&path));
   // No polling: only the bus can tell.
   let (proxy, manager) = start_proxy_with(&url, 0, |config| {
      config.bus_path = Some(path.to_str().unwrap().to_string());
   });
   let joined = broker.map(|broker| {
      let stream = broker.accept();
      (broker, stream)
   });
   let read = format!("SELECT body FROM {name}");
   let mut open = Client::connect(&proxy);
   assert_eq!(cached_read(&mut open, &manager, &read), ["left"]);
   let backend = || {
      let mut client = Client::connect(&proxy);
      let pid = client.query("SELECT pg_catalog.pg_backend_pid()::text");
      drop(client);
      // For it to reach the pool.
      thread::sleep(Duration::from_millis(200));
      pid
   };
   let pooled = backend();
   assert_eq!(backend(), pooled, "not pooled");

   server.set(&format!("SET search_path = {right}"));
   let epoch = manager.context_epoch();
   let _bus = tell(&path, joined);
   wait_until("the epoch", || manager.context_epoch() != epoch);
   assert_eq!(cached_read(&mut open, &manager, &read), ["right"]);
   let options = format!("-c search_path={left}");
   let mut asking_left = Client::connect_with(&proxy, &[("options", &options)]);
   assert_eq!(cached_read(&mut asking_left, &manager, &read), ["left"]);
   assert_ne!(backend(), pooled);

   drop(server);
   direct.query(&format!("DROP SCHEMA {left}, {right} CASCADE"));
}

#[cfg(unix)]
#[test]
fn postgres_a_flush_from_the_bus_identifies_sessions_again() {
   follows_the_bus("busflush", false, |_, joined| {
      let (broker, mut stream) = joined.unwrap();
      stream.write_all(b"{\"flush\":true}\n").unwrap();
      (broker, stream)
   });
}

#[cfg(unix)]
#[test]
fn postgres_rejoining_the_bus_identifies_sessions_again() {
   follows_the_bus("busjoin", false, |_, joined| {
      let (broker, stream) = joined.unwrap();
      drop(stream);
      let stream = broker.accept();
      (broker, stream)
   });
}

#[cfg(unix)]
#[test]
fn postgres_joining_the_bus_late_identifies_sessions_again() {
   follows_the_bus("buslate", true, |path, _| {
      let broker = Broker::new(path);
      let stream = broker.accept();
      (broker, stream)
   });
}
