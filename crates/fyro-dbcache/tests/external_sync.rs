//! Writes that bypass the proxy must be found by polling the upstream counters.
//!
//! The last test needs a real PostgreSQL and skips without one:
//!
//! ```text
//! docker run -d --rm --name pg -e POSTGRES_PASSWORD=secret -p 127.0.0.1:55432:5432 postgres:16
//! FYRODB_TEST_PG_URL='postgres://postgres:secret@127.0.0.1:55432/postgres?sslmode=disable' \
//!   cargo test --release -p fyro-dbcache --test external_sync -- --nocapture
//! ```

use fyro_dbcache::protocol::{encode_command_complete, encode_row_description, encode_startup};
use fyro_dbcache::{
   AuthUsers, CacheLimits, ColumnInfo, DbCacheConfig, DbCacheManager, DbValue, MemoryStorage,
   UpstreamConnection, UpstreamTarget, start_proxy_listener,
};
use std::collections::HashMap;
use std::io::{BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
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
   let target = UpstreamTarget::parse(upstream);
   let (user, password) = (target.user.unwrap(), target.password.unwrap());
   let database = target.database.unwrap();
   let port = TcpListener::bind("127.0.0.1:0")
      .unwrap()
      .local_addr()
      .unwrap()
      .port();
   let manager = Arc::new(DbCacheManager::with_limits(
      Arc::new(MemoryStorage::default()),
      CacheLimits {
         sync_interval_ms: interval_ms,
         ..CacheLimits::default()
      },
   ));
   let config = DbCacheConfig {
      enabled: true,
      upstream_addr: Some(upstream.to_string()),
      listen_addr: format!("127.0.0.1:{port}"),
      sync_interval_ms: interval_ms,
      auth_users: AuthUsers::from_pairs([(&user, &password)]),
      bus_path: None,
      ..DbCacheConfig::default()
   };
   start_proxy_listener(config, Arc::clone(&manager)).unwrap();
   (
      format!("postgres://{user}:{password}@127.0.0.1:{port}/{database}?sslmode=disable"),
      manager,
   )
}

struct Client(UpstreamConnection);

impl Client {
   fn connect(url: &str) -> Self {
      let target = UpstreamTarget::parse(url);
      let (user, password) = (target.user.unwrap(), target.password.unwrap());
      let startup = encode_startup(&[
         ("user".to_string(), user.clone()),
         ("database".to_string(), target.database.unwrap()),
      ]);
      Self(UpstreamConnection::connect_authenticated(url, &startup, &user, &password).unwrap())
   }

   /// The first column of every row.
   fn query(&mut self, sql: &str) -> Vec<String> {
      let result = self.0.execute_select(sql).unwrap();
      result
         .rows
         .iter()
         .map(|row| match &row.values[0] {
            DbValue::Text(text) => text.clone(),
            other => panic!("unexpected value {other:?}"),
         })
         .collect()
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
   let mut direct = Client::connect(&url);
   direct.query(&format!("DROP VIEW IF EXISTS {view}"));
   direct.query(&format!("DROP TABLE IF EXISTS {table}, {parted}, {former}"));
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
   for sql in [
      format!("ANALYZE {table}"),
      format!("VACUUM {table}"),
      format!("VACUUM (ANALYZE, FREEZE) {table}"),
      format!("ANALYZE {parted}"),
      format!("ANALYZE {former}"),
      "ANALYZE".to_string(),
      "VACUUM".to_string(),
      // Changes how rows are found or kept, not what a query returns.
      format!("CREATE INDEX ON {table} (name)"),
      format!("ALTER TABLE {table} ALTER COLUMN name SET STATISTICS 100"),
      format!("ALTER TABLE {table} SET (autovacuum_enabled = false)"),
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
   ] {
      let (retired, invalidated) = after(&sql);
      assert!(retired && invalidated > 0, "{sql}: {retired} {invalidated}");
   }
   direct.query(&format!("DROP VIEW {view}"));
   direct.query(&format!("DROP TABLE {table}, {parted}, {part}, {former}"));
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
      // Let the statistics of earlier statements settle, then cache the read.
      thread::sleep(Duration::from_millis(1_500));
      assert_eq!(client.query(read), before);
      wait_until("a cache hit", || {
         let misses = manager.metrics().misses.load(Ordering::Relaxed);
         assert_eq!(client.query(read), before);
         manager.metrics().misses.load(Ordering::Relaxed) == misses
      });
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
