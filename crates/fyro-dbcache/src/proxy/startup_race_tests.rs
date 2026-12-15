//! A frontend that starts while the poll is finding a role swapped must not be
//! handed an idle upstream session that belongs to the role now named otherwise.
//! Needs a real PostgreSQL (`FYRODB_TEST_PG_URL`) and skips without one.

use crate::cache::DbCacheManager;
use crate::config::{AuthUsers, DbCacheConfig, UpstreamTarget};
use crate::row::DbValue;
use crate::upstream::UpstreamConnection;
use crate::{CacheLimits, MemoryStorage, start_proxy_listener};
use parking_lot::Mutex;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, Sender, channel};
use std::thread;
use std::time::{Duration, Instant};

type Pause = (Sender<()>, Receiver<()>);

/// Where the next startup holds, between reading the epoch and taking a pooled
/// connection. Taken by that startup, so it holds once.
static PAUSE: Mutex<Option<Pause>> = Mutex::new(None);

pub(super) fn after_epoch_sample() {
   let pause = PAUSE.lock().take();
   if let Some((reached, resume)) = pause {
      let _ = reached.send(());
      let _ = resume.recv_timeout(Duration::from_secs(30));
   }
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
   let started = Instant::now();
   while !done() {
      assert!(
         started.elapsed() < Duration::from_secs(20),
         "timed out: {what}"
      );
      thread::sleep(Duration::from_millis(10));
   }
}

fn connect(url: &str, user: &str, password: &str, database: &str) -> UpstreamConnection {
   let startup = crate::protocol::encode_startup(&[
      ("user".to_string(), user.to_string()),
      ("database".to_string(), database.to_string()),
   ]);
   UpstreamConnection::connect_authenticated(url, &startup, user, password).unwrap()
}

fn query(connection: &mut UpstreamConnection, sql: &str) -> Vec<String> {
   connection
      .execute_select(sql)
      .unwrap_or_else(|error| panic!("{sql}: {error}"))
      .rows
      .iter()
      .map(|row| match &row.values[0] {
         DbValue::Text(text) => text.clone(),
         other => panic!("unexpected value {other:?}"),
      })
      .collect()
}

#[test]
fn a_startup_that_read_the_epoch_before_a_role_swap_gets_no_pooled_session_from_before_it() {
   let Ok(url) = std::env::var("FYRODB_TEST_PG_URL") else {
      eprintln!("skipped: set FYRODB_TEST_PG_URL to run against a real PostgreSQL");
      return;
   };
   let name = format!("fyro_race_{}", std::process::id());
   let (alice, bob, spare) = (
      format!("{name}_alice"),
      format!("{name}_bob"),
      format!("{name}_x"),
   );
   let target = UpstreamTarget::parse(&url);
   let (owner, password, database) = (
      target.user.clone().unwrap(),
      target.password.clone().unwrap(),
      target.database.clone().unwrap(),
   );
   let mut direct = connect(&url, &owner, &password, &database);
   let _ = direct.execute_select(&format!("DROP TABLE IF EXISTS {name}"));
   for sql in [
      format!("CREATE ROLE {alice} LOGIN PASSWORD '{password}'"),
      format!("CREATE ROLE {bob} LOGIN PASSWORD '{password}'"),
      format!("CREATE TABLE {name} (owner_name text, body text)"),
      format!("INSERT INTO {name} VALUES ('{alice}', 'alice row'), ('{bob}', 'bob row')"),
      format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"),
      format!("CREATE POLICY own ON {name} USING (owner_name = current_user)"),
      format!("GRANT SELECT ON {name} TO {alice}, {bob}"),
   ] {
      direct
         .execute_select(&sql)
         .unwrap_or_else(|error| panic!("{sql}: {error}"));
   }
   // Statistics settle before the poller's first snapshot.
   thread::sleep(Duration::from_millis(1_500));
   let swap = format!(
      "ALTER ROLE {alice} RENAME TO {spare}; ALTER ROLE {bob} RENAME TO {alice}; \
       ALTER ROLE {spare} RENAME TO {bob}"
   );

   let port = TcpListener::bind("127.0.0.1:0")
      .unwrap()
      .local_addr()
      .unwrap()
      .port();
   let manager: Arc<DbCacheManager> = Arc::new(DbCacheManager::with_limits(
      Arc::new(MemoryStorage::default()),
      CacheLimits {
         sync_interval_ms: 100,
         ..CacheLimits::default()
      },
   ));
   let mut config = DbCacheConfig {
      enabled: true,
      upstream_addr: Some(url.clone()),
      listen_addr: format!("127.0.0.1:{port}"),
      sync_interval_ms: 100,
      auth_users: AuthUsers::from_pairs([(&owner, &password)]),
      bus_path: None,
      ..DbCacheConfig::default()
   };
   config.auth_users.insert(&alice, &password);
   config.auth_users.insert(&bob, &password);
   start_proxy_listener(config, Arc::clone(&manager)).unwrap();
   let as_alice =
      format!("postgres://{alice}:{password}@127.0.0.1:{port}/{database}?sslmode=disable");
   let read = format!("SELECT body FROM {name}");

   // Alice has a session cached and polled, and one left idle for the next.
   let mut first = connect(&as_alice, &alice, &password, &database);
   wait_until("the first snapshot", || {
      query(&mut first, &read);
      manager.external_baseline_ready()
   });
   assert_eq!(query(&mut first, &read), ["alice row"]);
   // The first snapshot retired the catalog, which reloads within a second or
   // so; something cached afterwards keeps the poller polling.
   wait_until("a cached result", || {
      query(&mut first, &read);
      manager.tracked_key_count() > 0
   });
   {
      let mut second = connect(&as_alice, &alice, &password, &database);
      assert_eq!(query(&mut second, &read), ["alice row"]);
   }
   wait_until("the idle connection", || {
      manager
         .metrics()
         .pool_idle
         .load(std::sync::atomic::Ordering::Relaxed)
         > 0
   });

   // A new Alice starts and is held right after it read the epoch.
   let (reached_tx, reached) = channel();
   let (resume, resume_rx) = channel();
   *PAUSE.lock() = Some((reached_tx, resume_rx));
   let starting = {
      let (url, alice, password, database) = (
         as_alice.clone(),
         alice.clone(),
         password.clone(),
         database.clone(),
      );
      thread::spawn(move || connect(&url, &alice, &password, &database))
   };
   reached
      .recv_timeout(Duration::from_secs(20))
      .expect("the startup was not held");
   let epoch = manager.context_epoch();

   // Roles swapped while it waits; the poll finds it, and the idle connection is
   // still in the pool.
   query(&mut direct, &swap);
   wait_until("the epoch to move", || manager.context_epoch() != epoch);
   assert!(
      manager
         .metrics()
         .pool_idle
         .load(std::sync::atomic::Ordering::Relaxed)
         > 0
   );
   resume.send(()).unwrap();

   let mut new_alice = starting.join().unwrap();
   // The login that was asked for: the role now called alice, and its rows.
   assert_eq!(
      query(&mut new_alice, "SELECT current_user::text"),
      std::slice::from_ref(&alice)
   );
   assert_eq!(
      query(&mut new_alice, &read),
      ["bob row"].map(|_| "alice row")
   );

   let _ = direct.execute_select(&swap);
   let _ = direct.execute_select(&format!("DROP TABLE {name}"));
   let _ = direct.execute_select(&format!("DROP ROLE {alice}, {bob}"));
}
