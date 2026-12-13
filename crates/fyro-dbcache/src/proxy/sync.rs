//! Detects writes that bypass the proxy by polling PostgreSQL's per-table
//! counters. The queries run on a thread of their own; client threads share only
//! the tracker lock with it, for as long as one invalidation takes.

use crate::bus::InvalidationBus;
use crate::cache::{DbCacheManager, TableCounters};
use crate::config::{DbCacheConfig, DbProxyMode, UpstreamTarget};
use crate::row::{DbRow, DbValue};
use crate::upstream::UpstreamConnection;
use std::io;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::thread;
use std::time::{Duration, Instant};

/// One row per relation name: write counters, plus a hash of what its results
/// and the view catalog depend on. A parent also sums the partitions and child
/// tables a query on it would read. Names are left as they are: the proxy folds
/// ASCII only, and `lower()` would fold more.
///
/// The hash takes named catalog fields, never a row's `xmin`, which maintenance
/// can move. It covers identity, schema, kind, file (`TRUNCATE` and rewrites),
/// owner, grants, row security, columns, and a view's options and definition.
///
/// The last row, with an empty name, hashes when the statistics last started
/// over: a reset of the database or of one table, a crash recovery, or another
/// server answering.
const SYNC_SQL: &str = "WITH RECURSIVE rel(leaf, node) AS (\
   SELECT c.oid, c.oid FROM pg_catalog.pg_class c \
   JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
   WHERE c.relkind IN ('r', 'p', 'm', 'v', 'f') \
      AND n.nspname NOT IN ('pg_catalog', 'information_schema') \
      AND n.nspname !~ '^pg_(toast|temp)' \
   UNION \
   SELECT r.leaf, i.inhparent FROM rel r \
   JOIN pg_catalog.pg_inherits i ON i.inhrelid = r.node) \
   SELECT p.relname, \
   pg_catalog.sum(pg_catalog.pg_stat_get_tuples_inserted(c.oid)), \
   pg_catalog.sum(pg_catalog.pg_stat_get_tuples_updated(c.oid)), \
   pg_catalog.sum(pg_catalog.pg_stat_get_tuples_deleted(c.oid)), \
   pg_catalog.sum(pg_catalog.hashtext(pg_catalog.concat(c.oid, ':', c.relnamespace, ':', \
      c.relkind, ':', pg_catalog.pg_relation_filenode(c.oid), ':', c.relowner, ':', \
      c.relacl, ':', c.relrowsecurity, ':', c.relforcerowsecurity, ':', \
      (SELECT pg_catalog.sum(pg_catalog.hashtext(pg_catalog.concat(a.attnum, ':', a.attname, \
            ':', a.atttypid, ':', a.atttypmod, ':', a.attcollation, ':', a.attisdropped, \
            ':', a.attacl))) \
         FROM pg_catalog.pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0), ':', \
      CASE WHEN c.relkind = 'v' THEN pg_catalog.concat(c.reloptions, ':', \
         (SELECT w.xmin FROM pg_catalog.pg_rewrite w \
            WHERE w.ev_class = c.oid AND w.rulename = '_RETURN')) END))) \
   FROM rel r \
   JOIN pg_catalog.pg_class p ON p.oid = r.node \
   JOIN pg_catalog.pg_class c ON c.oid = r.leaf \
   GROUP BY 1 \
   UNION ALL SELECT '', 0, 0, 0, pg_catalog.hashtext(pg_catalog.concat_ws(':', \
      pg_catalog.pg_stat_get_db_stat_reset_time((SELECT d.oid FROM pg_catalog.pg_database d \
         WHERE d.datname = pg_catalog.current_database())), \
      pg_catalog.pg_stat_get_bgwriter_stat_reset_time(), \
      pg_catalog.pg_postmaster_start_time()))";

/// The server cancels a slow poll before the client gives up on it, so an
/// abandoned query never keeps running behind the next one.
const STATEMENT_TIMEOUT_SQL: &str = "SET statement_timeout = 5000";
const READ_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BACKOFF: Duration = Duration::from_secs(60);
const IDLE_CLOSE: Duration = Duration::from_secs(60);
/// A slow poll is spaced out so polling stays under a tenth of one backend.
const COST_FACTOR: u32 = 10;
/// Oversleeps the coarse clock behind `external_sync_due`.
const CLOCK_SLACK: Duration = Duration::from_millis(10);

/// `stopped` belongs to the listener: when the last sender is gone the poller
/// ends and releases the cache.
pub(super) fn start(
   config: &DbCacheConfig,
   mgr: Arc<DbCacheManager>,
   bus: Option<Arc<InvalidationBus>>,
   stopped: Receiver<()>,
) -> Option<thread::JoinHandle<()>> {
   let interval = Duration::from_millis(mgr.limits().sync_interval_ms);
   if interval.is_zero() || config.sync_interval_ms == 0 || config.mode != DbProxyMode::Dual {
      return None;
   }
   let poller = Poller::new(config.upstream_addr.clone()?, config);
   thread::Builder::new()
      .name("fyrodb-dbsync".into())
      .stack_size(512 * 1024)
      .spawn(move || run(poller, interval, &mgr, bus.as_deref(), &stopped))
      .inspect_err(|error| {
         eprintln!("fyrodb-dbproxy: external write polling not started: {error}");
      })
      .ok()
}

fn run(
   mut poller: Poller,
   interval: Duration,
   mgr: &DbCacheManager,
   bus: Option<&InvalidationBus>,
   stopped: &Receiver<()>,
) {
   let mut wait = interval;
   let mut failures = 0u32;
   let mut last_poll = Instant::now();
   while stopped.recv_timeout(wait + CLOCK_SLACK) == Err(RecvTimeoutError::Timeout) {
      wait = interval;
      if !mgr.external_sync_due() {
         if last_poll.elapsed() >= IDLE_CLOSE {
            poller.connection = None;
         }
         continue;
      }
      last_poll = Instant::now();
      match poller.fetch() {
         Ok(rows) => {
            apply(mgr, bus, rows);
            if failures > 0 {
               eprintln!("fyrodb-dbproxy: external write polling recovered");
               failures = 0;
            }
            let spaced = last_poll.elapsed().saturating_mul(COST_FACTOR);
            wait = interval.max(spaced.min(MAX_BACKOFF));
         }
         Err(error) => {
            mgr.abort_external_sync();
            if failures == 0 {
               eprintln!(
                  "fyrodb-dbproxy: external write polling failed, \
                   writes that bypass the proxy are not detected until it recovers: {error}"
               );
            }
            failures = failures.saturating_add(1);
            wait = backoff(interval, failures);
         }
      }
   }
}

fn backoff(interval: Duration, failures: u32) -> Duration {
   let doubled = interval.saturating_mul(1 << failures.saturating_sub(1).min(16));
   doubled.min(MAX_BACKOFF.max(interval))
}

fn apply(mgr: &DbCacheManager, bus: Option<&InvalidationBus>, rows: Vec<(String, TableCounters)>) {
   if !mgr.external_baseline_ready() {
      // Whatever was cached or is being filled may predate a write or a drop
      // that this first snapshot already reflects, so all of it goes once.
      // So may the loaded view definitions; they are retired first, or a fill
      // could still register against them.
      mgr.apply_external_counters(rows);
      mgr.mark_catalog_stale();
      mgr.invalidate_all();
      return;
   }
   let changed = mgr.apply_external_counters(rows);
   if let Some(bus) = bus {
      if changed.iter().any(String::is_empty) {
         bus.flush();
      } else {
         bus.invalidate(&changed);
      }
   }
}

struct Poller {
   target: String,
   startup: Vec<u8>,
   user: String,
   password: String,
   connection: Option<UpstreamConnection>,
}

impl Poller {
   fn new(target: String, config: &DbCacheConfig) -> Self {
      let parsed = UpstreamTarget::parse(&target);
      let user = parsed.role().unwrap_or("postgres").to_string();
      let password = config.password_for(&user, &parsed).unwrap_or_default();
      let database = parsed.database.unwrap_or_else(|| user.clone());
      let startup = crate::protocol::encode_startup(&[
         ("user".to_string(), user.clone()),
         ("database".to_string(), database),
         ("application_name".to_string(), "fyrodb-sync".to_string()),
      ]);
      Self {
         target,
         startup,
         user,
         password,
         connection: None,
      }
   }

   /// Any failure drops the session; the next poll opens a fresh one.
   fn fetch(&mut self) -> io::Result<Vec<(String, TableCounters)>> {
      let mut connection = match self.connection.take() {
         Some(connection) => connection,
         None => self.connect()?,
      };
      let rows = connection
         .execute_select(SYNC_SQL)?
         .rows
         .iter()
         .map(|row| {
            table_counters(row)
               .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "unexpected counter row"))
         })
         .collect::<io::Result<_>>()?;
      self.connection = Some(connection);
      Ok(rows)
   }

   fn connect(&self) -> io::Result<UpstreamConnection> {
      let mut connection = UpstreamConnection::connect_authenticated(
         &self.target,
         &self.startup,
         &self.user,
         &self.password,
      )?;
      connection.set_read_timeout(Some(READ_TIMEOUT))?;
      connection.execute_select(STATEMENT_TIMEOUT_SQL)?;
      Ok(connection)
   }
}

fn table_counters(row: &DbRow) -> Option<(String, TableCounters)> {
   let text = |index: usize| match row.values.get(index) {
      Some(DbValue::Text(text)) => Some(text.as_str()),
      _ => None,
   };
   Some((
      text(0)?.to_string(),
      TableCounters {
         inserts: text(1)?.parse().ok()?,
         updates: text(2)?.parse().ok()?,
         deletes: text(3)?.parse().ok()?,
         schema: text(4)?.parse::<i64>().ok()? as u64,
      },
   ))
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn the_poller_ends_with_its_listener_and_releases_the_cache() {
      let mgr = Arc::new(DbCacheManager::with_limits(
         Arc::new(crate::cache::MemoryStorage::default()),
         crate::cache::CacheLimits {
            sync_interval_ms: 600_000,
            ..Default::default()
         },
      ));
      let config = DbCacheConfig {
         upstream_addr: Some("127.0.0.1:1".to_string()),
         ..DbCacheConfig::default()
      };
      let (listener, stopped) = std::sync::mpsc::channel();
      let poller = start(&config, Arc::clone(&mgr), None, stopped).expect("started");
      thread::sleep(Duration::from_millis(50));
      assert_eq!(Arc::strong_count(&mgr), 2);

      let started = Instant::now();
      drop(listener);
      poller.join().unwrap();
      assert!(started.elapsed() < Duration::from_secs(5));
      assert_eq!(Arc::strong_count(&mgr), 1);
   }

   #[test]
   fn a_url_with_only_a_password_polls_as_postgres() {
      let target = "postgres://:secret@db/mydb".to_string();
      let poller = Poller::new(target, &DbCacheConfig::default());
      assert_eq!(poller.user, "postgres");
      assert_eq!(poller.password, "secret");
   }

   #[test]
   fn the_poller_takes_the_password_client_logins_take() {
      // The role's password was changed, and the users list says so.
      let config = DbCacheConfig {
         auth_users: crate::config::AuthUsers::from_pairs([("alice", "newsecret")]),
         ..DbCacheConfig::default()
      };
      let target = "postgres://alice:oldsecret@db/shop".to_string();
      assert_eq!(Poller::new(target, &config).password, "newsecret");
   }

   #[test]
   fn failed_polls_back_off_up_to_a_cap() {
      let interval = Duration::from_secs(5);
      assert_eq!(backoff(interval, 1), interval);
      assert_eq!(backoff(interval, 2), Duration::from_secs(10));
      assert_eq!(backoff(interval, 4), Duration::from_secs(40));
      assert_eq!(backoff(interval, 5), MAX_BACKOFF);
      assert_eq!(backoff(interval, u32::MAX), MAX_BACKOFF);
      let slow = Duration::from_secs(120);
      assert_eq!(backoff(slow, 3), slow, "never polls faster than configured");
   }
}
