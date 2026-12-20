pub(crate) mod mio_worker;
mod session;
#[cfg(test)]
mod startup_race_tests;
mod sync;
mod threads;

use crate::bus::InvalidationBus;
use crate::cache::DbCacheManager;
use crate::config::{DbCacheConfig, DbProxyMode};
use crate::pool::{PoolLimits, UpstreamPool};
use std::io;
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

/// Who the upstream session is and the built-in settings that can change what a
/// `SELECT` returns. Its values are part of every cache key. Custom and
/// extension settings are not listed; the guide says what that means.
///
/// `system_user` is a keyword from PostgreSQL 16 on. Older servers, which have
/// no such thing, read the column of that name instead.
///
/// A role's name can pass to another role while a session keeps the one it had,
/// by OID, to go back to, so both roles come with their OIDs too.
///
/// All but the first come as one row value, which keeps `NULL` apart from the
/// empty string. A column each would grow every session thread's read buffers.
pub(crate) const CONTEXT_PROBE: &str = "SELECT current_setting('search_path', true), ROW(current_user, \
   session_user, current_setting('role', true), \
   pg_catalog.to_regrole(pg_catalog.quote_ident(session_user))::pg_catalog.oid, \
   pg_catalog.to_regrole(pg_catalog.quote_ident(current_user))::pg_catalog.oid, \
   (SELECT system_user FROM (SELECT NULL::text AS system_user) AS older), \
   current_setting('is_superuser', true), current_setting('row_security', true), \
   current_setting('default_transaction_isolation', true), \
   current_setting('timezone', true), current_setting('datestyle', true), \
   current_setting('intervalstyle', true), current_setting('extra_float_digits', true), \
   current_setting('client_encoding', true), current_setting('lc_numeric', true), \
   current_setting('lc_monetary', true), current_setting('lc_time', true), \
   current_setting('timezone_abbreviations', true), \
   current_setting('default_text_search_config', true), \
   current_setting('bytea_output', true), current_setting('xmlbinary', true), \
   current_setting('xmloption', true), current_setting('transform_null_equals', true), \
   current_setting('array_nulls', true), current_setting('quote_all_identifiers', true), \
   current_setting('gin_fuzzy_search_limit', true), \
   current_setting('standard_conforming_strings', true), \
   current_setting('server_encoding', true), current_database(), \
   current_setting('application_name', true))::text";

// Overloads share a name, which is all that is matched.
pub(crate) const CATALOG_FUNCTIONS_SQL: &str = "SELECT DISTINCT n.nspname, p.proname FROM pg_proc p \
   JOIN pg_namespace n ON n.oid = p.pronamespace \
   WHERE p.provolatile IN ('s', 'v')";

/// Names are raw `relname`s, as the counter poll reports them; `regclass` text
/// would quote and qualify them. Each pair comes once and each definition once,
/// which keeps a reload small.
pub(crate) const CATALOG_VIEWS_SQL: &str = "SELECT relname, \
   CASE WHEN pg_catalog.row_number() OVER (PARTITION BY oid) = 1 THEN pg_get_viewdef(oid) END, \
   base FROM (SELECT DISTINCT v.oid, v.relname, b.relname AS base FROM pg_rewrite r \
      JOIN pg_class v ON v.oid = r.ev_class AND v.relkind IN ('v', 'm') \
      JOIN pg_depend d ON d.objid = r.oid AND d.classid = 'pg_rewrite'::regclass \
         AND d.refclassid = 'pg_class'::regclass AND d.deptype = 'n' \
      JOIN pg_class b ON b.oid = d.refobjid \
      WHERE r.rulename = '_RETURN') dependencies";

/// One admitted client connection; releases its slot when the session ends.
pub(crate) struct ConnectionPermit(Arc<AtomicUsize>);

impl Drop for ConnectionPermit {
   fn drop(&mut self) {
      self.0.fetch_sub(1, Ordering::Release);
   }
}

/// Admits a client under `max` concurrent connections (`0` = unlimited) to
/// bound per-connection session threads.
pub(crate) fn try_admit(active: &Arc<AtomicUsize>, max: usize) -> Option<ConnectionPermit> {
   let previous = active.fetch_add(1, Ordering::AcqRel);
   if max != 0 && previous >= max {
      active.fetch_sub(1, Ordering::Release);
      return None;
   }
   Some(ConnectionPermit(Arc::clone(active)))
}

/// Sends PG "too many clients" on a background rejecter after reading startup
/// (avoiding RST on unread bytes), dropping overflow under floods.
pub(crate) fn reject_too_many(client: TcpStream) {
   static REJECTER: std::sync::OnceLock<Option<std::sync::mpsc::SyncSender<TcpStream>>> =
      std::sync::OnceLock::new();
   let sender = REJECTER.get_or_init(|| {
      let (tx, rx) = std::sync::mpsc::sync_channel::<TcpStream>(64);
      thread::Builder::new()
         .name("fyrodb-dbreject".into())
         .stack_size(64 * 1024)
         .spawn(move || {
            for mut client in rx {
               answer_too_many(&mut client);
            }
         })
         .ok()
         .map(|_| tx)
   });
   if let Some(sender) = sender {
      let _ = sender.try_send(client);
   }
}

fn answer_too_many(client: &mut TcpStream) {
   use std::io::{Read, Write};
   let limit = Some(Duration::from_millis(250));
   if client.set_nonblocking(false).is_err()
      || client.set_read_timeout(limit).is_err()
      || client.set_write_timeout(limit).is_err()
   {
      return;
   }
   for _ in 0..2 {
      let mut header = [0u8; 8];
      if client.read_exact(&mut header).is_err() {
         break;
      }
      let len = i32::from_be_bytes([header[0], header[1], header[2], header[3]]);
      let code = i32::from_be_bytes([header[4], header[5], header[6], header[7]]);
      if !(8..=10_000).contains(&len) {
         break;
      }
      let mut rest = vec![0u8; len as usize - 8];
      if client.read_exact(&mut rest).is_err() {
         break;
      }
      if code == crate::protocol::SSL_REQUEST_CODE || code == crate::protocol::GSSENC_REQUEST_CODE {
         if client.write_all(b"N").is_err() {
            return;
         }
         continue;
      }
      break;
   }
   let _ =
      crate::protocol::write_fatal_response(client, "53300", "sorry, too many clients already");
   let _ = client.shutdown(std::net::Shutdown::Write);
}

// Spawns the background TCP listener for PostgreSQL wire proxy caching.
pub fn start_proxy_listener(
   config: DbCacheConfig,
   cache_mgr: Arc<DbCacheManager>,
) -> io::Result<thread::JoinHandle<()>> {
   start_proxy_listener_with_addr(config, cache_mgr).map(|(_, handle)| handle)
}

pub fn start_proxy_listener_with_addr(
   config: DbCacheConfig,
   cache_mgr: Arc<DbCacheManager>,
) -> io::Result<(std::net::SocketAddr, thread::JoinHandle<()>)> {
   config.check()?;
   let listener = TcpListener::bind(&config.listen_addr)?;
   let listen_addr = listener.local_addr()?;

   let pool = Arc::new(UpstreamPool::new(PoolLimits {
      max_idle: config.pool_max_idle,
      idle_timeout: Duration::from_millis(config.pool_idle_timeout_ms),
   }));
   let bus = if config.mode == DbProxyMode::Dual {
      match config.bus_path.as_deref() {
         Some(path) => {
            match crate::bus::start(path, Arc::clone(&cache_mgr), config.key_prefix.clone()) {
               Ok(bus) => Some(bus),
               Err(error) => {
                  eprintln!("fyrodb-dbproxy: invalidation bus unavailable ({path}): {error}");
                  None
               }
            }
         }
         None => None,
      }
   } else {
      None
   };

   // Held by the accepting thread; the poller ends when it does.
   let (alive, stopped) = std::sync::mpsc::channel();
   sync::start(&config, Arc::clone(&cache_mgr), bus.clone(), stopped);

   let janitor_pool = Arc::clone(&pool);
   let janitor_mgr = Arc::clone(&cache_mgr);
   let janitor_prefix = config.key_prefix.clone();
   let interval = Duration::from_millis(if config.pool_max_idle > 0 {
      (config.pool_idle_timeout_ms / 2).clamp(1_000, 5_000)
   } else {
      1_000
   });
   let _ = thread::Builder::new()
      .name("fyrodb-dbjanitor".into())
      .stack_size(128 * 1024)
      .spawn(move || {
         loop {
            thread::sleep(interval);
            if janitor_mgr.prune_due() {
               janitor_mgr.prune_expired(&janitor_prefix);
            }
            if janitor_pool.idle_count() > 0 {
               janitor_pool.prune();
               janitor_mgr.metrics().pool_idle.store(
                  janitor_pool.idle_count() as u64,
                  std::sync::atomic::Ordering::Relaxed,
               );
            }
         }
      });

   let active = Arc::new(AtomicUsize::new(0));
   let max_connections = config.max_connections;
   thread::Builder::new()
      .name("fyrodb-dbproxy".into())
      .stack_size(256 * 1024)
      .spawn(move || {
         let _alive: std::sync::mpsc::Sender<()> = alive;
         for stream in listener.incoming() {
            match stream {
               Ok(client) => {
                  let Some(permit) = try_admit(&active, max_connections) else {
                     reject_too_many(client);
                     continue;
                  };
                  let cfg = config.clone();
                  let mgr = Arc::clone(&cache_mgr);
                  let pool = Arc::clone(&pool);
                  let bus = bus.clone();
                  if let Err(e) =
                     threads::spawn_session("fyrodb-dbconn", session::CLIENT_STACK, move || {
                        let _permit = permit;
                        if let Err(e) = session::handle_client(client, cfg, mgr, pool, bus)
                           && e.kind() != io::ErrorKind::UnexpectedEof
                        {
                           eprintln!("fyrodb-dbproxy client error: {e}");
                        }
                     })
                  {
                     eprintln!("fyrodb-dbproxy: spawn failed: {e}");
                  }
               }
               Err(e) => {
                  eprintln!("fyrodb-dbproxy accept error on {listen_addr}: {e}");
               }
            }
         }
      })
      .map(|handle| (listen_addr, handle))
}

// Spawns N mio worker threads, each owning a SO_REUSEPORT listener on the
// same address. FyroDB's event loop is completely unaffected.
pub fn start_proxy_listener_mio(
   config: DbCacheConfig,
   cache_mgr: Arc<DbCacheManager>,
) -> io::Result<Vec<thread::JoinHandle<()>>> {
   start_proxy_listener_mio_with_addr(config, cache_mgr).map(|(_, handles)| handles)
}

pub fn start_proxy_listener_mio_with_addr(
   config: DbCacheConfig,
   cache_mgr: Arc<DbCacheManager>,
) -> io::Result<(std::net::SocketAddr, Vec<thread::JoinHandle<()>>)> {
   use socket2::{Domain, Protocol, Socket, Type};

   config.check()?;

   let n_workers = if config.proxy_workers == 0 {
      std::thread::available_parallelism()
         .map(|n| n.get())
         .unwrap_or(4)
         .min(16)
   } else {
      config.proxy_workers
   };

   let mut addr: std::net::SocketAddr = config.listen_addr.parse().map_err(|e| {
      io::Error::new(
         io::ErrorKind::InvalidInput,
         format!("invalid listen addr: {e}"),
      )
   })?;

   let pool = Arc::new(UpstreamPool::new(PoolLimits {
      max_idle: config.pool_max_idle,
      idle_timeout: Duration::from_millis(config.pool_idle_timeout_ms),
   }));

   let bus: Option<Arc<InvalidationBus>> = if config.mode == DbProxyMode::Dual {
      match config.bus_path.as_deref() {
         Some(path) => {
            match crate::bus::start(path, Arc::clone(&cache_mgr), config.key_prefix.clone()) {
               Ok(b) => Some(b),
               Err(e) => {
                  eprintln!("fyrodb-dbproxy-mio: invalidation bus unavailable ({path}): {e}");
                  None
               }
            }
         }
         None => None,
      }
   } else {
      None
   };

   // Held by every worker; the poller ends with the last of them.
   let (alive, stopped) = std::sync::mpsc::channel();
   sync::start(&config, Arc::clone(&cache_mgr), bus.clone(), stopped);

   // One connection count across every worker of this listener.
   let active = Arc::new(AtomicUsize::new(0));
   let config = Arc::new(config);

   let mut handles = Vec::with_capacity(n_workers);
   for i in 0..n_workers {
      let sock = Socket::new(
         if addr.is_ipv6() {
            Domain::IPV6
         } else {
            Domain::IPV4
         },
         Type::STREAM,
         Some(Protocol::TCP),
      )?;
      sock.set_reuse_address(true)?;
      #[cfg(unix)]
      sock.set_reuse_port(true)?;
      sock.set_nonblocking(true)?;
      sock.bind(&addr.into())?;
      sock.listen(1024)?;

      let std_listener: TcpListener = sock.into();
      if i == 0 {
         addr = std_listener.local_addr()?;
      }
      let mio_listener = mio::net::TcpListener::from_std(std_listener);
      let shared = mio_worker::WorkerShared {
         mgr: Arc::clone(&cache_mgr),
         config: Arc::clone(&config),
         pool: Arc::clone(&pool),
         bus: bus.clone(),
         active: Arc::clone(&active),
      };

      let alive: std::sync::mpsc::Sender<()> = alive.clone();
      let handle = thread::Builder::new()
         .name(format!("fyrodb-mio-proxy-{i}"))
         .stack_size(256 * 1024)
         .spawn(move || {
            let _alive = alive;
            mio_worker::run_proxy_worker(mio_listener, shared)
         })?;
      handles.push(handle);
   }
   Ok((addr, handles))
}
