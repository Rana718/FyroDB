use crate::cache::DbCacheManager;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

#[cfg(unix)]
use std::fs;
#[cfg(unix)]
use std::io::{self, BufRead, BufReader, Write};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
#[cfg(unix)]
use std::os::unix::net::{UnixListener, UnixStream};
#[cfg(unix)]
use std::path::PathBuf;
#[cfg(unix)]
use std::thread;

const RETRY: Duration = Duration::from_millis(250);
/// Relay write timeout per peer; wedged peers are dropped instead of stalling
/// publishers and flush their cache on reconnect.
const PEER_WRITE_TIMEOUT: Duration = Duration::from_millis(500);
/// Publishers wait longer than the relay, so a stuck peer is dropped by the
/// broker before healthy publishers give up on their own connection.
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(2);
const LOCK_STALE: Duration = Duration::from_secs(5);
const MAX_LINE: usize = 1 << 20;
const FLUSH_LINE: &str = "{\"flush\":true}\n";
const LOCAL_HELLO: &str = "{\"local\":true}\n";

// Publishes and syncs table invalidations across sibling FyroDB processes.
pub struct InvalidationBus {
   #[cfg(unix)]
   manager: Arc<DbCacheManager>,
   #[cfg(unix)]
   prefix: String,
   #[cfg(unix)]
   path: PathBuf,
   #[cfg(unix)]
   writer: Mutex<Option<UnixStream>>,
   /// Set while this process hosts the broker. Its publish path is a
   /// connection to its own listener, which nothing else would reopen.
   #[cfg(unix)]
   broker: AtomicBool,
   /// A message was dropped because there was no connection to send it on, so
   /// peers are owed one flush: the first connection sends it. One flag, not a
   /// queue: whatever was dropped, a flush covers it, and a received message
   /// never sets it, so two processes cannot flush each other in turn.
   #[cfg(unix)]
   owed: AtomicBool,
}

impl InvalidationBus {
   pub fn invalidate(&self, tables: &[String]) {
      if tables.is_empty() {
         return;
      }
      let message = serde_json::json!({ "inv": tables });
      self.publish(&format!("{message}\n"));
   }

   pub fn flush(&self) {
      self.publish(FLUSH_LINE);
   }

   /// The definitions of `tables` changed, so what views read may have too: a
   /// peer retires its catalog along with their results. A process from before
   /// this message reads only its `flush`, which retires the catalog as well.
   pub(crate) fn redefined(&self, tables: &[String]) {
      let message = serde_json::json!({ "flush": true, "schema": tables });
      self.publish(&format!("{message}\n"));
   }

   #[cfg(unix)]
   fn publish(&self, line: &str) {
      let mut guard = self.writer.lock();
      if guard.is_none() && !self.reopen_local(&mut guard) {
         // Not joined yet, or between two joins: it goes with the flush that
         // the next connection sends.
         self.owed.store(true, Ordering::Release);
         return;
      }
      let Some(stream) = guard.as_mut() else {
         return;
      };
      if stream
         .write_all(line.as_bytes())
         .and_then(|_| stream.flush())
         .is_err()
      {
         let _ = stream.shutdown(std::net::Shutdown::Both);
         *guard = None;
         // A client process reconnects from `run` and flushes everyone then.
         // The broker reconnects here; the flush it sends covers this line.
         if !self.reopen_local(&mut guard) {
            self.owed.store(true, Ordering::Release);
         }
         return;
      }
      self
         .manager
         .metrics()
         .bus_messages_sent
         .fetch_add(1, Ordering::Relaxed);
   }

   /// Broker only: reopens the connection to our own listener after a failed
   /// write, then tells every peer to flush because a message may be lost.
   #[cfg(unix)]
   fn reopen_local(&self, guard: &mut Option<UnixStream>) -> bool {
      if !self.broker.load(Ordering::Acquire) {
         return false;
      }
      let Some(mut stream) = connect_local(&self.path) else {
         return false;
      };
      if stream
         .write_all(FLUSH_LINE.as_bytes())
         .and_then(|_| stream.flush())
         .is_err()
      {
         return false;
      }
      *guard = Some(stream);
      true
   }

   #[cfg(not(unix))]
   fn publish(&self, _line: &str) {}

   #[cfg(unix)]
   fn set_connected(&self, connected: bool) {
      self
         .manager
         .metrics()
         .bus_connected
         .store(connected, Ordering::Relaxed);
   }
}

#[cfg(unix)]
pub fn start(
   path: &str,
   manager: Arc<DbCacheManager>,
   prefix: String,
) -> io::Result<Arc<InvalidationBus>> {
   let bus = Arc::new(InvalidationBus {
      manager,
      prefix,
      path: PathBuf::from(path),
      writer: Mutex::new(None),
      broker: AtomicBool::new(false),
      owed: AtomicBool::new(false),
   });
   let worker = Arc::clone(&bus);
   thread::Builder::new()
      .name("fyrodb-dbcache-bus".into())
      .stack_size(256 * 1024)
      .spawn(move || worker.run())?;
   Ok(bus)
}

#[cfg(not(unix))]
pub fn start(
   path: &str,
   manager: Arc<DbCacheManager>,
   prefix: String,
) -> std::io::Result<Arc<InvalidationBus>> {
   let _ = (path, manager, prefix);
   Ok(Arc::new(InvalidationBus {}))
}

#[cfg(unix)]
impl InvalidationBus {
   fn run(&self) {
      let mut ever_connected = false;
      loop {
         if let Ok(stream) = UnixStream::connect(&self.path) {
            let rejoined = ever_connected;
            // A broker already there may have relayed what this process was
            // not listening for, whether it was down or could not yet join:
            // entries it holds, and sessions already open.
            self.recover();
            ever_connected = true;
            self.serve_client(stream, rejoined);
         } else if let Some(listener) = self.bind_broker() {
            if ever_connected {
               self.recover();
            }
            ever_connected = true;
            self.serve_broker(listener);
            self.broker.store(false, Ordering::Release);
         }
         self.set_connected(false);
         if let Some(stream) = self.writer.lock().take() {
            let _ = stream.shutdown(std::net::Shutdown::Both);
         }
         thread::sleep(RETRY);
      }
   }

   fn recover(&self) {
      apply_flush(&self.manager, &self.prefix);
   }

   fn serve_client(&self, stream: UnixStream, rejoined: bool) {
      let Ok(write_half) = stream.try_clone() else {
         return;
      };
      if write_half.set_write_timeout(Some(PUBLISH_TIMEOUT)).is_err() {
         return;
      }
      *self.writer.lock() = Some(write_half);
      self.set_connected(true);
      // Flush peers to reconcile invalidations missed while disconnected, or
      // dropped before there was a connection (the first poll's flush among
      // them). Once: the flag is cleared as it is read.
      let owed = self.owed.swap(false, Ordering::AcqRel);
      if rejoined || owed {
         self.publish(FLUSH_LINE);
      }
      let mut reader = BufReader::new(stream);
      let mut line = String::new();
      loop {
         line.clear();
         match read_line(&mut reader, &mut line) {
            Ok(0) => break,
            Ok(_) => apply_message(&self.manager, &self.prefix, line.trim()),
            Err(_) => break,
         }
      }
   }

   fn bind_broker(&self) -> Option<UnixListener> {
      if UnixStream::connect(&self.path).is_ok() {
         return None;
      }
      // Election lock preventing split-brain broker socket rebinding.
      let lock_path = self
         .path
         .with_file_name(format!("{}.lock", self.path.file_name()?.to_string_lossy()));
      if let Ok(metadata) = fs::metadata(&lock_path)
         && metadata
            .modified()
            .ok()
            .and_then(|modified| modified.elapsed().ok())
            .is_some_and(|age| age > LOCK_STALE)
      {
         let _ = fs::remove_file(&lock_path);
      }
      let Ok(lock) = fs::OpenOptions::new()
         .write(true)
         .create_new(true)
         .open(&lock_path)
      else {
         return None;
      };
      let _ = writeln!(&lock, "{}", std::process::id());
      // A broker may have won between the first check and the lock.
      if UnixStream::connect(&self.path).is_ok() {
         let _ = fs::remove_file(&lock_path);
         return None;
      }
      let _ = fs::remove_file(&self.path);
      let listener = UnixListener::bind(&self.path).ok();
      let _ = fs::remove_file(&lock_path);
      if listener.is_some() {
         let _ = fs::set_permissions(&self.path, fs::Permissions::from_mode(0o600));
      }
      listener
   }

   fn serve_broker(&self, listener: UnixListener) {
      let peers: Arc<Mutex<Vec<Arc<Peer>>>> = Arc::new(Mutex::new(Vec::new()));

      // The broker also needs a publisher path; connect to itself so its own
      // invalidations travel through the same relay as everyone else's.
      if let Some(stream) = connect_local(&self.path) {
         *self.writer.lock() = Some(stream);
         self.set_connected(true);
      }
      self.broker.store(true, Ordering::Release);
      // What was dropped before this had nobody to hear it: a peer that joins
      // later flushes its own caches as it joins.
      self.owed.store(false, Ordering::Release);

      for incoming in listener.incoming() {
         let Ok(stream) = incoming else {
            break;
         };
         if stream.set_write_timeout(Some(PEER_WRITE_TIMEOUT)).is_err() {
            continue;
         }
         let peer = Arc::new(Peer {
            stream: Mutex::new(stream),
            local: AtomicBool::new(false),
         });
         let reader_stream = match peer.stream.lock().try_clone() {
            Ok(stream) => stream,
            Err(_) => continue,
         };
         peers.lock().push(Arc::clone(&peer));

         let relay = Arc::clone(&peers);
         let manager = Arc::clone(&self.manager);
         let prefix = self.prefix.clone();
         thread::Builder::new()
            .name("fyrodb-dbcache-peer".into())
            .stack_size(128 * 1024)
            .spawn(move || {
               let mut reader = BufReader::new(reader_stream);
               let mut line = String::new();
               let mut first = true;
               loop {
                  line.clear();
                  match read_line(&mut reader, &mut line) {
                     Ok(0) => break,
                     Ok(_) => {}
                     Err(_) => break,
                  }
                  if first {
                     first = false;
                     if serde_json::from_str::<serde_json::Value>(line.trim())
                        .ok()
                        .and_then(|value| value.get("local")?.as_bool())
                        == Some(true)
                     {
                        peer.local.store(true, Ordering::Relaxed);
                        continue;
                     }
                  }
                  // Relay local invalidations; apply remote ones locally.
                  if !peer.local.load(Ordering::Relaxed) {
                     apply_message(&manager, &prefix, line.trim());
                  }
                  let to_relay: Vec<Arc<Peer>> = relay
                     .lock()
                     .iter()
                     .filter(|other| {
                        !Arc::ptr_eq(other, &peer) && !other.local.load(Ordering::Relaxed)
                     })
                     .cloned()
                     .collect();
                  for other in to_relay {
                     let mut stream = other.stream.lock();
                     if stream
                        .write_all(line.as_bytes())
                        .and_then(|_| stream.flush())
                        .is_err()
                     {
                        let _ = stream.shutdown(std::net::Shutdown::Both);
                     }
                  }
               }
               relay.lock().retain(|other| !Arc::ptr_eq(other, &peer));
            })
            .ok();
      }
   }
}

/// The broker's own publish connection: marked local so the relay does not
/// re-apply its messages here.
#[cfg(unix)]
fn connect_local(path: &std::path::Path) -> Option<UnixStream> {
   let mut stream = UnixStream::connect(path).ok()?;
   stream.set_write_timeout(Some(PUBLISH_TIMEOUT)).ok()?;
   stream.write_all(LOCAL_HELLO.as_bytes()).ok()?;
   stream.flush().ok()?;
   Some(stream)
}

#[cfg(unix)]
struct Peer {
   stream: Mutex<UnixStream>,
   local: AtomicBool,
}

#[cfg(unix)]
fn read_line<R: BufRead>(reader: &mut R, line: &mut String) -> io::Result<usize> {
   let mut count = 0usize;
   loop {
      let available = reader.fill_buf()?;
      if available.is_empty() {
         break;
      }
      let take = available
         .iter()
         .position(|byte| *byte == b'\n')
         .map_or(available.len(), |index| index + 1);
      count += take;
      if count > MAX_LINE {
         return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalidation message too large",
         ));
      }
      line.push_str(&String::from_utf8_lossy(&available[..take]));
      let done = available[take - 1] == b'\n';
      reader.consume(take);
      if done {
         break;
      }
   }
   Ok(count)
}

/// What was flushed elsewhere, or missed, may have changed roles or settings:
/// as after such a change seen here, sessions and pooled connections are
/// identified again.
#[cfg(unix)]
fn apply_flush(manager: &DbCacheManager, prefix: &str) {
   manager.mark_catalog_stale();
   manager.invalidate_all();
   // Also what is stored and not tracked.
   manager.flush_all(prefix);
}

#[cfg(unix)]
fn apply_message(manager: &Arc<DbCacheManager>, prefix: &str, line: &str) {
   let Ok(message) = serde_json::from_str::<serde_json::Value>(line) else {
      return;
   };
   let metrics = manager.metrics();
   let redefined = message.get("schema");
   if redefined.is_none() && message.get("flush").and_then(|value| value.as_bool()) == Some(true) {
      metrics
         .bus_messages_received
         .fetch_add(1, Ordering::Relaxed);
      apply_flush(manager, prefix);
      return;
   }
   let named = redefined.or_else(|| message.get("inv"));
   let Some(tables) = named.and_then(|value| value.as_array()) else {
      return;
   };
   let tables: Vec<String> = tables
      .iter()
      .filter_map(|value| value.as_str().map(str::to_string))
      .collect();
   if tables.is_empty() {
      return;
   }
   metrics
      .bus_messages_received
      .fetch_add(1, Ordering::Relaxed);
   // First, so that nothing is cached against the old definitions after.
   if redefined.is_some() {
      manager.mark_catalog_stale();
   }
   manager.invalidate_tables(&tables);
}
