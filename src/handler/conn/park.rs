use super::*;
use crate::pubsub::Completion;
use crate::storage::blocking::Waiter;
use crate::utils::resp;
use smallvec::SmallVec;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static NEXT_UID: AtomicU64 = AtomicU64::new(1);

/// Process-unique connection id: tokens are recycled, uids never are, so
/// a late completion can't reach the wrong client.
pub(crate) fn next_uid() -> u64 {
   NEXT_UID.fetch_add(1, Ordering::Relaxed)
}

pub enum Parked {
   /// Waiting for an off-worker job's reply.
   Job,
   /// Blocking command waiting on keys.
   Blocking(Box<Blocked>),
}

pub struct Blocked {
   pub op: Box<dyn BlockingOp>,
   pub keys: Box<[String]>,
   pub deadline: Option<Instant>,
}

pub enum Attempt {
   Served,
   Wait,
}

/// A blocking command, re-run on every signal until it serves or times out.
pub trait BlockingOp: Send {
   fn attempt(&mut self, store: &Arc<Store>, out: &mut Vec<u8>) -> Attempt;
   /// Keys whose writes can satisfy this command.
   fn keys(&self) -> Vec<String>;
   fn timeout_reply(&self, out: &mut Vec<u8>);
}

thread_local! {
    /// Per-worker deadlines of blocked connections: (deadline, token, uid).
    static TIMERS: RefCell<BTreeSet<(Instant, usize, u64)>> =
        const { RefCell::new(BTreeSet::new()) };
}

#[cfg(test)]
fn pending_timers() -> usize {
   TIMERS.with(|t| t.borrow().len())
}

/// Earliest pending deadline on this worker.
pub fn next_deadline() -> Option<Instant> {
   TIMERS.with(|t| t.borrow().first().map(|(d, ..)| *d))
}

/// Pop every expired deadline into `out`. Fast check avoids clock_gettime when
/// no timers exist or earliest has not fired.
pub fn take_expired_into(out: &mut Vec<(usize, u64)>) {
   TIMERS.with(|t| {
      let mut t = t.borrow_mut();
      let Some((d, ..)) = t.first() else {
         return;
      };
      let now = Instant::now();
      if *d > now {
         return;
      }
      while let Some((d, token, uid)) = t.first().copied() {
         if d > now {
            break;
         }
         t.pop_first();
         out.push((token, uid));
      }
   });
}

/// Sends an error reply if a job is dropped without completing (panic
/// inside the job), so its connection can never stay parked forever.
struct ReplyGuard {
   notifier: Arc<WorkerNotifier>,
   token: usize,
   uid: u64,
   done: bool,
}

impl ReplyGuard {
   fn send(mut self, bytes: Vec<u8>) {
      self.done = true;
      self.notifier.complete(Completion::Reply {
         token: self.token,
         uid: self.uid,
         bytes,
      });
   }
}

impl Drop for ReplyGuard {
   fn drop(&mut self) {
      if !self.done {
         self.notifier.complete(Completion::Reply {
            token: self.token,
            uid: self.uid,
            bytes: b"-ERR internal error while executing command\r\n".to_vec(),
         });
      }
   }
}

impl<'a> Conn<'a> {
   #[inline]
   pub fn is_parked(&self) -> bool {
      self.park.is_some()
   }

   /// Run `job` on the vector pool and park until its reply arrives. The
   /// job writes RESP into the buffer it is given.
   pub(crate) fn submit(&mut self, job: impl FnOnce(&mut Vec<u8>) + Send + 'static) {
      let guard = self.park_for_job();
      let store = Arc::clone(self.store);
      fyro_vector::pool::global().spawn(move || {
         let _isolation = store.command_guard(usize::MAX);
         let mut out = Vec::with_capacity(256);
         job(&mut out);
         guard.send(out);
      });
   }

   fn park_for_job(&mut self) -> ReplyGuard {
      self.park = Some(Parked::Job);
      ReplyGuard {
         notifier: Arc::clone(self.notifier),
         token: self.token,
         uid: self.uid,
         done: false,
      }
   }

   /// Like `submit` for a job that waits on the network. It holds no command
   /// guard, so it has to take one to touch the keyspace.
   pub(crate) fn submit_remote(&mut self, job: impl FnOnce(&mut Vec<u8>) + Send + 'static) {
      let guard = self.park_for_job();
      crate::handler::blocking_pool::spawn(move || {
         let mut out = Vec::with_capacity(256);
         job(&mut out);
         guard.send(out);
      });
   }

   /// Try a blocking command now; park the connection if it must wait.
   pub(crate) fn start_blocking(&mut self, mut op: Box<dyn BlockingOp>, timeout: Option<Duration>) {
      let store = self.store;
      if let Attempt::Served = op.attempt(store, &mut self.parser.wbuf) {
         return;
      }
      let keys = op.keys();
      let waiter = Waiter {
         wake: Arc::clone(self.notifier) as _,
         token: self.token,
         uid: self.uid,
      };
      store.blocking.register(&keys, &waiter);
      // Register-then-retry: a write that landed between the first
      // attempt and the registration would otherwise be missed.
      if let Attempt::Served = op.attempt(store, &mut self.parser.wbuf) {
         store.blocking.unregister(&keys, self.uid);
         return;
      }
      let deadline = timeout.and_then(|t| Instant::now().checked_add(t));
      if let Some(d) = deadline {
         TIMERS.with(|t| t.borrow_mut().insert((d, self.token, self.uid)));
      }
      self.park = Some(Parked::Blocking(Box::new(Blocked {
         op,
         keys: keys.into_boxed_slice(),
         deadline,
      })));
   }

   /// Returns false when the connection should close.
   pub fn on_completion(&mut self, c: Completion) -> bool {
      match c {
         Completion::Reply { uid, bytes, .. } => {
            if uid != self.uid || !matches!(self.park, Some(Parked::Job)) {
               return true;
            }
            self.parser.wbuf.extend_from_slice(&bytes);
            self.park = None;
            self.process_buffered()
         }
         Completion::Retry { uid, .. } => {
            if uid != self.uid {
               return true;
            }
            let store = self.store;
            let served = {
               let _guard = store.command_guard(self.worker);
               let _multi_key = store.multi_key_guard(self.worker);
               match &mut self.park {
                  // Elsewhere in a moment: the client has to ask there.
                  Some(Parked::Blocking(b))
                     if store.any_moving(b.keys.iter().map(|key| key.as_bytes())) =>
                  {
                     self
                        .parser
                        .wbuf
                        .extend_from_slice(b"-TRYAGAIN The key is being moved to another node\r\n");
                     true
                  }
                  Some(Parked::Blocking(b)) => {
                     matches!(b.op.attempt(store, &mut self.parser.wbuf), Attempt::Served)
                  }
                  _ => return true,
               }
            };
            if !served {
               return true;
            }
            self.unblock();
            self.process_buffered()
         }
      }
   }

   /// Returns false when the connection should close.
   pub fn on_timeout(&mut self, uid: u64, now: Instant) -> bool {
      if uid != self.uid {
         return true;
      }
      let expired = matches!(
          &self.park,
          Some(Parked::Blocking(b)) if b.deadline.is_some_and(|d| d <= now)
      );
      if !expired {
         return true;
      }
      if let Some(Parked::Blocking(b)) = &self.park {
         b.op.timeout_reply(&mut self.parser.wbuf);
      }
      self.unblock();
      self.process_buffered()
   }

   /// Leave the blocking state and drop this connection's key waiters.
   pub(super) fn unblock(&mut self) {
      if let Some(Parked::Blocking(b)) = self.park.take() {
         if let Some(d) = b.deadline {
            TIMERS.with(|t| t.borrow_mut().remove(&(d, self.token, self.uid)));
         }
         self.store.blocking.unregister(&b.keys, self.uid);
      }
   }
}

/// Parse a Redis blocking timeout (seconds, may be fractional; 0 = forever).
pub(crate) fn parse_timeout(s: &str) -> Result<Option<Duration>, &'static str> {
   let secs: f64 = s
      .parse()
      .map_err(|_| "ERR timeout is not a float or out of range")?;
   if !secs.is_finite() {
      return Err("ERR timeout is not a float or out of range");
   }
   if secs < 0.0 {
      return Err("ERR timeout is negative");
   }
   if secs > (i64::MAX / 1000) as f64 {
      return Err("ERR timeout is out of range");
   }
   Ok((secs > 0.0).then(|| Duration::from_secs_f64(secs)))
}

/// Pops one element from the first non-empty list.
fn pop_any<K: AsRef<str>>(store: &Store, keys: &[K], right: bool, out: &mut Vec<u8>) -> Attempt {
   let at = out.len();
   for key in keys {
      let key = key.as_ref();
      resp::write_array_header(out, 2);
      resp::write_bulk(out, key);
      match store.pop_one_to_buf(key, right, out) {
         Ok(true) => {
            if store.has_replication() {
               store.record_current_value(key);
            }
            return Attempt::Served;
         }
         Ok(false) => out.truncate(at),
         Err(_) => {
            out.truncate(at);
            resp::write_wrong_type(out);
            return Attempt::Served;
         }
      }
   }
   Attempt::Wait
}

struct Pop {
   keys: Vec<String>,
   right: bool,
}

impl BlockingOp for Pop {
   fn attempt(&mut self, store: &Arc<Store>, out: &mut Vec<u8>) -> Attempt {
      pop_any(store, &self.keys, self.right, out)
   }
   fn keys(&self) -> Vec<String> {
      self.keys.clone()
   }
   fn timeout_reply(&self, out: &mut Vec<u8>) {
      out.extend_from_slice(b"*-1\r\n");
   }
}

struct Move {
   src: String,
   dst: String,
   left_src: bool,
   left_dst: bool,
}

impl BlockingOp for Move {
   fn attempt(&mut self, store: &Arc<Store>, out: &mut Vec<u8>) -> Attempt {
      match store.lmove(&self.src, &self.dst, self.left_src, self.left_dst) {
         Ok(Some(v)) => {
            if store.has_replication() {
               store.record_current_value(&self.src);
               store.record_current_value(&self.dst);
            }
            resp::write_bulk(out, &v);
            Attempt::Served
         }
         Ok(None) => Attempt::Wait,
         Err(e) => {
            resp::write_store_err(out, e);
            Attempt::Served
         }
      }
   }
   fn keys(&self) -> Vec<String> {
      vec![self.src.clone()]
   }
   fn timeout_reply(&self, out: &mut Vec<u8>) {
      out.extend_from_slice(b"$-1\r\n");
   }
}

/// `BLMOVEM`: serves as soon as the source holds at least one element,
/// moving up to `count` of them.
struct MoveMany {
   spec: crate::commands::batch::MoveSpec,
}

impl BlockingOp for MoveMany {
   fn attempt(&mut self, store: &Arc<Store>, out: &mut Vec<u8>) -> Attempt {
      let s = &self.spec;
      match store.lmovem(&s.src, &s.dst, s.left_src, s.left_dst, s.count) {
         Ok(moved) if moved.is_empty() => Attempt::Wait,
         Ok(moved) => {
            if store.has_replication() {
               store.record_current_value(&s.src);
               store.record_current_value(&s.dst);
            }
            crate::commands::batch::write_moved(out, &moved);
            Attempt::Served
         }
         Err(e) => {
            resp::write_store_err(out, e);
            Attempt::Served
         }
      }
   }
   fn keys(&self) -> Vec<String> {
      vec![self.spec.src.clone()]
   }
   fn timeout_reply(&self, out: &mut Vec<u8>) {
      out.extend_from_slice(b"$-1\r\n");
   }
}

/// Pops the lowest or highest member of the first non-empty sorted set.
fn zpop_any<K: AsRef<str>>(store: &Store, keys: &[K], max: bool, out: &mut Vec<u8>) -> Attempt {
   for key in keys {
      let key = key.as_ref();
      let popped = if max {
         store.zpopmax(key, 1)
      } else {
         store.zpopmin(key, 1)
      };
      match popped {
         Ok(items) => {
            let Some((member, score)) = items.first() else {
               continue;
            };
            if store.has_replication() {
               store.record_current_value(key);
            }
            resp::write_array_header(out, 3);
            resp::write_bulk(out, key);
            resp::write_bulk(out, member);
            resp::write_float(out, *score);
         }
         Err(_) => resp::write_wrong_type(out),
      }
      return Attempt::Served;
   }
   Attempt::Wait
}

struct ZPop {
   keys: Vec<String>,
   max: bool,
}

impl BlockingOp for ZPop {
   fn attempt(&mut self, store: &Arc<Store>, out: &mut Vec<u8>) -> Attempt {
      zpop_any(store, &self.keys, self.max, out)
   }
   fn keys(&self) -> Vec<String> {
      self.keys.clone()
   }
   fn timeout_reply(&self, out: &mut Vec<u8>) {
      out.extend_from_slice(b"*-1\r\n");
   }
}

struct XRead {
   req: crate::commands::stream::XReadReq,
}

impl BlockingOp for XRead {
   fn attempt(&mut self, store: &Arc<Store>, out: &mut Vec<u8>) -> Attempt {
      if !self.req.serve(store, out, false) {
         return Attempt::Wait;
      }
      if self.req.group.is_some() && store.has_replication() {
         for k in &self.req.keys {
            store.record_current_value(k);
         }
      }
      Attempt::Served
   }
   fn keys(&self) -> Vec<String> {
      self.req.keys.clone()
   }
   fn timeout_reply(&self, out: &mut Vec<u8>) {
      out.extend_from_slice(b"*-1\r\n");
   }
}

pub(super) fn is_blocking_stream_read(cmd: &[u8], raw: &[(*const u8, usize)]) -> bool {
   if !(cmd.eq_ignore_ascii_case(b"XREAD") || cmd.eq_ignore_ascii_case(b"XREADGROUP")) {
      return false;
   }
   for &p in &raw[1..] {
      let a = unsafe { part_bytes(p) };
      if a.eq_ignore_ascii_case(b"STREAMS") {
         return false;
      }
      if a.eq_ignore_ascii_case(b"BLOCK") {
         return true;
      }
   }
   false
}

pub(super) fn dispatch_stream_read(conn: &mut Conn<'_>, raw: &[(*const u8, usize)]) {
   let mut args: Vec<&str> = Vec::with_capacity(raw.len());
   let mut keys = None;
   for (i, &p) in raw.iter().enumerate() {
      match std::str::from_utf8(unsafe { part_bytes(p) }) {
         Ok(s) => args.push(s),
         Err(_) if keys.get_or_insert_with(|| fast_path::key_positions(raw))[i] => {
            args.push(part_key(p));
         }
         Err(_) => return resp::write_err(&mut conn.parser.wbuf, "invalid UTF-8 in request"),
      }
   }
   let grouped = args[0].eq_ignore_ascii_case("XREADGROUP");
   let mut req = match crate::commands::stream::parse_xread(&args, grouped) {
      Ok(r) => r,
      Err(e) => return resp::write_store_err(&mut conn.parser.wbuf, &e),
   };
   req.resolve_dollar(conn.store);
   let timeout = req.block.filter(|ms| *ms > 0).map(Duration::from_millis);
   let history = grouped && req.ids.iter().any(|id| id != ">");
   if history {
      req.serve(conn.store, &mut conn.parser.wbuf, true);
      if conn.store.has_replication() {
         for k in &req.keys {
            conn.store.record_current_value(k);
         }
      }
      return;
   }
   conn.start_blocking(Box::new(XRead { req }), timeout);
}

/// Commands this module blocks for; everything else dispatches normally.
pub(super) fn is_blocking_cmd(cmd: &[u8]) -> bool {
   matches!(cmd.len(), 5 | 6 | 7 | 8 | 10)
      && (cmd.eq_ignore_ascii_case(b"BLPOP")
         || cmd.eq_ignore_ascii_case(b"BRPOP")
         || cmd.eq_ignore_ascii_case(b"BLMOVE")
         || cmd.eq_ignore_ascii_case(b"BLMOVEM")
         || cmd.eq_ignore_ascii_case(b"BZPOPMIN")
         || cmd.eq_ignore_ascii_case(b"BZPOPMAX")
         || cmd.eq_ignore_ascii_case(b"BRPOPLPUSH"))
}

/// Parse and start one blocking list/zset command from raw parts.
pub(super) fn dispatch_blocking(conn: &mut Conn<'_>, raw: &[(*const u8, usize)]) {
   let mut args: SmallVec<[&str; 8]> = SmallVec::with_capacity(raw.len());
   let mut keys = None;
   for (i, &p) in raw.iter().enumerate() {
      match std::str::from_utf8(unsafe { part_bytes(p) }) {
         Ok(s) => args.push(s),
         Err(_) if keys.get_or_insert_with(|| fast_path::key_positions(raw))[i] => {
            args.push(part_key(p));
         }
         Err(_) => return resp::write_err(&mut conn.parser.wbuf, "invalid UTF-8 in request"),
      }
   }
   let is = |name: &str| args[0].eq_ignore_ascii_case(name);
   let store = conn.store;
   let out = &mut conn.parser.wbuf;
   let count = args.len();
   let arity_ok = if is("BLMOVE") {
      count == 6
   } else if is("BLMOVEM") {
      count == 7
   } else if is("BRPOPLPUSH") {
      count == 4
   } else {
      count >= 3
   };
   if !arity_ok {
      return resp::write_wrong_args(out, &args[0].to_ascii_lowercase());
   }
   let timeout = match parse_timeout(args[count - 1]) {
      Ok(t) => t,
      Err(e) => return resp::write_store_err(out, e),
   };
   let keys = &args[1..count - 1];
   let owned = || keys.iter().map(|k| k.to_string()).collect();
   let op: Box<dyn BlockingOp> = if is("BLPOP") || is("BRPOP") {
      let right = is("BRPOP");
      if let Attempt::Served = pop_any(store, keys, right, out) {
         return;
      }
      Box::new(Pop {
         keys: owned(),
         right,
      })
   } else if is("BZPOPMIN") || is("BZPOPMAX") {
      let max = is("BZPOPMAX");
      if let Attempt::Served = zpop_any(store, keys, max, out) {
         return;
      }
      Box::new(ZPop { keys: owned(), max })
   } else if is("BLMOVEM") {
      match crate::commands::batch::parse_move(keys) {
         Ok(spec) => Box::new(MoveMany { spec }),
         Err(e) => return resp::write_store_err(out, e),
      }
   } else {
      let side = |s: &str| {
         if s.eq_ignore_ascii_case("LEFT") {
            Some(true)
         } else {
            s.eq_ignore_ascii_case("RIGHT").then_some(false)
         }
      };
      let ends = match is("BRPOPLPUSH") {
         true => (Some(false), Some(true)),
         false => (side(args[3]), side(args[4])),
      };
      let (Some(left_src), Some(left_dst)) = ends else {
         return resp::write_store_err(out, "ERR syntax error");
      };
      Box::new(Move {
         src: args[1].to_string(),
         dst: args[2].to_string(),
         left_src,
         left_dst,
      })
   };
   conn.start_blocking(op, timeout);
}

#[cfg(test)]
mod tests {
   use super::parse_timeout;
   use std::time::Duration;

   #[test]
   fn timeouts_follow_redis_rules() {
      assert_eq!(parse_timeout("0"), Ok(None));
      assert_eq!(parse_timeout("0.25"), Ok(Some(Duration::from_millis(250))));
      assert_eq!(parse_timeout("2"), Ok(Some(Duration::from_secs(2))));
      assert_eq!(parse_timeout("-1"), Err("ERR timeout is negative"));
      assert!(parse_timeout("abc").is_err());
      assert!(parse_timeout("inf").is_err());
      for huge in ["1e16", "9223372036854775807", "1e19", "1e308"] {
         assert_eq!(parse_timeout(huge), Err("ERR timeout is out of range"));
      }
   }
}

#[cfg(test)]
mod timer_tests {
   use super::*;
   use crate::pubsub::{PubSub, WorkerNotifier};
   use crate::storage::store::Store;

   fn parked_conn<'a>(
      store: &'a Arc<Store>,
      pubsub: &'a PubSub,
      notifier: &'a Arc<WorkerNotifier>,
      key: &str,
   ) -> Conn<'a> {
      let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
      let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
      let (_peer, _) = listener.accept().unwrap();
      client.set_nonblocking(true).unwrap();
      let mut conn = Conn::new(
         Stream::Tcp(mio::net::TcpStream::from_std(client)),
         store,
         pubsub,
         1,
         notifier,
         None,
         0,
      );
      let wire = format!(
         "*3\r\n$5\r\nBLPOP\r\n${}\r\n{key}\r\n$4\r\n3600\r\n",
         key.len()
      );
      conn.parser.filled = wire.len();
      conn.parser.rbuf = wire.into_bytes();
      assert!(conn.process_buffered());
      assert!(conn.is_parked());
      conn
   }

   fn notifier() -> (mio::Poll, Arc<WorkerNotifier>) {
      let poll = mio::Poll::new().unwrap();
      let waker = Arc::new(mio::Waker::new(poll.registry(), mio::Token(1)).unwrap());
      (poll, WorkerNotifier::new(waker, 0))
   }

   #[test]
   fn served_and_disconnected_clients_leave_no_timer() {
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      let pubsub = PubSub::new();
      let (_poll, notifier) = notifier();
      let base = pending_timers();
      for round in 0..50 {
         let key = format!("q{round}");
         let mut served = parked_conn(&store, &pubsub, &notifier, &key);
         assert_eq!(pending_timers(), base + 1);
         store.lpush(&key, &["v"]).unwrap();
         let uid = served.uid;
         assert!(served.on_completion(Completion::Retry { token: 1, uid }));
         assert!(!served.is_parked());
         assert_eq!(pending_timers(), base, "served client left its timer");
         let gone = parked_conn(&store, &pubsub, &notifier, &format!("g{round}"));
         assert_eq!(pending_timers(), base + 1);
         drop(gone);
         assert_eq!(pending_timers(), base, "disconnected client left its timer");
      }
   }
}
