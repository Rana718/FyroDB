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
   /// Whether it is about keys, which another node may own by now.
   fn is_routed(&self) -> bool {
      true
   }
   /// Whether serving it changes a key.
   fn writes(&self) -> bool {
      true
   }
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
            self.resume_replies();
            self.parser.wbuf.extend_from_slice(&bytes);
            self.park = None;
            self.finish_replies()
         }
         Completion::Retry { uid, .. } => {
            if uid != self.uid {
               return true;
            }
            if !matches!(self.park, Some(Parked::Blocking(_))) {
               return true;
            }
            let Some(Parked::Blocking(mut blocked)) = self.park.take() else {
               return true;
            };
            let store = self.store;
            self.resume_replies();
            let served = {
               let _guard = store.command_guard(self.worker);
               let _multi_key = store.multi_key_guard(self.worker);
               let clustered = store.cluster.enabled && blocked.op.is_routed();
               let _ticket = clustered.then(|| store.begin_write(self.worker));
               let writes = blocked.op.writes();
               (clustered && !fast_path::admits_blocked(self, &blocked.keys, writes))
                  || matches!(
                     blocked.op.attempt(store, &mut self.parser.wbuf),
                     Attempt::Served
                  )
            };
            self.park = Some(Parked::Blocking(blocked));
            if !served {
               self.reply_from = usize::MAX;
               return true;
            }
            self.unblock();
            self.finish_replies()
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
      self.resume_replies();
      if let Some(Parked::Blocking(b)) = &self.park {
         b.op.timeout_reply(&mut self.parser.wbuf);
      }
      self.unblock();
      self.finish_replies()
   }

   /// The reply of a parked command comes next.
   fn resume_replies(&mut self) {
      if self.resp3 {
         self.reply_from = self.parser.wbuf.len();
      }
   }

   fn finish_replies(&mut self) -> bool {
      if self.resp3 {
         self.settle_resp3();
      }
      self.run_buffered::<false>()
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

/// What clients in `WAIT` wait on; any client may use a key of that name.
pub(crate) const WAIT_KEY: &str = "\0wait";

/// `WAIT`: serves once `needed` replicas have everything up to `offset`.
struct Replicated {
   store: Arc<Store>,
   /// The `log_term` that `offset` belongs to.
   term: u64,
   offset: u64,
   needed: usize,
}

impl BlockingOp for Replicated {
   fn attempt(&mut self, store: &Arc<Store>, out: &mut Vec<u8>) -> Attempt {
      if store.log_term() != self.term || !store.is_primary() {
         // Another node has the say now, and may not have these writes.
         out.extend_from_slice(
            b"-UNBLOCKED force unblock from blocking operation, instance state changed\r\n",
         );
         return Attempt::Served;
      }
      let replicas = store.replicas_with(self.offset);
      if replicas < self.needed {
         return Attempt::Wait;
      }
      resp::write_integer(out, replicas as i64);
      Attempt::Served
   }
   fn keys(&self) -> Vec<String> {
      vec![WAIT_KEY.to_owned()]
   }
   fn is_routed(&self) -> bool {
      false
   }
   fn timeout_reply(&self, out: &mut Vec<u8>) {
      resp::write_integer(out, self.store.replicas_with(self.offset) as i64);
   }
}

/// `WAIT numreplicas timeout`: how many replicas have all writes made so far.
pub(super) fn dispatch_wait(conn: &mut Conn<'_>, raw: &[(*const u8, usize)]) {
   let store = conn.store;
   let out = &mut conn.parser.wbuf;
   let &[_, needed, timeout] = raw else {
      return resp::write_wrong_args(out, "wait");
   };
   let Ok(needed) = part_key(needed).parse::<i64>() else {
      return resp::write_err(out, "value is not an integer or out of range");
   };
   let Ok(timeout) = part_key(timeout).parse::<i64>() else {
      return resp::write_err(out, "timeout is not an integer or out of range");
   };
   if timeout < 0 {
      return resp::write_err(out, "timeout is negative");
   }
   if store.cluster.enabled {
      conn.refresh_topology();
      if !conn.local_primary {
         let out = &mut conn.parser.wbuf;
         return resp::write_err(out, "WAIT cannot be used with replica instances.");
      }
   }
   let term = store.log_term();
   let Some(offset) = store.last_write_offset() else {
      // No replica can come: waiting for one would only take time.
      return resp::write_integer(&mut conn.parser.wbuf, 0);
   };
   let op = Replicated {
      store: Arc::clone(store),
      term,
      offset,
      needed: usize::try_from(needed).unwrap_or(0),
   };
   store.hurry_replicas();
   let timeout = (timeout != 0).then(|| Duration::from_millis(timeout as u64));
   conn.start_blocking(Box::new(op), timeout);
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
   req: crate::commands::stream::XReadReq<String>,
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
   fn writes(&self) -> bool {
      self.req.group.is_some()
   }
   fn keys(&self) -> Vec<String> {
      self.req.keys.to_vec()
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
   let args: SmallVec<[&str; 16]> = raw.iter().map(|&part| part_key(part)).collect();
   use crate::commands::stream::ReadFrom;
   let grouped = args[0].eq_ignore_ascii_case("XREADGROUP");
   let mut req = match crate::commands::stream::parse_xread(&args, grouped) {
      Ok(r) => r,
      Err(e) => return resp::write_store_err(&mut conn.parser.wbuf, &e),
   };
   req.resolve_dollar(conn.store);
   let timeout = req.block.filter(|ms| *ms > 0).map(Duration::from_millis);
   let history = grouped && req.from.iter().any(|from| *from != ReadFrom::New);
   if history {
      req.serve(conn.store, &mut conn.parser.wbuf, true);
      if conn.store.has_replication() {
         for k in &req.keys {
            conn.store.record_current_value(k);
         }
      }
      return;
   }
   conn.start_blocking(
      Box::new(XRead {
         req: req.into_owned(),
      }),
      timeout,
   );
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
   let args: SmallVec<[&str; 8]> = raw.iter().map(|&part| part_key(part)).collect();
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
