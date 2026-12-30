use mio::net::TcpListener;
#[cfg(feature = "unix-sockets")]
use mio::net::UnixListener;
use mio::{Events, Interest, Poll, Token, Waker};
use socket2::{Domain, Protocol, Socket, Type};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::handler::Conn;
use crate::handler::conn::ConnMode;
use crate::handler::net::{Arrival, Listener, Stream};
use crate::pubsub::{PubSub, WorkerNotifier};
use crate::storage::store::Store;
use crate::storage::value::tick_clock;
use crate::utils::resp3::append_messages;

const LISTENER_TOKEN: Token = Token(0);
const WAKER_TOKEN: Token = Token(usize::MAX);
const TIMER_TOKEN: Token = Token(usize::MAX - 1);

static MAX_CLIENTS: AtomicUsize = AtomicUsize::new(10_000);
static SHUTDOWN: AtomicBool = AtomicBool::new(false);

const SLOW_SUB_MSG_CAP: usize = 262_144;

pub fn set_max_clients(n: usize) {
   MAX_CLIENTS.store(n, Ordering::Relaxed);
}

pub fn initiate_shutdown() {
   SHUTDOWN.store(true, Ordering::Release);
}

/// Stops the workers of `store`, so that no command is confirmed after this. False if one
/// still runs after `limit`.
pub fn stop_workers(store: &Store, limit: std::time::Duration) -> bool {
   initiate_shutdown();
   store.seats.wait_until_empty(limit)
}

/// Wakes an idle worker once. A timeout for the poll instead would set and cancel a kernel
/// timer at every wait of a busy one.
struct IdleTimer(#[cfg(target_os = "linux")] std::os::fd::OwnedFd);

#[cfg(target_os = "linux")]
impl IdleTimer {
   fn new(registry: &mio::Registry) -> Option<Self> {
      use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
      let flags = libc::TFD_NONBLOCK | libc::TFD_CLOEXEC;
      let fd = unsafe { libc::timerfd_create(libc::CLOCK_MONOTONIC, flags) };
      if fd < 0 {
         return None;
      }
      // SAFETY: the descriptor is new and nothing else owns it.
      let fd = unsafe { OwnedFd::from_raw_fd(fd) };
      registry
         .register(
            &mut mio::unix::SourceFd(&fd.as_raw_fd()),
            TIMER_TOKEN,
            Interest::READABLE,
         )
         .ok()?;
      Some(Self(fd))
   }

   /// Fires after `ms`, at least one, and no longer at an earlier time set.
   fn set(&self, ms: u64) {
      use std::os::fd::AsRawFd;
      let ms = ms.max(1);
      let mut time: libc::itimerspec = unsafe { std::mem::zeroed() };
      time.it_value.tv_sec = (ms / 1000) as _;
      time.it_value.tv_nsec = (ms % 1000 * 1_000_000) as _;
      unsafe { libc::timerfd_settime(self.0.as_raw_fd(), 0, &time, std::ptr::null_mut()) };
   }
}

#[cfg(not(target_os = "linux"))]
impl IdleTimer {
   fn new(_registry: &mio::Registry) -> Option<Self> {
      None
   }

   fn set(&self, _ms: u64) {}
}

/// Notes a connection that stopped before it was through with its commands.
fn take_turn_later(conns: &[Option<Conn<'_>>], unread: &mut Vec<usize>, id: usize) {
   let waits = conns[id].as_ref().is_some_and(|conn| conn.read_again);
   if waits && !unread.contains(&id) {
      unread.push(id);
   }
}

pub fn run_worker(
   store: &Arc<Store>,
   pubsub: &PubSub,
   port: u16,
   bind: &str,
   auth: Option<&str>,
   worker_index: usize,
) {
   #[cfg(feature = "io-uring")]
   if let Some(ring) = crate::handler::uring::SendRing::from_env() {
      if worker_index == 0 {
         eprintln!("fyrodb: io_uring sends enabled on worker 0");
      }
      return worker_loop::<true>(store, pubsub, port, bind, auth, worker_index, Some(ring));
   }
   worker_loop::<false>(
      store,
      pubsub,
      port,
      bind,
      auth,
      worker_index,
      #[cfg(feature = "io-uring")]
      None,
   );
}

fn worker_loop<const BATCH_SEND: bool>(
   store: &Arc<Store>,
   pubsub: &PubSub,
   port: u16,
   bind: &str,
   auth: Option<&str>,
   worker_index: usize,
   #[cfg(feature = "io-uring")] mut send_ring: Option<crate::handler::uring::SendRing>,
) {
   // One map-admission writer stripe per worker; see customhash::access.
   customhash::bind_thread_stripe(worker_index);
   crate::storage::persistence::aof::commit_with_replies();
   Store::defer_bulky_records(true);
   let mut listener = make_listener(port, bind);

   let mut poll = Poll::new().unwrap();
   let mut events = Events::with_capacity(256);

   poll
      .registry()
      .register(&mut listener, LISTENER_TOKEN, Interest::READABLE)
      .unwrap();

   let waker = Arc::new(Waker::new(poll.registry(), WAKER_TOKEN).unwrap());
   let seat = store.seats.join(Arc::clone(&waker));
   let mut arrivals: Vec<Arrival> = Vec::new();
   let notifier = WorkerNotifier::new(waker, worker_index);

   let mut conns: Vec<Option<Conn>> = Vec::new();
   let mut next_token: usize = 1;
   let mut free: Vec<usize> = Vec::new();
   let mut dirty: Vec<usize> = Vec::with_capacity(32);
   let mut sub_dirty: Vec<usize> = Vec::with_capacity(16);
   // Connections whose last read stopped at its budget, and those of the pass before.
   let mut unread: Vec<usize> = Vec::new();
   let mut resuming: Vec<usize> = Vec::new();
   let mut fanout_scratch: Vec<crate::pubsub::FanEntry> = Vec::new();
   let mut fanout_seen: Vec<u32> = Vec::new();
   let mut fanout_gen: u32 = 0;
   let mut completions: Vec<crate::pubsub::Completion> = Vec::new();
   let mut expired: Vec<(usize, u64)> = Vec::new();
   let mut buf_pool: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(8);
   let busy_window = std::env::var("FYRODB_BUSY_POLL_US")
      .ok()
      .and_then(|v| v.parse::<u64>().ok())
      .filter(|&us| us > 0)
      .map(std::time::Duration::from_micros);
   let mut last_active = std::time::Instant::now();
   // After IDLE_COLLECT with no events, return freed heap pages to the OS; busy workers skip this.
   const IDLE_COLLECT_MS: u64 = 1_000;
   // Millisecond deadline (process clock), pushed back on every busy pass.
   let mut collect_due_ms: Option<u64> = None;
   let idle_timer = IdleTimer::new(poll.registry());
   // Connections wait to be accepted; kept set while accepting fails.
   let mut accept_due = false;
   #[cfg(feature = "io-uring")]
   let mut sent: Vec<(u64, i32)> = Vec::new();

   loop {
      if SHUTDOWN.load(Ordering::Acquire) {
         store.settle_records();
         for conn in conns.iter_mut().flatten() {
            let _ = conn.do_write();
         }
         #[cfg(feature = "unix-sockets")]
         #[allow(clippy::collapsible_if)]
         if worker_index == 0 {
            if let Some(path) = parse_unix_path(bind) {
               let _ = std::fs::remove_file(path);
            }
         }
         store.seats.leave(&seat);
         return;
      }

      let mut timeout = if let Some(window) = busy_window
         && last_active.elapsed() < window
      {
         Some(std::time::Duration::ZERO)
      } else {
         let mut timeout = (!sub_dirty.is_empty()).then_some(std::time::Duration::from_micros(50));
         if let Some(deadline) = crate::handler::conn::park::next_deadline() {
            let until = deadline.saturating_duration_since(std::time::Instant::now());
            timeout = Some(timeout.map_or(until, |t| t.min(until)));
         }
         timeout
      };

      if !unread.is_empty() || !notifier.fanout.is_empty() || !notifier.pending.is_empty() {
         timeout = Some(std::time::Duration::ZERO);
      }
      if idle_timer.is_none()
         && let Some(due) = collect_due_ms
      {
         let until = std::time::Duration::from_millis(
            due.saturating_sub(crate::storage::value::approx_now_ms()),
         );
         timeout = Some(timeout.map_or(until, |t| t.min(until)));
      }
      if accept_due {
         const RETRY_ACCEPT: std::time::Duration = std::time::Duration::from_millis(50);
         timeout = Some(timeout.map_or(RETRY_ACCEPT, |t| t.min(RETRY_ACCEPT)));
      }
      let poll_res = poll.poll(&mut events, timeout);

      match poll_res {
         Ok(_) => {}
         Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
         Err(_) => continue,
      }

      std::mem::swap(&mut unread, &mut resuming);
      tick_clock();
      let now_ms = crate::storage::value::approx_now_ms();
      let timer_fired = events.iter().any(|event| event.token() == TIMER_TOKEN);
      if events.iter().nth(timer_fired as usize).is_some() || !resuming.is_empty() {
         let due = collect_due_ms.replace(now_ms + IDLE_COLLECT_MS);
         if let Some(timer) = &idle_timer
            && (due.is_none() || timer_fired)
         {
            timer.set(IDLE_COLLECT_MS);
         }
      } else if collect_due_ms.is_some_and(|due| now_ms >= due) {
         collect_due_ms = None;
         buf_pool.clear();
         for conn in conns.iter_mut().flatten() {
            conn.parser.shrink_idle();
         }
         shrink_worker_arenas(
            &mut conns,
            &mut free,
            &mut next_token,
            &mut dirty,
            &mut sub_dirty,
            &mut fanout_scratch,
            &mut fanout_seen,
            &mut completions,
            &mut expired,
         );
         rust_zmalloc::purge();
      } else if let (true, Some(timer), Some(due)) = (timer_fired, &idle_timer, collect_due_ms) {
         timer.set((due - now_ms).min(IDLE_COLLECT_MS));
      }
      if busy_window.is_some() && !events.is_empty() {
         last_active = std::time::Instant::now();
      }

      let several = events.iter().nth(1).is_some();
      let mut read_to = 0;
      for (at, event) in events.iter().enumerate() {
         if at == read_to && several {
            read_to += READ_TOGETHER;
            read_together(
               store,
               &mut conns,
               events.iter().skip(at).take(READ_TOGETHER),
            );
         }
         match event.token() {
            LISTENER_TOKEN => accept_due = true,
            TIMER_TOKEN => {}

            WAKER_TOKEN => {
               arrivals.extend(std::iter::from_fn(|| seat.next_arrival()));
               if notifier.take_fanout_overflow() {
                  for id in 0..conns.len() {
                     if conns[id]
                        .as_ref()
                        .is_some_and(|conn| matches!(conn.mode, ConnMode::Subscribed { .. }))
                     {
                        close_conn(&mut conns, &mut poll, &mut free, &mut buf_pool, id);
                     }
                  }
               }
               notifier.drain_completions(&mut completions);
               for c in completions.drain(..) {
                  let token = match &c {
                     crate::pubsub::Completion::Reply { token, .. }
                     | crate::pubsub::Completion::Retry { token, .. } => *token,
                  };
                  let keep = match conns.get_mut(token).and_then(|s| s.as_mut()) {
                     Some(conn) => conn.on_completion(c),
                     None => continue,
                  };
                  if keep {
                     dirty.push(token);
                     take_turn_later(&conns, &mut unread, token);
                  } else {
                     close_conn(&mut conns, &mut poll, &mut free, &mut buf_pool, token);
                  }
               }
               fanout_gen = fanout_gen.wrapping_add(1);
               if fanout_gen == 0 {
                  fanout_seen.fill(0);
                  fanout_gen = 1;
               }
               fanout_seen.resize(conns.len(), 0);
               for &id in &sub_dirty {
                  if id < fanout_seen.len() {
                     fanout_seen[id] = fanout_gen;
                  }
               }
               let pre_drain = sub_dirty.len();
               notifier.drain_pending_into(&mut sub_dirty);
               {
                  let mut w = pre_drain;
                  for r in pre_drain..sub_dirty.len() {
                     let id = sub_dirty[r];
                     if id < fanout_seen.len() && fanout_seen[id] != fanout_gen {
                        fanout_seen[id] = fanout_gen;
                        sub_dirty[w] = id;
                        w += 1;
                     }
                  }
                  sub_dirty.truncate(w);
               }
               deliver_fanout(
                  &notifier,
                  &mut conns,
                  &mut sub_dirty,
                  &mut fanout_scratch,
                  &mut fanout_seen,
                  fanout_gen,
               );
            }

            token => {
               let id = token.0;
               if let Some(conn) = conns.get_mut(id).and_then(|s| s.as_mut()) {
                  // The last bytes may carry the close, which is not signalled again.
                  conn.peer_closed |= event.is_read_closed();
                  let keep = (!event.is_readable() || conn.do_read_with::<BATCH_SEND>())
                     && (!event.is_writable() || conn.do_write())
                     && conn.in_use();
                  if !keep {
                     close_conn(&mut conns, &mut poll, &mut free, &mut buf_pool, id);
                  } else {
                     if conn.read_again && !unread.contains(&id) {
                        unread.push(id);
                     }
                     if conn.has_pending_write() {
                        dirty.push(id);
                     } else if conn.writable_registered {
                        sync_write_interest(&mut conns, &mut poll, id);
                     }
                  }
               }
            }
         }
      }

      // One more turn for each connection that still had input after its last one.
      for id in resuming.drain(..) {
         let Some(conn) = conns.get_mut(id).and_then(|s| s.as_mut()) else {
            continue;
         };
         if !conn.read_again || unread.contains(&id) {
            continue;
         }
         if !conn.do_read_with::<BATCH_SEND>() || !conn.in_use() {
            close_conn(&mut conns, &mut poll, &mut free, &mut buf_pool, id);
            continue;
         }
         if conn.read_again {
            unread.push(id);
         }
         if conn.has_pending_write() || conn.writable_registered {
            dirty.push(id);
         }
      }

      if std::mem::take(&mut accept_due) {
         loop {
            match listener.accept() {
               Ok(stream) => {
                  arrivals.extend(store.seats.assign(&seat, stream));
               }
               Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
               // The client gave up, or a signal came: the queue may hold more.
               Err(ref e)
                  if matches!(
                     e.kind(),
                     std::io::ErrorKind::ConnectionAborted | std::io::ErrorKind::Interrupted
                  ) =>
               {
                  continue;
               }
               // Out of descriptors or memory; a full queue signals nothing more.
               Err(_) => {
                  accept_due = true;
                  break;
               }
            }
         }
      }

      for (mut stream, place) in arrivals.drain(..) {
         let current = store.connected_clients();
         let max = MAX_CLIENTS.load(Ordering::Relaxed);
         if current >= max {
            let _ =
               std::io::Write::write_all(&mut stream, b"-ERR max number of clients reached\r\n");
            drop(stream);
            continue;
         }

         match stream {
            Stream::Tcp(ref tcp) => {
               let sock_ref = socket2::SockRef::from(tcp);
               let _ = sock_ref.set_tcp_nodelay(true);
               if let Some(bytes) = socket_buffer_bytes() {
                  let _ = sock_ref.set_send_buffer_size(bytes);
                  let _ = sock_ref.set_recv_buffer_size(bytes);
               }
            }
            #[cfg(feature = "unix-sockets")]
            Stream::Unix(_) => {}
         }
         let id = alloc_slot(&mut free, &mut next_token, &mut conns);
         let registered = poll
            .registry()
            .register(&mut stream, Token(id), Interest::READABLE);
         if registered.is_err() {
            free.push(id);
            continue;
         }
         let mut conn = Conn::new(stream, store, pubsub, id, &notifier, auth, worker_index);
         if let Some((rbuf, wbuf)) = buf_pool.pop() {
            conn.parser.rbuf = rbuf;
            conn.parser.wbuf = wbuf;
         }
         conn.place = Some(place);
         conns[id] = Some(conn);
      }

      crate::handler::conn::park::take_expired_into(&mut expired);
      if !expired.is_empty() {
         let now = std::time::Instant::now();
         for (token, uid) in expired.drain(..) {
            let keep = match conns.get_mut(token).and_then(|s| s.as_mut()) {
               Some(conn) => conn.on_timeout(uid, now),
               None => continue,
            };
            if keep {
               dirty.push(token);
               take_turn_later(&conns, &mut unread, token);
            } else {
               close_conn(&mut conns, &mut poll, &mut free, &mut buf_pool, token);
            }
         }
      }

      store.settle_records();
      if crate::storage::persistence::aof::withholds_replies() {
         // Their clients must not take for saved what is not.
         for id in dirty.drain(..) {
            if conns.get(id).is_some_and(Option::is_some) {
               close_conn(&mut conns, &mut poll, &mut free, &mut buf_pool, id);
            }
         }
         crate::storage::persistence::aof::replies_dropped();
      }
      if dirty.len() == 2 {
         if dirty[0] == dirty[1] {
            dirty.pop();
         } else if dirty[0] > dirty[1] {
            dirty.swap(0, 1);
         }
      } else if dirty.len() > 2 {
         dirty.sort_unstable();
         dirty.dedup();
      }
      #[cfg(feature = "io-uring")]
      let used_ring = if BATCH_SEND && let Some(ring) = send_ring.as_mut() {
         sent.clear();
         sub_dirty.sort_unstable();
         sub_dirty.dedup();
         sub_dirty.retain(|&id| {
            if conns
               .get(id)
               .and_then(|c| c.as_ref())
               .is_some_and(is_slow_subscriber)
            {
               close_conn(&mut conns, &mut poll, &mut free, &mut buf_pool, id);
               false
            } else {
               true
            }
         });
         for id in dirty.iter().copied().chain(
            sub_dirty
               .iter()
               .copied()
               .filter(|id| dirty.binary_search(id).is_err()),
         ) {
            if let Some(Some(conn)) = conns.get_mut(id)
               && let Some((fd, ptr, len)) = conn.prepare_send()
            {
               // Each connection is submitted once; buffers stay untouched until all CQEs arrive.
               unsafe { ring.push(fd, ptr, len, id as u64, &mut sent) };
            }
         }
         ring.complete(&mut sent);
         for &(id, res) in &sent {
            let id = id as usize;
            let keep = conns
               .get_mut(id)
               .and_then(|s| s.as_mut())
               .is_some_and(|conn| conn.finish_send(res) && conn.in_use());
            if !keep {
               close_conn(&mut conns, &mut poll, &mut free, &mut buf_pool, id);
            } else {
               sync_write_interest(&mut conns, &mut poll, id);
            }
         }
         dirty.clear();
         sub_dirty.clear();
         true
      } else {
         false
      };
      #[cfg(not(feature = "io-uring"))]
      let used_ring = false;
      if !used_ring {
         for id in dirty.drain(..) {
            let close = match conns.get_mut(id).and_then(|s| s.as_mut()) {
               Some(conn) => !conn.do_write() || !conn.in_use(),
               None => continue,
            };
            if close {
               close_conn(&mut conns, &mut poll, &mut free, &mut buf_pool, id);
            } else {
               sync_write_interest(&mut conns, &mut poll, id);
            }
         }
      }

      flush_fanout(
         &notifier,
         &mut conns,
         &mut sub_dirty,
         &mut fanout_scratch,
         &mut fanout_seen,
         &mut fanout_gen,
      );

      let mut i = 0;
      while i < sub_dirty.len() {
         let id = sub_dirty[i];
         if let Some(Some(conn)) = conns.get_mut(id) {
            if is_slow_subscriber(conn) {
               close_conn(&mut conns, &mut poll, &mut free, &mut buf_pool, id);
               sub_dirty.swap_remove(i);
               continue;
            }
            if !conn.do_write() {
               close_conn(&mut conns, &mut poll, &mut free, &mut buf_pool, id);
               sub_dirty.swap_remove(i);
               continue;
            }
            if !conn.has_pending_write() {
               sync_write_interest(&mut conns, &mut poll, id);
               sub_dirty.swap_remove(i);
               continue;
            }
            sync_write_interest(&mut conns, &mut poll, id);
            i += 1;
         } else {
            sub_dirty.swap_remove(i);
         }
      }

      if free.len() > conns.len() / 2 && conns.len() > 64 {
         trim_conn_arena(&mut conns, &mut free, &mut next_token);
      }
   }
}

/// Connections that read before the first of them runs its commands.
const READ_TOGETHER: usize = customhash::PREFETCH_BATCH;

/// Reads from the connections that are ready and loads the first key of each, so that
/// one waits for memory while the others' keys are on their way too.
fn read_together<'e>(
   store: &Store,
   conns: &mut [Option<Conn<'_>>],
   events: impl Iterator<Item = &'e mio::event::Event> + Clone,
) {
   let ready = events
      .filter(|event| {
         event.is_readable() && !matches!(event.token(), LISTENER_TOKEN | WAKER_TOKEN | TIMER_TOKEN)
      })
      .map(|event| event.token().0);
   if ready.clone().nth(1).is_none() {
      return;
   }
   for id in ready.clone() {
      if let Some(Some(conn)) = conns.get_mut(id) {
         conn.read_early();
      }
   }
   let mut keys: [&[u8]; READ_TOGETHER] = [&[]; READ_TOGETHER];
   let mut n = 0;
   for id in ready {
      if let Some(Some(conn)) = conns.get(id)
         && let Some(key) = conn.next_key()
      {
         keys[n] = key;
         n += 1;
      }
   }
   let mut hashes = [0; READ_TOGETHER];
   store.data.prefetch_batch(&keys[..n], &mut hashes);
}

#[inline]
fn is_slow_subscriber(conn: &Conn) -> bool {
   if let ConnMode::Subscribed { ref slot, .. } = conn.mode {
      let (bytes, overflow) = slot.backlog_state();
      overflow
         || slot.limit_exceeded(conn.parser.wbuf.len().saturating_sub(conn.write_offset))
         || (bytes != 0 && slot.queue_len() > SLOW_SUB_MSG_CAP)
   } else {
      false
   }
}

#[inline]
fn flush_fanout(
   notifier: &Arc<crate::pubsub::WorkerNotifier>,
   conns: &mut [Option<Conn>],
   sub_dirty: &mut Vec<usize>,
   scratch: &mut Vec<crate::pubsub::FanEntry>,
   seen: &mut Vec<u32>,
   fgen: &mut u32,
) {
   if notifier.fanout.is_empty() {
      return;
   }
   *fgen = fgen.wrapping_add(1);
   if *fgen == 0 {
      seen.fill(0);
      *fgen = 1;
   }
   if conns.len() > seen.len() {
      seen.resize(conns.len(), 0);
   }
   for &id in sub_dirty.iter() {
      if id < seen.len() {
         seen[id] = *fgen;
      }
   }
   deliver_fanout(notifier, conns, sub_dirty, scratch, seen, *fgen);
}

/// Frames append straight to wbuf (memcpy); a connection past the batch
/// cap spills into its slot queue (backlog drain, shedding intact).
fn deliver_fanout(
   notifier: &WorkerNotifier,
   conns: &mut [Option<Conn>],
   sub_dirty: &mut Vec<usize>,
   scratch: &mut Vec<crate::pubsub::FanEntry>,
   seen: &mut [u32],
   fgen: u32,
) {
   scratch.clear();
   notifier.drain_fanout_limit(1024, 1024 * 1024, |entry| scratch.push(entry));
   if scratch.is_empty() {
      return;
   }
   notifier.with_local_subs(|local| {
      let Some(local) = local else { return };
      let first = &scratch[0];
      let grouped = scratch.len() > 1 && scratch.iter().all(|entry| entry.same_subscription(first));
      if grouped {
         let subscriptions = if first.is_pattern() {
            &local.patterns
         } else {
            &local.channels
         };
         let Some(members) = subscriptions.get(first.channel.as_ref()) else {
            return;
         };
         let total = scratch
            .iter()
            .fold(0usize, |n, entry| n.saturating_add(entry.frame.len()));
         for member in members {
            if member.generation > first.generation() {
               continue;
            }
            let token = member.token;
            let Some(Some(conn)) = conns.get_mut(token) else {
               continue;
            };
            let ConnMode::Subscribed { slot, channels } = &conn.mode else {
               continue;
            };
            if !(if first.is_pattern() {
               channels.patterns.contains(first.channel.as_ref())
            } else {
               channels.contains(first.channel.as_ref())
            }) {
               continue;
            }
            if !slot.has_pending()
               && conn.parser.wbuf.len().saturating_add(total)
                  <= crate::handler::conn::SUB_WRITE_BATCH_BYTES
            {
               conn.parser.wbuf.reserve(total);
               for entry in scratch.iter() {
                  append_messages(&mut conn.parser.wbuf, &entry.frame, conn.resp3);
               }
            } else {
               let mut queued = slot.has_pending();
               for entry in scratch.iter() {
                  if !queued
                     && conn.parser.wbuf.len().saturating_add(entry.frame.len())
                        <= crate::handler::conn::SUB_WRITE_BATCH_BYTES
                  {
                     append_messages(&mut conn.parser.wbuf, &entry.frame, conn.resp3);
                  } else {
                     slot.push_local(Arc::clone(&entry.frame));
                     queued = true;
                  }
               }
            }
            if seen.get(token).copied().unwrap_or(0) != fgen {
               if token < seen.len() {
                  seen[token] = fgen;
               }
               sub_dirty.push(token);
            }
         }
      } else {
         for entry in scratch.iter() {
            let subscriptions = if entry.is_pattern() {
               &local.patterns
            } else {
               &local.channels
            };
            let Some(members) = subscriptions.get(entry.channel.as_ref()) else {
               continue;
            };
            for member in members {
               if member.generation > entry.generation() {
                  continue;
               }
               let token = member.token;
               let Some(Some(conn)) = conns.get_mut(token) else {
                  continue;
               };
               let ConnMode::Subscribed { slot, channels } = &conn.mode else {
                  continue;
               };
               if !(if entry.is_pattern() {
                  channels.patterns.contains(entry.channel.as_ref())
               } else {
                  channels.contains(entry.channel.as_ref())
               }) {
                  continue;
               }
               if !slot.has_pending()
                  && conn.parser.wbuf.len().saturating_add(entry.frame.len())
                     <= crate::handler::conn::SUB_WRITE_BATCH_BYTES
               {
                  append_messages(&mut conn.parser.wbuf, &entry.frame, conn.resp3);
               } else {
                  slot.push_local(Arc::clone(&entry.frame));
               }
               if seen.get(token).copied().unwrap_or(0) != fgen {
                  if token < seen.len() {
                     seen[token] = fgen;
                  }
                  sub_dirty.push(token);
               }
            }
         }
      }
   });
   scratch.clear();
}

#[cfg(feature = "unix-sockets")]
static UNIX_LISTENERS: parking_lot::Mutex<
   Option<std::collections::HashMap<String, std::os::unix::net::UnixListener>>,
> = parking_lot::Mutex::new(None);

#[cfg(feature = "unix-sockets")]
fn parse_unix_path(bind: &str) -> Option<&str> {
   if let Some(path) = bind.strip_prefix("unix://") {
      Some(path)
   } else if let Some(path) = bind.strip_prefix("unix:") {
      Some(path)
   } else {
      None
   }
}

#[cfg(feature = "unix-sockets")]
fn make_unix_listener(path: &str) -> UnixListener {
   use std::os::unix::net::UnixListener as StdUnixListener;

   let mut lock = UNIX_LISTENERS.lock();
   let map = lock.get_or_insert_with(std::collections::HashMap::new);

   if let Some(std_listener) = map.get(path) {
      let clone = std_listener
         .try_clone()
         .expect("failed to clone unix listener");
      return UnixListener::from_std(clone);
   }

   if unix_socket_in_use(path) {
      cannot_listen(path, &std::io::ErrorKind::AddrInUse.into());
   }
   let _ = std::fs::remove_file(path);
   let std_listener = StdUnixListener::bind(path).unwrap_or_else(|e| {
      panic!("failed to bind unix socket at {path}: {e}");
   });
   std_listener.set_nonblocking(true).unwrap();
   let clone = std_listener
      .try_clone()
      .expect("failed to clone unix listener");

   map.insert(path.to_string(), std_listener);
   UnixListener::from_std(clone)
}

/// Whether a server answers there, and it is not just a file that one left behind.
#[cfg(feature = "unix-sockets")]
fn unix_socket_in_use(path: &str) -> bool {
   let (Ok(socket), Ok(address)) = (
      Socket::new(Domain::UNIX, Type::STREAM, None),
      socket2::SockAddr::unix(path),
   ) else {
      return false;
   };
   // Not to wait for a server that is too busy to accept.
   let _ = socket.set_nonblocking(true);
   match socket.connect(&address) {
      Ok(()) => true,
      Err(error) => error.kind() == std::io::ErrorKind::WouldBlock,
   }
}

fn cannot_listen(address: &str, error: &std::io::Error) -> ! {
   eprintln!("fyrodb: cannot listen on {address}: {error}");
   std::process::exit(1);
}

fn parse_address(port: u16, bind: &str) -> SocketAddr {
   format!("{bind}:{port}").parse().unwrap_or_else(|error| {
      eprintln!("fyrodb: cannot listen on {bind}:{port}: {error}");
      std::process::exit(1);
   })
}

/// Ends the process if another server has the address; to be called before any data is
/// touched. The port is not held yet, or clients would wait while the data loads.
pub fn check_address(port: u16, bind: &str) {
   if bind.starts_with("unix:") {
      #[cfg(feature = "unix-sockets")]
      if let Some(path) = parse_unix_path(bind)
         && unix_socket_in_use(path)
      {
         cannot_listen(path, &std::io::ErrorKind::AddrInUse.into());
      }
      return;
   }
   let addr = parse_address(port, bind);
   if let Err(error) = tcp_socket(false).and_then(|socket| socket.bind(&addr.into())) {
      cannot_listen(&addr.to_string(), &error);
   }
}

/// The listener that holds the port, until a worker takes it.
static CLAIMED: parking_lot::Mutex<Option<(SocketAddr, Socket)>> = parking_lot::Mutex::new(None);

/// Takes the port for this process, before its workers share it, or ends the process.
pub fn claim_address(port: u16, bind: &str) {
   if bind.starts_with("unix:") {
      return;
   }
   let addr = parse_address(port, bind);
   // It listens before it can be shared: of two servers only one gets that far.
   let claimed = tcp_socket(false).and_then(|socket| {
      socket.bind(&addr.into())?;
      socket.listen(8192)?;
      socket.set_reuse_port(true)?;
      Ok(socket)
   });
   match claimed {
      Ok(socket) => *CLAIMED.lock() = Some((addr, socket)),
      Err(error) => cannot_listen(&addr.to_string(), &error),
   }
}

fn make_listener(port: u16, bind: &str) -> Listener {
   #[cfg(not(feature = "unix-sockets"))]
   if bind.starts_with("unix:") || bind.starts_with("unix://") {
      panic!("Unix socket support is disabled; enable with feature 'unix-sockets'");
   }

   #[cfg(feature = "unix-sockets")]
   if let Some(path) = parse_unix_path(bind) {
      return Listener::Unix(make_unix_listener(path));
   }

   Listener::Tcp(make_tcp_listener(parse_address(port, bind)))
}

/// With `shared`, other sockets with it can have the same address.
fn tcp_socket(shared: bool) -> std::io::Result<Socket> {
   let socket = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP))?;
   socket.set_reuse_address(true)?;
   socket.set_reuse_port(shared)?;
   socket.set_nonblocking(true)?;
   #[cfg(target_os = "linux")]
   {
      // TCP_DEFER_ACCEPT delays wakeup until payload arrives.
      #[allow(unsafe_code)]
      unsafe {
         use std::os::fd::AsRawFd;
         let val: libc::c_int = 1;
         let _ = libc::setsockopt(
            socket.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_DEFER_ACCEPT,
            &val as *const _ as *const libc::c_void,
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
         );
      }
      // Accepted sockets inherit these (and the autotuning lock), so the
      // listener follows the same setting. Set before listen() for window scaling.
      if let Some(bytes) = socket_buffer_bytes() {
         let _ = socket.set_send_buffer_size(bytes);
         let _ = socket.set_recv_buffer_size(bytes);
      }
   }
   Ok(socket)
}

fn make_tcp_listener(addr: SocketAddr) -> TcpListener {
   let claimed = CLAIMED.lock().take_if(|(claimed, _)| *claimed == addr);
   let socket = claimed.map_or_else(
      || {
         let socket = tcp_socket(true)?;
         socket.bind(&addr.into())?;
         socket.listen(8192)?;
         Ok(socket)
      },
      |(_, socket)| Ok(socket),
   );
   match socket {
      Ok(socket) => TcpListener::from_std(std::net::TcpListener::from(socket)),
      Err(error) => cannot_listen(&addr.to_string(), &error),
   }
}

/// Kernel autotuning caused user-space backpressure (~22 MiB RSS, 3-6% slower
/// pipelines); fixed buffers avoid that unless overridden.
const DEFAULT_SOCKET_BUFFER_BYTES: usize = 8 * 1024 * 1024;

/// `FYRODB_SOCKET_BUFFER_BYTES` override (`0` re-enables kernel autotuning for
/// many idle connections; fixed values disable autotuning and are kernel-doubled).
fn socket_buffer_bytes() -> Option<usize> {
   static BYTES: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
   let bytes = *BYTES.get_or_init(|| {
      std::env::var("FYRODB_SOCKET_BUFFER_BYTES")
         .ok()
         .and_then(|v| v.parse().ok())
         .unwrap_or(DEFAULT_SOCKET_BUFFER_BYTES)
   });
   (bytes != 0).then_some(bytes)
}

fn alloc_slot(
   free: &mut Vec<usize>,
   next_token: &mut usize,
   conns: &mut Vec<Option<Conn>>,
) -> usize {
   if let Some(id) = free.pop() {
      return id;
   }
   let id = *next_token;
   *next_token += 1;
   if id >= conns.len() {
      // No purge here: mi_collect(true) stalls every connection; mimalloc's purge delay reclaims pages.
      conns.resize_with(id + 1, || None);
   }
   id
}

fn trim_conn_arena(conns: &mut Vec<Option<Conn>>, free: &mut Vec<usize>, next_token: &mut usize) {
   while conns.last().is_some_and(|s| s.is_none()) {
      conns.pop();
   }
   free.retain(|&id| id < conns.len());
   if free.capacity() > 128 && free.len() <= 32 {
      free.shrink_to(64);
   }
   // Token 0 is the listener's.
   *next_token = conns.len().max(1);
   conns.shrink_to_fit();
}

#[allow(clippy::too_many_arguments)]
fn shrink_worker_arenas(
   conns: &mut Vec<Option<Conn>>,
   free: &mut Vec<usize>,
   next_token: &mut usize,
   dirty: &mut Vec<usize>,
   sub_dirty: &mut Vec<usize>,
   fanout_scratch: &mut Vec<crate::pubsub::FanEntry>,
   fanout_seen: &mut Vec<u32>,
   completions: &mut Vec<crate::pubsub::Completion>,
   expired: &mut Vec<(usize, u64)>,
) {
   if free.len() > conns.len() / 2 && conns.len() > 64 {
      trim_conn_arena(conns, free, next_token);
   }
   if fanout_seen.len() > conns.len() && conns.len() <= 64 {
      fanout_seen.truncate(conns.len());
      fanout_seen.shrink_to_fit();
   }
   for v in [dirty, sub_dirty] {
      if v.is_empty() && v.capacity() > 128 {
         v.shrink_to(32);
      }
   }
   if fanout_scratch.is_empty() && fanout_scratch.capacity() > 64 {
      fanout_scratch.shrink_to(0);
   }
   if completions.is_empty() && completions.capacity() > 64 {
      completions.shrink_to(0);
   }
   if expired.is_empty() && expired.capacity() > 64 {
      expired.shrink_to(0);
   }
}

const MAX_POOLED_CONN_BUFFERS: usize = 2;

fn close_conn(
   conns: &mut [Option<Conn>],
   poll: &mut Poll,
   free: &mut Vec<usize>,
   buf_pool: &mut Vec<(Vec<u8>, Vec<u8>)>,
   id: usize,
) {
   if let Some(slot) = conns.get_mut(id)
      && let Some(mut conn) = slot.take()
   {
      let _ = poll.registry().deregister(&mut conn.stream);
      if buf_pool.len() < MAX_POOLED_CONN_BUFFERS
         && (conn.parser.rbuf.capacity() > 0 || conn.parser.wbuf.capacity() > 0)
      {
         buf_pool.push(conn.parser.take_reusable_buffers());
      }
      free.push(id);
   }
}

fn sync_write_interest(conns: &mut [Option<Conn>], poll: &mut Poll, id: usize) {
   let Some(Some(conn)) = conns.get_mut(id) else {
      return;
   };
   let wants_writable = conn.has_pending_write();
   if wants_writable == conn.writable_registered {
      return;
   }
   let interest = if wants_writable {
      Interest::READABLE | Interest::WRITABLE
   } else {
      Interest::READABLE
   };
   if poll
      .registry()
      .reregister(&mut conn.stream, Token(id), interest)
      .is_ok()
   {
      conn.writable_registered = wants_writable;
   }
}

#[cfg(test)]
mod loop_tests {
   use super::*;
   use std::io::{Read, Write};
   use std::time::Duration;

   #[cfg(target_os = "linux")]
   #[test]
   fn the_idle_timer_fires_once_for_each_time_it_is_set() {
      let mut poll = Poll::new().unwrap();
      let mut events = Events::with_capacity(4);
      let timer = IdleTimer::new(poll.registry()).unwrap();
      let mut fires = |ms| {
         poll
            .poll(&mut events, Some(Duration::from_millis(ms)))
            .unwrap();
         events.iter().any(|event| event.token() == TIMER_TOKEN)
      };
      assert!(!fires(20));
      for ms in [0, 5] {
         timer.set(ms);
         assert!(fires(5_000));
         assert!(!fires(20), "it is not repeated");
      }
   }

   #[test]
   fn many_ready_clients_each_get_their_own_replies() {
      const PORT: u16 = 24_817;
      const CLIENTS: usize = 100;
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      let pubsub = Arc::new(PubSub::new());
      for index in 0..2 {
         let (store, pubsub) = (Arc::clone(&store), Arc::clone(&pubsub));
         std::thread::Builder::new()
            .stack_size(4 << 20)
            .spawn(move || run_worker(&store, &pubsub, PORT, "127.0.0.1", None, index))
            .unwrap();
      }
      let connect = || {
         (0..500)
            .find_map(|_| {
               std::thread::sleep(Duration::from_millis(10));
               std::net::TcpStream::connect(("127.0.0.1", PORT)).ok()
            })
            .expect("the server listens")
      };
      let mut clients: Vec<_> = (0..CLIENTS).map(|_| connect()).collect();
      let ask = |clients: &mut [std::net::TcpStream], wire: &dyn Fn(usize) -> String| {
         for (i, client) in clients.iter_mut().enumerate() {
            client.write_all(wire(i).as_bytes()).unwrap();
         }
      };
      let expect = |clients: &mut [std::net::TcpStream], reply: &dyn Fn(usize) -> String| {
         for (i, client) in clients.iter_mut().enumerate() {
            client
               .set_read_timeout(Some(Duration::from_secs(10)))
               .unwrap();
            let expected = reply(i);
            let mut got = vec![0; expected.len()];
            client.read_exact(&mut got).unwrap();
            assert_eq!(String::from_utf8_lossy(&got), expected, "client {i}");
         }
      };
      for round in 0..20 {
         // A write, a wrong type, a missing key and a transaction, all ready at once.
         ask(&mut clients, &|i| match i % 4 {
            0 => format!("SET k{i} {round}\r\nGET k{i}\r\n"),
            1 => format!("*3\r\n$5\r\nLPUSH\r\n$4\r\nl{i:03}\r\n$1\r\nx\r\n"),
            2 => format!("*2\r\n$3\r\nGET\r\n$4\r\nm{i:03}\r\n"),
            _ => format!(
               "*1\r\n$5\r\nMULTI\r\n*2\r\n$4\r\nINCR\r\n$4\r\nn{i:03}\r\n*1\r\n$4\r\nEXEC\r\n"
            ),
         });
         expect(&mut clients, &|i| match i % 4 {
            0 => format!("+OK\r\n${}\r\n{round}\r\n", round.to_string().len()),
            1 => format!(":{}\r\n", round + 1),
            2 => "$-1\r\n".into(),
            _ => format!("+OK\r\n+QUEUED\r\n*1\r\n:{}\r\n", round + 1),
         });
      }
      assert_eq!(store.connected_clients(), CLIENTS);
      drop(clients);
      for _ in 0..500 {
         if store.connected_clients() == 0 {
            return;
         }
         std::thread::sleep(Duration::from_millis(10));
      }
      panic!("closed connections are still counted");
   }
}

#[cfg(test)]
mod pubsub_regressions {
   use super::*;

   fn with_subscriber(
      run: impl FnOnce(Conn<'_>, &PubSub, &Arc<WorkerNotifier>, &Arc<crate::pubsub::SubSlot>),
   ) {
      let store = Arc::new(Store::with_config_workers(1, usize::MAX, 2));
      let pubsub = PubSub::new();
      let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
      let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
      let (_peer, _) = listener.accept().unwrap();
      client.set_nonblocking(true).unwrap();
      let stream = Stream::Tcp(mio::net::TcpStream::from_std(client));
      let poll = Poll::new().unwrap();
      let notifier = WorkerNotifier::new(
         Arc::new(Waker::new(poll.registry(), WAKER_TOKEN).unwrap()),
         0,
      );
      let slot = Arc::new(crate::pubsub::SubSlot::new(0, Arc::clone(&notifier)));
      let mut conn = Conn::new(stream, &store, &pubsub, 0, &notifier, None, 0);
      conn.mode = ConnMode::Subscribed {
         slot: Arc::clone(&slot),
         channels: Box::new(crate::handler::conn::Channels {
            keys: [Arc::<str>::from("a"), Arc::<str>::from("b")]
               .into_iter()
               .collect(),
            patterns: Default::default(),
            transaction: None,
         }),
      };
      for channel in ["a", "b"] {
         pubsub.subscribe(channel, Arc::clone(&slot));
         notifier.register_local(channel, 0);
      }
      run(conn, &pubsub, &notifier, &slot);
   }

   fn deliver(notifier: &Arc<WorkerNotifier>, conns: &mut [Option<Conn<'_>>]) {
      deliver_fanout(
         notifier,
         conns,
         &mut Vec::new(),
         &mut Vec::new(),
         &mut [0],
         1,
      );
   }

   #[test]
   fn small_new_frames_cannot_pass_an_older_queued_frame() {
      for mixed_channel in [false, true] {
         with_subscriber(|mut conn, pubsub, notifier, slot| {
            let prefix = vec![b'p'; crate::handler::conn::SUB_WRITE_BATCH_BYTES - 64];
            conn.parser.wbuf.extend_from_slice(&prefix);
            let large = "L".repeat(1024);
            let channel = if mixed_channel { "b" } else { "a" };
            pubsub.publish("a", &large);
            pubsub.publish(channel, "small");
            let mut conns = [Some(conn)];
            deliver(notifier, &mut conns);
            assert_eq!(conns[0].as_ref().unwrap().parser.wbuf, prefix);
            let mut actual = Vec::new();
            slot.drain_into(&mut actual);
            let expected = [
               crate::pubsub::frame::encode_message("a", &large).as_ref(),
               crate::pubsub::frame::encode_message(channel, "small").as_ref(),
            ]
            .concat();
            assert_eq!(actual, expected);
         });
      }
   }

   #[test]
   fn a_new_subscription_cannot_receive_an_old_queued_publication() {
      with_subscriber(|mut conn, pubsub, notifier, _old_slot| {
         assert_eq!(pubsub.publish("a", "old-secret"), 1);
         crate::handler::subscription::do_full_unsubscribe(&mut conn);
         let slot = Arc::new(crate::pubsub::SubSlot::new(0, Arc::clone(notifier)));
         pubsub.subscribe("a", Arc::clone(&slot));
         notifier.register_local("a", 0);
         conn.mode = ConnMode::Subscribed {
            slot: Arc::clone(&slot),
            channels: Box::new(crate::handler::conn::Channels {
               keys: [Arc::<str>::from("a")].into_iter().collect(),
               patterns: Default::default(),
               transaction: None,
            }),
         };
         let mut conns = [Some(conn)];
         deliver(notifier, &mut conns);
         assert!(conns[0].as_ref().unwrap().parser.wbuf.is_empty());
         assert!(!slot.has_pending());
      });
   }
   #[test]
   fn subscribed_commands_cannot_bypass_permissions_or_change_ping_framing() {
      with_subscriber(|mut conn, _pubsub, _notifier, _slot| {
         conn.store.set_string("secret", "old", 0);
         let commands: &[&[&[u8]]] = &[
            &[b"GET", b"secret"],
            &[b"SET", b"secret", b"changed"],
            &[b"PUBLISH", b"a", b"blocked"],
            &[b"PING", &[0, 255, 13, 10]],
            &[b"UNSUBSCRIBE", b"a", b"b"],
            &[b"GET", b"secret"],
         ];
         let mut wire = Vec::new();
         for command in commands {
            wire.extend_from_slice(format!("*{}\r\n", command.len()).as_bytes());
            for part in *command {
               wire.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
               wire.extend_from_slice(part);
               wire.extend_from_slice(b"\r\n");
            }
         }
         conn.parser.filled = wire.len();
         conn.parser.rbuf = wire;
         assert!(conn.process_buffered());
         let mut expected = b"-ERR Command not allowed in subscribed state\r\n".repeat(3);
         expected.extend_from_slice(b"*2\r\n$4\r\npong\r\n$4\r\n\0\xff\r\n\r\n");
         expected.extend_from_slice(b"*3\r\n$11\r\nunsubscribe\r\n$1\r\na\r\n:1\r\n*3\r\n$11\r\nunsubscribe\r\n$1\r\nb\r\n:0\r\n$3\r\nold\r\n");
         assert_eq!(conn.parser.wbuf, expected);
      });
   }
   #[test]
   fn direct_and_pattern_frames_keep_publication_order_for_one_subscriber() {
      for pattern in ["a", "a*"] {
         with_subscriber(|mut conn, pubsub, notifier, slot| {
            let name = pubsub.psubscribe_shared(pattern, Arc::clone(slot));
            let ConnMode::Subscribed { channels, .. } = &mut conn.mode else {
               unreachable!()
            };
            channels.patterns.insert(name);
            assert_eq!(pubsub.publish_batch("a", &["one", "two"]), 2);
            let mut conns = [Some(conn)];
            deliver(notifier, &mut conns);
            let mut expected = Vec::new();
            for message in ["one", "two"] {
               expected.extend_from_slice(&crate::pubsub::frame::encode_message("a", message));
               expected.extend_from_slice(&crate::pubsub::frame::encode_pmessage(
                  pattern, "a", message,
               ));
            }
            assert_eq!(conns[0].as_ref().unwrap().parser.wbuf, expected);
            assert!(!slot.has_pending());
         });
      }
   }
}
