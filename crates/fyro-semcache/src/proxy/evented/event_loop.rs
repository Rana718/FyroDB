//! Non-blocking mio event loop handling cache hits inline and relaying misses via workers.
//! Slot/generation tags prevent stale worker replies from reaching reused sockets (`proofs/verus`).

use super::client::{Client, ReadOutcome};
use super::framing::{Framed, MAX_HEAD, frame};
use super::pool::UpstreamPool;
use super::reply::{Cancel, ChannelSink, Out, Outbound};
use crate::cache::SemanticCache;
use crate::config::SemCacheConfig;
use crate::http::{Request, Response};
use crate::proxy::router::{self, Plan};
use crate::proxy::sink::render;
use mio::net::TcpListener;
use mio::{Events, Interest, Poll, Token, Waker};
use std::io;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, Sender};
use std::time::{Duration, Instant};

const LISTENER: Token = Token(usize::MAX - 1);
const WAKER: Token = Token(usize::MAX - 2);
#[cfg(feature = "io-uring")]
const URING: Token = Token(usize::MAX - 3);
/// Client slots stay below the reserved tokens.
const MAX_SLOTS: usize = usize::MAX - 16;
const IDLE_TIMEOUT: Duration = Duration::from_secs(300);
const SWEEP_EVERY: Duration = Duration::from_secs(1);
const POLL_TIMEOUT: Duration = Duration::from_millis(500);
const CONTINUE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";

#[derive(Clone)]
pub struct Shared {
   pub cfg: Arc<SemCacheConfig>,
   pub cache: Arc<SemanticCache>,
   pub pool: Arc<UpstreamPool>,
}

/// What `advance` decided to do with the buffered input.
enum Step {
   Stop,
   Dispatch(Request, bool),
}

pub struct EventLoop {
   poll: Poll,
   listener: TcpListener,
   slots: Vec<Option<Client>>,
   generations: Vec<u64>,
   free: Vec<usize>,
   tx: Sender<Outbound>,
   rx: Receiver<Outbound>,
   waker: Arc<Waker>,
   shared: Shared,
   inline_plan: bool,
   last_sweep: Instant,
   #[cfg(feature = "io-uring")]
   ring: Option<super::uring::SendRing>,
}

impl EventLoop {
   pub fn new(
      listener: std::net::TcpListener,
      shared: Shared,
      use_uring: bool,
   ) -> io::Result<Self> {
      listener.set_nonblocking(true)?;
      let mut listener = TcpListener::from_std(listener);
      let poll = Poll::new()?;
      poll
         .registry()
         .register(&mut listener, LISTENER, Interest::READABLE)?;
      let waker = Arc::new(Waker::new(poll.registry(), WAKER)?);
      let (tx, rx) = mpsc::channel();
      let inline_plan = router::plan_is_nonblocking(&shared.cfg);
      #[cfg(feature = "io-uring")]
      let ring = if use_uring {
         match super::uring::SendRing::new(1024) {
            Ok(ring) => {
               let fd = ring.eventfd();
               poll.registry().register(
                  &mut mio::unix::SourceFd(&fd),
                  URING,
                  Interest::READABLE,
               )?;
               Some(ring)
            }
            Err(e) => {
               eprintln!("fyrodb: semcache io_uring unavailable ({e}); using write(2)");
               None
            }
         }
      } else {
         None
      };
      #[cfg(not(feature = "io-uring"))]
      let _ = use_uring;
      Ok(Self {
         poll,
         listener,
         slots: Vec::new(),
         generations: Vec::new(),
         free: Vec::new(),
         tx,
         rx,
         waker,
         shared,
         inline_plan,
         last_sweep: Instant::now(),
         #[cfg(feature = "io-uring")]
         ring,
      })
   }

   pub fn run(mut self) -> io::Result<()> {
      let mut events = Events::with_capacity(1024);
      loop {
         if let Err(e) = self.poll.poll(&mut events, Some(POLL_TIMEOUT)) {
            if e.kind() == io::ErrorKind::Interrupted {
               continue;
            }
            return Err(e);
         }
         for ev in events.iter() {
            match ev.token() {
               LISTENER => self.accept(),
               WAKER => {}
               #[cfg(feature = "io-uring")]
               URING => self.reap_uring(),
               Token(slot) => {
                  if ev.is_readable() || ev.is_read_closed() {
                     self.on_readable(slot);
                  }
                  if ev.is_writable() {
                     self.on_writable(slot);
                  }
                  if ev.is_error() {
                     self.close(slot);
                  }
               }
            }
         }
         self.drain_outbound();
         self.submit_uring();
         self.sweep_idle();
      }
   }

   fn client(&mut self, slot: usize) -> Option<&mut Client> {
      self.slots.get_mut(slot).and_then(Option::as_mut)
   }

   fn accept(&mut self) {
      loop {
         match self.listener.accept() {
            Ok((mut stream, _)) => {
               let _ = stream.set_nodelay(true);
               let slot = match self.free.pop() {
                  Some(s) => s,
                  None if self.slots.len() < MAX_SLOTS => {
                     self.slots.push(None);
                     self.generations.push(0);
                     self.slots.len() - 1
                  }
                  None => continue,
               };
               let registered = self.poll.registry().register(
                  &mut stream,
                  Token(slot),
                  Interest::READABLE | Interest::WRITABLE,
               );
               if registered.is_err() {
                  self.free.push(slot);
                  continue;
               }
               self.slots[slot] = Some(Client::new(stream, self.generations[slot]));
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            // EMFILE and friends: try again on the next readiness event.
            Err(_) => return,
         }
      }
   }

   fn read_cap(&self) -> usize {
      self.shared.cfg.max_body_bytes + MAX_HEAD
   }

   fn on_readable(&mut self, slot: usize) {
      let cap = self.read_cap();
      let Some(c) = self.client(slot) else { return };
      match c.read_available(cap) {
         ReadOutcome::Failed => return self.close(slot),
         ReadOutcome::Eof => c.peer_closed = true,
         ReadOutcome::Open => {}
      }
      self.advance(slot);
   }

   fn on_writable(&mut self, slot: usize) {
      if let Some(c) = self.client(slot) {
         c.uring_wait_writable = false;
      }
      self.flush(slot);
   }

   /// Frames and dispatches buffered requests (one at a time per
   /// connection: responses must go out in request order), then flushes.
   fn advance(&mut self, slot: usize) {
      let max_body = self.shared.cfg.max_body_bytes;
      let cap = self.read_cap();
      loop {
         let step = {
            let Some(c) = self.client(slot) else { return };
            if c.busy.is_some() || c.close_after_flush {
               Step::Stop
            } else {
               match frame(c.unframed(), max_body) {
                  Framed::Incomplete { expects_continue } => {
                     if expects_continue && !c.sent_continue {
                        c.queue(CONTINUE);
                        c.sent_continue = true;
                     }
                     if c.unframed().len() > cap {
                        c.queue(&render(&Response::error(413, "request too large"), false));
                        c.close_after_flush = true;
                     } else if c.peer_closed {
                        // Nothing more will arrive; finish what is queued.
                        c.close_after_flush = true;
                     }
                     Step::Stop
                  }
                  Framed::Error(status, msg) => {
                     c.queue(&render(&Response::error(status, &msg), false));
                     c.close_after_flush = true;
                     Step::Stop
                  }
                  Framed::Request(req, used) => {
                     c.consume_read(used);
                     c.sent_continue = false;
                     let keep = req.keep_alive() && !c.peer_closed;
                     Step::Dispatch(req, keep)
                  }
               }
            }
         };
         match step {
            Step::Stop => break,
            Step::Dispatch(req, keep) => self.dispatch(slot, req, keep),
         }
      }
      self.flush(slot);
   }

   fn dispatch(&mut self, slot: usize, req: Request, keep: bool) {
      let forward = if self.inline_plan {
         match router::plan(&req, &self.shared.cfg, &self.shared.cache) {
            Plan::Respond(resp) => {
               // Cache hit or local route: answered on the loop thread.
               let bytes = render(&resp, keep);
               if let Some(c) = self.client(slot) {
                  c.queue(&bytes);
                  c.close_after_flush |= !keep;
               }
               return;
            }
            Plan::Forward { store, label } => Some((store, label)),
         }
      } else {
         None
      };
      let Some(generation) = self.client(slot).map(|c| c.generation) else {
         return;
      };
      let cancel = Cancel::default();
      let mut sink = ChannelSink::new(
         self.tx.clone(),
         Arc::clone(&self.waker),
         slot,
         generation,
         keep,
         cancel.clone(),
      );
      let shared = self.shared.clone();
      let job = Box::new(move || {
         let result = match forward {
            Some((store, label)) => {
               router::forward(&req, &shared.cfg, &shared.cache, &mut sink, store, label)
            }
            None => router::serve(&req, &shared.cfg, &shared.cache, &mut sink),
         };
         sink.complete(result);
      });
      if !self.shared.pool.submit(job) {
         if let Some(c) = self.client(slot) {
            c.queue(&render(
               &Response::error(503, "upstream workers unavailable"),
               false,
            ));
            c.close_after_flush = true;
         }
         return;
      }
      if let Some(c) = self.client(slot) {
         c.busy = Some(cancel);
      }
   }

   fn drain_outbound(&mut self) {
      let mut touched: Vec<usize> = Vec::new();
      while let Ok(msg) = self.rx.try_recv() {
         let slot = msg.slot;
         let Some(c) = self.client(slot) else { continue };
         if c.generation != msg.generation {
            // Issued for a connection that has since closed.
            continue;
         }
         match msg.out {
            Out::Bytes(bytes) => {
               c.queue(&bytes);
               if c.over_queue_limit() {
                  self.close(slot);
                  continue;
               }
            }
            Out::Done { close } => {
               c.busy = None;
               if close || c.peer_closed {
                  c.close_after_flush = true;
               }
            }
            Out::Abort => {
               c.busy = None;
               c.clear_read();
               c.close_after_flush = true;
            }
         }
         if !touched.contains(&slot) {
            touched.push(slot);
         }
      }
      for slot in touched {
         self.advance(slot);
      }
   }

   fn flush(&mut self, slot: usize) {
      #[cfg(feature = "io-uring")]
      if self.ring.is_some() {
         return self.flush_uring(slot);
      }
      let Some(c) = self.client(slot) else { return };
      if !c.flush_ready() {
         return self.close(slot);
      }
      self.close_if_finished(slot);
   }

   fn close_if_finished(&mut self, slot: usize) {
      let done = self
         .client(slot)
         .is_some_and(|c| c.output_drained() && c.close_after_flush && c.busy.is_none());
      if done {
         self.close(slot);
      }
   }

   fn close(&mut self, slot: usize) {
      let Some(mut c) = self.slots.get_mut(slot).and_then(Option::take) else {
         return;
      };
      if let Some(cancel) = &c.busy {
         cancel.cancel();
      }
      #[cfg(feature = "io-uring")]
      if let (Some(ring), Some(buf)) = (self.ring.as_mut(), c.inflight.take()) {
         ring.orphan(super::uring::user_data(slot, c.generation), buf);
      }
      let _ = self.poll.registry().deregister(&mut c.stream);
      // Bump before reuse: messages for the old connection now mismatch.
      self.generations[slot] = self.generations[slot].wrapping_add(1);
      self.free.push(slot);
   }

   fn sweep_idle(&mut self) {
      if self.last_sweep.elapsed() < SWEEP_EVERY {
         return;
      }
      self.last_sweep = Instant::now();
      let idle: Vec<usize> = self
         .slots
         .iter()
         .enumerate()
         .filter_map(|(i, c)| {
            let c = c.as_ref()?;
            (c.busy.is_none() && c.output_drained() && c.last_active.elapsed() > IDLE_TIMEOUT)
               .then_some(i)
         })
         .collect();
      for slot in idle {
         self.close(slot);
      }
   }

   #[cfg(not(feature = "io-uring"))]
   fn submit_uring(&mut self) {}

   #[cfg(feature = "io-uring")]
   fn submit_uring(&mut self) {
      if let Some(ring) = self.ring.as_mut()
         && let Err(e) = ring.submit()
      {
         eprintln!("fyrodb: semcache io_uring submit failed: {e}");
      }
   }

   #[cfg(feature = "io-uring")]
   fn flush_uring(&mut self, slot: usize) {
      use std::os::fd::AsRawFd;
      let Some(ring) = self.ring.as_mut() else {
         return;
      };
      let Some(c) = self.slots.get_mut(slot).and_then(Option::as_mut) else {
         return;
      };
      if c.inflight.is_some() || c.uring_wait_writable {
         return self.close_if_finished(slot);
      }
      let Some(buf) = c.take_write_buf() else {
         return self.close_if_finished(slot);
      };
      let ud = super::uring::user_data(slot, c.generation);
      // SAFETY: `buf` moves into `c.inflight` with a stable heap address until `reap_uring`
      // completes, or into `orphans` on `close()` without freeing.
      match unsafe { ring.push_send(c.stream.as_raw_fd(), &buf, ud) } {
         Ok(()) => c.inflight = Some(buf),
         Err(_) => {
            c.wbuf = buf;
            c.wpos = 0;
            if !c.flush_ready() {
               self.close(slot);
            }
         }
      }
   }

   #[cfg(feature = "io-uring")]
   fn reap_uring(&mut self) {
      let completions = match self.ring.as_mut() {
         Some(ring) => ring.reap(),
         None => return,
      };
      for (ud, res) in completions {
         let (slot, gen32) = super::uring::split_user_data(ud);
         let Some(c) = self.client(slot) else { continue };
         if (c.generation & 0xFFFF_FFFF) as u32 != gen32 {
            continue;
         }
         let Some(buf) = c.inflight.take() else {
            continue;
         };
         if res >= 0 {
            let n = res as usize;
            if n < buf.len() {
               let mut rest = buf[n..].to_vec();
               if let Some(mut tail) = c.take_write_buf() {
                  rest.append(&mut tail);
               }
               c.wbuf = rest;
               c.wpos = 0;
            }
            c.last_active = Instant::now();
         } else if -res == libc::EAGAIN || -res == libc::EINTR {
            let mut rest = buf;
            if let Some(mut tail) = c.take_write_buf() {
               rest.append(&mut tail);
            }
            c.wbuf = rest;
            c.wpos = 0;
            c.uring_wait_writable = -res == libc::EAGAIN;
         } else {
            self.close(slot);
            continue;
         }
         self.flush(slot);
      }
   }
}
