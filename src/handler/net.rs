use crate::storage::value::approx_now_ms;
use mio::event::Source;
use mio::net::{TcpListener, TcpStream};
#[cfg(feature = "unix-sockets")]
use mio::net::{UnixListener, UnixStream};
use mio::{Interest, Registry, Token};
use std::io::{self, Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug)]
pub enum Listener {
   Tcp(TcpListener),
   #[cfg(feature = "unix-sockets")]
   Unix(UnixListener),
}

impl Listener {
   pub fn accept(&self) -> io::Result<Stream> {
      match self {
         Listener::Tcp(l) => l.accept().map(|(stream, _)| Stream::Tcp(stream)),
         #[cfg(feature = "unix-sockets")]
         Listener::Unix(l) => l.accept().map(|(stream, _)| Stream::Unix(stream)),
      }
   }
}

impl Source for Listener {
   fn register(
      &mut self,
      registry: &Registry,
      token: Token,
      interests: Interest,
   ) -> io::Result<()> {
      match self {
         Listener::Tcp(l) => l.register(registry, token, interests),
         #[cfg(feature = "unix-sockets")]
         Listener::Unix(l) => l.register(registry, token, interests),
      }
   }

   fn reregister(
      &mut self,
      registry: &Registry,
      token: Token,
      interests: Interest,
   ) -> io::Result<()> {
      match self {
         Listener::Tcp(l) => l.reregister(registry, token, interests),
         #[cfg(feature = "unix-sockets")]
         Listener::Unix(l) => l.reregister(registry, token, interests),
      }
   }

   fn deregister(&mut self, registry: &Registry) -> io::Result<()> {
      match self {
         Listener::Tcp(l) => l.deregister(registry),
         #[cfg(feature = "unix-sockets")]
         Listener::Unix(l) => l.deregister(registry),
      }
   }
}

#[cfg(unix)]
impl std::os::unix::io::AsRawFd for Listener {
   fn as_raw_fd(&self) -> std::os::unix::io::RawFd {
      match self {
         Listener::Tcp(l) => l.as_raw_fd(),
         #[cfg(feature = "unix-sockets")]
         Listener::Unix(l) => l.as_raw_fd(),
      }
   }
}

#[cfg(unix)]
impl std::os::fd::AsFd for Listener {
   fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
      match self {
         Listener::Tcp(l) => l.as_fd(),
         #[cfg(feature = "unix-sockets")]
         Listener::Unix(l) => l.as_fd(),
      }
   }
}

#[derive(Debug)]
pub enum Stream {
   Tcp(TcpStream),
   #[cfg(feature = "unix-sockets")]
   Unix(UnixStream),
}

impl Read for Stream {
   fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
      match self {
         Stream::Tcp(s) => s.read(buf),
         #[cfg(feature = "unix-sockets")]
         Stream::Unix(s) => s.read(buf),
      }
   }

   fn read_vectored(&mut self, bufs: &mut [io::IoSliceMut<'_>]) -> io::Result<usize> {
      match self {
         Stream::Tcp(s) => s.read_vectored(bufs),
         #[cfg(feature = "unix-sockets")]
         Stream::Unix(s) => s.read_vectored(bufs),
      }
   }
}

impl Write for Stream {
   fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
      match self {
         Stream::Tcp(s) => s.write(buf),
         #[cfg(feature = "unix-sockets")]
         Stream::Unix(s) => s.write(buf),
      }
   }

   fn flush(&mut self) -> io::Result<()> {
      match self {
         Stream::Tcp(s) => s.flush(),
         #[cfg(feature = "unix-sockets")]
         Stream::Unix(s) => s.flush(),
      }
   }

   fn write_vectored(&mut self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
      match self {
         Stream::Tcp(s) => s.write_vectored(bufs),
         #[cfg(feature = "unix-sockets")]
         Stream::Unix(s) => s.write_vectored(bufs),
      }
   }
}

impl Source for Stream {
   fn register(
      &mut self,
      registry: &Registry,
      token: Token,
      interests: Interest,
   ) -> io::Result<()> {
      match self {
         Stream::Tcp(s) => s.register(registry, token, interests),
         #[cfg(feature = "unix-sockets")]
         Stream::Unix(s) => s.register(registry, token, interests),
      }
   }

   fn reregister(
      &mut self,
      registry: &Registry,
      token: Token,
      interests: Interest,
   ) -> io::Result<()> {
      match self {
         Stream::Tcp(s) => s.reregister(registry, token, interests),
         #[cfg(feature = "unix-sockets")]
         Stream::Unix(s) => s.reregister(registry, token, interests),
      }
   }

   fn deregister(&mut self, registry: &Registry) -> io::Result<()> {
      match self {
         Stream::Tcp(s) => s.deregister(registry),
         #[cfg(feature = "unix-sockets")]
         Stream::Unix(s) => s.deregister(registry),
      }
   }
}

#[cfg(unix)]
impl std::os::unix::io::AsRawFd for Stream {
   fn as_raw_fd(&self) -> std::os::unix::io::RawFd {
      match self {
         Stream::Tcp(s) => s.as_raw_fd(),
         #[cfg(feature = "unix-sockets")]
         Stream::Unix(s) => s.as_raw_fd(),
      }
   }
}

#[cfg(unix)]
impl std::os::fd::AsFd for Stream {
   fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
      match self {
         Stream::Tcp(s) => s.as_fd(),
         #[cfg(feature = "unix-sockets")]
         Stream::Unix(s) => s.as_fd(),
      }
   }
}

impl From<TcpStream> for Stream {
   fn from(s: TcpStream) -> Self {
      Stream::Tcp(s)
   }
}

#[cfg(feature = "unix-sockets")]
impl From<UnixStream> for Stream {
   fn from(s: UnixStream) -> Self {
      Stream::Unix(s)
   }
}

/// Where a worker takes connections that another one accepted.
pub struct Seat {
   clients: AtomicUsize,
   arrivals: crossbeam_queue::SegQueue<Arrival>,
   waker: Arc<mio::Waker>,
   brief: Arc<AtomicUsize>,
}

/// Counts one connection for a worker, from the choice of the worker until it closes.
pub struct Place(Arc<Seat>, u64);

pub type Arrival = (Stream, Place);

impl Seat {
   pub fn next_arrival(&self) -> Option<Arrival> {
      self.arrivals.pop()
   }
}

impl Place {
   fn take(seat: &Arc<Seat>) -> Self {
      seat.clients.fetch_add(1, Ordering::Relaxed);
      Self(Arc::clone(seat), approx_now_ms())
   }
}

impl Drop for Place {
   fn drop(&mut self) {
      self.0.clients.fetch_sub(1, Ordering::Relaxed);
      let brief = self.0.brief.load(Ordering::Relaxed);
      if brief < BRIEF_MAX && approx_now_ms().saturating_sub(self.1) < BRIEF_MS {
         self.0.brief.store(brief + 2, Ordering::Relaxed);
      }
   }
}

/// The seats of a server's workers. The kernel deals connections out by a hash, which
/// leaves some workers with several of them and others idle.
#[derive(Default)]
pub struct Seats {
   seats: parking_lot::Mutex<Vec<Arc<Seat>>>,
   /// Goes up by two for each connection that closed soon and down by one for each new one.
   brief: Arc<AtomicUsize>,
}

/// While `brief` is over half of this, clients come and go too fast to be worth handing over.
const BRIEF_MAX: usize = 16;
const BRIEF_MS: u64 = 100;

impl Seats {
   pub fn join(&self, waker: Arc<mio::Waker>) -> Arc<Seat> {
      let seat = Arc::new(Seat {
         clients: AtomicUsize::new(0),
         arrivals: Default::default(),
         waker,
         brief: Arc::clone(&self.brief),
      });
      self.seats.lock().push(Arc::clone(&seat));
      seat
   }

   /// The worker of `seat` runs no more commands.
   pub fn leave(&self, seat: &Arc<Seat>) {
      self.seats.lock().retain(|other| !Arc::ptr_eq(other, seat));
   }

   /// Wakes the workers and waits, for at most `limit`, until all have left.
   pub fn wait_until_empty(&self, limit: Duration) -> bool {
      let end = Instant::now() + limit;
      for seat in self.seats.lock().iter() {
         let _ = seat.waker.wake();
      }
      while !self.seats.lock().is_empty() {
         if Instant::now() >= end {
            return false;
         }
         std::thread::sleep(Duration::from_millis(1));
      }
      true
   }

   /// Hands `stream` to the worker with the fewest connections, or returns it if no
   /// worker has fewer than `mine`.
   pub fn assign(&self, mine: &Arc<Seat>, stream: Stream) -> Option<Arrival> {
      let clients = |seat: &Arc<Seat>| seat.clients.load(Ordering::Relaxed);
      let brief = self.brief.load(Ordering::Relaxed);
      if brief != 0 {
         self.brief.store(brief - 1, Ordering::Relaxed);
      }
      if brief > BRIEF_MAX / 2 {
         return Some((stream, Place::take(mine)));
      }
      let seats = self.seats.lock();
      let least = seats.iter().min_by_key(|seat| clients(seat));
      let Some(seat) = least.filter(|seat| clients(seat) < clients(mine)) else {
         return Some((stream, Place::take(mine)));
      };
      seat.arrivals.push((stream, Place::take(seat)));
      let _ = seat.waker.wake();
      None
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn connections_go_to_the_worker_with_the_fewest() {
      let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
      let stream = || {
         let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
         Stream::Tcp(TcpStream::from_std(client))
      };
      let poll = mio::Poll::new().unwrap();
      let waker = Arc::new(mio::Waker::new(poll.registry(), Token(1)).unwrap());
      let seats = Seats::default();
      let workers: Vec<_> = (0..3).map(|_| seats.join(Arc::clone(&waker))).collect();
      let counts = || {
         workers
            .iter()
            .map(|seat| seat.clients.load(Ordering::Relaxed))
            .collect::<Vec<_>>()
      };

      // One worker accepts them all, before any other takes its share.
      let mut kept: Vec<_> = (0..9)
         .filter_map(|_| seats.assign(&workers[0], stream()))
         .collect();
      assert_eq!((kept.len(), counts()), (3, vec![3, 3, 3]));

      // The next one goes where a connection has closed, even one still on its way.
      drop(workers[2].next_arrival().unwrap());
      assert_eq!(counts(), [3, 3, 2]);
      assert!(seats.assign(&workers[1], stream()).is_none());
      kept.clear();
      assert_eq!(counts(), [0, 3, 3]);
      assert!(seats.assign(&workers[0], stream()).is_some());

      // Clients that come and go stay where they are, until some stay longer.
      seats.brief.store(BRIEF_MAX, Ordering::Relaxed);
      let kept: Vec<_> = (0..20)
         .filter_map(|_| seats.assign(&workers[1], stream()))
         .collect();
      assert_eq!(kept.len(), BRIEF_MAX / 2);
      assert_eq!(counts(), [8, 11, 7]);
      crate::storage::value::tick_clock();
      seats.brief.store(0, Ordering::Relaxed);
      drop(Place::take(&workers[0]));
      assert_eq!(seats.brief.load(Ordering::Relaxed), 2);
   }
}
