use std::io::{self, IoSlice, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use socket2::{Domain, Protocol, Socket, Type};

use super::{Frame, FrameCodec, ProtocolError};

pub struct PeerConnection {
   stream: TcpStream,
   codec: FrameCodec,
}

impl PeerConnection {
   pub fn connect(
      address: SocketAddr,
      timeout: Duration,
      codec: FrameCodec,
   ) -> Result<Self, ProtocolError> {
      let deadline = Instant::now()
         .checked_add(timeout)
         .unwrap_or_else(|| Instant::now() + Duration::from_secs(365 * 86_400));
      let never_cancel = AtomicBool::new(false);
      let peer = Self::connect_cancellable(address, deadline, codec, &never_cancel)?;
      peer.finish_handshake(Some(timeout))?;
      peer.set_read_timeout(Some(timeout))?;
      Ok(peer)
   }

   /// Opens a deadline-bounded, cancellable non-blocking TCP connection; finish
   /// with [`PeerConnection::finish_handshake`].
   pub fn connect_cancellable(
      address: SocketAddr,
      deadline: Instant,
      codec: FrameCodec,
      shutdown: &AtomicBool,
   ) -> Result<Self, ProtocolError> {
      if shutdown.load(Ordering::Acquire) {
         return Err(io::Error::new(io::ErrorKind::ConnectionAborted, "connect cancelled").into());
      }
      if Instant::now() >= deadline {
         return Err(io::Error::new(io::ErrorKind::TimedOut, "connect timed out").into());
      }
      let socket = Socket::new(
         Domain::for_address(address),
         Type::STREAM,
         Some(Protocol::TCP),
      )?;
      socket.set_nonblocking(true)?;
      socket.set_tcp_nodelay(true)?;
      match socket.connect(&address.into()) {
         Ok(()) => {}
         Err(err) if is_connect_in_progress(&err) => loop {
            wait_socket_ready(&socket, true, deadline, shutdown)?;
            if let Some(sock_err) = socket.take_error()? {
               return Err(sock_err.into());
            }
            match socket.peer_addr() {
               Ok(_) => break,
               Err(err) if err.kind() == io::ErrorKind::NotConnected => continue,
               Err(err) => return Err(err.into()),
            }
         },
         Err(err) => return Err(err.into()),
      }
      let stream: TcpStream = socket.into();
      Ok(Self { stream, codec })
   }

   pub fn finish_handshake(&self, write_timeout: Option<Duration>) -> Result<(), ProtocolError> {
      self.stream.set_nonblocking(false)?;
      self.stream.set_read_timeout(None)?;
      self.stream.set_write_timeout(write_timeout)?;
      Ok(())
   }

   pub fn send_until(
      &mut self,
      frame: &Frame,
      deadline: Instant,
      shutdown: &AtomicBool,
   ) -> Result<(), ProtocolError> {
      let mut stream = DeadlineStream {
         stream: &mut self.stream,
         deadline,
         shutdown,
      };
      self.codec.write_frame(&mut stream, frame)
   }

   pub fn receive_until(
      &mut self,
      deadline: Instant,
      shutdown: &AtomicBool,
   ) -> Result<Frame, ProtocolError> {
      let mut stream = DeadlineStream {
         stream: &mut self.stream,
         deadline,
         shutdown,
      };
      self.codec.read_frame(&mut stream)
   }

   pub fn from_stream(stream: TcpStream, codec: FrameCodec) -> Result<Self, ProtocolError> {
      stream.set_nodelay(true)?;
      Ok(Self { stream, codec })
   }

   pub fn send(&mut self, frame: &Frame) -> Result<(), ProtocolError> {
      self.codec.write_frame(&mut self.stream, frame)
   }

   /// Send a batch of frames in one vectored syscall. The whole batch is
   /// retried on reconnect, matching single-frame semantics.
   pub fn send_batch(
      &mut self,
      frames: &[Frame],
      scratch: &mut Vec<[u8; 48]>,
   ) -> Result<(), ProtocolError> {
      self.codec.write_frames(&mut self.stream, frames, scratch)
   }

   pub fn receive(&mut self) -> Result<Frame, ProtocolError> {
      self.codec.read_frame(&mut self.stream)
   }

   pub fn peer_addr(&self) -> Result<SocketAddr, ProtocolError> {
      Ok(self.stream.peer_addr()?)
   }

   pub fn try_clone(&self) -> Result<Self, ProtocolError> {
      Ok(Self {
         stream: self.stream.try_clone()?,
         codec: self.codec.clone(),
      })
   }

   pub fn set_read_timeout(&self, timeout: Option<Duration>) -> Result<(), ProtocolError> {
      Ok(self.stream.set_read_timeout(timeout)?)
   }

   pub fn set_write_timeout(&self, timeout: Option<Duration>) -> Result<(), ProtocolError> {
      Ok(self.stream.set_write_timeout(timeout)?)
   }

   /// Breaks the connection once the other machine, not just its process, has
   /// left data unacknowledged for this long.
   pub fn set_unanswered_limit(&self, limit: Duration) -> io::Result<()> {
      #[cfg(target_os = "linux")]
      socket2::SockRef::from(&self.stream).set_tcp_user_timeout(Some(limit))?;
      #[cfg(not(target_os = "linux"))]
      let _ = limit;
      Ok(())
   }

   pub fn shutdown(&self) {
      let _ = self.stream.shutdown(std::net::Shutdown::Both);
   }
}

fn is_connect_in_progress(err: &io::Error) -> bool {
   if err.kind() == io::ErrorKind::WouldBlock {
      return true;
   }
   #[cfg(unix)]
   if err.raw_os_error() == Some(libc::EINPROGRESS) {
      return true;
   }
   false
}

#[cfg(unix)]
fn wait_socket_ready<S: std::os::unix::io::AsFd>(
   socket: &S,
   writable: bool,
   deadline: Instant,
   shutdown: &AtomicBool,
) -> io::Result<()> {
   use std::os::unix::io::AsRawFd;
   let events = if writable {
      libc::POLLOUT
   } else {
      libc::POLLIN
   };
   loop {
      if shutdown.load(Ordering::Acquire) {
         return Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "cluster socket operation cancelled",
         ));
      }
      let remaining = deadline.saturating_duration_since(Instant::now());
      if remaining.is_zero() {
         return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "cluster socket operation timed out",
         ));
      }
      let wait_ms = remaining
         .min(Duration::from_millis(10))
         .as_millis()
         .clamp(1, i32::MAX as u128) as i32;
      let mut pfd = libc::pollfd {
         fd: socket.as_fd().as_raw_fd(),
         events,
         revents: 0,
      };
      // SAFETY: `pfd` is a valid stack-allocated single-element `pollfd`.
      let rc = unsafe { libc::poll(&mut pfd, 1, wait_ms) };
      if rc > 0 {
         return Ok(());
      }
      if rc < 0 {
         let err = io::Error::last_os_error();
         if err.kind() == io::ErrorKind::Interrupted {
            continue;
         }
         return Err(err);
      }
   }
}

#[cfg(not(unix))]
fn wait_socket_ready<S>(
   _socket: &S,
   _writable: bool,
   deadline: Instant,
   shutdown: &AtomicBool,
) -> io::Result<()> {
   if shutdown.load(Ordering::Acquire) {
      return Err(io::Error::new(
         io::ErrorKind::ConnectionAborted,
         "cluster socket operation cancelled",
      ));
   }
   let remaining = deadline.saturating_duration_since(Instant::now());
   if remaining.is_zero() {
      return Err(io::Error::new(
         io::ErrorKind::TimedOut,
         "cluster socket operation timed out",
      ));
   }
   std::thread::sleep(remaining.min(Duration::from_millis(10)));
   Ok(())
}

struct DeadlineStream<'a> {
   stream: &'a mut TcpStream,
   deadline: Instant,
   shutdown: &'a AtomicBool,
}

impl DeadlineStream<'_> {
   fn check_active(&self) -> io::Result<()> {
      if self.shutdown.load(Ordering::Acquire) {
         return Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "cluster handshake cancelled",
         ));
      }
      if Instant::now() >= self.deadline {
         return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "cluster handshake timed out",
         ));
      }
      Ok(())
   }
}

impl Read for DeadlineStream<'_> {
   fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
      loop {
         self.check_active()?;
         match self.stream.read(buf) {
            Ok(n) => return Ok(n),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
               wait_socket_ready(&*self.stream, false, self.deadline, self.shutdown)?;
            }
            Err(err) => return Err(err),
         }
      }
   }
}

impl Write for DeadlineStream<'_> {
   fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
      loop {
         self.check_active()?;
         match self.stream.write(buf) {
            Ok(n) => return Ok(n),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
               wait_socket_ready(&*self.stream, true, self.deadline, self.shutdown)?;
            }
            Err(err) => return Err(err),
         }
      }
   }

   fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
      loop {
         self.check_active()?;
         match self.stream.write_vectored(bufs) {
            Ok(n) => return Ok(n),
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
               wait_socket_ready(&*self.stream, true, self.deadline, self.shutdown)?;
            }
            Err(err) => return Err(err),
         }
      }
   }

   fn flush(&mut self) -> io::Result<()> {
      self.stream.flush()
   }
}
