//! Per-connection state on the event loop.

use super::reply::Cancel;
use mio::net::TcpStream;
use std::io::{self, Read, Write};
use std::time::Instant;

/// A connection whose queued output exceeds this is cut off: the client is
/// not reading and the loop must not buffer without bound.
pub const MAX_WRITE_QUEUE: usize = 32 << 20;

pub struct Client {
   pub stream: TcpStream,
   pub generation: u64,
   /// Bytes received and not yet framed into a request.
   pub rbuf: Vec<u8>,
   pub rpos: usize,
   /// Bytes queued for the client.
   pub wbuf: Vec<u8>,
   pub wpos: usize,
   /// A worker is producing the response to the current request.
   pub busy: Option<Cancel>,
   /// `100 Continue` already sent for the request being received.
   pub sent_continue: bool,
   /// Close once `wbuf` drains.
   pub close_after_flush: bool,
   /// The peer half-closed; serve what is buffered, then close.
   pub peer_closed: bool,
   pub last_active: Instant,
   /// Buffer owned by an in-flight io_uring send (never touched until it
   /// completes).
   pub inflight: Option<Vec<u8>>,
   /// The kernel reported EAGAIN for an io_uring send: wait for writability.
   pub uring_wait_writable: bool,
}

pub enum ReadOutcome {
   /// Data (possibly none) arrived; the socket stays open.
   Open,
   /// The peer closed its side.
   Eof,
   /// Unrecoverable socket error.
   Failed,
}

impl Client {
   pub fn new(stream: TcpStream, generation: u64) -> Self {
      Self {
         stream,
         generation,
         rbuf: Vec::with_capacity(4096),
         rpos: 0,
         wbuf: Vec::new(),
         wpos: 0,
         busy: None,
         sent_continue: false,
         close_after_flush: false,
         peer_closed: false,
         last_active: Instant::now(),
         inflight: None,
         uring_wait_writable: false,
      }
   }

   pub fn unframed(&self) -> &[u8] {
      &self.rbuf[self.rpos..]
   }

   pub fn consume_read(&mut self, used: usize) {
      self.rpos += used;
      if self.rpos >= self.rbuf.len() {
         self.rbuf.clear();
         self.rpos = 0;
      } else if self.rpos > 64 * 1024 && self.rpos * 2 >= self.rbuf.len() {
         self.rbuf.drain(..self.rpos);
         self.rpos = 0;
      }
   }

   pub fn clear_read(&mut self) {
      self.rbuf.clear();
      self.rpos = 0;
   }

   #[cfg_attr(not(feature = "io-uring"), allow(dead_code))]
   pub fn take_write_buf(&mut self) -> Option<Vec<u8>> {
      if self.wpos >= self.wbuf.len() {
         self.wbuf.clear();
         self.wpos = 0;
         return None;
      }
      if self.wpos > 0 {
         self.wbuf.drain(..self.wpos);
         self.wpos = 0;
      }
      Some(std::mem::take(&mut self.wbuf))
   }

   /// Reads until the socket would block; `cap` bounds unframed input.
   pub fn read_available(&mut self, cap: usize) -> ReadOutcome {
      let mut chunk = [0u8; 16 * 1024];
      loop {
         if self.rbuf.len() - self.rpos > cap {
            return ReadOutcome::Open;
         }
         match self.stream.read(&mut chunk) {
            Ok(0) => return ReadOutcome::Eof,
            Ok(n) => {
               self.rbuf.extend_from_slice(&chunk[..n]);
               self.last_active = Instant::now();
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return ReadOutcome::Open,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => return ReadOutcome::Failed,
         }
      }
   }

   /// Readiness-based flush with `write(2)`; false on a socket error.
   pub fn flush_ready(&mut self) -> bool {
      let mut written = 0;
      let ok = loop {
         let start = self.wpos + written;
         if start >= self.wbuf.len() {
            break true;
         }
         match self.stream.write(&self.wbuf[start..]) {
            Ok(0) => break false,
            Ok(n) => written += n,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break true,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(_) => break false,
         }
      };
      self.wpos += written;
      if self.wpos >= self.wbuf.len() {
         self.wbuf.clear();
         self.wpos = 0;
      } else if self.wpos > 64 * 1024 && self.wpos * 2 >= self.wbuf.len() {
         self.wbuf.drain(..self.wpos);
         self.wpos = 0;
      }
      if written > 0 {
         self.last_active = Instant::now();
      }
      ok
   }

   pub fn queue(&mut self, bytes: &[u8]) {
      self.wbuf.extend_from_slice(bytes);
   }

   /// Nothing pending in either direction of the write path.
   pub fn output_drained(&self) -> bool {
      self.wpos >= self.wbuf.len() && self.inflight.is_none()
   }

   pub fn over_queue_limit(&self) -> bool {
      self.wbuf.len().saturating_sub(self.wpos) > MAX_WRITE_QUEUE
   }
}
