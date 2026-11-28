//! io_uring `IORING_OP_SEND` write path batched per loop turn with eventfd wakeup (`--features io-uring`).
//! Kernel-owned buffers move to `Client::inflight` or `orphans` until reaped (`proofs/verus`).

use io_uring::{IoUring, opcode, types};
use std::collections::HashMap;
use std::io;
use std::os::fd::RawFd;

pub struct SendRing {
   ring: IoUring,
   eventfd: RawFd,
   /// Buffers of sends whose connection closed before completion.
   orphans: HashMap<u64, Vec<u8>>,
   unsubmitted: usize,
}

/// `user_data` = slot (high 32 bits) | generation (low 32 bits).
pub fn user_data(slot: usize, generation: u64) -> u64 {
   ((slot as u64) << 32) | (generation & 0xFFFF_FFFF)
}

pub fn split_user_data(ud: u64) -> (usize, u32) {
   ((ud >> 32) as usize, (ud & 0xFFFF_FFFF) as u32)
}

impl SendRing {
   pub fn new(entries: u32) -> io::Result<Self> {
      let ring = IoUring::new(entries)?;
      let eventfd = unsafe { libc::eventfd(0, libc::EFD_NONBLOCK | libc::EFD_CLOEXEC) };
      if eventfd < 0 {
         return Err(io::Error::last_os_error());
      }
      if let Err(e) = ring.submitter().register_eventfd(eventfd) {
         unsafe { libc::close(eventfd) };
         return Err(e);
      }
      Ok(Self {
         ring,
         eventfd,
         orphans: HashMap::new(),
         unsubmitted: 0,
      })
   }

   pub fn eventfd(&self) -> RawFd {
      self.eventfd
   }

   /// Queues a send of `buf`. # Safety: `buf` must stay alive and unmutated until reaped
   /// via [`SendRing::reap`] (kept in `Client::inflight` or [`SendRing::orphan`]).
   pub unsafe fn push_send(&mut self, fd: RawFd, buf: &[u8], ud: u64) -> io::Result<()> {
      let entry = opcode::Send::new(types::Fd(fd), buf.as_ptr(), buf.len() as u32)
         .flags(libc::MSG_NOSIGNAL)
         .build()
         .user_data(ud);
      loop {
         // SAFETY: caller ensures `buf` outlives the op; SQ handle drops immediately publishing the SQE.
         let pushed = unsafe { self.ring.submission().push(&entry) }.is_ok();
         if pushed {
            self.unsubmitted += 1;
            return Ok(());
         }
         // Queue full: flush it to the kernel and retry.
         self.ring.submit()?;
         self.unsubmitted = 0;
      }
   }

   /// Submits everything queued this loop turn.
   pub fn submit(&mut self) -> io::Result<()> {
      if self.unsubmitted > 0 {
         self.ring.submit()?;
         self.unsubmitted = 0;
      }
      Ok(())
   }

   /// Keeps a closed connection's in-flight buffer alive until completion.
   pub fn orphan(&mut self, ud: u64, buf: Vec<u8>) {
      self.orphans.insert(ud, buf);
   }

   /// Drains eventfd and returns `(user_data, result)` for live sockets; frees completed orphans.
   pub fn reap(&mut self) -> Vec<(u64, i32)> {
      let mut counter = 0u64;
      // SAFETY: reading 8 bytes into a u64 from our own eventfd.
      unsafe {
         libc::read(self.eventfd, (&mut counter as *mut u64).cast(), 8);
      }
      let mut out = Vec::new();
      for cqe in self.ring.completion() {
         let ud = cqe.user_data();
         if self.orphans.remove(&ud).is_some() {
            continue;
         }
         out.push((ud, cqe.result()));
      }
      out
   }
}

impl Drop for SendRing {
   fn drop(&mut self) {
      unsafe { libc::close(self.eventfd) };
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn user_data_round_trips() {
      let ud = user_data(77, 0x1_0000_0005);
      assert_eq!(split_user_data(ud), (77, 5));
   }
}
