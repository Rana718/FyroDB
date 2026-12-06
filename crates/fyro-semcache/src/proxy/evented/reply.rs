//! Worker-to-loop HTTP frame channel (`ChannelSink`) tagged with `(slot, generation)`
//! so late chunks for a closed or reused connection slot are discarded.

use crate::http::Headers;
use crate::http::message::{write_chunk, write_head};
use crate::proxy::sink::ResponseSink;
use mio::Waker;
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::Sender;

#[derive(Debug)]
pub enum Out {
   /// Bytes to append to the write queue.
   Bytes(Vec<u8>),
   /// The response is complete; `close` when the connection must end.
   Done { close: bool },
   /// The response broke mid-way (upstream failure, worker panic).
   Abort,
}

#[derive(Debug)]
pub struct Outbound {
   pub slot: usize,
   pub generation: u64,
   pub out: Out,
}

/// Lets the loop tell a worker its client went away.
#[derive(Clone, Default)]
pub struct Cancel(Arc<AtomicBool>);

impl Cancel {
   pub fn cancel(&self) {
      self.0.store(true, Ordering::Release);
   }

   pub fn is_cancelled(&self) -> bool {
      self.0.load(Ordering::Acquire)
   }
}

pub struct ChannelSink {
   tx: Sender<Outbound>,
   waker: Arc<Waker>,
   slot: usize,
   generation: u64,
   keep_alive: bool,
   chunked: bool,
   cancel: Cancel,
   ended: bool,
}

impl ChannelSink {
   pub fn new(
      tx: Sender<Outbound>,
      waker: Arc<Waker>,
      slot: usize,
      generation: u64,
      keep_alive: bool,
      cancel: Cancel,
   ) -> Self {
      Self {
         tx,
         waker,
         slot,
         generation,
         keep_alive,
         chunked: false,
         cancel,
         ended: false,
      }
   }

   fn send(&self, out: Out) -> io::Result<()> {
      if self.cancel.is_cancelled() {
         return Err(io::Error::new(
            io::ErrorKind::BrokenPipe,
            "client went away",
         ));
      }
      self
         .tx
         .send(Outbound {
            slot: self.slot,
            generation: self.generation,
            out,
         })
         .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "event loop gone"))?;
      let _ = self.waker.wake();
      Ok(())
   }

   /// Ends the exchange: success keeps the connection per keep-alive,
   /// failure aborts it.
   pub fn complete(mut self, result: io::Result<()>) {
      self.ended = true;
      let out = match result {
         Ok(()) => Out::Done {
            close: !self.keep_alive,
         },
         Err(_) => Out::Abort,
      };
      // The client may already be gone; nothing left to do then.
      let _ = self.tx.send(Outbound {
         slot: self.slot,
         generation: self.generation,
         out,
      });
      let _ = self.waker.wake();
   }
}

impl Drop for ChannelSink {
   fn drop(&mut self) {
      if !self.ended {
         let _ = self.tx.send(Outbound {
            slot: self.slot,
            generation: self.generation,
            out: Out::Abort,
         });
         let _ = self.waker.wake();
      }
   }
}

impl ResponseSink for ChannelSink {
   fn is_cancelled(&self) -> bool {
      self.cancel.is_cancelled()
   }

   fn head(&mut self, status: u16, headers: &Headers, len: Option<usize>) -> io::Result<()> {
      self.chunked = len.is_none();
      let mut v = Vec::with_capacity(256);
      write_head(&mut v, status, headers, len, self.keep_alive)?;
      self.send(Out::Bytes(v))
   }

   fn body(&mut self, data: &[u8]) -> io::Result<()> {
      if data.is_empty() {
         return Ok(());
      }
      let v = if self.chunked {
         let mut v = Vec::with_capacity(data.len() + 16);
         write_chunk(&mut v, data)?;
         v
      } else {
         data.to_vec()
      };
      self.send(Out::Bytes(v))
   }

   fn finish(&mut self) -> io::Result<()> {
      if self.chunked {
         self.send(Out::Bytes(b"0\r\n\r\n".to_vec()))
      } else {
         Ok(())
      }
   }
}
