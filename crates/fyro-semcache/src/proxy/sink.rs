//! Abstract response sink shared between the threaded socket relay and evented channel path.

use crate::http::Headers;
use crate::http::Response;
use crate::http::message::{write_chunk, write_head, write_last_chunk};
use std::io::{self, Write};

pub trait ResponseSink {
   /// Status line and headers; `len = None` starts a chunked body.
   fn head(&mut self, status: u16, headers: &Headers, len: Option<usize>) -> io::Result<()>;
   /// Body bytes (framed as one chunk for chunked responses).
   fn body(&mut self, data: &[u8]) -> io::Result<()>;
   /// Ends the response (the terminating chunk for chunked bodies).
   fn finish(&mut self) -> io::Result<()>;
   fn is_cancelled(&self) -> bool {
      false
   }
}

/// A complete buffered response, head to end.
pub fn send_response(sink: &mut dyn ResponseSink, resp: &Response) -> io::Result<()> {
   sink.head(resp.status, &resp.headers, Some(resp.body.len()))?;
   sink.body(&resp.body)?;
   sink.finish()
}

/// Serializes HTTP/1.1 framing onto any writer (a socket, or a `Vec` the
/// event loop queues).
pub struct WriterSink<'a, W: Write> {
   w: &'a mut W,
   keep_alive: bool,
   chunked: bool,
}

impl<'a, W: Write> WriterSink<'a, W> {
   pub fn new(w: &'a mut W, keep_alive: bool) -> Self {
      Self {
         w,
         keep_alive,
         chunked: false,
      }
   }
}

impl<W: Write> ResponseSink for WriterSink<'_, W> {
   fn head(&mut self, status: u16, headers: &Headers, len: Option<usize>) -> io::Result<()> {
      self.chunked = len.is_none();
      write_head(self.w, status, headers, len, self.keep_alive)?;
      self.w.flush()
   }

   fn body(&mut self, data: &[u8]) -> io::Result<()> {
      if self.chunked {
         write_chunk(self.w, data)
      } else {
         self.w.write_all(data)
      }
   }

   fn finish(&mut self) -> io::Result<()> {
      if self.chunked {
         write_last_chunk(self.w)
      } else {
         self.w.flush()
      }
   }
}

/// Renders a whole response into bytes (event-loop inline replies).
pub fn render(resp: &Response, keep_alive: bool) -> Vec<u8> {
   let mut out = Vec::with_capacity(resp.body.len() + 256);
   let mut sink = WriterSink::new(&mut out, keep_alive);
   // Writing into a Vec cannot fail.
   let _ = send_response(&mut sink, resp);
   out
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn writer_sink_frames_fixed_and_chunked_bodies() {
      let mut out = Vec::new();
      {
         let mut s = WriterSink::new(&mut out, true);
         s.head(200, &Headers::default(), None).unwrap();
         s.body(b"abc").unwrap();
         s.finish().unwrap();
      }
      let text = String::from_utf8(out).unwrap();
      assert!(text.contains("transfer-encoding: chunked\r\n"));
      assert!(text.ends_with("3\r\nabc\r\n0\r\n\r\n"));
      let fixed = render(&Response::new(200, "text/plain", b"hi".to_vec()), false);
      assert!(
         String::from_utf8(fixed)
            .unwrap()
            .ends_with("connection: close\r\n\r\nhi")
      );
   }
}
