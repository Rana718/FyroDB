//! Message body framing: content-length, chunked, or read-until-close.
//! Pulls decoded bytes incrementally so SSE can be relayed as it arrives.

use super::message::Headers;
use std::io::{self, BufRead};

const MAX_TRAILERS: usize = 64;

fn bad(msg: &'static str) -> io::Error {
   io::Error::new(io::ErrorKind::InvalidData, msg)
}

#[derive(Debug)]
pub enum Chunk {
   /// Expecting a size line.
   Size,
   /// Inside a chunk with this many bytes left.
   Data(u64),
   /// Expecting the CRLF that ends a chunk.
   DataEnd,
   Done,
}

#[derive(Debug)]
pub enum BodyReader {
   Length(u64),
   Chunked(Chunk),
   UntilClose,
   Empty,
}

impl BodyReader {
   pub fn is_keep_alive_reusable(&self) -> bool {
      matches!(
         self,
         Self::Empty | Self::Length(0) | Self::Chunked(Chunk::Done)
      )
   }

   /// Requests without framing headers have no body.
   pub fn for_request(h: &Headers) -> io::Result<Self> {
      if h.has_token("transfer-encoding", "chunked") {
         return Ok(Self::Chunked(Chunk::Size));
      }
      match h.get("content-length") {
         Some(v) => Ok(Self::Length(
            v.trim().parse().map_err(|_| bad("bad content-length"))?,
         )),
         None => Ok(Self::Empty),
      }
   }

   /// Responses without framing run until the connection closes.
   pub fn for_response(status: u16, h: &Headers, head_request: bool) -> io::Result<Self> {
      if head_request || status == 204 || status == 304 || (100..200).contains(&status) {
         return Ok(Self::Empty);
      }
      if h.has_token("transfer-encoding", "chunked") {
         return Ok(Self::Chunked(Chunk::Size));
      }
      match h.get("content-length") {
         Some(v) => Ok(Self::Length(
            v.trim().parse().map_err(|_| bad("bad content-length"))?,
         )),
         None => Ok(Self::UntilClose),
      }
   }

   /// Reads decoded body bytes; 0 means the body is complete.
   pub fn read(&mut self, r: &mut impl BufRead, buf: &mut [u8]) -> io::Result<usize> {
      match self {
         Self::Empty => Ok(0),
         Self::Length(0) => Ok(0),
         Self::Length(left) => {
            let want = (*left).min(buf.len() as u64) as usize;
            let n = r.read(&mut buf[..want])?;
            if n == 0 {
               return Err(io::Error::new(
                  io::ErrorKind::UnexpectedEof,
                  "body truncated",
               ));
            }
            *left -= n as u64;
            Ok(n)
         }
         Self::UntilClose => r.read(buf),
         Self::Chunked(state) => loop {
            match state {
               Chunk::Done => return Ok(0),
               Chunk::Size => {
                  let mut line = String::new();
                  if r.read_line(&mut line)? == 0 {
                     return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "chunk size missing",
                     ));
                  }
                  let hex = line.trim().split(';').next().unwrap_or("");
                  let size = u64::from_str_radix(hex, 16).map_err(|_| bad("bad chunk size"))?;
                  if size == 0 {
                     // Trailers until the blank line.
                     let mut trailers = 0usize;
                     loop {
                        let mut t = String::new();
                        if r.read_line(&mut t)? == 0 || t.trim().is_empty() {
                           break;
                        }
                        trailers += 1;
                        if trailers > MAX_TRAILERS {
                           return Err(bad("too many chunked trailers"));
                        }
                     }
                     *state = Chunk::Done;
                  } else {
                     *state = Chunk::Data(size);
                  }
               }
               Chunk::Data(left) => {
                  let want = (*left).min(buf.len() as u64) as usize;
                  let n = r.read(&mut buf[..want])?;
                  if n == 0 {
                     return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "chunk truncated",
                     ));
                  }
                  *left -= n as u64;
                  if *left == 0 {
                     *state = Chunk::DataEnd;
                  }
                  return Ok(n);
               }
               Chunk::DataEnd => {
                  let mut crlf = String::new();
                  r.read_line(&mut crlf)?;
                  *state = Chunk::Size;
               }
            }
         },
      }
   }

   /// Drains the whole body, bounded by `max`.
   pub fn read_all(&mut self, r: &mut impl BufRead, max: usize) -> io::Result<Vec<u8>> {
      let mut out = Vec::new();
      let mut buf = [0u8; 16 * 1024];
      loop {
         let n = self.read(r, &mut buf)?;
         if n == 0 {
            return Ok(out);
         }
         if out.len() + n > max {
            return Err(bad("body exceeds limit"));
         }
         out.extend_from_slice(&buf[..n]);
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use std::io::BufReader;

   #[test]
   fn decodes_chunked_with_extensions_and_trailers() {
      let raw = b"4;ext=1\r\nWiki\r\n5\r\npedia\r\n0\r\nX-Trailer: y\r\n\r\n";
      let mut r = BufReader::new(&raw[..]);
      let mut b = BodyReader::Chunked(Chunk::Size);
      assert_eq!(b.read_all(&mut r, 100).unwrap(), b"Wikipedia");
   }

   #[test]
   fn length_and_close_delimited() {
      let mut r = BufReader::new(&b"abcdef"[..]);
      assert_eq!(BodyReader::Length(3).read_all(&mut r, 10).unwrap(), b"abc");
      assert_eq!(BodyReader::UntilClose.read_all(&mut r, 10).unwrap(), b"def");
      let mut r = BufReader::new(&b"ab"[..]);
      assert!(BodyReader::Length(3).read_all(&mut r, 10).is_err());
   }
}
