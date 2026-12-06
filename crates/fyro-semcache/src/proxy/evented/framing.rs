//! Incremental non-blocking HTTP/1.1 request framing over buffered bytes.

use crate::http::Request;
use crate::http::message::parse_request_slice;
use std::io;

/// Request heads larger than this are refused.
pub const MAX_HEAD: usize = 64 * 1024;

#[derive(Debug)]
pub enum Framed {
   /// More bytes needed; `expects_continue` when the client waits for a
   /// `100 Continue` before sending its body.
   Incomplete { expects_continue: bool },
   /// A request and how many buffered bytes it used.
   Request(Request, usize),
   /// Unrecoverable: reply with this status and close.
   Error(u16, String),
}

fn head_end(buf: &[u8]) -> Option<usize> {
   let crlf = buf.windows(4).position(|w| w == b"\r\n\r\n").map(|i| i + 4);
   let lf = buf.windows(2).position(|w| w == b"\n\n").map(|i| i + 2);
   match (crlf, lf) {
      (Some(a), Some(b)) => Some(a.min(b)),
      (a, b) => a.or(b),
   }
}

/// Header value lookup on raw head bytes (ASCII case-insensitive).
fn header_value<'a>(head: &'a [u8], name: &str) -> Option<&'a str> {
   head
      .split(|&b| b == b'\n')
      .filter_map(|line| std::str::from_utf8(line).ok())
      .find_map(|line| {
         let (k, v) = line.split_once(':')?;
         k.trim().eq_ignore_ascii_case(name).then(|| v.trim())
      })
}

#[inline]
fn contains_ascii_ci(hay: &str, needle: &[u8]) -> bool {
   hay.as_bytes()
      .windows(needle.len())
      .any(|w| w.eq_ignore_ascii_case(needle))
}

pub fn frame(buf: &[u8], max_body: usize) -> Framed {
   let lead = buf
      .iter()
      .take_while(|b| matches!(b, b'\r' | b'\n'))
      .count();
   let body = &buf[lead..];
   let Some(end) = head_end(body) else {
      return if body.len() > MAX_HEAD {
         Framed::Error(431, "request head too large".into())
      } else {
         Framed::Incomplete {
            expects_continue: false,
         }
      };
   };
   let head = &body[..end];
   let expects_continue =
      header_value(head, "expect").is_some_and(|v| v.eq_ignore_ascii_case("100-continue"));
   let chunked =
      header_value(head, "transfer-encoding").is_some_and(|v| contains_ascii_ci(v, b"chunked"));
   if !chunked && let Some(len) = header_value(head, "content-length") {
      let Ok(len) = len.parse::<usize>() else {
         return Framed::Error(400, "bad content-length".into());
      };
      if len > max_body {
         return Framed::Error(413, "request body too large".into());
      }
      if body.len() < end + len {
         return Framed::Incomplete { expects_continue };
      }
   }
   match parse_request_slice(buf, max_body) {
      Ok(Some((req, used))) => Framed::Request(req, used),
      Ok(None) => Framed::Incomplete { expects_continue },
      Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Framed::Incomplete { expects_continue },
      Err(e) => {
         let msg = e.to_string();
         let status = if msg.contains("too large") { 413 } else { 400 };
         Framed::Error(status, msg)
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn frames_partial_full_and_pipelined_requests() {
      let req = b"POST /v1/x HTTP/1.1\r\nContent-Length: 4\r\nExpect: 100-continue\r\n\r\nbody";
      for cut in [10, req.len() - 2] {
         match frame(&req[..cut], 1024) {
            Framed::Incomplete { expects_continue } => assert_eq!(expects_continue, cut > 60),
            other => panic!("cut {cut}: {other:?}"),
         }
      }
      let mut two = req.to_vec();
      two.extend_from_slice(b"GET /fyro/health HTTP/1.1\r\n\r\n");
      let Framed::Request(r, used) = frame(&two, 1024) else {
         panic!("expected a request");
      };
      assert_eq!((r.body.as_slice(), used), (&b"body"[..], req.len()));
      let Framed::Request(r2, _) = frame(&two[used..], 1024) else {
         panic!("expected the pipelined request");
      };
      assert_eq!(r2.route(), "/fyro/health");
      let chunked = b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nab";
      assert!(matches!(frame(chunked, 1024), Framed::Incomplete { .. }));
      assert!(matches!(
         frame(b"POST / HTTP/1.1\r\nContent-Length: 99\r\n\r\n", 10),
         Framed::Error(413, _)
      ));
      assert!(matches!(
         frame(b"BROKEN\r\n\r\n", 10),
         Framed::Error(400, _)
      ));
   }
}
