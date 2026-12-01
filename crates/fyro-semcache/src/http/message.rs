//! Minimal HTTP/1.1 messages: request parsing for the listener and
//! response serialization, with bounded header and body sizes.

use super::body::BodyReader;
use std::io::{self, BufRead, Read, Write};

const MAX_HEAD: usize = 64 * 1024;
const MAX_HEADERS: usize = 128;

#[derive(Clone, Debug, Default)]
pub struct Headers(Vec<(String, String)>);

impl Headers {
   pub fn get(&self, name: &str) -> Option<&str> {
      self
         .0
         .iter()
         .find(|(k, _)| k.eq_ignore_ascii_case(name))
         .map(|(_, v)| v.as_str())
   }

   pub fn set(&mut self, name: &str, value: impl Into<String>) {
      self.remove(name);
      self.0.push((name.to_string(), value.into()));
   }

   pub fn push(&mut self, name: &str, value: impl Into<String>) {
      self.0.push((name.to_string(), value.into()));
   }

   pub fn remove(&mut self, name: &str) {
      self.0.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
   }

   pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
      self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
   }

   pub fn has_token(&self, name: &str, token: &str) -> bool {
      self
         .get(name)
         .is_some_and(|v| v.split(',').any(|t| t.trim().eq_ignore_ascii_case(token)))
   }

   /// Iterate headers excluding hop-by-hop and framing headers without allocating.
   pub fn iter_end_to_end(&self) -> impl Iterator<Item = (&str, &str)> {
      const HOP: [&str; 9] = [
         "connection",
         "keep-alive",
         "proxy-connection",
         "transfer-encoding",
         "te",
         "trailer",
         "upgrade",
         "content-length",
         "host",
      ];
      self
         .0
         .iter()
         .filter(|(k, _)| !HOP.iter().any(|h| k.eq_ignore_ascii_case(h)))
         .map(|(k, v)| (k.as_str(), v.as_str()))
   }

   /// Copy without hop-by-hop and framing headers, which every hop sets.
   pub fn end_to_end(&self) -> Headers {
      Headers(
         self
            .iter_end_to_end()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
      )
   }
}

#[derive(Debug)]
pub struct Request {
   pub method: String,
   pub path: String,
   pub version_11: bool,
   pub headers: Headers,
   pub body: Vec<u8>,
}

impl Request {
   pub fn keep_alive(&self) -> bool {
      if self.headers.has_token("connection", "close") {
         return false;
      }
      self.version_11 || self.headers.has_token("connection", "keep-alive")
   }

   /// Path without the query string.
   pub fn route(&self) -> &str {
      self.path.split('?').next().unwrap_or("")
   }
}

fn bad(msg: &str) -> io::Error {
   io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

/// Reads one CRLF line into reusable `buf`, bounded by `budget`.
fn read_line_into<'a>(
   r: &mut impl BufRead,
   budget: &mut usize,
   buf: &'a mut Vec<u8>,
) -> io::Result<Option<&'a str>> {
   buf.clear();
   let n = r.by_ref().take(*budget as u64 + 1).read_until(b'\n', buf)?;
   if n == 0 {
      return Ok(None);
   }
   if n > *budget {
      return Err(bad("request head too large"));
   }
   *budget -= n;
   while matches!(buf.last(), Some(b'\n' | b'\r')) {
      buf.pop();
   }
   std::str::from_utf8(buf)
      .map(Some)
      .map_err(|_| bad("non-UTF-8 request head"))
}

#[inline]
fn method_upper(method: &str) -> String {
   if method.bytes().all(|b| b.is_ascii_uppercase()) {
      return method.to_string();
   }
   let mut buf = [0u8; 16];
   if method.len() <= buf.len() {
      for (d, b) in buf.iter_mut().zip(method.bytes()) {
         *d = b.to_ascii_uppercase();
      }
      // SAFETY: ASCII uppercase preserves UTF-8 validity of ASCII bytes.
      if method.is_ascii() {
         return unsafe { std::str::from_utf8_unchecked(&buf[..method.len()]) }.to_string();
      }
   }
   method.to_ascii_uppercase()
}

pub fn read_headers(r: &mut impl BufRead, budget: &mut usize) -> io::Result<Headers> {
   let mut headers = Headers::default();
   let mut buf = Vec::with_capacity(128);
   loop {
      let line =
         read_line_into(r, budget, &mut buf)?.ok_or_else(|| bad("unexpected end of headers"))?;
      if line.is_empty() {
         return Ok(headers);
      }
      let (name, value) = line
         .split_once(':')
         .ok_or_else(|| bad("malformed header"))?;
      if headers.0.len() >= MAX_HEADERS {
         return Err(bad("too many headers"));
      }
      headers.push(name.trim(), value.trim());
   }
}

/// Parses one complete request directly from a framed byte slice, returning `(req, bytes_consumed)`.
pub fn parse_request_slice(raw: &[u8], max_body: usize) -> io::Result<Option<(Request, usize)>> {
   let lead = raw
      .iter()
      .take_while(|b| matches!(b, b'\r' | b'\n'))
      .count();
   let buf = &raw[lead..];
   if buf.is_empty() {
      return Ok(None);
   }
   let Some(end) = buf
      .windows(4)
      .position(|w| w == b"\r\n\r\n")
      .map(|i| i + 4)
      .or_else(|| buf.windows(2).position(|w| w == b"\n\n").map(|i| i + 2))
   else {
      return Ok(None);
   };
   if end > MAX_HEAD {
      return Err(bad("request head too large"));
   }
   let head_str = std::str::from_utf8(&buf[..end]).map_err(|_| bad("non-UTF-8 request head"))?;
   let mut lines = head_str.split('\n').map(|l| l.trim_end_matches('\r'));
   let req_line = lines.next().unwrap_or("");
   let mut it = req_line.split_whitespace();
   let (Some(method), Some(path), Some(version)) = (it.next(), it.next(), it.next()) else {
      return Err(bad("malformed request line"));
   };
   let version_11 = match version {
      "HTTP/1.1" => true,
      "HTTP/1.0" => false,
      _ => return Err(bad("unsupported HTTP version")),
   };
   let mut headers = Headers::default();
   for line in lines {
      if line.is_empty() {
         break;
      }
      let (name, value) = line
         .split_once(':')
         .ok_or_else(|| bad("malformed header"))?;
      if headers.0.len() >= MAX_HEADERS {
         return Err(bad("too many headers"));
      }
      headers.push(name.trim(), value.trim());
   }
   let reader = BodyReader::for_request(&headers)?;
   match reader {
      BodyReader::Empty => Ok(Some((
         Request {
            method: method_upper(method),
            path: path.to_string(),
            version_11,
            headers,
            body: Vec::new(),
         },
         lead + end,
      ))),
      BodyReader::Length(len) => {
         let len = len as usize;
         if len > max_body {
            return Err(bad("request body too large"));
         }
         if buf.len() < end + len {
            return Ok(None);
         }
         Ok(Some((
            Request {
               method: method_upper(method),
               path: path.to_string(),
               version_11,
               headers,
               body: buf[end..end + len].to_vec(),
            },
            lead + end + len,
         )))
      }
      mut chunked => {
         let mut cursor = &buf[end..];
         let mut body = Vec::new();
         let mut chunk = [0u8; 16 * 1024];
         loop {
            let n = chunked.read(&mut cursor, &mut chunk)?;
            if n == 0 {
               break;
            }
            if body.len() + n > max_body {
               return Err(bad("request body too large"));
            }
            body.extend_from_slice(&chunk[..n]);
         }
         Ok(Some((
            Request {
               method: method_upper(method),
               path: path.to_string(),
               version_11,
               headers,
               body,
            },
            raw.len() - cursor.len(),
         )))
      }
   }
}

/// Reads next request (`Ok(None)` on clean close); sends `100 Continue` via `interim`.
pub fn read_request(
   r: &mut impl BufRead,
   interim: &mut impl Write,
   max_body: usize,
) -> io::Result<Option<Request>> {
   let mut budget = MAX_HEAD;
   let mut line_buf = Vec::with_capacity(128);
   let (method, path, version_11) = loop {
      match read_line_into(r, &mut budget, &mut line_buf)? {
         None => return Ok(None),
         Some("") => continue,
         Some(l) => {
            let mut it = l.split_whitespace();
            let (Some(m), Some(p), Some(v)) = (it.next(), it.next(), it.next()) else {
               return Err(bad("malformed request line"));
            };
            let v11 = match v {
               "HTTP/1.1" => true,
               "HTTP/1.0" => false,
               _ => return Err(bad("unsupported HTTP version")),
            };
            break (method_upper(m), p.to_string(), v11);
         }
      }
   };
   let headers = read_headers(r, &mut budget)?;
   if headers.has_token("expect", "100-continue") && version_11 {
      interim.write_all(b"HTTP/1.1 100 Continue\r\n\r\n")?;
      interim.flush()?;
   }
   let mut reader = BodyReader::for_request(&headers)?;
   let mut body = Vec::new();
   let mut chunk = [0u8; 16 * 1024];
   loop {
      let n = reader.read(r, &mut chunk)?;
      if n == 0 {
         break;
      }
      if body.len() + n > max_body {
         return Err(bad("request body too large"));
      }
      body.extend_from_slice(&chunk[..n]);
   }
   Ok(Some(Request {
      method,
      path,
      version_11,
      headers,
      body,
   }))
}

pub fn reason(status: u16) -> &'static str {
   match status {
      100 => "Continue",
      200 => "OK",
      201 => "Created",
      204 => "No Content",
      400 => "Bad Request",
      401 => "Unauthorized",
      403 => "Forbidden",
      404 => "Not Found",
      405 => "Method Not Allowed",
      413 => "Payload Too Large",
      429 => "Too Many Requests",
      500 => "Internal Server Error",
      502 => "Bad Gateway",
      503 => "Service Unavailable",
      504 => "Gateway Timeout",
      _ => "Status",
   }
}

/// A fully buffered response.
#[derive(Debug, Clone)]
pub struct Response {
   pub status: u16,
   pub headers: Headers,
   pub body: std::sync::Arc<[u8]>,
}

impl Response {
   pub fn new(status: u16, content_type: &str, body: impl Into<std::sync::Arc<[u8]>>) -> Self {
      let mut headers = Headers::default();
      headers.set("content-type", content_type);
      Self {
         status,
         headers,
         body: body.into(),
      }
   }

   pub fn json(status: u16, value: &serde_json::Value) -> Self {
      Self::new(status, "application/json", value.to_string().into_bytes())
   }

   /// OpenAI-shaped error body.
   pub fn error(status: u16, message: &str) -> Self {
      Self::json(
         status,
         &serde_json::json!({
            "error": {"message": message, "type": "fyro_semcache_error", "code": status}
         }),
      )
   }

   pub fn write_to(&self, w: &mut impl Write, keep_alive: bool) -> io::Result<()> {
      write_head(
         w,
         self.status,
         &self.headers,
         Some(self.body.len()),
         keep_alive,
      )?;
      w.write_all(&self.body)?;
      w.flush()
   }
}

/// Status line and headers without allocating cloned header Vec.
pub fn write_head(
   w: &mut impl Write,
   status: u16,
   headers: &Headers,
   len: Option<usize>,
   keep_alive: bool,
) -> io::Result<()> {
   let mut head = Vec::with_capacity(256);
   let _ = write!(head, "HTTP/1.1 {status} {}\r\n", reason(status));
   for (k, v) in headers.iter_end_to_end() {
      head.extend_from_slice(k.as_bytes());
      head.extend_from_slice(b": ");
      head.extend_from_slice(v.as_bytes());
      head.extend_from_slice(b"\r\n");
   }
   match len {
      Some(n) => {
         let _ = write!(head, "content-length: {n}\r\n");
      }
      None => head.extend_from_slice(b"transfer-encoding: chunked\r\n"),
   }
   head.extend_from_slice(if keep_alive {
      b"connection: keep-alive\r\n\r\n"
   } else {
      b"connection: close\r\n\r\n"
   });
   w.write_all(&head)
}

/// One chunk of a chunked body; an empty slice is a no-op (use
/// `write_last_chunk` to finish).
pub fn write_chunk(w: &mut impl Write, data: &[u8]) -> io::Result<()> {
   if data.is_empty() {
      return Ok(());
   }
   write!(w, "{:x}\r\n", data.len())?;
   w.write_all(data)?;
   w.write_all(b"\r\n")?;
   w.flush()
}

pub fn write_last_chunk(w: &mut impl Write) -> io::Result<()> {
   w.write_all(b"0\r\n\r\n")?;
   w.flush()
}

#[cfg(test)]
mod tests {
   use super::*;
   use std::io::BufReader;

   #[test]
   fn parses_length_and_chunked_requests() {
      let raw = b"POST /v1/chat/completions HTTP/1.1\r\nHost: x\r\nContent-Length: 4\r\n\r\nbodyGET /h HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n";
      let mut r = BufReader::new(&raw[..]);
      let mut sink = Vec::new();
      let a = read_request(&mut r, &mut sink, 1024).unwrap().unwrap();
      assert_eq!(
         (a.method.as_str(), a.route(), a.body.as_slice()),
         ("POST", "/v1/chat/completions", &b"body"[..])
      );
      assert!(a.keep_alive());
      let b = read_request(&mut r, &mut sink, 1024).unwrap().unwrap();
      assert_eq!(b.body, b"abc");
      assert!(read_request(&mut r, &mut sink, 1024).unwrap().is_none());
      let mut r = BufReader::new(&b"POST / HTTP/1.1\r\nContent-Length: 10\r\n\r\n0123456789"[..]);
      assert!(read_request(&mut r, &mut sink, 4).is_err());
      assert!(sink.is_empty());
   }

   #[test]
   fn writes_framed_responses_without_hop_headers() {
      let mut resp = Response::new(200, "text/plain", b"hi".to_vec());
      resp.headers.push("Transfer-Encoding", "chunked");
      let mut out = Vec::new();
      resp.write_to(&mut out, false).unwrap();
      let s = String::from_utf8(out).unwrap();
      assert!(s.starts_with("HTTP/1.1 200 OK\r\n"));
      assert!(s.contains("content-length: 2\r\n"));
      assert!(!s.to_ascii_lowercase().contains("transfer-encoding"));
      assert!(s.ends_with("\r\n\r\nhi"));
   }
}
