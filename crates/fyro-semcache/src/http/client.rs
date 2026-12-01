//! Upstream HTTP/1.1 client over plain TCP or TLS (`native-tls`), with
//! shared TLS context and a bounded idle keep-alive connection pool.

use super::body::BodyReader;
use super::message::{Headers, read_headers};
use super::url::UpstreamUrl;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::os::fd::AsRawFd;
use std::sync::Arc;
use std::time::{Duration, Instant};

const MAX_IDLE_PER_HOST: usize = 32;
const MAX_IDLE_AGE: Duration = Duration::from_secs(30);
const MAX_DNS_AGE: Duration = Duration::from_secs(30);

pub enum Conn {
   Plain(TcpStream),
   Tls(Box<native_tls::TlsStream<TcpStream>>),
}

impl Conn {
   fn as_tcp(&self) -> &TcpStream {
      match self {
         Self::Plain(s) => s,
         Self::Tls(s) => s.get_ref(),
      }
   }

   fn is_alive(&self) -> bool {
      let mut byte = [0u8; 1];
      let fd = self.as_tcp().as_raw_fd();
      let n = unsafe {
         libc::recv(
            fd,
            byte.as_mut_ptr().cast(),
            1,
            libc::MSG_PEEK | libc::MSG_DONTWAIT,
         )
      };
      n == -1
         && io::Error::last_os_error()
            .raw_os_error()
            .is_some_and(|e| e == libc::EAGAIN || e == libc::EWOULDBLOCK)
   }
}

impl Read for Conn {
   fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
      match self {
         Self::Plain(s) => s.read(buf),
         Self::Tls(s) => s.read(buf),
      }
   }
}

impl Write for Conn {
   fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
      match self {
         Self::Plain(s) => s.write(buf),
         Self::Tls(s) => s.write(buf),
      }
   }

   fn flush(&mut self) -> io::Result<()> {
      match self {
         Self::Plain(s) => s.flush(),
         Self::Tls(s) => s.flush(),
      }
   }
}

struct PooledConn {
   conn: Conn,
   idle_since: Instant,
}

type PoolKey = (String, bool);

fn tls_connector() -> io::Result<Arc<native_tls::TlsConnector>> {
   static TLS: Mutex<Option<Arc<native_tls::TlsConnector>>> = Mutex::new(None);
   let mut guard = TLS.lock();
   if let Some(c) = guard.as_ref() {
      return Ok(Arc::clone(c));
   }
   let c = Arc::new(native_tls::TlsConnector::new().map_err(io::Error::other)?);
   *guard = Some(Arc::clone(&c));
   Ok(c)
}

fn idle_pool() -> &'static Mutex<HashMap<PoolKey, Vec<PooledConn>>> {
   static POOL: std::sync::OnceLock<Mutex<HashMap<PoolKey, Vec<PooledConn>>>> =
      std::sync::OnceLock::new();
   POOL.get_or_init(|| Mutex::new(HashMap::new()))
}

fn resolve_addr(authority: &str) -> io::Result<SocketAddr> {
   static DNS: std::sync::OnceLock<Mutex<HashMap<String, (SocketAddr, Instant)>>> =
      std::sync::OnceLock::new();
   let cache = DNS.get_or_init(|| Mutex::new(HashMap::new()));
   {
      let guard = cache.lock();
      if let Some(&(addr, at)) = guard.get(authority)
         && at.elapsed() < MAX_DNS_AGE
      {
         return Ok(addr);
      }
   }
   let addr = authority
      .to_socket_addrs()?
      .next()
      .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "upstream host did not resolve"))?;
   let mut guard = cache.lock();
   if guard.len() >= 256 {
      guard.retain(|_, (_, at)| at.elapsed() < MAX_DNS_AGE);
   }
   guard.insert(authority.to_string(), (addr, Instant::now()));
   Ok(addr)
}

fn configure_tcp(tcp: &TcpStream, timeout: Duration) -> io::Result<()> {
   tcp.set_read_timeout(Some(timeout))?;
   tcp.set_write_timeout(Some(timeout))?;
   let _ = tcp.set_nodelay(true);
   Ok(())
}

fn take_pooled(url: &UpstreamUrl, timeout: Duration) -> Option<Conn> {
   let key = (url.authority().to_string(), url.tls);
   let mut pool = idle_pool().lock();
   let bucket = pool.get_mut(&key)?;
   while let Some(entry) = bucket.pop() {
      if entry.idle_since.elapsed() <= MAX_IDLE_AGE
         && entry.conn.is_alive()
         && configure_tcp(entry.conn.as_tcp(), timeout).is_ok()
      {
         return Some(entry.conn);
      }
   }
   None
}

fn put_pooled(key: PoolKey, conn: Conn) {
   let mut pool = idle_pool().lock();
   let bucket = pool.entry(key).or_default();
   bucket.retain(|e| e.idle_since.elapsed() <= MAX_IDLE_AGE);
   if bucket.len() < MAX_IDLE_PER_HOST {
      bucket.push(PooledConn {
         conn,
         idle_since: Instant::now(),
      });
   }
}

fn connect_fresh(url: &UpstreamUrl, timeout: Duration) -> io::Result<Conn> {
   let addr = resolve_addr(url.authority())?;
   let tcp = TcpStream::connect_timeout(&addr, timeout.min(Duration::from_secs(10)))?;
   configure_tcp(&tcp, timeout)?;
   if !url.tls {
      return Ok(Conn::Plain(tcp));
   }
   let connector = tls_connector()?;
   let tls = connector
      .connect(&url.host, tcp)
      .map_err(|e| io::Error::other(format!("TLS handshake with upstream failed: {e}")))?;
   Ok(Conn::Tls(Box::new(tls)))
}

pub fn connect(url: &UpstreamUrl, timeout: Duration) -> io::Result<Conn> {
   if let Some(conn) = take_pooled(url, timeout) {
      return Ok(conn);
   }
   connect_fresh(url, timeout)
}

/// An upstream response whose body has not been read yet.
pub struct UpstreamResponse {
   pub status: u16,
   pub headers: Headers,
   reader: Option<BufReader<Conn>>,
   body: BodyReader,
   pool_key: Option<PoolKey>,
}

impl UpstreamResponse {
   pub fn is_event_stream(&self) -> bool {
      self.headers.get("content-type").is_some_and(|ct| {
         ct.as_bytes()
            .get(..17)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"text/event-stream"))
      })
   }

   fn try_recycle(&mut self) {
      if !self.body.is_keep_alive_reusable() {
         return;
      }
      let Some(key) = self.pool_key.take() else {
         return;
      };
      if let Some(reader) = self.reader.take()
         && reader.buffer().is_empty()
      {
         put_pooled(key, reader.into_inner());
      }
   }

   /// Next decoded body bytes; 0 at the end.
   pub fn read_body(&mut self, buf: &mut [u8]) -> io::Result<usize> {
      let Some(reader) = self.reader.as_mut() else {
         return Ok(0);
      };
      let n = self.body.read(reader, buf)?;
      if n == 0 {
         self.try_recycle();
      }
      Ok(n)
   }

   pub fn read_all(mut self, max: usize) -> io::Result<Vec<u8>> {
      let Some(mut reader) = self.reader.take() else {
         return Ok(Vec::new());
      };
      let out = self.body.read_all(&mut reader, max)?;
      if self.body.is_keep_alive_reusable()
         && reader.buffer().is_empty()
         && let Some(key) = self.pool_key.take()
      {
         put_pooled(key, reader.into_inner());
      }
      Ok(out)
   }
}

/// Sends one request and parses response head; transparently retries once on stale pooled EOF.
pub fn send(
   url: &UpstreamUrl,
   method: &str,
   path: &str,
   headers: &Headers,
   body: &[u8],
   timeout: Duration,
) -> io::Result<UpstreamResponse> {
   let mut head = String::with_capacity(256);
   use std::fmt::Write as _;
   let _ = write!(
      head,
      "{method} {}{} HTTP/1.1\r\nhost: {}\r\n",
      url.base_path,
      path,
      url.host_header()
   );
   for (k, v) in headers.iter_end_to_end() {
      // Responses must stay parseable for caching.
      if k.eq_ignore_ascii_case("accept-encoding") {
         continue;
      }
      head.push_str(k);
      head.push_str(": ");
      head.push_str(v);
      head.push_str("\r\n");
   }
   let _ = write!(
      head,
      "accept-encoding: identity\r\ncontent-length: {}\r\nconnection: keep-alive\r\n\r\n",
      body.len()
   );

   let (reader, status, resp_headers) = match take_pooled(url, timeout) {
      Some(pooled) => match send_once(pooled, head.as_bytes(), body) {
         Ok(ok) => ok,
         Err(e)
            if matches!(
               e.kind(),
               io::ErrorKind::UnexpectedEof
                  | io::ErrorKind::BrokenPipe
                  | io::ErrorKind::ConnectionReset
                  | io::ErrorKind::ConnectionAborted
            ) =>
         {
            send_once(connect_fresh(url, timeout)?, head.as_bytes(), body)?
         }
         Err(e) => return Err(e),
      },
      None => send_once(connect_fresh(url, timeout)?, head.as_bytes(), body)?,
   };
   let resp_body =
      BodyReader::for_response(status, &resp_headers, method.eq_ignore_ascii_case("HEAD"))?;
   let close_requested = resp_headers.has_token("connection", "close");
   let pool_key = (!close_requested && !matches!(resp_body, BodyReader::UntilClose))
      .then(|| (url.authority().to_string(), url.tls));
   Ok(UpstreamResponse {
      status,
      headers: resp_headers,
      reader: Some(reader),
      body: resp_body,
      pool_key,
   })
}

fn send_once(
   mut conn: Conn,
   head: &[u8],
   body: &[u8],
) -> io::Result<(BufReader<Conn>, u16, Headers)> {
   conn.write_all(head)?;
   conn.write_all(body)?;
   conn.flush()?;
   let mut reader = BufReader::with_capacity(16 * 1024, conn);
   let mut budget = 64 * 1024;
   let status = loop {
      let mut line = String::new();
      if reader.read_line(&mut line)? == 0 {
         return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "upstream closed before responding",
         ));
      }
      let mut parts = line.split_whitespace();
      let (Some(_version), Some(code)) = (parts.next(), parts.next()) else {
         return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "malformed upstream status line",
         ));
      };
      let code: u16 = code
         .parse()
         .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad upstream status"))?;
      if (100..200).contains(&code) {
         read_headers(&mut reader, &mut budget)?;
         continue;
      }
      break code;
   };
   let resp_headers = read_headers(&mut reader, &mut budget)?;
   Ok((reader, status, resp_headers))
}

#[cfg(test)]
mod tests {
   use super::*;
   use std::net::TcpListener;

   #[test]
   fn round_trips_against_a_local_server() {
      let listener = TcpListener::bind("127.0.0.1:0").unwrap();
      let port = listener.local_addr().unwrap().port();
      let server = std::thread::spawn(move || {
         let (mut s, _) = listener.accept().unwrap();
         let mut raw = Vec::new();
         let mut buf = [0u8; 4096];
         while !raw.ends_with(b"\r\n\r\n{}") {
            let n = s.read(&mut buf).unwrap();
            assert!(n > 0, "client closed early");
            raw.extend_from_slice(&buf[..n]);
         }
         let req = String::from_utf8_lossy(&raw).to_string();
         s.write_all(b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n")
            .unwrap();
         req
      });
      let url = UpstreamUrl::parse(&format!("http://127.0.0.1:{port}/base")).unwrap();
      let mut h = Headers::default();
      h.push("authorization", "Bearer x");
      let resp = send(&url, "POST", "/v1/x", &h, b"{}", Duration::from_secs(5)).unwrap();
      assert_eq!(resp.status, 200);
      assert_eq!(resp.read_all(1024).unwrap(), b"ok");
      let req = server.join().unwrap();
      assert!(req.starts_with("POST /base/v1/x HTTP/1.1\r\n"));
      assert!(req.contains("authorization: Bearer x\r\n"));
      assert!(req.ends_with("\r\n\r\n{}"));
   }
}
