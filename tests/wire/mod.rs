//! A server in this process and a RESP client, for tests that talk over a socket.
#![allow(dead_code)]

use std::io::{BufRead, BufReader, Read};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;

use fyro_db::handler::{Conn, net::Stream};
use fyro_db::pubsub::{PubSub, WorkerNotifier};
use fyro_db::storage::store::Store;

pub fn spawn_server(max_keys: usize) -> u16 {
   spawn_server_with(2, max_keys)
}

pub fn spawn_server_with(shards: usize, max_keys: usize) -> u16 {
   let probe = TcpListener::bind("127.0.0.1:0").unwrap();
   let port = probe.local_addr().unwrap().port();
   drop(probe);

   let store = Arc::new(Store::with_config(shards, max_keys));
   let pubsub = Arc::new(PubSub::new());
   for idx in 0..2 {
      let store = Arc::clone(&store);
      let pubsub = Arc::clone(&pubsub);
      std::thread::Builder::new()
         .name(format!("test-worker-{idx}"))
         .stack_size(512 * 1024)
         .spawn(move || fyro_db::worker::run_worker(&store, &pubsub, port, "127.0.0.1", None, idx))
         .unwrap();
   }
   // As the expiry thread of a real server does; nothing without `maxmemory`.
   std::thread::spawn(move || {
      loop {
         store.eviction_tick();
         std::thread::sleep(Duration::from_millis(100));
      }
   });
   std::thread::sleep(Duration::from_millis(500));
   port
}

pub fn conn(port: u16) -> (TcpStream, BufReader<TcpStream>) {
   let s = TcpStream::connect(("127.0.0.1", port)).unwrap();
   s.set_nodelay(true).unwrap();
   s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
   let r = BufReader::new(s.try_clone().unwrap());
   (s, r)
}

pub fn cmd(parts: &[&str]) -> Vec<u8> {
   let parts: Vec<&[u8]> = parts.iter().map(|part| part.as_bytes()).collect();
   command(&parts)
}

pub fn command(parts: &[&[u8]]) -> Vec<u8> {
   let mut wire = format!("*{}\r\n", parts.len()).into_bytes();
   for part in parts {
      wire.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
      wire.extend_from_slice(part);
      wire.extend_from_slice(b"\r\n");
   }
   wire
}

pub fn read_reply(r: &mut BufReader<TcpStream>) -> Vec<u8> {
   let mut out = Vec::new();
   let mut line = String::new();
   r.read_line(&mut line).unwrap();
   out.extend_from_slice(line.as_bytes());
   if line.starts_with('$') && line.trim() != "$-1" {
      let n: usize = line.strip_prefix('$').unwrap().trim().parse().unwrap();
      let mut payload = vec![0u8; n + 2];
      r.read_exact(&mut payload).unwrap();
      out.extend_from_slice(&payload);
   } else if line.starts_with('*') && line.trim() != "*-1" {
      let n: usize = line.strip_prefix('*').unwrap().trim().parse().unwrap();
      for _ in 0..n {
         out.extend_from_slice(&read_reply(r));
      }
   }
   out
}

pub fn read_ints(r: &mut BufReader<TcpStream>, n: usize) -> Vec<i64> {
   (0..n)
      .map(|_| {
         let b = read_reply(r);
         assert_eq!(b[0], b':', "expected integer, got {b:?}");
         std::str::from_utf8(&b[1..])
            .unwrap()
            .trim()
            .parse()
            .unwrap()
      })
      .collect()
}

pub fn with_socket_pair<R>(
   store: Arc<Store>,
   run: impl FnOnce(&mut Conn<'_>, &mut TcpStream) -> R,
) -> R {
   let listener = TcpListener::bind("127.0.0.1:0").unwrap();
   let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
   let (mut peer, _) = listener.accept().unwrap();
   client.set_nonblocking(true).unwrap();
   let stream = Stream::Tcp(mio::net::TcpStream::from_std(client));
   let poll = mio::Poll::new().unwrap();
   let waker = Arc::new(mio::Waker::new(poll.registry(), mio::Token(1)).unwrap());
   let notifier = WorkerNotifier::new(waker, 0);
   let pubsub = PubSub::new();
   let mut conn = Conn::new(stream, &store, &pubsub, 1, &notifier, None, 0);
   run(&mut conn, &mut peer)
}

/// Cursor and bulk strings of a scan reply.
pub fn page(reply: &str) -> (String, Vec<String>) {
   let mut bulks = reply
      .split("\r\n")
      .skip(1)
      .filter(|l| !l.starts_with(['$', '*']));
   let cursor = bulks.next().unwrap().to_string();
   (
      cursor,
      bulks
         .filter(|l| !l.is_empty())
         .map(str::to_string)
         .collect(),
   )
}

/// A free port, held without listening on it until the socket is dropped.
pub fn reserve_port() -> (socket2::Socket, u16) {
   let reservation = socket2::Socket::new(
      socket2::Domain::IPV4,
      socket2::Type::STREAM,
      Some(socket2::Protocol::TCP),
   )
   .unwrap();
   reservation.set_reuse_address(true).unwrap();
   reservation.set_reuse_port(true).unwrap();
   reservation
      .bind(
         &"127.0.0.1:0"
            .parse::<std::net::SocketAddr>()
            .unwrap()
            .into(),
      )
      .unwrap();
   let port = reservation
      .local_addr()
      .unwrap()
      .as_socket()
      .unwrap()
      .port();
   (reservation, port)
}
