//! Frames that used to kill the server or leave it out of step.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::Arc;
use std::time::Duration;

fn spawn_server() -> u16 {
   let probe = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
   let port = probe.local_addr().unwrap().port();
   drop(probe);
   let store = Arc::new(fyro_db::storage::store::Store::with_config(2, usize::MAX));
   let pubsub = Arc::new(fyro_db::pubsub::PubSub::new());
   std::thread::spawn(move || {
      fyro_db::worker::run_worker(&store, &pubsub, port, "127.0.0.1", None, 0)
   });
   std::thread::sleep(Duration::from_millis(500));
   port
}

fn exchange(port: u16, frames: &[u8], end: &[u8]) -> Vec<u8> {
   let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
   s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
   s.write_all(frames).unwrap();
   s.write_all(b"*2\r\n$4\r\nECHO\r\n$4\r\ndone\r\n").unwrap();
   let mut reply = Vec::new();
   let mut chunk = [0; 4096];
   while !reply.ends_with(end) {
      match s.read(&mut chunk) {
         Ok(0) | Err(_) => break,
         Ok(n) => reply.extend_from_slice(&chunk[..n]),
      }
   }
   reply
}

#[test]
fn empty_commands_and_bare_line_feeds_keep_the_stream_in_step() {
   let port = spawn_server();
   let done: &[u8] = b"$4\r\ndone\r\n";
   let incr = b"*2\r\n$4\r\nINCR\r\n$1\r\nn\r\n";
   let cases: &[(&[u8], &[u8])] = &[
      (b"\n", b""),
      (b"\n\r\n\n\n", b""),
      (b"PING\n", b"+PONG\r\n"),
      (b"PING\nPING\r\nPING\n", b"+PONG\r\n+PONG\r\n+PONG\r\n"),
      (b"*0\r\n", b""),
      (b"*0\r\n*0\r\n\r\n", b""),
   ];
   for (frames, want) in cases {
      assert_eq!(
         exchange(port, frames, done),
         [want, done].concat(),
         "{:?}",
         String::from_utf8_lossy(frames)
      );
   }
   for (i, gap) in [&b"*0\r\n"[..], b"\n", b"\r\n"].iter().enumerate() {
      let frames = [&incr[..], gap, incr, gap, gap, incr].concat();
      let first = i * 3 + 1;
      let want = format!(
         ":{first}\r\n:{}\r\n:{}\r\n$4\r\ndone\r\n",
         first + 1,
         first + 2
      );
      assert_eq!(exchange(port, &frames, done), want.as_bytes());
   }
}

#[test]
fn a_client_that_closed_is_forgotten_after_its_replies() {
   let port = spawn_server();
   let clients = |s: &mut TcpStream| -> usize {
      s.write_all(b"*1\r\n$4\r\nINFO\r\n").unwrap();
      let mut reply = Vec::new();
      let mut chunk = [0; 16384];
      loop {
         let n = s.read(&mut chunk).unwrap();
         reply.extend_from_slice(&chunk[..n]);
         let text = String::from_utf8_lossy(&reply);
         if let Some((_, rest)) = text.split_once("connected_clients:")
            && let Some((count, _)) = rest.split_once('\r')
         {
            std::thread::sleep(Duration::from_millis(50));
            return count.parse().unwrap();
         }
      }
   };
   let mut probe = TcpStream::connect(("127.0.0.1", port)).unwrap();
   let before = clients(&mut probe);
   let ping = b"*1\r\n$4\r\nPING\r\n";
   for frames in [
      &b"*2\r\n$3\r\nGE"[..],
      b"*3\r\n$5\r\nBLPOP\r\n$4\r\nnone\r\n$1\r\n0\r\n",
      b"*6\r\n$5\r\nXREAD\r\n$5\r\nBLOCK\r\n$1\r\n0\r\n$7\r\nSTREAMS\r\n$1\r\ns\r\n$1\r\n$\r\n",
      b"*2\r\n$9\r\nSUBSCRIBE\r\n$1\r\nc\r\n",
      b"*1\r\n$5\r\nMULTI\r\n",
      ping,
   ] {
      for _ in 0..40 {
         let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
         s.write_all(frames).unwrap();
      }
   }
   for _ in 0..40 {
      let mut s = TcpStream::connect(("127.0.0.1", port)).unwrap();
      s.write_all(&ping.repeat(3)).unwrap();
      s.shutdown(std::net::Shutdown::Write).unwrap();
      s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
      let mut reply = Vec::new();
      s.read_to_end(&mut reply).unwrap();
      assert_eq!(
         reply,
         b"+PONG\r\n".repeat(3),
         "a half-closed client gets its replies, then the end"
      );
   }
   std::thread::sleep(Duration::from_millis(500));
   let mut probe = TcpStream::connect(("127.0.0.1", port)).unwrap();
   assert!(clients(&mut probe) <= before + 1);
}

#[test]
fn clients_are_served_after_a_thousand_left() {
   let mut limit = libc::rlimit {
      rlim_cur: 0,
      rlim_max: 0,
   };
   // SAFETY: plain calls on a local struct.
   unsafe {
      libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit);
      limit.rlim_cur = limit.rlim_max.min(8192);
      libc::setrlimit(libc::RLIMIT_NOFILE, &limit);
   }
   if limit.rlim_cur < 4096 {
      return;
   }
   let port = spawn_server();
   let ping = |s: &mut TcpStream| {
      s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
      s.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();
      let mut reply = [0; 7];
      s.read_exact(&mut reply)
         .expect("a client was left without service");
      assert_eq!(&reply, b"+PONG\r\n");
   };
   for _ in 0..2 {
      let mut crowd: Vec<_> = (0..1200)
         .map(|_| TcpStream::connect(("127.0.0.1", port)).unwrap())
         .collect();
      crowd.iter_mut().for_each(ping);
      drop(crowd);
      std::thread::sleep(Duration::from_millis(500));
      for _ in 0..5 {
         ping(&mut TcpStream::connect(("127.0.0.1", port)).unwrap());
      }
   }
}
