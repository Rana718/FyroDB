//! A server that is told to stop saves every write that it confirmed.
#![cfg(unix)]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct Server(Child, u16);

impl Server {
   fn start(dir: &Path) -> Self {
      let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
      let port = listener.local_addr().unwrap().port();
      drop(listener);
      let mut command = Command::new(env!("CARGO_BIN_EXE_fyro_db"));
      for (name, _) in std::env::vars().filter(|(name, _)| name.starts_with("FYRODB_")) {
         command.env_remove(name);
      }
      let child = command
         .env("FYRODB_BIND", "127.0.0.1")
         .env("FYRODB_PORT", port.to_string())
         .env("FYRODB_WORKERS", "3")
         .env("FYRODB_RDB_INTERVAL", "0")
         .env("FYRODB_RDB_PATH", dir.join("dump.rdb"))
         .stdout(Stdio::null())
         .stderr(Stdio::null())
         .spawn()
         .unwrap();
      let server = Self(child, port);
      let deadline = Instant::now() + Duration::from_secs(30);
      while TcpStream::connect(("127.0.0.1", port)).is_err() {
         assert!(Instant::now() < deadline, "server did not start");
         std::thread::sleep(Duration::from_millis(10));
      }
      server
   }

   fn client(&self) -> TcpStream {
      let client = TcpStream::connect(("127.0.0.1", self.1)).unwrap();
      client
         .set_read_timeout(Some(Duration::from_secs(30)))
         .unwrap();
      client
   }

   fn tell_to_stop(&self) {
      assert_eq!(unsafe { libc::kill(self.0.id() as i32, libc::SIGTERM) }, 0);
   }

   fn wait(&mut self) {
      assert!(self.0.wait().unwrap().success());
   }
}

impl Drop for Server {
   fn drop(&mut self) {
      let _ = self.0.kill();
      let _ = self.0.wait();
   }
}

/// The reply, or nothing if the server closed the connection.
fn ask(client: &mut TcpStream, command: &str) -> String {
   let mut reply = [0; 256];
   let sent = client.write_all(format!("{command}\r\n").as_bytes());
   let n = sent.and_then(|()| client.read(&mut reply)).unwrap_or(0);
   String::from_utf8_lossy(&reply[..n]).into_owned()
}

fn directory(name: &str) -> PathBuf {
   let dir = std::env::temp_dir().join(format!("fyro-{name}-{}", std::process::id()));
   std::fs::create_dir_all(&dir).unwrap();
   dir
}

#[test]
fn a_write_confirmed_while_the_server_stops_is_saved() {
   let dir = directory("stop-late-writes");
   let mut server = Server::start(&dir);
   // Enough for a save that is still busy when the writes below come.
   const KEYS: usize = 300_000;
   let mut loader = server.client();
   for from in (0..KEYS).step_by(5_000) {
      let commands: String = (from..from + 5_000)
         .map(|i| format!("SET key:{i} value\r\n"))
         .collect();
      loader.write_all(commands.as_bytes()).unwrap();
      loader.read_exact(&mut vec![0; 5_000 * 5]).unwrap();
   }
   let mut idle: Vec<_> = (0..12).map(|_| server.client()).collect();
   for client in &mut idle {
      assert_eq!(ask(client, "PING"), "+PONG\r\n");
   }

   server.tell_to_stop();
   // A save that waits only a fixed time for the workers has begun by then.
   std::thread::sleep(Duration::from_millis(120));
   let mut confirmed = Vec::new();
   for (i, client) in idle.iter_mut().enumerate() {
      std::thread::sleep(Duration::from_millis(5));
      if ask(client, &format!("SET late:{i} value")) == "+OK\r\n" {
         confirmed.push(i);
      }
   }
   server.wait();

   let server = Server::start(&dir);
   let mut client = server.client();
   for i in confirmed {
      let reply = ask(&mut client, &format!("EXISTS late:{i}"));
      assert_eq!(reply, ":1\r\n", "write {i} was confirmed and lost");
   }
   let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn a_stop_waits_for_a_running_command_and_not_for_idle_clients() {
   let dir = directory("stop-running");
   let mut server = Server::start(&dir);
   let _idle: Vec<_> = (0..6).map(|_| server.client()).collect();
   let mut client = server.client();
   assert_eq!(ask(&mut client, "SET before 1"), "+OK\r\n");
   // Runs for 0.6 s and then writes.
   let script = "local t = redis.call('TIME') local from = t[1] * 1000 + t[2] / 1000 \
      repeat t = redis.call('TIME') until t[1] * 1000 + t[2] / 1000 - from > 600 \
      return redis.call('INCR', KEYS[1])";
   let command = format!(
      "*4\r\n$4\r\nEVAL\r\n${}\r\n{script}\r\n$1\r\n1\r\n$7\r\nwritten",
      script.len()
   );
   let running = std::thread::spawn(move || ask(&mut client, &command));
   std::thread::sleep(Duration::from_millis(200));
   let start = Instant::now();
   server.tell_to_stop();
   server.wait();
   let took = start.elapsed();
   assert!(
      took < Duration::from_secs(4),
      "idle workers held it up: {took:?}"
   );
   let reply = running.join().unwrap();

   let server = Server::start(&dir);
   let mut client = server.client();
   assert_eq!(ask(&mut client, "EXISTS before"), ":1\r\n");
   assert_eq!(reply, ":1\r\n");
   assert_eq!(ask(&mut client, "EXISTS written"), ":1\r\n");
   let _ = std::fs::remove_dir_all(dir);
}
