//! Settings that must not be quietly weakened: an empty password or bind
//! address, and the proxy's bind address next to `--db-port`.

use socket2::{Domain, Socket, Type};
use std::collections::BTreeSet;
use std::io::{BufRead, BufReader, Read};
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(20);

/// A port no other test in this file has had, free on every address. It is below the range for
/// outgoing connections, as one of those from any address keeps a server from `0.0.0.0`.
fn free_port() -> u16 {
   use std::hash::BuildHasher;
   static GIVEN: Mutex<BTreeSet<u16>> = Mutex::new(BTreeSet::new());
   loop {
      let random = std::hash::RandomState::new().hash_one(0);
      let port = 12000 + (random % 20000) as u16;
      // It never listens, so a copy that a sibling's child holds until `exec` takes no connection.
      let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
      socket.set_reuse_address(true).unwrap();
      let address = SocketAddr::from(([0, 0, 0, 0], port));
      if socket.bind(&address.into()).is_ok() && GIVEN.lock().unwrap().insert(port) {
         return port;
      }
   }
}

fn work_dir(name: &str) -> PathBuf {
   let dir = std::env::temp_dir().join(format!("fyrodb-{name}-{}", std::process::id()));
   let _ = std::fs::remove_dir_all(&dir);
   std::fs::create_dir_all(&dir).unwrap();
   dir
}

/// The server binary with no `FYRODB_*` but what a test adds.
fn server(dir: &std::path::Path, port: u16) -> Command {
   let mut command = Command::new(env!("CARGO_BIN_EXE_fyro_db"));
   for (name, _) in std::env::vars_os() {
      if name.to_string_lossy().starts_with("FYRODB_") {
         command.env_remove(name);
      }
   }
   command
      .env("FYRODB_BIND", "127.0.0.1")
      .env("FYRODB_PORT", port.to_string())
      .env("FYRODB_WORKERS", "1")
      .env("FYRODB_RDB_PATH", dir.join("dump.rdb"))
      .env("FYRODB_RDB_INTERVAL", "0")
      .current_dir(dir)
      .stdout(Stdio::null())
      .stderr(Stdio::piped());
   command
}

struct Running(Child);

impl Drop for Running {
   fn drop(&mut self) {
      let _ = self.0.kill();
      let _ = self.0.wait();
   }
}

/// What the server printed before it gave up. Fails if it serves instead.
fn refused(mut command: Command, port: u16) -> String {
   let mut server = Running(command.spawn().expect("start the server"));
   let deadline = Instant::now() + WAIT;
   let status = loop {
      if let Some(status) = server.0.try_wait().unwrap() {
         break status;
      }
      assert!(
         TcpStream::connect(("127.0.0.1", port)).is_err(),
         "the server started"
      );
      assert!(Instant::now() < deadline, "the server neither ran nor quit");
      std::thread::sleep(Duration::from_millis(20));
   };
   assert!(!status.success(), "{status}");
   let mut error = String::new();
   let stderr = server.0.stderr.as_mut().unwrap();
   stderr.read_to_string(&mut error).unwrap();
   error
}

/// Waits for the server to take connections.
fn connect(port: u16) -> TcpStream {
   let deadline = Instant::now() + WAIT;
   loop {
      match TcpStream::connect(("127.0.0.1", port)) {
         Ok(stream) => {
            stream.set_read_timeout(Some(WAIT)).unwrap();
            return stream;
         }
         Err(_) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(20)),
         Err(error) => panic!("the server did not start: {error}"),
      }
   }
}

/// The first reply to `GET k`, sent without `AUTH`, from a server that must
/// have started. `PING` would not do: it is answered with a password set too.
fn get_without_auth(mut command: Command, port: u16) -> String {
   let _server = Running(command.stderr(Stdio::null()).spawn().expect("start"));
   let mut stream = connect(port);
   std::io::Write::write_all(&mut stream, b"GET k\r\n").unwrap();
   let mut reply = String::new();
   BufReader::new(stream).read_line(&mut reply).unwrap();
   reply
}

#[test]
fn an_empty_password_stops_the_server() {
   let dir = work_dir("empty-auth");
   let cases: [(Option<&str>, &[&str]); 4] = [
      (Some(""), &[]),
      (None, &["--requirepass", ""]),
      // `--requirepass $PASSWORD` with PASSWORD empty or unset.
      (None, &["--requirepass"]),
      (Some("secret"), &["-a", ""]),
   ];
   for (variable, args) in cases {
      let port = free_port();
      let mut command = server(&dir, port);
      command.args(args);
      if let Some(value) = variable {
         command.env("FYRODB_AUTH", value);
      }
      let error = refused(command, port);
      assert!(error.contains("FYRODB_AUTH"), "{args:?}: {error}");
   }
   let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn a_password_that_is_not_utf8_stops_the_server() {
   use std::os::unix::ffi::OsStrExt;
   let dir = work_dir("utf8-auth");
   let port = free_port();
   let mut command = server(&dir, port);
   command.env("FYRODB_AUTH", std::ffi::OsStr::from_bytes(b"\xff"));
   let error = refused(command, port);
   assert!(error.contains("FYRODB_AUTH"), "{error}");
   let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_unset_password_asks_for_none() {
   let dir = work_dir("unset-auth");
   let port = free_port();
   assert_eq!(get_without_auth(server(&dir, port), port), "$-1\r\n");
   let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_password_flag_replaces_an_empty_variable() {
   let dir = work_dir("flag-auth");
   let port = free_port();
   let mut command = server(&dir, port);
   command
      .env("FYRODB_AUTH", "")
      .args(["--requirepass", "secret"]);
   let reply = get_without_auth(command, port);
   assert!(reply.starts_with("-NOAUTH"), "{reply}");
   let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_empty_cluster_password_stops_a_cluster_node() {
   let dir = work_dir("cluster-auth");
   let port = free_port();
   let mut command = server(&dir, port);
   command
      .env("FYRODB_CLUSTER_ENABLED", "true")
      .env("FYRODB_CLUSTER_PORT", free_port().to_string())
      .env("FYRODB_CLUSTER_CONFIG_FILE", dir.join("nodes.conf"))
      .env("FYRODB_CLUSTER_AUTH", "");
   let error = refused(command, port);
   assert!(error.contains("FYRODB_CLUSTER_AUTH"), "{error}");

   // Without cluster mode there is no bus to protect.
   let port = free_port();
   let mut command = server(&dir, port);
   command.env("FYRODB_CLUSTER_AUTH", "");
   assert_eq!(get_without_auth(command, port), "$-1\r\n");
   let _ = std::fs::remove_dir_all(&dir);
}

/// The address the server says its proxy listens on, given `--db-port`.
fn proxy_listens_on(variables: &[(&str, &str)]) -> (String, u16) {
   let port = free_port();
   let dir = work_dir(&format!("db-port-{port}"));
   let mut command = server(&dir, free_port());
   command
      .env("FYRODB_PROXY_BUS", "off")
      .envs(variables.iter().copied())
      .args(["--db-port", &port.to_string()])
      .stdout(Stdio::piped())
      .stderr(Stdio::null());
   let mut server = Running(command.spawn().expect("start the server"));
   let stdout = server.0.stdout.take().unwrap();
   let (lines, printed) = std::sync::mpsc::channel();
   std::thread::spawn(move || {
      for line in BufReader::new(stdout).lines().map_while(Result::ok) {
         if lines.send(line).is_err() {
            break;
         }
      }
   });
   let listen = loop {
      let line = printed
         .recv_timeout(WAIT)
         .expect("the proxy was not started");
      if let Some(rest) = line.trim().strip_prefix("dbcache=enabled listen=") {
         break rest.split(' ').next().unwrap().to_string();
      }
   };
   let _ = std::fs::remove_dir_all(&dir);
   (listen, port)
}

#[test]
fn db_port_keeps_the_configured_bind_address() {
   let (listen, port) = proxy_listens_on(&[("FYRODB_PROXY_BIND", "127.0.0.1")]);
   assert_eq!(listen, format!("127.0.0.1:{port}"));

   let (listen, port) = proxy_listens_on(&[("FYRODB_DB_BIND", "127.0.0.1")]);
   assert_eq!(listen, format!("127.0.0.1:{port}"));

   let (listen, port) = proxy_listens_on(&[]);
   assert_eq!(listen, format!("0.0.0.0:{port}"));

   let (listen, port) = proxy_listens_on(&[
      ("FYRODB_PROXY_BIND", "127.0.0.1"),
      ("FYRODB_DB_BIND", "0.0.0.0"),
   ]);
   assert_eq!(listen, format!("127.0.0.1:{port}"));

   // The other way round it widens a loopback listener, as documented.
   let (listen, port) = proxy_listens_on(&[
      ("FYRODB_PROXY_BIND", "0.0.0.0"),
      ("FYRODB_DB_BIND", "127.0.0.1"),
   ]);
   assert_eq!(listen, format!("0.0.0.0:{port}"));

   let (listen, port) =
      proxy_listens_on(&[("FYRODB_PROXY_BIND", "127.0.0.1"), ("FYRODB_DB_BIND", "")]);
   assert_eq!(listen, format!("127.0.0.1:{port}"));
}

#[test]
fn an_empty_proxy_bind_address_opens_nothing() {
   for variables in [
      &[("FYRODB_PROXY_BIND", "")][..],
      &[("FYRODB_DB_BIND", "")],
      &[("FYRODB_PROXY_BIND", ""), ("FYRODB_DB_BIND", "127.0.0.1")],
      &[("FYRODB_PROXY_BIND", ""), ("FYRODB_DB_BIND", "")],
   ] {
      for with_flag in [false, true] {
         let (port, proxy) = (free_port(), free_port());
         let dir = work_dir(&format!("empty-bind-{port}"));
         let mut command = server(&dir, port);
         command
            .env("FYRODB_PROXY_BUS", "off")
            .envs(variables.iter().copied());
         if with_flag {
            command.args(["--db-port", &proxy.to_string()]);
         } else {
            command
               .env("FYRODB_PROXY_ENABLED", "true")
               .env("FYRODB_PROXY_PORT", proxy.to_string());
         }
         let mut server = Running(command.spawn().expect("start the server"));
         // The proxy is up, or has been refused, before commands are taken.
         drop(connect(port));
         assert!(
            TcpStream::connect(("127.0.0.1", proxy)).is_err(),
            "{variables:?} {with_flag}: the proxy is listening"
         );
         server.0.kill().unwrap();
         let mut error = String::new();
         let stderr = server.0.stderr.as_mut().unwrap();
         stderr.read_to_string(&mut error).unwrap();
         assert!(
            error.contains("bind address is empty"),
            "{variables:?} {with_flag}: {error}"
         );
         let _ = std::fs::remove_dir_all(&dir);
      }
   }
}

/// Variables to add, and arguments.
type Case = (
   &'static [(&'static str, &'static str)],
   &'static [&'static str],
);

#[test]
fn an_empty_server_bind_address_stops_the_server() {
   let dir = work_dir("empty-server-bind");
   let cases: [Case; 7] = [
      (&[("FYRODB_BIND", "")], &[]),
      (&[("FYRODB_UNIX_SOCKET", "")], &[]),
      (&[], &["--bind", ""]),
      (&[], &["-b", ""]),
      // `--bind $ADDRESS` with ADDRESS empty or unset.
      (&[], &["--bind"]),
      (&[], &["--unix-socket"]),
      (&[], &["--unixsocket", ""]),
   ];
   for (variables, args) in cases {
      let port = free_port();
      let mut command = server(&dir, port);
      command.envs(variables.iter().copied()).args(args);
      let error = refused(command, port);
      assert!(
         error.contains("FYRODB_BIND"),
         "{variables:?} {args:?}: {error}"
      );
   }
   let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(unix)]
#[test]
fn a_bind_address_that_is_not_utf8_stops_the_server() {
   use std::os::unix::ffi::OsStrExt;
   let dir = work_dir("utf8-bind");
   let port = free_port();
   let mut command = server(&dir, port);
   command.env("FYRODB_BIND", std::ffi::OsStr::from_bytes(b"\xff"));
   let error = refused(command, port);
   assert!(error.contains("FYRODB_BIND"), "{error}");
   let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn an_explicit_wildcard_or_a_replaced_address_still_binds() {
   let dir = work_dir("kept-bind");
   let port = free_port();
   let mut command = server(&dir, port);
   command.env("FYRODB_BIND", "0.0.0.0");
   assert_eq!(get_without_auth(command, port), "$-1\r\n");

   let port = free_port();
   let mut command = server(&dir, port);
   command.env("FYRODB_BIND", "").args(["--bind", "127.0.0.1"]);
   assert_eq!(get_without_auth(command, port), "$-1\r\n");
   let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_memory_limit_without_a_valid_value_is_refused() {
   let dir = work_dir("maxmemory");
   for (args, name) in [
      (&["--maxmemory"][..], "--maxmemory"),
      (&["--maxmemory", "lots"], "--maxmemory"),
      (&["--maxmemory-policy", "random"], "--maxmemory-policy"),
      (&["--maxmemory-samples", "0"], "--maxmemory-samples"),
   ] {
      let port = free_port();
      let mut command = server(&dir, port);
      command.args(args);
      assert!(refused(command, port).contains(name), "{args:?}");
   }
   let port = free_port();
   let mut command = server(&dir, port);
   command.env("FYRODB_MAXMEMORY", "");
   assert!(refused(command, port).contains("FYRODB_MAXMEMORY"));
}

/// Waits until exactly one of `servers` runs on, and returns it.
fn the_one_that_stays(mut servers: Vec<Running>) -> Running {
   let deadline = Instant::now() + WAIT;
   while servers.len() > 1 {
      servers.retain_mut(|server| server.0.try_wait().unwrap().is_none());
      assert!(Instant::now() < deadline, "{} share it", servers.len());
      std::thread::sleep(Duration::from_millis(5));
   }
   servers.pop().expect("one gets the port")
}

#[test]
fn a_second_server_cannot_share_the_port() {
   let dir = work_dir("same-port");
   for address in ["127.0.0.1", "0.0.0.0"] {
      let port = free_port();
      let command = || {
         let mut command = server(&dir, port);
         command.env("FYRODB_WORKERS", "4").stderr(Stdio::null());
         command
      };
      let mut first = Running(command().spawn().unwrap());
      let _client = connect(port);
      let mut second = command();
      second
         .env("FYRODB_BIND", address)
         .env("FYRODB_RDB_PATH", dir.join("second.rdb"));
      let output = second.stderr(Stdio::piped()).output().unwrap();
      let error = String::from_utf8_lossy(&output.stderr);
      assert!(!output.status.success(), "{error}");
      assert!(error.contains("in use"), "{error}");
      assert!(first.0.try_wait().unwrap().is_none());
      // With a client connected, it can start again right after a crash.
      drop(first);
      let _again = Running(command().spawn().unwrap());
      connect(port);
   }
   let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn of_servers_that_start_together_one_gets_the_port() {
   let dir = work_dir("port-race");
   for _ in 0..10 {
      let port = free_port();
      let start = |id: usize| {
         let mut command = server(&dir, port);
         command
            .env("FYRODB_WORKERS", "4")
            .env("FYRODB_RDB_PATH", dir.join(format!("{id}.rdb")))
            .stderr(Stdio::null());
         Running(command.spawn().unwrap())
      };
      let _one = the_one_that_stays((0..4).map(start).collect());
      connect(port);
   }
   let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "unix-sockets")]
#[test]
fn a_second_server_cannot_take_the_unix_socket() {
   use std::os::unix::net::UnixStream;
   let dir = work_dir("same-socket");
   let path = dir.join("server.sock");
   let command = || {
      let mut command = server(&dir, 0);
      command.env("FYRODB_BIND", format!("unix:{}", path.display()));
      command
   };
   let wait = || {
      let deadline = Instant::now() + WAIT;
      while UnixStream::connect(&path).is_err() {
         assert!(Instant::now() < deadline, "the server did not start");
         std::thread::sleep(Duration::from_millis(20));
      }
   };
   let first = Running(command().stderr(Stdio::null()).spawn().unwrap());
   wait();
   let output = command().output().unwrap();
   let error = String::from_utf8_lossy(&output.stderr);
   assert!(
      !output.status.success() && error.contains("in use"),
      "{error}"
   );
   wait();
   // The file that a killed server leaves behind is in nobody's way.
   drop(first);
   assert!(path.exists());
   let _again = Running(command().stderr(Stdio::null()).spawn().unwrap());
   wait();
   let _ = std::fs::remove_dir_all(&dir);
}
