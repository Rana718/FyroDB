use fyro_db::storage::store::Store;
use fyro_dbcache::protocol::{
   GSSENC_REQUEST_CODE, PROTOCOL_VERSION_3, SSL_REQUEST_CODE, encode_bind, encode_command_complete,
   encode_row_description, put_message,
};
use fyro_dbcache::query::parse_sql;
use fyro_dbcache::{
   AuthUsers, ColumnInfo, DbCacheConfig, DbCacheManager, DbCacheStorage, DbProxyMode, ScramClient,
   start_proxy_listener,
};
use std::collections::HashMap;
use std::io::{self, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const ROWS: [(&str, &str); 2] = [("1", "alpha"), ("2", "beta")];

#[derive(Default)]
struct Stats {
   queries: AtomicUsize,
   parses: AtomicUsize,
   binds: AtomicUsize,
   executes: AtomicUsize,
   describes: AtomicUsize,
   sasl_rounds: AtomicUsize,
   connections: AtomicUsize,
   context_probes: AtomicUsize,
   discards: AtomicUsize,
   password_ok: AtomicBool,
   last_set: parking_lot::Mutex<String>,
   /// The database each session asked for, the last one winning.
   databases: parking_lot::Mutex<Vec<String>>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Auth {
   Cleartext,
   /// Cleartext with a password other than `secret`.
   Password(&'static str),
   Scram,
}

struct FakePg;

impl FakePg {
   fn start() -> (String, Arc<Stats>) {
      Self::start_with_auth(Auth::Cleartext)
   }

   fn start_scram() -> (String, Arc<Stats>) {
      Self::start_with_auth(Auth::Scram)
   }

   fn start_with_auth(auth: Auth) -> (String, Arc<Stats>) {
      let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake pg");
      let addr = listener.local_addr().unwrap().to_string();
      let stats = Arc::new(Stats::default());
      let shared = Arc::clone(&stats);
      thread::Builder::new()
         .name("fake-pg".into())
         .spawn(move || {
            for stream in listener.incoming() {
               let Ok(stream) = stream else {
                  break;
               };
               shared.connections.fetch_add(1, Ordering::SeqCst);
               let stats = Arc::clone(&shared);
               thread::spawn(move || {
                  let _ = serve_conn(stream, stats, auth);
               });
            }
         })
         .expect("spawn fake pg");
      (addr, stats)
   }
}

fn startup_database(payload: &[u8]) -> String {
   let fields: Vec<&[u8]> = payload[4..].split(|byte| *byte == 0).collect();
   let last = fields.chunks(2).rfind(|pair| pair[0] == b"database");
   last.map_or_else(String::new, |pair| {
      String::from_utf8_lossy(pair[1]).into_owned()
   })
}

fn serve_conn(stream: TcpStream, stats: Arc<Stats>, auth: Auth) -> io::Result<()> {
   let mut out = stream.try_clone()?;
   let mut reader = BufReader::new(stream);

   let startup = loop {
      let Some(payload) = read_initial(&mut reader) else {
         return Ok(());
      };
      let code = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
      if code == SSL_REQUEST_CODE || code == GSSENC_REQUEST_CODE {
         out.write_all(b"N")?;
         continue;
      }
      break payload;
   };
   stats.databases.lock().push(startup_database(&startup));

   match auth {
      // Cleartext authentication exercises the proxy's verbatim auth relay.
      Auth::Cleartext | Auth::Password(_) => {
         let expected = match auth {
            Auth::Password(password) => password,
            _ => "secret",
         };
         write_msg(&mut out, b'R', &3i32.to_be_bytes())?;
         let Some((tag, body)) = read_tagged(&mut reader) else {
            return Ok(());
         };
         if tag != b'p' {
            return Ok(());
         }
         if body.strip_suffix(&[0]) != Some(expected.as_bytes()) {
            write_msg(
               &mut out,
               b'E',
               b"SERROR\0C28P01\0Mpassword authentication failed\0\0",
            )?;
            return Ok(());
         }
         stats.password_ok.store(true, Ordering::SeqCst);
      }
      // SASL: two client responses, then a server-only SASLFinal round.
      Auth::Scram => {
         let mut mechanisms = Vec::new();
         mechanisms.extend_from_slice(&10i32.to_be_bytes());
         mechanisms.extend_from_slice(b"SCRAM-SHA-256\x00\x00");
         write_msg(&mut out, b'R', &mechanisms)?;
         let Some((tag, _)) = read_tagged(&mut reader) else {
            return Ok(());
         };
         if tag != b'p' {
            return Ok(());
         }
         stats.sasl_rounds.fetch_add(1, Ordering::SeqCst);

         let mut server_first = Vec::new();
         server_first.extend_from_slice(&11i32.to_be_bytes());
         server_first.extend_from_slice(b"r=abc,s=xyz,i=4096");
         write_msg(&mut out, b'R', &server_first)?;
         let Some((tag, _)) = read_tagged(&mut reader) else {
            return Ok(());
         };
         if tag != b'p' {
            return Ok(());
         }
         stats.sasl_rounds.fetch_add(1, Ordering::SeqCst);

         let mut server_final = Vec::new();
         server_final.extend_from_slice(&12i32.to_be_bytes());
         server_final.extend_from_slice(b"v=proof");
         write_msg(&mut out, b'R', &server_final)?;
      }
   }

   write_msg(&mut out, b'R', &0i32.to_be_bytes())?;
   write_msg(&mut out, b'S', b"server_version\x0015.0\x00")?;
   write_msg(&mut out, b'Z', b"I")?;

   let mut statements: HashMap<String, String> = HashMap::new();
   let mut portals: HashMap<String, String> = HashMap::new();
   // Real PostgreSQL buffers extended-protocol replies until Flush or Sync.
   let mut pending: Vec<u8> = Vec::new();
   let mut in_txn = false;

   loop {
      let Some((tag, body)) = read_tagged(&mut reader) else {
         return Ok(());
      };
      match tag {
         b'Q' => {
            let sql = cstring(&body);
            let lower = sql.trim_start().to_ascii_lowercase();
            if lower.starts_with("set application_name") {
               *stats.last_set.lock() = sql.clone();
            }
            if lower.starts_with("select current_setting('search_path'") {
               stats.context_probes.fetch_add(1, Ordering::SeqCst);
            }
            if lower.starts_with("discard all") {
               stats.discards.fetch_add(1, Ordering::SeqCst);
            }
            if is_internal_query(&lower) {
               respond_internal(&mut out, &lower)?;
            } else {
               stats.queries.fetch_add(1, Ordering::SeqCst);
               respond_query(&mut out, &sql, true)?;
            }
            apply_txn_state(&mut in_txn, &sql);
            write_msg(&mut out, b'Z', if in_txn { b"T" } else { b"I" })?;
         }
         b'P' => {
            stats.parses.fetch_add(1, Ordering::SeqCst);
            let (name, sql) = split_two(&body);
            statements.insert(name, sql);
            push_msg(&mut pending, b'1', &[]);
         }
         b'B' => {
            stats.binds.fetch_add(1, Ordering::SeqCst);
            let (portal, statement) = split_two(&body);
            portals.insert(portal, statement);
            push_msg(&mut pending, b'2', &[]);
         }
         b'D' => {
            stats.describes.fetch_add(1, Ordering::SeqCst);
            let kind = body.first().copied().unwrap_or(b'S');
            let name = cstring(&body[1.min(body.len())..]);
            let statement = if kind == b'S' {
               name
            } else {
               portals.get(&name).cloned().unwrap_or_default()
            };
            let sql = statements.get(&statement).cloned().unwrap_or_default();
            let is_select = sql.trim_start().to_ascii_lowercase().starts_with("select");
            if kind == b'S' {
               push_msg(&mut pending, b't', &0i16.to_be_bytes());
            }
            if is_select {
               pending.extend_from_slice(&row_description_frame());
            } else {
               push_msg(&mut pending, b'n', &[]);
            }
         }
         b'E' => {
            stats.executes.fetch_add(1, Ordering::SeqCst);
            let portal = cstring(&body);
            let sql = portals
               .get(&portal)
               .and_then(|statement| statements.get(statement))
               .cloned()
               .unwrap_or_default();
            respond_query(&mut pending, &sql, false)?;
            apply_txn_state(&mut in_txn, &sql);
         }
         b'S' => {
            out.write_all(&pending)?;
            pending.clear();
            write_msg(&mut out, b'Z', if in_txn { b"T" } else { b"I" })?;
         }
         b'C' => push_msg(&mut pending, b'3', &[]),
         b'H' => {
            out.write_all(&pending)?;
            pending.clear();
         }
         b'X' => return Ok(()),
         _ => {}
      }
   }
}

fn push_msg(buf: &mut Vec<u8>, tag: u8, body: &[u8]) {
   buf.push(tag);
   buf.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
   buf.extend_from_slice(body);
}

fn apply_txn_state(in_txn: &mut bool, sql: &str) {
   let lower = sql.trim_start().to_ascii_lowercase();
   if lower.starts_with("begin") {
      *in_txn = true;
   } else if lower.starts_with("commit") || lower.starts_with("rollback") {
      *in_txn = false;
   }
}

// The proxy issues context, catalog, and statistics queries on its own
// connection. They are answered here but never counted as client queries.
fn is_internal_query(lower: &str) -> bool {
   lower.contains("from pg_proc p")
      || lower.contains("from pg_rewrite r")
      || lower.contains("pg_stat_get_tuples_inserted")
      || lower.starts_with("set statement_timeout")
      || lower.starts_with("select current_setting('search_path'")
}

fn respond_internal<W: Write>(out: &mut W, lower: &str) -> io::Result<()> {
   if lower.starts_with("set ") {
      return out.write_all(&encode_command_complete("SET"));
   }
   if lower.contains("from pg_proc") {
      out.write_all(&row_description_names(&["nspname", "proname"]))?;
      write_msg(
         out,
         b'D',
         &data_row_body(&[Some("pg_catalog"), Some("my_stable_fn")]),
      )?;
   } else if lower.contains("from pg_rewrite") {
      out.write_all(&row_description_names(&["relname", "definition", "base"]))?;
      write_msg(
         out,
         b'D',
         &data_row_body(&[
            Some("user_view"),
            Some("select id, username from users"),
            Some("users"),
         ]),
      )?;
   } else if lower.contains("pg_stat_get_tuples_inserted") {
      out.write_all(&row_description_names(&[
         "relname", "ins", "upd", "del", "schema",
      ]))?;
      write_msg(
         out,
         b'D',
         &data_row_body(&[Some("users"), Some("0"), Some("0"), Some("0"), Some("1")]),
      )?;
   } else {
      out.write_all(&row_description_frame())?;
      write_msg(
         out,
         b'D',
         &data_row_body(&[Some("public"), Some("postgres")]),
      )?;
   }
   out.write_all(&encode_command_complete("SELECT 1"))?;
   Ok(())
}

fn row_description_names(names: &[&str]) -> Vec<u8> {
   let columns: Vec<ColumnInfo> = names
      .iter()
      .map(|name| ColumnInfo {
         name: name.to_string(),
         type_oid: 25,
      })
      .collect();
   encode_row_description(&columns)
}

fn respond_query<W: Write>(out: &mut W, sql: &str, describe: bool) -> io::Result<()> {
   let lower = sql.trim_start().to_ascii_lowercase();
   if lower.starts_with("select") {
      if describe {
         out.write_all(&row_description_frame())?;
      }
      for (id, name) in ROWS {
         write_msg(out, b'D', &data_row_body(&[Some(id), Some(name)]))?;
      }
      out.write_all(&encode_command_complete("SELECT 2"))?;
      return Ok(());
   }

   let tag = if lower.starts_with("begin") {
      "BEGIN"
   } else if lower.starts_with("commit") {
      "COMMIT"
   } else if lower.starts_with("rollback") {
      "ROLLBACK"
   } else if lower.starts_with("update") {
      "UPDATE 1"
   } else if lower.starts_with("insert") {
      "INSERT 0 1"
   } else if lower.starts_with("delete") {
      "DELETE 1"
   } else if lower.is_empty() {
      write_msg(out, b'I', &[])?;
      return Ok(());
   } else {
      "OK"
   };
   out.write_all(&encode_command_complete(tag))?;
   Ok(())
}

fn row_description_frame() -> Vec<u8> {
   encode_row_description(&[
      ColumnInfo {
         name: "id".to_string(),
         type_oid: 23,
      },
      ColumnInfo {
         name: "username".to_string(),
         type_oid: 25,
      },
   ])
}

fn data_row_body(values: &[Option<&str>]) -> Vec<u8> {
   let mut body = Vec::new();
   body.extend_from_slice(&(values.len() as i16).to_be_bytes());
   for value in values {
      match value {
         Some(text) => {
            body.extend_from_slice(&(text.len() as i32).to_be_bytes());
            body.extend_from_slice(text.as_bytes());
         }
         None => body.extend_from_slice(&(-1i32).to_be_bytes()),
      }
   }
   body
}

fn read_initial<R: Read>(reader: &mut R) -> Option<Vec<u8>> {
   let mut len_buf = [0u8; 4];
   reader.read_exact(&mut len_buf).ok()?;
   let len = i32::from_be_bytes(len_buf);
   if len < 8 {
      return None;
   }
   let mut payload = vec![0u8; (len - 4) as usize];
   reader.read_exact(&mut payload).ok()?;
   Some(payload)
}

fn read_tagged<R: Read>(reader: &mut R) -> Option<(u8, Vec<u8>)> {
   let mut head = [0u8; 5];
   reader.read_exact(&mut head).ok()?;
   let len = i32::from_be_bytes([head[1], head[2], head[3], head[4]]);
   if len < 4 {
      return None;
   }
   let mut body = vec![0u8; (len - 4) as usize];
   reader.read_exact(&mut body).ok()?;
   Some((head[0], body))
}

fn write_msg<W: Write>(writer: &mut W, tag: u8, body: &[u8]) -> io::Result<()> {
   writer.write_all(&[tag])?;
   writer.write_all(&((body.len() + 4) as i32).to_be_bytes())?;
   writer.write_all(body)
}

fn cstring(body: &[u8]) -> String {
   let end = body.iter().position(|&b| b == 0).unwrap_or(body.len());
   String::from_utf8_lossy(&body[..end]).to_string()
}

fn split_two(body: &[u8]) -> (String, String) {
   let first_end = body.iter().position(|&b| b == 0).unwrap_or(body.len());
   let first = String::from_utf8_lossy(&body[..first_end]).to_string();
   let rest = body.get(first_end + 1..).unwrap_or(&[]);
   (first, cstring(rest))
}

fn free_port() -> u16 {
   TcpListener::bind("127.0.0.1:0")
      .expect("bind ephemeral")
      .local_addr()
      .unwrap()
      .port()
}

#[derive(Default)]
struct Reply {
   row_tags: Vec<u8>,
   tags: Vec<String>,
   rows: Vec<Vec<Option<String>>>,
   suspended: bool,
   error: Option<String>,
}

struct Client {
   stream: TcpStream,
   reader: BufReader<TcpStream>,
}

impl Client {
   fn connect(port: u16) -> Self {
      let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect proxy");
      stream.set_nodelay(true).unwrap();
      stream
         .set_read_timeout(Some(std::time::Duration::from_secs(5)))
         .unwrap();
      let mut payload = Vec::new();
      payload.extend_from_slice(&PROTOCOL_VERSION_3.to_be_bytes());
      payload.extend_from_slice(b"user\0postgres\0database\0test\0\0");
      stream
         .write_all(&((payload.len() + 4) as i32).to_be_bytes())
         .unwrap();
      stream.write_all(&payload).unwrap();

      let mut reader = BufReader::new(stream.try_clone().unwrap());
      loop {
         let Some((tag, body)) = read_tagged(&mut reader) else {
            panic!("proxy closed during startup");
         };
         match tag {
            b'R' if body.len() >= 4 => {
               let code = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
               match code {
                  3 => write_msg(&mut stream, b'p', b"secret\0").unwrap(),
                  10 => {
                     let mut initial = Vec::new();
                     initial.extend_from_slice(b"SCRAM-SHA-256\0");
                     initial.extend_from_slice(&7i32.to_be_bytes());
                     initial.extend_from_slice(b"n,,n=,r");
                     write_msg(&mut stream, b'p', &initial).unwrap();
                  }
                  11 => write_msg(&mut stream, b'p', b"c=biws,r=abc,p=proof").unwrap(),
                  _ => {}
               }
            }
            b'E' => panic!("startup error: {}", error_message(&body)),
            b'Z' => break,
            _ => {}
         }
      }

      Self { stream, reader }
   }

   fn send(&mut self, tag: u8, body: &[u8]) {
      let mut frame = Vec::new();
      put_message(&mut frame, tag, body);
      self.stream.write_all(&frame).unwrap();
   }

   fn simple(&mut self, sql: &str) -> Reply {
      let mut body = Vec::from(sql.as_bytes());
      body.push(0);
      self.send(b'Q', &body);
      self.read_until_ready()
   }

   fn parse(&mut self, name: &str, sql: &str) {
      let mut body = Vec::new();
      body.extend_from_slice(name.as_bytes());
      body.push(0);
      body.extend_from_slice(sql.as_bytes());
      body.push(0);
      body.extend_from_slice(&0i16.to_be_bytes());
      self.send(b'P', &body);
   }

   fn bind(&mut self, portal: &str, statement: &str, params: &[Option<Vec<u8>>]) {
      let frame = encode_bind(portal, statement, &[], params, &[]);
      self.stream.write_all(&frame).unwrap();
   }

   fn describe_portal(&mut self, portal: &str) {
      let mut body = Vec::new();
      body.push(b'P');
      body.extend_from_slice(portal.as_bytes());
      body.push(0);
      self.send(b'D', &body);
   }

   fn execute(&mut self, portal: &str, max_rows: i32) {
      let mut body = Vec::new();
      body.extend_from_slice(portal.as_bytes());
      body.push(0);
      body.extend_from_slice(&max_rows.to_be_bytes());
      self.send(b'E', &body);
   }

   fn sync(&mut self) {
      self.send(b'S', &[]);
   }

   fn read_until_ready(&mut self) -> Reply {
      let mut reply = Reply::default();
      loop {
         let Some((tag, body)) = read_tagged(&mut self.reader) else {
            panic!("proxy closed before ReadyForQuery");
         };
         reply.row_tags.push(tag);
         match tag {
            b'D' => reply.rows.push(parse_data_row(&body)),
            b'C' => reply.tags.push(cstring(&body)),
            b's' => reply.suspended = true,
            b'E' => reply.error = Some(error_message(&body)),
            b'Z' => break,
            _ => {}
         }
      }
      reply
   }
}

// Real SCRAM-SHA-256 frontend login, including server-signature verification.
fn connect_scram(port: u16, user: &str, password: &str) -> Result<Client, String> {
   connect_scram_with_app(port, user, password, None)
}

fn connect_scram_with_app(
   port: u16,
   user: &str,
   password: &str,
   application_name: Option<&str>,
) -> Result<Client, String> {
   let mut params = vec![("user", user), ("database", "test")];
   if let Some(name) = application_name {
      params.push(("application_name", name));
   }
   connect_startup(port, password, &params)
}

fn connect_startup(port: u16, password: &str, params: &[(&str, &str)]) -> Result<Client, String> {
   try_startup(port, password, params).map_err(|failure| failure.message)
}

/// Why a login failed, with the SQLSTATE of the proxy's error if it sent one.
struct LoginFailure {
   code: String,
   message: String,
}

impl From<String> for LoginFailure {
   fn from(message: String) -> Self {
      Self {
         code: String::new(),
         message,
      }
   }
}

fn try_startup(port: u16, password: &str, params: &[(&str, &str)]) -> Result<Client, LoginFailure> {
   let mut stream = TcpStream::connect(("127.0.0.1", port)).map_err(|error| error.to_string())?;
   stream.set_nodelay(true).unwrap();
   stream
      .set_read_timeout(Some(Duration::from_secs(5)))
      .unwrap();
   let mut payload = Vec::new();
   payload.extend_from_slice(&PROTOCOL_VERSION_3.to_be_bytes());
   for (key, value) in params {
      payload.extend_from_slice(format!("{key}\0{value}\0").as_bytes());
   }
   payload.push(0);
   stream
      .write_all(&((payload.len() + 4) as i32).to_be_bytes())
      .map_err(|error| error.to_string())?;
   stream
      .write_all(&payload)
      .map_err(|error| error.to_string())?;

   let mut reader = BufReader::new(stream.try_clone().unwrap());
   let mut scram: Option<ScramClient> = None;
   loop {
      let Some((tag, body)) = read_tagged(&mut reader) else {
         return Err("proxy closed during startup".to_string().into());
      };
      match tag {
         b'R' if body.len() >= 4 => {
            let code = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
            match code {
               0 => {}
               3 => {
                  let mut message = password.as_bytes().to_vec();
                  message.push(0);
                  write_msg(&mut stream, b'p', &message).map_err(|error| error.to_string())?;
               }
               10 => {
                  if !ScramClient::mechanism_supported(&body[4..]) {
                     return Err("proxy offered no SCRAM-SHA-256".to_string().into());
                  }
                  let client = ScramClient::new().map_err(|error| error.to_string())?;
                  let initial = client.initial_response();
                  let mut message = Vec::new();
                  message.extend_from_slice(b"SCRAM-SHA-256\0");
                  message.extend_from_slice(&(initial.len() as i32).to_be_bytes());
                  message.extend_from_slice(initial.as_bytes());
                  write_msg(&mut stream, b'p', &message).map_err(|error| error.to_string())?;
                  scram = Some(client);
               }
               11 => {
                  let server_first =
                     std::str::from_utf8(&body[4..]).map_err(|error| error.to_string())?;
                  let client = scram
                     .as_mut()
                     .ok_or_else(|| "unexpected SASL continue".to_string())?;
                  let final_message = client
                     .finish(server_first, password)
                     .map_err(|error| error.to_string())?;
                  write_msg(&mut stream, b'p', final_message.as_bytes())
                     .map_err(|error| error.to_string())?;
               }
               12 => {
                  let server_final =
                     std::str::from_utf8(&body[4..]).map_err(|error| error.to_string())?;
                  let client = scram
                     .as_ref()
                     .ok_or_else(|| "unexpected SASL final".to_string())?;
                  if !client.verify_server_final(server_final) {
                     return Err("SCRAM server signature mismatch".to_string().into());
                  }
               }
               other => return Err(format!("unsupported auth request {other}").into()),
            }
         }
         b'E' => {
            return Err(LoginFailure {
               code: error_field(&body, b'C'),
               message: error_message(&body),
            });
         }
         b'Z' => break,
         _ => {}
      }
   }

   Ok(Client { stream, reader })
}

fn parse_data_row(body: &[u8]) -> Vec<Option<String>> {
   if body.len() < 2 {
      return Vec::new();
   }
   let count = i16::from_be_bytes([body[0], body[1]]) as usize;
   let mut offset = 2;
   let mut values = Vec::with_capacity(count);
   for _ in 0..count {
      let len = i32::from_be_bytes([
         body[offset],
         body[offset + 1],
         body[offset + 2],
         body[offset + 3],
      ]);
      offset += 4;
      if len < 0 {
         values.push(None);
      } else {
         let len = len as usize;
         values.push(Some(
            String::from_utf8_lossy(&body[offset..offset + len]).to_string(),
         ));
         offset += len;
      }
   }
   values
}

fn error_message(body: &[u8]) -> String {
   error_field(body, b'M')
}

fn error_field(body: &[u8], wanted: u8) -> String {
   let mut pos = 0;
   while pos < body.len() {
      let field = body[pos];
      pos += 1;
      if field == 0 {
         break;
      }
      let end = body[pos..].iter().position(|&b| b == 0).unwrap_or(0);
      if field == wanted {
         return String::from_utf8_lossy(&body[pos..pos + end]).to_string();
      }
      pos += end + 1;
   }
   String::new()
}

fn start(upstream: &str) -> (u16, Arc<DbCacheManager>, Arc<Store>) {
   start_with(DbProxyMode::Dual, Some(upstream))
}

fn start_with(mode: DbProxyMode, upstream: Option<&str>) -> (u16, Arc<DbCacheManager>, Arc<Store>) {
   start_configured(mode, upstream, AuthUsers::default(), 8)
}

fn start_configured(
   mode: DbProxyMode,
   upstream: Option<&str>,
   auth_users: AuthUsers,
   pool_max_idle: usize,
) -> (u16, Arc<DbCacheManager>, Arc<Store>) {
   let store = Arc::new(Store::new());
   let manager = Arc::new(DbCacheManager::new(store.clone()));
   store.install_dbcache_manager(Arc::clone(&manager));
   let config = DbCacheConfig {
      enabled: true,
      mode,
      upstream_addr: upstream.map(str::to_string),
      default_ttl_ms: 60_000,
      key_prefix: "db:".to_string(),
      flush_on_start: true,
      sync_interval_ms: 0,
      cache_max_keys: 100_000,
      ttl_jitter_pct: 0,
      auth_users,
      pool_max_idle,
      ..DbCacheConfig::default()
   };
   let port = launch(config, &manager);
   (port, manager, store)
}

// DBCACHE_E2E_LISTENER=mio runs the whole suite against the mio listener,
// which is exported but not what the server starts.
fn launch(mut config: DbCacheConfig, manager: &Arc<DbCacheManager>) -> u16 {
   config.listen_addr = "127.0.0.1:0".into();
   let addr = if std::env::var("DBCACHE_E2E_LISTENER").is_ok_and(|v| v == "mio") {
      config.proxy_workers = 2;
      fyro_dbcache::proxy::start_proxy_listener_mio_with_addr(config, Arc::clone(manager))
         .expect("start mio proxy")
         .0
   } else {
      fyro_dbcache::proxy::start_proxy_listener_with_addr(config, Arc::clone(manager))
         .expect("start proxy")
         .0
   };
   addr.port()
}

fn raw_startup(port: u16) -> TcpStream {
   let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect proxy");
   stream
      .set_read_timeout(Some(std::time::Duration::from_secs(5)))
      .unwrap();
   let mut payload = Vec::new();
   payload.extend_from_slice(&PROTOCOL_VERSION_3.to_be_bytes());
   payload.extend_from_slice(b"user\0postgres\0database\0test\0\0");
   let mut packet = ((payload.len() + 4) as i32).to_be_bytes().to_vec();
   packet.extend_from_slice(&payload);
   stream.write_all(&packet).unwrap();
   stream
}

#[test]
fn connections_over_the_limit_get_too_many_clients() {
   let store = Arc::new(Store::new());
   let manager = Arc::new(DbCacheManager::new(store.clone()));
   let port = launch(
      DbCacheConfig {
         enabled: true,
         mode: DbProxyMode::CacheOnly,
         max_connections: 2,
         ..DbCacheConfig::default()
      },
      &manager,
   );
   let first = Client::connect(port);
   let second = Client::connect(port);

   let mut third = BufReader::new(raw_startup(port));
   let (tag, body) = read_tagged(&mut third).expect("an error, not a silent close");
   assert_eq!(tag, b'E');
   assert!(String::from_utf8_lossy(&body).contains("53300"), "{body:?}");

   // A slot frees up once a client leaves.
   drop(first);
   let mut admitted = false;
   for _ in 0..50 {
      let mut next = BufReader::new(raw_startup(port));
      if read_tagged(&mut next).is_some_and(|(tag, _)| tag == b'R') {
         admitted = true;
         break;
      }
      std::thread::sleep(std::time::Duration::from_millis(20));
   }
   assert!(admitted, "a freed slot was never reused");
   drop(second);
}

// Cache keys now mix the session-context hash, so tests locate entries by
// their table prefix instead of recomputing the raw fingerprint.
fn cached_keys(store: &Store, table: &str) -> Vec<String> {
   let prefix = format!("db:{table}:");
   let mut keys: Vec<String> = store
      .scan_prefix(&prefix)
      .into_iter()
      .map(|(key, _)| key)
      .collect();
   keys.sort();
   keys
}

fn cached_key(store: &Store, table: &str) -> String {
   let mut keys = cached_keys(store, table);
   assert_eq!(
      keys.len(),
      1,
      "expected one cached key for {table}: {keys:?}"
   );
   keys.remove(0)
}

fn expected_rows() -> Vec<Vec<Option<String>>> {
   ROWS
      .iter()
      .map(|(id, name)| vec![Some(id.to_string()), Some(name.to_string())])
      .collect()
}

#[test]
fn simple_query_cache_invalidation_and_shared_store() {
   let (upstream, stats) = FakePg::start();
   let (port, _manager, store) = start(&upstream);
   let mut client = Client::connect(port);

   assert!(stats.password_ok.load(Ordering::SeqCst));

   let sql = "select id, username from users where id = 42";
   let first = client.simple(sql);
   assert!(first.error.is_none());
   assert_eq!(first.rows, expected_rows());
   assert_eq!(first.tags, vec!["SELECT 2".to_string()]);
   assert_eq!(stats.queries.load(Ordering::SeqCst), 1);

   // Second identical query is served from the wire cache.
   let second = client.simple(sql);
   assert_eq!(second.rows, expected_rows());
   assert_eq!(stats.queries.load(Ordering::SeqCst), 1);

   // The cached rowset is visible through the shared store (Redis port).
   let key = cached_key(&store, "users");
   let shared = store.get(&key).expect("cache key in shared store");
   assert!(shared.contains("\"username\":\"alpha\""));

   // A write through the proxy invalidates the table.
   let update = client.simple("update users set username = 'renamed' where id = 42");
   assert!(update.error.is_none());
   assert!(store.get(&key).is_none());
   let third = client.simple(sql);
   assert_eq!(third.rows, expected_rows());
   // first SELECT + UPDATE + refill; the update itself is a forwarded query.
   assert_eq!(stats.queries.load(Ordering::SeqCst), 3);

   // Deleting the key through the Redis protocol must also evict the wire cache.
   assert!(store.del(&key));
   let fourth = client.simple(sql);
   assert_eq!(fourth.rows, expected_rows());
   assert_eq!(stats.queries.load(Ordering::SeqCst), 4);
   assert!(store.get(&key).is_some());
}

#[test]
fn prepared_statements_cache_cursors_and_invalidation() {
   let (upstream, stats) = FakePg::start();
   let (port, _manager, store) = start(&upstream);
   let mut client = Client::connect(port);

   let sql = "select id, username from users where id = $1";
   let param = Some(b"42".to_vec());
   let parsed = parse_sql(sql);
   assert!(parsed.is_cacheable);

   // First execution reaches the upstream: Parse, Bind, Describe (cache fill), Execute.
   client.parse("s1", sql);
   client.bind("p1", "s1", std::slice::from_ref(&param));
   client.execute("p1", 0);
   client.sync();
   let reply = client.read_until_ready();
   assert!(reply.error.is_none());
   assert_eq!(reply.row_tags, vec![b'1', b'2', b'D', b'D', b'C', b'Z']);
   assert_eq!(reply.rows, expected_rows());
   assert_eq!(stats.parses.load(Ordering::SeqCst), 1);
   assert_eq!(stats.binds.load(Ordering::SeqCst), 1);
   assert_eq!(stats.executes.load(Ordering::SeqCst), 1);
   let key = cached_key(&store, "users");
   assert!(store.get(&key).is_some());

   // A second binding with the same parameters never reaches the upstream.
   client.bind("p2", "s1", std::slice::from_ref(&param));
   client.execute("p2", 0);
   client.sync();
   let reply = client.read_until_ready();
   assert_eq!(reply.row_tags, vec![b'2', b'D', b'D', b'C', b'Z']);
   assert_eq!(reply.rows, expected_rows());
   assert_eq!(stats.parses.load(Ordering::SeqCst), 1);
   assert_eq!(stats.binds.load(Ordering::SeqCst), 1);
   assert_eq!(stats.executes.load(Ordering::SeqCst), 1);

   // Describing a cached portal is synthesized locally.
   client.describe_portal("p2");
   client.sync();
   let reply = client.read_until_ready();
   assert_eq!(reply.row_tags, vec![b'T', b'Z']);
   assert_eq!(stats.describes.load(Ordering::SeqCst), 1);

   // Row-limited Execute suspends the portal and resumes from the cache.
   client.bind("p3", "s1", std::slice::from_ref(&param));
   client.execute("p3", 1);
   client.sync();
   let reply = client.read_until_ready();
   assert_eq!(reply.row_tags, vec![b'2', b'D', b's', b'Z']);
   assert_eq!(reply.rows.len(), 1);
   assert!(reply.suspended);

   client.execute("p3", 1);
   client.sync();
   let reply = client.read_until_ready();
   assert_eq!(reply.row_tags, vec![b'D', b'C', b'Z']);
   assert_eq!(reply.rows.len(), 1);
   assert_eq!(reply.tags, vec!["SELECT 2".to_string()]);
   assert_eq!(stats.binds.load(Ordering::SeqCst), 1);
   assert_eq!(stats.executes.load(Ordering::SeqCst), 1);

   // Evict through the shared store, then the next execution refetches.
   assert!(store.del(&key));
   client.bind("p4", "s1", std::slice::from_ref(&param));
   client.execute("p4", 0);
   client.sync();
   let reply = client.read_until_ready();
   assert_eq!(reply.rows, expected_rows());
   assert_eq!(stats.binds.load(Ordering::SeqCst), 2);
   assert_eq!(stats.executes.load(Ordering::SeqCst), 2);
   assert!(store.get(&key).is_some());
}

#[test]
fn multi_statement_and_cte_writes_invalidate() {
   let (upstream, stats) = FakePg::start();
   let (port, _manager, store) = start(&upstream);
   let mut client = Client::connect(port);

   let sql = "select id, username from users where id = 42";
   assert_eq!(client.simple(sql).rows, expected_rows());
   let key = cached_key(&store, "users");
   assert!(store.get(&key).is_some());

   // The first statement is a SELECT, but the trailing UPDATE must still
   // invalidate the users table.
   let mixed = client.simple(
      "select id, username from users where id = 42; update users set username = 'q' where id = 42",
   );
   assert!(mixed.error.is_none());
   assert!(store.get(&key).is_none());

   assert_eq!(client.simple(sql).rows, expected_rows());
   assert!(store.get(&key).is_some());

   // A data-modifying CTE is never cached and invalidates on the way through.
   let queries_before = stats.queries.load(Ordering::SeqCst);
   let cte = client.simple("with gone as (delete from users returning id) select * from gone");
   assert!(cte.error.is_none());
   assert_eq!(stats.queries.load(Ordering::SeqCst), queries_before + 1);
   assert!(store.get(&key).is_none());

   // Repeating it must reach the upstream again, never the cache.
   let cte_again =
      client.simple("with gone as (delete from users returning id) select * from gone");
   assert!(cte_again.error.is_none());
   assert_eq!(stats.queries.load(Ordering::SeqCst), queries_before + 2);
}

#[test]
fn commit_reinvalidates_tables_written_in_transaction() {
   let (upstream, stats) = FakePg::start();
   let (port, _manager, store) = start(&upstream);
   let mut writer = Client::connect(port);
   let mut reader = Client::connect(port);

   let sql = "select id, username from users where id = 42";

   assert!(writer.simple("begin").error.is_none());
   assert!(
      writer
         .simple("update users set username = 'pending' where id = 42")
         .error
         .is_none()
   );
   assert!(cached_keys(&store, "users").is_empty());

   // Another session fills the cache with pre-commit rows while the
   // transaction is still open.
   assert_eq!(reader.simple(sql).rows, expected_rows());
   let key = cached_key(&store, "users");
   assert!(store.get(&key).is_some());
   let queries_before = stats.queries.load(Ordering::SeqCst);

   // COMMIT must evict that entry again.
   assert!(writer.simple("commit").error.is_none());
   assert!(store.get(&key).is_none());

   // The next read misses and refetches.
   assert_eq!(reader.simple(sql).rows, expected_rows());
   assert!(store.get(&key).is_some());
   assert_eq!(stats.queries.load(Ordering::SeqCst), queries_before + 2);

   // A rolled-back transaction must not evict entries filled while it was
   // open.
   assert!(writer.simple("begin").error.is_none());
   assert!(
      writer
         .simple("update users set username = 'discard' where id = 42")
         .error
         .is_none()
   );
   assert_eq!(reader.simple(sql).rows, expected_rows());
   assert!(store.get(&key).is_some());
   assert!(writer.simple("rollback").error.is_none());
   assert!(store.get(&key).is_some());
}

#[test]
fn extended_commit_reinvalidates_transaction_writes() {
   let (upstream, _stats) = FakePg::start();
   let (port, _manager, store) = start(&upstream);
   let mut writer = Client::connect(port);
   let mut reader = Client::connect(port);

   let sql = "select id, username from users where id = 42";

   writer.parse("sb", "begin");
   writer.bind("pb", "sb", &[]);
   writer.execute("pb", 0);
   writer.sync();
   assert!(writer.read_until_ready().error.is_none());

   writer.parse("su", "update users set username = 'pending' where id = 42");
   writer.bind("pu", "su", &[]);
   writer.execute("pu", 0);
   writer.sync();
   assert!(writer.read_until_ready().error.is_none());

   assert_eq!(reader.simple(sql).rows, expected_rows());
   let key = cached_key(&store, "users");
   assert!(store.get(&key).is_some());

   writer.parse("sc", "commit");
   writer.bind("pc", "sc", &[]);
   writer.execute("pc", 0);
   writer.sync();
   assert!(writer.read_until_ready().error.is_none());
   assert!(store.get(&key).is_none());

   assert_eq!(reader.simple(sql).rows, expected_rows());
   assert!(store.get(&key).is_some());
}

#[test]
fn scram_auth_is_relayed_without_deadlock() {
   let (upstream, stats) = FakePg::start_scram();
   let (port, _manager, _store) = start(&upstream);
   let mut client = Client::connect(port);

   assert_eq!(stats.sasl_rounds.load(Ordering::SeqCst), 2);
   assert_eq!(
      client
         .simple("select id, username from users where id = 1")
         .rows,
      expected_rows()
   );
   assert_eq!(stats.queries.load(Ordering::SeqCst), 1);
}

#[test]
fn cache_only_mode_never_contacts_upstream() {
   let (upstream, stats) = FakePg::start();
   let (port, _manager, _store) = start_with(DbProxyMode::CacheOnly, Some(&upstream));
   let mut client = Client::connect(port);

   assert!(!stats.password_ok.load(Ordering::SeqCst));

   for _ in 0..2 {
      let reply = client.simple("select id, username from users where id = 42");
      assert!(reply.error.is_some());
      assert!(reply.error.unwrap().contains("no upstream"));
   }

   let queries_before = stats.queries.load(Ordering::SeqCst);
   client.parse("s1", "select id, username from users where id = $1");
   client.bind("p1", "s1", &[Some(b"42".to_vec())]);
   client.execute("p1", 0);
   client.sync();
   let reply = client.read_until_ready();
   assert!(reply.error.is_some());
   assert_eq!(stats.queries.load(Ordering::SeqCst), queries_before);
   assert_eq!(stats.parses.load(Ordering::SeqCst), 0);
   assert_eq!(stats.binds.load(Ordering::SeqCst), 0);
   assert_eq!(stats.executes.load(Ordering::SeqCst), 0);
}

#[test]
fn extended_write_invalidates_all_cached_shapes() {
   let (upstream, stats) = FakePg::start();
   let (port, _manager, store) = start(&upstream);
   let mut client = Client::connect(port);

   let simple_sql = "select id, username from users where id = 42";
   let prepared_sql = "select id, username from users where id = $1";
   let param = Some(b"42".to_vec());

   assert_eq!(client.simple(simple_sql).rows, expected_rows());
   let simple_key = cached_key(&store, "users");
   client.parse("sp", prepared_sql);
   client.bind("pp", "sp", std::slice::from_ref(&param));
   client.execute("pp", 0);
   client.sync();
   assert_eq!(client.read_until_ready().rows, expected_rows());
   assert!(store.get(&simple_key).is_some());
   let prepared_key = cached_keys(&store, "users")
      .into_iter()
      .find(|key| *key != simple_key)
      .expect("prepared statement entry is cached");
   assert!(store.get(&prepared_key).is_some());

   // The generic UPDATE invalidates the users table for every cached shape.
   client.parse("su", "update users set username = 'z' where id = $1");
   client.bind("pu", "su", &[param]);
   client.execute("pu", 0);
   client.sync();
   let reply = client.read_until_ready();
   assert!(reply.error.is_none());
   assert_eq!(reply.tags, vec!["UPDATE 1".to_string()]);
   assert!(store.get(&simple_key).is_none());
   assert!(store.get(&prepared_key).is_none());

   let queries_before = stats.queries.load(Ordering::SeqCst);
   let refetched = client.simple(simple_sql);
   assert_eq!(refetched.rows, expected_rows());
   assert_eq!(stats.queries.load(Ordering::SeqCst), queries_before + 1);
   assert!(store.get(&simple_key).is_some());
}

#[test]
fn session_context_separates_cache_entries() {
   let (upstream, stats) = FakePg::start();
   let (port, _manager, store) = start(&upstream);
   let mut alice = Client::connect(port);
   let mut bob = Client::connect(port);
   let mut carol = Client::connect(port);
   let sql = "select id, username from users where id = 42";

   // Two sessions with identical settings share one cache entry.
   assert_eq!(alice.simple(sql).rows, expected_rows());
   assert_eq!(stats.queries.load(Ordering::SeqCst), 1);
   assert_eq!(bob.simple(sql).rows, expected_rows());
   assert_eq!(stats.queries.load(Ordering::SeqCst), 1);
   assert_eq!(cached_keys(&store, "users").len(), 1);

   // A session that changed search_path must not share that entry.
   assert!(carol.simple("set search_path to public").error.is_none());
   assert_eq!(carol.simple(sql).rows, expected_rows());
   assert_eq!(stats.queries.load(Ordering::SeqCst), 3);
   assert_eq!(cached_keys(&store, "users").len(), 2);

   // Repeating the query in the same session hits its own entry.
   assert_eq!(carol.simple(sql).rows, expected_rows());
   assert_eq!(stats.queries.load(Ordering::SeqCst), 3);

   // A different session with the same SET text shares carol's entry.
   let mut dave = Client::connect(port);
   assert!(dave.simple("set search_path to public").error.is_none());
   assert_eq!(dave.simple(sql).rows, expected_rows());
   assert_eq!(stats.queries.load(Ordering::SeqCst), 4);
   assert_eq!(cached_keys(&store, "users").len(), 2);
}

#[test]
fn catalog_marks_stable_functions_uncacheable() {
   let (upstream, stats) = FakePg::start();
   let (port, _manager, store) = start(&upstream);
   let mut client = Client::connect(port);

   // The fake catalog reports my_stable_fn as STABLE, so results must never
   // be shared even though the SQL parser alone would cache the query.
   let functional = "select id, username, my_stable_fn() from users";
   assert_eq!(client.simple(functional).rows, expected_rows());
   assert_eq!(client.simple(functional).rows, expected_rows());
   assert_eq!(stats.queries.load(Ordering::SeqCst), 2);
   assert!(cached_keys(&store, "users").is_empty());

   // Function-free queries keep caching normally.
   let plain = "select id, username from users where id = 42";
   assert_eq!(client.simple(plain).rows, expected_rows());
   assert_eq!(client.simple(plain).rows, expected_rows());
   assert_eq!(stats.queries.load(Ordering::SeqCst), 3);
   assert_eq!(cached_keys(&store, "users").len(), 1);
}

#[test]
fn view_dependencies_invalidate_with_base_table() {
   let (upstream, stats) = FakePg::start();
   let (port, _manager, store) = start(&upstream);
   let mut client = Client::connect(port);

   let sql = "select id, username from user_view";
   assert_eq!(client.simple(sql).rows, expected_rows());
   assert_eq!(stats.queries.load(Ordering::SeqCst), 1);
   let key = cached_key(&store, "user_view");
   assert!(store.get(&key).is_some());

   assert_eq!(client.simple(sql).rows, expected_rows());
   assert_eq!(stats.queries.load(Ordering::SeqCst), 1);

   // Writing to the view's base table evicts the view result.
   let update = client.simple("update users set username = 'via base' where id = 42");
   assert!(update.error.is_none());
   assert!(store.get(&key).is_none());

   assert_eq!(client.simple(sql).rows, expected_rows());
   assert_eq!(stats.queries.load(Ordering::SeqCst), 3);
   assert!(store.get(&key).is_some());
}

#[test]
fn proxy_terminates_scram_and_reuses_pooled_upstream() {
   let (upstream, stats) = FakePg::start_with_auth(Auth::Cleartext);
   let users = AuthUsers::from_pairs([("alice", "secret")]);
   let (port, manager, _store) = start_configured(DbProxyMode::Dual, Some(&upstream), users, 4);

   // The proxy verifies the proof itself, so a bad password never reaches the
   // origin.
   let error = match connect_scram(port, "alice", "wrong") {
      Ok(_) => panic!("bad password accepted"),
      Err(error) => error,
   };
   assert!(error.contains("password authentication failed"), "{error}");
   assert_eq!(stats.connections.load(Ordering::SeqCst), 0);

   let mut first =
      connect_scram_with_app(port, "alice", "secret", Some("first-app")).expect("first login");
   assert_eq!(
      first
         .simple("select id, username from users where id = 1")
         .rows,
      expected_rows()
   );
   assert_eq!(stats.connections.load(Ordering::SeqCst), 1);
   first.send(b'X', &[]);
   drop(first);

   // The upstream session is reset and checked in; the idle gauge tells the
   // test when that completed so the next login deterministically reuses it.
   let deadline = Instant::now() + Duration::from_secs(5);
   while Instant::now() < deadline && manager.metrics().pool_idle.load(Ordering::Relaxed) == 0 {
      thread::sleep(Duration::from_millis(10));
   }
   assert_eq!(manager.metrics().pool_idle.load(Ordering::Relaxed), 1);

   // Another name is another session: the one kept would fall back to the
   // first client's name on `RESET`.
   let mut second =
      connect_scram_with_app(port, "alice", "secret", Some("second's app")).expect("second login");
   let reply = second.simple("select id, username from users where id = 2");
   assert!(reply.error.is_none(), "{:?}", reply.error);
   assert_eq!(reply.rows, expected_rows());
   assert_eq!(stats.connections.load(Ordering::SeqCst), 2);
   assert!(stats.password_ok.load(Ordering::SeqCst));
   second.send(b'X', &[]);
   drop(second);
   let deadline = Instant::now() + Duration::from_secs(5);
   while Instant::now() < deadline && manager.metrics().pool_idle.load(Ordering::Relaxed) < 2 {
      thread::sleep(Duration::from_millis(10));
   }
   assert_eq!(manager.metrics().pool_idle.load(Ordering::Relaxed), 2);

   // The first name's session is reused, reset, with the context its first
   // login probed: nothing to set and no probe round trip.
   let mut third =
      connect_scram_with_app(port, "alice", "secret", Some("first-app")).expect("pooled login");
   let reply = third.simple("select id, username from users where id = 3");
   assert!(reply.error.is_none(), "{:?}", reply.error);
   assert_eq!(reply.rows, expected_rows());
   assert_eq!(
      stats.connections.load(Ordering::SeqCst),
      2,
      "the authenticated upstream session must be reused"
   );
   assert!(stats.last_set.lock().is_empty());
   assert_eq!(stats.context_probes.load(Ordering::SeqCst), 2);
   assert_eq!(
      stats.discards.load(Ordering::SeqCst),
      2,
      "each check-in resets its session"
   );
}

// DISCARD ALL resets a reused session, so one client's SET never leaks into the next client's cache.
#[test]
fn pooled_reuse_after_a_session_change_starts_clean() {
   let (upstream, stats) = FakePg::start_with_auth(Auth::Cleartext);
   let users = AuthUsers::from_pairs([("alice", "secret")]);
   let (port, manager, store) = start_configured(DbProxyMode::Dual, Some(&upstream), users, 4);
   let wait_idle = |count: u64| {
      let deadline = Instant::now() + Duration::from_secs(5);
      while Instant::now() < deadline && manager.metrics().pool_idle.load(Ordering::Relaxed) < count
      {
         thread::sleep(Duration::from_millis(10));
      }
   };

   let mut first = connect_scram(port, "alice", "secret").expect("first login");
   assert!(first.simple("SET search_path = other").error.is_none());
   assert_eq!(
      first
         .simple("select id, username from users where id = 9")
         .rows,
      expected_rows()
   );
   first.send(b'X', &[]);
   drop(first);
   wait_idle(1);

   let mut second = connect_scram(port, "alice", "secret").expect("pooled login");
   assert_eq!(
      second
         .simple("select id, username from users where id = 9")
         .rows,
      expected_rows()
   );
   assert_eq!(stats.connections.load(Ordering::SeqCst), 1, "reused");
   // Different contexts, so the second client could not hit the first one's
   // entry: two upstream executions and two separate cache entries.
   assert_eq!(cached_keys(&store, "users").len(), 2);
}

// Send N simple queries without reading, then read all replies; checks lazy-flush accumulation and correctness.
#[test]
fn pipelined_simple_queries_all_receive_response() {
   let (upstream, _stats) = FakePg::start();
   let (port, manager, _store) = start(&upstream);

   // Pre-warm the cache so no upstream round-trips are needed during the test.
   let sql = "select id, username from users where id = 42";
   let parsed = fyro_dbcache::query::parse_sql(sql);
   manager.store_cached_query(
      "db:",
      &parsed.tables,
      parsed.fingerprint,
      &make_one_row_result_local(),
      60_000,
   );

   let mut client = Client::connect(port);

   const PIPE: usize = 64;
   // Send PIPE queries without reading.
   let mut body = Vec::from(sql.as_bytes());
   body.push(0);
   let mut frame = Vec::new();
   put_message(&mut frame, b'Q', &body);
   let mut batch = Vec::with_capacity(PIPE * frame.len());
   for _ in 0..PIPE {
      batch.extend_from_slice(&frame);
   }
   client.stream.write_all(&batch).unwrap();

   // Now read all PIPE responses — each must end with ReadyForQuery.
   let mut ready_count = 0usize;
   for _ in 0..PIPE {
      let reply = client.read_until_ready();
      assert!(
         reply.error.is_none(),
         "query {ready_count} had error: {:?}",
         reply.error
      );
      ready_count += 1;
   }
   assert_eq!(ready_count, PIPE);
}

// Extended-protocol pipelining: sends PIPE × (Bind+Execute+Sync) as one batch
// after a single Parse, verifies all PIPE responses are received and correct.
#[test]
fn pipelined_extended_protocol_all_receive_response() {
   use fyro_dbcache::protocol::{encode_bind, put_message};

   let (upstream, _stats) = FakePg::start();
   let (port, manager, _store) = start(&upstream);

   let sql = "select id, username from users where id = $1";
   let param = Some(b"42".to_vec());
   let parsed = fyro_dbcache::query::parse_sql(sql);
   let fp = fyro_dbcache::query::compute_fingerprint_with_params(
      &parsed.normalized,
      std::slice::from_ref(&param),
      &[],
   );
   manager.store_cached_query(
      "db:",
      &parsed.tables,
      fp,
      &make_one_row_result_local(),
      60_000,
   );

   let mut client = Client::connect(port);

   client.parse("s1", sql);

   let bind_frame = encode_bind("p1", "s1", &[], std::slice::from_ref(&param), &[]);
   let mut exec_body = b"p1\0".to_vec();
   exec_body.extend_from_slice(&0i32.to_be_bytes());
   let mut exec_frame = Vec::new();
   put_message(&mut exec_frame, b'E', &exec_body);
   let sync_frame = [b'S', 0, 0, 0, 4];

   const PIPE: usize = 32;
   let unit = bind_frame.len() + exec_frame.len() + 5;
   let mut batch = Vec::with_capacity(PIPE * unit);
   for _ in 0..PIPE {
      batch.extend_from_slice(&bind_frame);
      batch.extend_from_slice(&exec_frame);
      batch.extend_from_slice(&sync_frame);
   }
   client.stream.write_all(&batch).unwrap();

   for i in 0..PIPE {
      let reply = client.read_until_ready();
      assert!(
         reply.error.is_none(),
         "iteration {i} had error: {:?}",
         reply.error
      );
   }
}

// 8 concurrent clients each issuing 200 simple queries against the same
// cached entry. Verifies there are no data races in the encoded cache path.
#[test]
fn concurrent_clients_all_get_correct_cached_response() {
   use std::sync::Barrier;
   use std::thread;

   let (upstream, _stats) = FakePg::start();
   let (port, manager, _store) = start(&upstream);

   let sql = "select id, username from users where id = 42";
   let parsed = fyro_dbcache::query::parse_sql(sql);
   manager.store_cached_query(
      "db:",
      &parsed.tables,
      parsed.fingerprint,
      &make_one_row_result_local(),
      60_000,
   );

   const CLIENTS: usize = 8;
   const QUERIES: usize = 200;
   let barrier = Arc::new(Barrier::new(CLIENTS));
   let mut handles = Vec::new();

   for _ in 0..CLIENTS {
      let b = Arc::clone(&barrier);
      handles.push(thread::spawn(move || {
         let mut client = Client::connect(port);
         b.wait();
         let mut errors = 0usize;
         for _ in 0..QUERIES {
            let reply = client.simple(sql);
            if reply.error.is_some() {
               errors += 1;
            }
         }
         errors
      }));
   }

   let total_errors: usize = handles.into_iter().map(|h| h.join().unwrap()).sum();
   assert_eq!(total_errors, 0, "{total_errors} queries returned errors");
}

// SSL request must be rejected with 'N' — the proxy does not support TLS.
#[test]
fn ssl_request_is_rejected_with_n() {
   let (upstream, _stats) = FakePg::start();
   let (port, _manager, _store) = start(&upstream);

   let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
   // SSL request packet: length=8, code=80877103
   stream.write_all(&[0, 0, 0, 8, 4, 210, 22, 47]).unwrap();
   let mut resp = [0u8; 1];
   stream.read_exact(&mut resp).unwrap();
   assert_eq!(resp[0], b'N', "SSL request must be rejected with 'N'");
}

// Terminate message causes the proxy to close cleanly without panicking.
#[test]
fn terminate_message_closes_connection_cleanly() {
   let (upstream, _stats) = FakePg::start();
   let (port, _manager, _store) = start(&upstream);

   let mut client = Client::connect(port);
   client.send(b'X', &[]);
   // The connection should now return EOF from the proxy side.
   client
      .stream
      .set_read_timeout(Some(std::time::Duration::from_secs(2)))
      .unwrap();
   let mut buf = [0u8; 1];
   let result = client.stream.read(&mut buf);
   assert!(
      matches!(result, Ok(0) | Err(_)),
      "expected EOF or error after Terminate, got {result:?}"
   );
}

// 512-query simple batch: checks flush_out_batched coalescing and hot_sql_fp consistency.
#[test]
fn large_batch_simple_queries_all_receive_correct_response() {
   let (port, manager, _store) = start_with(DbProxyMode::Dual, None);

   let sql = "select id, username from users where id = 42";
   let parsed = fyro_dbcache::query::parse_sql(sql);
   manager.store_cached_query(
      "db:",
      &parsed.tables,
      parsed.fingerprint,
      &make_one_row_result_local(),
      60_000,
   );

   let mut client = Client::connect(port);

   const PIPE: usize = 512;
   let mut body = Vec::from(sql.as_bytes());
   body.push(0);
   let mut frame = Vec::new();
   put_message(&mut frame, b'Q', &body);
   let mut batch = Vec::with_capacity(PIPE * frame.len());
   for _ in 0..PIPE {
      batch.extend_from_slice(&frame);
   }
   client.stream.write_all(&batch).unwrap();

   let mut ok = 0usize;
   for i in 0..PIPE {
      let reply = client.read_until_ready();
      assert!(
         reply.error.is_none(),
         "query {i} returned error: {:?}",
         reply.error
      );
      assert_eq!(
         reply.rows.len(),
         1,
         "query {i} expected 1 row, got {}",
         reply.rows.len()
      );
      ok += 1;
   }
   assert_eq!(ok, PIPE);
}

// 512-unit extended batch (Bind+Execute+Sync): checks handle_sync coalesces all ReadyForQuery replies.
#[test]
fn large_batch_extended_protocol_all_receive_correct_response() {
   use fyro_dbcache::protocol::{encode_bind, put_message};

   let (port, manager, _store) = start_with(DbProxyMode::Dual, None);

   let sql = "select id, username from users where id = $1";
   let param = Some(b"42".to_vec());
   let parsed = fyro_dbcache::query::parse_sql(sql);
   let fp = fyro_dbcache::query::compute_fingerprint_with_params(
      &parsed.normalized,
      std::slice::from_ref(&param),
      &[],
   );
   manager.store_cached_query(
      "db:",
      &parsed.tables,
      fp,
      &make_one_row_result_local(),
      60_000,
   );

   let mut client = Client::connect(port);
   // Send Parse without reading ParseComplete — it will be included with
   // the first Sync's flushed response.
   client.parse("s1", sql);

   let bind_frame = encode_bind("p1", "s1", &[], std::slice::from_ref(&param), &[]);
   let mut exec_body = b"p1\0".to_vec();
   exec_body.extend_from_slice(&0i32.to_be_bytes());
   let mut exec_frame = Vec::new();
   put_message(&mut exec_frame, b'E', &exec_body);
   let sync_frame: [u8; 5] = [b'S', 0, 0, 0, 4];

   const PIPE: usize = 512;
   let unit = bind_frame.len() + exec_frame.len() + 5;
   let mut batch = Vec::with_capacity(PIPE * unit);
   for _ in 0..PIPE {
      batch.extend_from_slice(&bind_frame);
      batch.extend_from_slice(&exec_frame);
      batch.extend_from_slice(&sync_frame);
   }
   client.stream.write_all(&batch).unwrap();

   let mut ok = 0usize;
   for i in 0..PIPE {
      let reply = client.read_until_ready();
      assert!(
         reply.error.is_none(),
         "iteration {i} returned error: {:?}",
         reply.error
      );
      assert_eq!(reply.rows.len(), 1, "iteration {i} expected 1 row");
      ok += 1;
   }
   assert_eq!(ok, PIPE);
}

// 1000 repeated identical simple queries: the per-session hot_sql_fp cache
// must keep returning the correct cached result for every repetition.
#[test]
fn hot_sql_parse_cache_1000_repeated_queries_stay_correct() {
   let (port, manager, _store) = start_with(DbProxyMode::Dual, None);

   let sql = "select id, username from users where id = 42";
   let parsed = fyro_dbcache::query::parse_sql(sql);
   manager.store_cached_query(
      "db:",
      &parsed.tables,
      parsed.fingerprint,
      &make_one_row_result_local(),
      60_000,
   );

   let mut client = Client::connect(port);
   for i in 0..1000usize {
      let reply = client.simple(sql);
      assert!(
         reply.error.is_none(),
         "query {i} had error: {:?}",
         reply.error
      );
      assert_eq!(reply.rows.len(), 1, "query {i}: expected 1 row");
      let row = &reply.rows[0];
      assert_eq!(row[0].as_deref(), Some("42"), "query {i}: wrong id");
      assert_eq!(
         row[1].as_deref(),
         Some("testuser"),
         "query {i}: wrong username"
      );
   }
}

// Alternating between two different SQL queries must bypass the hot_sql_fp
// cache for the second query in each pair and return correct results.
#[test]
fn alternating_sql_queries_bypass_hot_cache_correctly() {
   let (port, manager, _store) = start_with(DbProxyMode::Dual, None);

   let sql_a = "select id, username from users where id = 42";
   let sql_b = "select id, username from users where id = 43";
   let parsed_a = fyro_dbcache::query::parse_sql(sql_a);
   let parsed_b = fyro_dbcache::query::parse_sql(sql_b);

   use fyro_dbcache::{ColumnInfo, DbResultSet, DbRow, DbValue};
   let result_a = DbResultSet {
      columns: vec![
         ColumnInfo {
            name: "id".to_string(),
            type_oid: 23,
         },
         ColumnInfo {
            name: "username".to_string(),
            type_oid: 25,
         },
      ],
      rows: vec![DbRow {
         values: vec![DbValue::Int(42), DbValue::Text("alice".to_string())],
      }],
      rows_affected: 1,
   };
   let result_b = DbResultSet {
      columns: vec![
         ColumnInfo {
            name: "id".to_string(),
            type_oid: 23,
         },
         ColumnInfo {
            name: "username".to_string(),
            type_oid: 25,
         },
      ],
      rows: vec![DbRow {
         values: vec![DbValue::Int(43), DbValue::Text("bob".to_string())],
      }],
      rows_affected: 1,
   };

   manager.store_cached_query(
      "db:",
      &parsed_a.tables,
      parsed_a.fingerprint,
      &result_a,
      60_000,
   );
   manager.store_cached_query(
      "db:",
      &parsed_b.tables,
      parsed_b.fingerprint,
      &result_b,
      60_000,
   );

   let mut client = Client::connect(port);
   for i in 0..100usize {
      let ra = client.simple(sql_a);
      assert!(ra.error.is_none(), "round {i} sql_a error: {:?}", ra.error);
      assert_eq!(
         ra.rows[0][1].as_deref(),
         Some("alice"),
         "round {i} sql_a wrong user"
      );

      let rb = client.simple(sql_b);
      assert!(rb.error.is_none(), "round {i} sql_b error: {:?}", rb.error);
      assert_eq!(
         rb.rows[0][1].as_deref(),
         Some("bob"),
         "round {i} sql_b wrong user"
      );
   }
}

// Cache-only proxy with a large extended pipeline must answer entirely from cache and produce no errors.
#[test]
fn cache_only_large_extended_protocol_pipeline() {
   use fyro_db::storage::store::Store;
   use fyro_dbcache::protocol::{encode_bind, put_message};

   let store = Arc::new(Store::new());
   let manager = Arc::new(DbCacheManager::new(store));
   let sql = "select id, username from users where id = $1";
   let param = Some(b"99".to_vec());
   let parsed = fyro_dbcache::query::parse_sql(sql);
   let fp = fyro_dbcache::query::compute_fingerprint_with_params(
      &parsed.normalized,
      std::slice::from_ref(&param),
      &[],
   );
   manager.store_cached_query(
      "db:",
      &parsed.tables,
      fp,
      &make_one_row_result_local(),
      60_000,
   );

   let config = fyro_dbcache::DbCacheConfig {
      enabled: true,
      mode: fyro_dbcache::DbProxyMode::Dual,
      upstream_addr: None,
      default_ttl_ms: 60_000,
      key_prefix: "db:".to_string(),
      flush_on_start: false,
      sync_interval_ms: 0,
      cache_max_keys: 10_000,
      ttl_jitter_pct: 0,
      ..Default::default()
   };
   let port = launch(config, &manager);

   let mut client = Client::connect(port);
   // Don't read ParseComplete — it coalesces with the first Sync response.
   client.parse("s1", sql);

   let bind_frame = encode_bind("p1", "s1", &[], std::slice::from_ref(&param), &[]);
   let mut exec_body = b"p1\0".to_vec();
   exec_body.extend_from_slice(&0i32.to_be_bytes());
   let mut exec_frame = Vec::new();
   put_message(&mut exec_frame, b'E', &exec_body);
   let sync_frame: [u8; 5] = [b'S', 0, 0, 0, 4];

   const PIPE: usize = 256;
   let unit = bind_frame.len() + exec_frame.len() + 5;
   let mut batch = Vec::with_capacity(PIPE * unit);
   for _ in 0..PIPE {
      batch.extend_from_slice(&bind_frame);
      batch.extend_from_slice(&exec_frame);
      batch.extend_from_slice(&sync_frame);
   }
   client.stream.write_all(&batch).unwrap();

   for i in 0..PIPE {
      let reply = client.read_until_ready();
      assert!(
         reply.error.is_none(),
         "iteration {i} cache-only extended error: {:?}",
         reply.error
      );
      assert_eq!(reply.rows.len(), 1, "iteration {i}: expected 1 row");
   }
}

// Cold first query then cached repeats must stay correct without panicking or returning stale data.
#[test]
fn cache_miss_then_hit_sequence_is_consistent() {
   let (upstream, _stats) = FakePg::start();
   let (port, _manager, _store) = start(&upstream);

   let mut client = Client::connect(port);
   let sql = "select id, username from users where id = 2";

   // First query: upstream miss, result forwarded from fake upstream.
   let r1 = client.simple(sql);
   assert!(r1.error.is_none(), "first query error: {:?}", r1.error);
   assert_eq!(r1.rows, expected_rows());

   // Subsequent queries: should hit cache now that it's populated.
   for i in 1..10usize {
      let r = client.simple(sql);
      assert!(
         r.error.is_none(),
         "query {i} error after cache fill: {:?}",
         r.error
      );
      assert_eq!(r.rows, expected_rows(), "query {i} returned different rows");
   }
}

// Cold batch then cached batch must keep correct replies across the cache-cold to cache-hot transition.
#[test]
fn pipeline_transitions_from_miss_to_hit_correctly() {
   let (upstream, _stats) = FakePg::start();
   let (port, _manager, _store) = start(&upstream);

   let mut client = Client::connect(port);
   let sql = "select id, username from users where id = 2";

   let warm = client.simple(sql);
   assert!(warm.error.is_none());

   let mut body = Vec::from(sql.as_bytes());
   body.push(0);
   let mut frame = Vec::new();
   put_message(&mut frame, b'Q', &body);
   let mut batch = Vec::with_capacity(64 * frame.len());
   for _ in 0..64 {
      batch.extend_from_slice(&frame);
   }
   client.stream.write_all(&batch).unwrap();

   for i in 0..64usize {
      let reply = client.read_until_ready();
      assert!(
         reply.error.is_none(),
         "batch query {i} error: {:?}",
         reply.error
      );
      assert_eq!(reply.rows, expected_rows(), "batch query {i} wrong rows");
   }
}

// 16 clients x 128 extended queries on one cache entry stress the sharded cache and per-session sync coalescing.
#[test]
fn concurrent_extended_protocol_clients_get_correct_responses() {
   use fyro_dbcache::protocol::{encode_bind, put_message};
   use std::sync::Barrier;
   use std::thread;

   let (port, manager, _store) = start_with(DbProxyMode::Dual, None);

   let sql = "select id, username from users where id = $1";
   let param = Some(b"42".to_vec());
   let parsed = fyro_dbcache::query::parse_sql(sql);
   let fp = fyro_dbcache::query::compute_fingerprint_with_params(
      &parsed.normalized,
      std::slice::from_ref(&param),
      &[],
   );
   manager.store_cached_query(
      "db:",
      &parsed.tables,
      fp,
      &make_one_row_result_local(),
      60_000,
   );

   const CLIENTS: usize = 16;
   const QUERIES: usize = 128;
   let barrier = Arc::new(Barrier::new(CLIENTS));

   let handles: Vec<_> = (0..CLIENTS)
      .map(|_| {
         let b = Arc::clone(&barrier);
         let bind_frame = encode_bind("p1", "s1", &[], std::slice::from_ref(&param), &[]);
         thread::spawn(move || {
            let mut client = Client::connect(port);
            // ParseComplete coalesces with first Sync; no read needed here.
            client.parse("s1", sql);

            let mut exec_body = b"p1\0".to_vec();
            exec_body.extend_from_slice(&0i32.to_be_bytes());
            let mut exec_frame = Vec::new();
            put_message(&mut exec_frame, b'E', &exec_body);
            let sync_frame: [u8; 5] = [b'S', 0, 0, 0, 4];

            let unit = bind_frame.len() + exec_frame.len() + 5;
            let mut batch = Vec::with_capacity(QUERIES * unit);
            for _ in 0..QUERIES {
               batch.extend_from_slice(&bind_frame);
               batch.extend_from_slice(&exec_frame);
               batch.extend_from_slice(&sync_frame);
            }

            b.wait();
            client.stream.write_all(&batch).unwrap();

            let mut errors = 0usize;
            for _ in 0..QUERIES {
               if client.read_until_ready().error.is_some() {
                  errors += 1;
               }
            }
            errors
         })
      })
      .collect();

   let total_errors: usize = handles.into_iter().map(|h| h.join().unwrap()).sum();
   assert_eq!(
      total_errors, 0,
      "{total_errors} extended-protocol queries returned errors"
   );
}

fn make_one_row_result_local() -> fyro_dbcache::DbResultSet {
   use fyro_dbcache::{ColumnInfo, DbResultSet, DbRow, DbValue};
   DbResultSet {
      columns: vec![
         ColumnInfo {
            name: "id".to_string(),
            type_oid: 23,
         },
         ColumnInfo {
            name: "username".to_string(),
            type_oid: 25,
         },
      ],
      rows: vec![DbRow {
         values: vec![DbValue::Int(42), DbValue::Text("testuser".to_string())],
      }],
      rows_affected: 1,
   }
}

// Shortcuts used to check only TTL and served writes after invalidation; runs against both listeners.
#[test]
fn invalidated_results_are_not_served_from_connection_shortcuts() {
   let store = Arc::new(Store::new());
   let manager = Arc::new(DbCacheManager::new(store));
   let simple_sql = "select id, username from users where id = 42";
   let simple = fyro_dbcache::query::parse_sql(simple_sql);
   let prepared_sql = "select id, username from users where id = 7";
   let prepared = fyro_dbcache::query::parse_sql(prepared_sql);
   let fill = |manager: &DbCacheManager| {
      for parsed in [&simple, &prepared] {
         manager.store_cached_query(
            "db:",
            &parsed.tables,
            parsed.fingerprint,
            &make_one_row_result_local(),
            60_000,
         );
      }
   };
   fill(&manager);
   let port = launch(
      DbCacheConfig {
         enabled: true,
         mode: DbProxyMode::CacheOnly,
         flush_on_start: false,
         ..DbCacheConfig::default()
      },
      &manager,
   );
   let mut client = Client::connect(port);

   // Warm every shortcut: repeated simple queries and a re-bound portal.
   for _ in 0..3 {
      assert_eq!(client.simple(simple_sql).rows.len(), 1);
   }
   client.parse("s1", prepared_sql);
   for _ in 0..3 {
      client.bind("p1", "s1", &[]);
      client.describe_portal("p1");
      client.execute("p1", 0);
      client.sync();
      let reply = client.read_until_ready();
      assert!(reply.error.is_none(), "{:?}", reply.error);
      assert_eq!(reply.rows.len(), 1);
      assert!(
         reply.row_tags.contains(&b'T'),
         "Describe must return the cached columns"
      );
   }

   manager.invalidate_tables(&["users".to_string()]);
   let reply = client.simple(simple_sql);
   assert!(
      reply.rows.is_empty(),
      "simple query served an invalidated result"
   );
   assert!(reply.error.is_some());
   client.bind("p1", "s1", &[]);
   client.execute("p1", 0);
   client.sync();
   let reply = client.read_until_ready();
   assert!(reply.rows.is_empty(), "portal served an invalidated result");
   assert!(reply.error.is_some());

   // Refilled entries are served again.
   fill(&manager);
   assert_eq!(client.simple(simple_sql).rows.len(), 1);
}

/// Starts `config` on the threaded listener and again on the mio one, which
/// answers logins without an upstream on its own path.
fn on_both_listeners(config: &DbCacheConfig, check: impl Fn(u16)) {
   on_each_listener(config, |port, _| check(port));
}

/// `on_both_listeners`, handing each check its listener's own cache manager.
fn on_each_listener(config: &DbCacheConfig, check: impl Fn(u16, &DbCacheManager)) {
   for mio in [false, true] {
      let manager = Arc::new(DbCacheManager::new(Arc::new(Store::new())));
      let port = start_one(config, mio, Arc::clone(&manager)).expect("start proxy");
      check(port, &manager);
   }
}

fn login_error(port: u16, user: &str, password: &str) -> String {
   match connect_scram(port, user, password) {
      Ok(_) => panic!("{user:?} was let in"),
      Err(error) => error,
   }
}

fn refusal(user: &str) -> String {
   format!("password authentication failed for user \"{user}\"")
}

// The fake origin accepts any role that knows "secret", as `trust` in
// `pg_hba.conf` accepts any role at all.
#[test]
fn unknown_users_are_refused_before_the_upstream_is_contacted() {
   for trust_auth in [false, true] {
      let (addr, stats) = FakePg::start();
      let config = DbCacheConfig {
         upstream_addr: Some(format!("postgres://alice:secret@{addr}/test")),
         auth_users: AuthUsers::from_pairs([("bob", "secret")]),
         trust_auth,
         ..DbCacheConfig::default()
      };
      on_both_listeners(&config, |port| {
         let before = stats.connections.load(Ordering::SeqCst);
         for user in ["mallory", "Alice", "alice ", ""] {
            assert_eq!(login_error(port, user, "secret"), refusal(user));
         }
         // PostgreSQL reads `user` only, so a second spelling must not be what
         // the proxy judges.
         assert_eq!(
            login_error(port, "mallory\0User\0alice", "secret"),
            refusal("mallory")
         );
         if !trust_auth {
            // A wrong password for a real name reads the same.
            assert_eq!(login_error(port, "alice", "wrong"), refusal("alice"));
            assert_eq!(login_error(port, "mallory", "wrong"), refusal("mallory"));
         }
         assert_eq!(stats.connections.load(Ordering::SeqCst), before);
         for user in ["alice", "bob"] {
            connect_scram(port, user, "secret").expect("a configured user");
         }
      });
   }
}

#[test]
fn a_password_without_a_user_admits_only_the_postgres_role() {
   let (addr, stats) = FakePg::start();
   let config = DbCacheConfig {
      upstream_addr: Some(format!("postgres://:secret@{addr}/test")),
      ..DbCacheConfig::default()
   };
   on_both_listeners(&config, |port| {
      let before = stats.connections.load(Ordering::SeqCst);
      assert_eq!(login_error(port, "mallory", "secret"), refusal("mallory"));
      assert_eq!(stats.connections.load(Ordering::SeqCst), before);
      connect_scram(port, "postgres", "secret").expect("the default role");
   });
}

#[test]
fn cache_only_mode_refuses_unknown_users_once_one_is_configured() {
   let open = DbCacheConfig {
      mode: DbProxyMode::CacheOnly,
      ..DbCacheConfig::default()
   };
   on_both_listeners(&open, |port| {
      connect_scram(port, "anyone", "").expect("no configured user, no check");
   });
   let configured = DbCacheConfig {
      auth_users: AuthUsers::from_pairs([("alice", "secret")]),
      ..open
   };
   on_both_listeners(&configured, |port| {
      assert_eq!(login_error(port, "mallory", ""), refusal("mallory"));
      connect_scram(port, "alice", "").expect("a configured user");
   });
}

#[test]
fn the_upstream_password_is_in_no_printable_form_of_the_config() {
   // Encoded as it should be, and with the characters people forget to encode.
   for password in [
      "hunter2%21",
      "hunt/er2",
      "hunt?er2",
      "hunt#er2",
      "hu/nt?er2",
      "hunt@er2/secret",
      "hunt@er2?secret",
      "hunt@er2/sec?ret",
   ] {
      let url = format!("postgres://app:{password}@db.internal:5432/shop");
      let config = DbCacheConfig::from_lookup(|name| {
         (name == "FYRODB_PROXY_UPSTREAM_URL").then(|| url.clone())
      });
      let target = fyro_dbcache::UpstreamTarget::parse(&url);
      for printed in [
         config.client_url(),
         format!("{config:?}"),
         format!("{target:?}"),
      ] {
         for piece in ["hunt", "er2", "sec"] {
            assert!(!printed.contains(piece), "{password}: {printed}");
         }
      }
   }
   // A `://` that does not follow one of the two schemes the parser knows is
   // part of the URL, whatever it looks like.
   for url in [
      "app:hunt://er2@db.internal/shop",
      "Postgres://app:hunt@db.internal/shop",
      "postgresql+psycopg2://app:hunt@db.internal/shop",
      "jdbc:postgresql://app:hunt@db.internal/shop",
   ] {
      let config = DbCacheConfig::from_lookup(|name| {
         (name == "FYRODB_PROXY_UPSTREAM_URL").then(|| url.to_string())
      });
      let target = fyro_dbcache::UpstreamTarget::parse(url);
      for printed in [
         config.client_url(),
         format!("{config:?}"),
         format!("{target:?}"),
      ] {
         for piece in ["hunt", "er2"] {
            assert!(!printed.contains(piece), "{url}: {printed}");
         }
      }
   }
   // Cut so, without a port or a database in the URL, it reads as a valid one: PostgreSQL's own library takes `er2` for
   // the host. Nothing of it may be printed all the same.
   let url = "postgres://app:hunt@er2/secret@db.internal".to_string();
   let config =
      DbCacheConfig::from_lookup(|name| (name == "FYRODB_PROXY_UPSTREAM_URL").then(|| url.clone()));
   let target = fyro_dbcache::UpstreamTarget::parse(&url);
   for printed in [
      config.client_url(),
      format!("{config:?}"),
      format!("{target:?}"),
   ] {
      for piece in ["hunt", "er2", "secret"] {
         assert!(!printed.contains(piece), "{printed}");
      }
   }
   let config = DbCacheConfig::from_lookup(|name| {
      (name == "FYRODB_PROXY_UPSTREAM_URL").then(|| "postgres://app:pw@db/shop".to_string())
   });
   assert_eq!(
      config.client_url(),
      "postgres://app@127.0.0.1:5433/shop?sslmode=disable"
   );
   let config = DbCacheConfig::from_lookup(|name| {
      (name == "FYRODB_PROXY_UPSTREAM_URL").then(|| "postgres://:pw@db/shop".to_string())
   });
   assert_eq!(
      config.client_url(),
      "postgres://postgres@127.0.0.1:5433/shop?sslmode=disable"
   );
}

#[test]
fn a_database_name_holding_an_at_sign_is_kept() {
   for url in [
      "postgres://alice:secret@db:5432/sales@east",
      "postgres://alice:secret@db/sales@east?sslmode=disable",
      "postgres://db:5432/sales@east",
      "postgres://[::1]:5432/sales@east",
      "postgres://db/sales%40east?application_name=me@host",
   ] {
      let target = fyro_dbcache::UpstreamTarget::parse(url);
      assert_eq!(target.database.as_deref(), Some("sales@east"), "{url}");
   }
   // libpq reads everything from the `/` to the `?` as the name.
   for (url, database) in [
      (
         "postgres://alice:secret@db:5432/sales@east:2026",
         "sales@east:2026",
      ),
      (
         "postgres://alice:secret@db/sales@east/2026",
         "sales@east/2026",
      ),
      ("postgres://db/shop?application_name=me@host:123", "shop"),
   ] {
      let target = fyro_dbcache::UpstreamTarget::parse(url);
      assert_eq!(target.database.as_deref(), Some(database), "{url}");
   }
}

/// What each listener says when asked to start with `config`.
fn start_errors(config: &DbCacheConfig) -> [Option<String>; 2] {
   let config = |port| DbCacheConfig {
      listen_addr: format!("127.0.0.1:{port}"),
      sync_interval_ms: 0,
      bus_path: None,
      proxy_workers: 1,
      ..config.clone()
   };
   let manager = || Arc::new(DbCacheManager::new(Arc::new(Store::new())));
   [
      start_proxy_listener(config(free_port()), manager())
         .err()
         .map(|error| error.to_string()),
      fyro_dbcache::start_proxy_listener_mio(config(free_port()), manager())
         .err()
         .map(|error| error.to_string()),
   ]
}

#[test]
fn a_second_proxy_cannot_share_the_port() {
   use fyro_dbcache::proxy::{start_proxy_listener_mio_with_addr, start_proxy_listener_with_addr};
   let config = |port: u16| DbCacheConfig {
      listen_addr: format!("127.0.0.1:{port}"),
      sync_interval_ms: 0,
      bus_path: None,
      proxy_workers: 2,
      ..DbCacheConfig::default()
   };
   let manager = || Arc::new(DbCacheManager::new(Arc::new(Store::new())));
   let threaded = |port| start_proxy_listener_with_addr(config(port), manager()).map(|(a, _)| a);
   let mio = |port| start_proxy_listener_mio_with_addr(config(port), manager()).map(|(a, _)| a);
   for first in [threaded(0), mio(0)] {
      let port = first.expect("its own workers can share it").port();
      for second in [threaded(port), mio(port)] {
         assert_eq!(second.unwrap_err().kind(), std::io::ErrorKind::AddrInUse);
      }
   }
}

#[test]
fn an_ambiguous_url_with_a_port_that_is_no_number_stops_the_proxy() {
   let configured = |url: &str| DbCacheConfig {
      upstream_addr: Some(url.to_string()),
      ..DbCacheConfig::default()
   };
   for url in [
      "postgres://app:hunt/er2@db/shop",
      "postgres://app:hunt?er2@db:5432/shop",
      "app:hunt://er2@db.internal/shop",
   ] {
      for error in start_errors(&configured(url)) {
         let error = error.expect(url);
         assert!(error.contains("percent-encode"), "{error}");
         assert!(!error.contains("hunt") && !error.contains("er2"), "{error}");
      }
   }
   for url in [
      "postgres://app:pw@db:5432/sales@east:2026",
      "postgres://h1:5432,h2:5433/sales%40east",
      "postgres://[::1]:5432/sales%40east",
   ] {
      assert_eq!(start_errors(&configured(url)), [None, None], "{url}");
   }
}

/// The listen address and nothing else in the way of starting one listener.
fn start_one(config: &DbCacheConfig, mio: bool, manager: Arc<DbCacheManager>) -> io::Result<u16> {
   let config = DbCacheConfig {
      enabled: true,
      listen_addr: "127.0.0.1:0".into(),
      sync_interval_ms: 0,
      bus_path: None,
      proxy_workers: 1,
      ..config.clone()
   };
   let addr = if mio {
      fyro_dbcache::proxy::start_proxy_listener_mio_with_addr(config, manager)?.0
   } else {
      fyro_dbcache::proxy::start_proxy_listener_with_addr(config, manager)?.0
   };
   Ok(addr.port())
}

/// Each upstream URL, and who it lets in if the proxy starts with it at all.
/// `zq7` marks the text no refusal may quote.
#[test]
fn a_url_is_served_only_when_it_can_be_read_for_certain() {
   const NAMES: [&str; 4] = ["app", "postgres", "jdbc", "mallory"];
   let refused = [
      "Postgres://app:zq7@postgres:5432/zq7db",
      "POSTGRESQL://app:zq7@zq7host/zq7db",
      "postgres:/app:zq7@zq7host/zq7db",
      "postgres//app:zq7@zq7host/zq7db",
      "postgres/app:zq7@zq7host/zq7db",
      "postgres;//app:zq7@zq7host/zq7db",
      "postgres:///app:zq7@zq7host/zq7db",
      "postgres:////app:zq7@zq7host/zq7db",
      "://app:zq7@zq7host/zq7db",
      "//app:zq7@zq7host/zq7db",
      "jdbc:postgresql://app:zq7@zq7host/zq7db",
      "postgresql+psycopg2://app:zq7@zq7host/zq7db",
      "tcp://zq7host:5432",
      "postgres://postgres://app:zq7@zq7host/zq7db",
      "\"postgres://app:zq7@zq7host/zq7db\"",
      "DATABASE_URL=postgres://app:zq7@zq7host/zq7db",
      "host=zq7host port=5432 user=app password=zq7",
      "app:zq7://zq7@zq7host/zq7db",
      "postgres://zq7host:/zq7db",
      "postgres://zq7host:zq7/zq7db",
      "postgres://zq7host:0/zq7db",
      "postgres://zq7host:65536/zq7db",
      "postgres://zq7host:+5432/zq7db",
      "postgres://app:zq7/x@zq7host/zq7db",
      "postgres://app:zq7?x@zq7host/zq7db",
      "postgres://@zq7host/zq7db",
      "postgres://app:zq7@zq7 host/zq7db",
      "postgres://app:zq7@[::1/zq7db",
      "postgres://app:zq7@[zq7host]/zq7db",
      "postgres://zq7host,other/zq7db",
      "postgres://zq7host:6000,other:6000/zq7db",
      "postgres://app:zq%7@zq7host/zq7db",
      "postgres://zq7host/zq7db?user=app&password=zq7",
      "postgres:///zq7db?host=zq7host",
      "postgres://zq7host/zq7db?zq7@other",
      "postgres//zq7host/zq7db",
      "//zq7host/zq7db",
      // No user or password, and an '@' after the host: the end of a password
      // that was cut, or a name that has to say %40.
      "postgres://app:12/zq7@zq7host/zq7db",
      "app/zq7@zq7host",
      "app:12/zq7@zq7host/zq7db",
      "postgres://zq7host:5432?x=zq7@zq7host/zq7db",
      "postgres://app:12?zq7=1@zq7host/zq7db",
      "zq7host?x=zq7@zq7host/zq7db",
      "postgres://zq7host/zq7db@zq7",
      "zq7host/zq7db@zq7",
      "postgres://zq7host/zq7db?application_name=zq7@zq7host",
      "postgres://h1:5432,h2:5433/zq7db@zq7",
      "   ",
      "",
   ];
   let any: &[&str] = &NAMES;
   let served: &[(&str, &[&str])] = &[
      ("postgres://app:secret@db:5432/shop", &["app"]),
      ("postgresql://app@db/shop", &["app"]),
      ("app:secret@db:5432/shop", &["app"]),
      ("app@db", &["app"]),
      ("postgres://:secret@db/shop", &["postgres"]),
      ("postgres://app:p@ss@db/shop", &["app"]),
      ("postgres://app:100%@db/shop", &["app"]),
      ("postgres://app:a%2F%3F%40b@db/a/b", &["app"]),
      ("postgres://app:secret@[::1]:5432/sales@east:2026", &["app"]),
      ("postgres:secret@db/shop", &["postgres"]),
      ("postgres://db/shop", any),
      ("postgresql://db:5432", any),
      ("db:5432", any),
      ("db", any),
      ("postgres://", any),
      ("postgres:///shop", any),
      ("postgres://:5432/shop", any),
      ("127.0.0.1:5432/shop", any),
      ("[::1]:5432", any),
      ("postgres://[fe80::1%25eth0]:5432/shop", any),
      (
         "my_db.internal:6543/shop?sslmode=require&application_name=me%40host",
         any,
      ),
      ("postgres://db:5432/sales%40east", any),
      ("postgres://db/sales%40east:2026/q1", any),
      ("postgres:5432/sales%40east", any),
      ("postgres/sales%40east", any),
      ("postgres:///sales%40east", any),
      ("postgres://h1:5432,h2:5433/sales%40east", any),
      ("postgres://db//sales", any),
      ("postgres://127.0.0.1:5432//sales", any),
      ("[127.0.0.1]:5432", any),
      ("postgres://app:secret@[127.0.0.1]:5432/shop", &["app"]),
      ("postgres://db/shop?application_name", any),
      ("postgres://app:secret@db/sales@east", &["app"]),
      ("postgres://:secret@db/sales@east", &["postgres"]),
      // Valid `user:password`, though they may have been meant as schemes.
      ("postgres:app@db", &["postgres"]),
      ("postgres:app:secret@db/shop", &["postgres"]),
      ("postgres:pa:ss@127.0.0.1:5432/shop", &["postgres"]),
      ("postgresql:pa:ss@db/shop", &[]),
      ("jdbc:pa:ss@db/shop", &["jdbc"]),
      ("jdbc:postgresql:app:secret@db/shop", &["jdbc"]),
      // With a user named, what follows the server is only database and settings.
      ("postgres://app:secret@db//sales", &["app"]),
      ("app:secret@db//sales", &["app"]),
      (
         "postgres://app@db/shop?port=6000&user=mallory&x@y",
         &["app"],
      ),
   ];
   let mut wrong = Vec::new();
   for url in refused {
      for (mode, mio) in [false, true]
         .into_iter()
         .flat_map(|mio| [(DbProxyMode::Dual, mio), (DbProxyMode::CacheOnly, mio)])
      {
         let config = DbCacheConfig {
            mode,
            upstream_addr: Some(url.to_string()),
            ..DbCacheConfig::default()
         };
         match start_one(
            &config,
            mio,
            Arc::new(DbCacheManager::new(Arc::new(Store::new()))),
         ) {
            Ok(_) => wrong.push(format!("{url:?} started ({mode:?}, mio={mio})")),
            Err(error) => {
               let error = error.to_string();
               if !error.contains("upstream URL") || error.contains("zq7") {
                  wrong.push(format!("{url:?} said {error:?}"));
               }
            }
         }
      }
   }
   for &(url, admitted) in served {
      let config = DbCacheConfig {
         mode: DbProxyMode::CacheOnly,
         upstream_addr: Some(url.to_string()),
         ..DbCacheConfig::default()
      };
      for mio in [false, true] {
         match start_one(
            &config,
            mio,
            Arc::new(DbCacheManager::new(Arc::new(Store::new()))),
         ) {
            Ok(port) => {
               let let_in: Vec<&str> = NAMES
                  .into_iter()
                  .filter(|name| connect_scram(port, name, "").is_ok())
                  .collect();
               if let_in != admitted {
                  wrong.push(format!("{url:?} let in {let_in:?} (mio={mio})"));
               }
            }
            Err(error) => wrong.push(format!("{url:?} did not start: {error}")),
         }
      }
   }
   assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// The same through to the origin, with URLs a mistake leaves without
/// credentials and ones that work.
#[test]
fn only_a_certain_url_carries_a_login_to_the_origin() {
   let (addr, stats) = FakePg::start();
   let port = addr.rsplit_once(':').unwrap().1;
   let at = |url: &str| DbCacheConfig {
      upstream_addr: Some(url.replace("ADDR", &addr).replace("PORT", port)),
      ..DbCacheConfig::default()
   };
   let mut wrong = Vec::new();
   for url in [
      "ADDR//app:secret@db/shop",
      "postgres://ADDR//app:secret@db/shop",
      "postgres://@ADDR/test",
      "postgres://ADDR/shop?user=app&password=secret",
      "ADDR?app:secret@db",
      "postgres://ADDR?x=secret@db.internal/shop",
      "ADDR?x=secret@db/shop",
      "ADDR/secret@db",
      "postgres://ADDR/er2@db/shop",
   ] {
      for mio in [false, true] {
         let Ok(port) = start_one(
            &at(url),
            mio,
            Arc::new(DbCacheManager::new(Arc::new(Store::new()))),
         ) else {
            continue;
         };
         if connect_scram(port, "mallory", "secret").is_ok() {
            wrong.push(format!("{url} let mallory through (mio={mio})"));
         }
      }
   }
   assert!(wrong.is_empty(), "{}", wrong.join("\n"));
   assert_eq!(stats.connections.load(Ordering::SeqCst), 0);

   for (url, others) in [
      ("postgres://app:secret@ADDR/test", false),
      ("postgresql://app:secret@ADDR/sales@east:2026", false),
      ("app:secret@ADDR/test", false),
      ("postgres://app:secret@[::ffff:127.0.0.1]:PORT/test", false),
      ("postgres://ADDR/test", true),
      ("ADDR", true),
      ("postgres://[127.0.0.1]:PORT//sales", true),
   ] {
      on_both_listeners(&at(url), |port| {
         connect_scram(port, "app", "secret").expect(url);
         let other = connect_scram(port, "mallory", "secret");
         assert_eq!(other.is_ok(), others, "{url}");
      });
   }
}

#[test]
fn an_at_sign_with_no_user_or_password_has_to_be_written_as_40() {
   for url in [
      "postgres://app:12/er2@db/shop",
      "app/secret@db",
      "postgres://db:5432?x=secret@db.internal/shop",
   ] {
      let config = DbCacheConfig {
         upstream_addr: Some(url.to_string()),
         ..DbCacheConfig::default()
      };
      for mode in [DbProxyMode::Dual, DbProxyMode::CacheOnly] {
         let config = DbCacheConfig {
            mode,
            ..config.clone()
         };
         for error in start_errors(&config) {
            let error = error.expect(url);
            assert!(error.contains("%40"), "{error}");
            assert!(
               !["er2", "secret", "shop", "internal"]
                  .iter()
                  .any(|piece| error.contains(piece)),
               "{error}"
            );
         }
      }
   }
   // Written so, the same database is opened.
   for url in ["postgres://ADDR/sales%40east", "ADDR/sales%40east"] {
      let (addr, stats) = FakePg::start();
      let config = DbCacheConfig {
         upstream_addr: Some(url.replace("ADDR", &addr)),
         ..DbCacheConfig::default()
      };
      on_both_listeners(&config, |port| {
         let params = [("user", "app"), ("database", "app")];
         let mut client = connect_startup(port, "secret", &params).expect(url);
         let sql = "select id, username from users where id = 1";
         assert_eq!(client.simple(sql).rows, expected_rows(), "{url}");
      });
      assert_eq!(*stats.databases.lock(), ["sales@east", "sales@east"]);
   }
}

/// `--db-upstream` takes the place of the URL in the environment, and of the one
/// before it, user and all. The users variables stay.
#[test]
fn a_replaced_upstream_url_takes_its_user_with_it() {
   let (addr, _stats) = FakePg::start();
   let dir = std::env::temp_dir().join(format!("fyrodb-flag-{}", std::process::id()));
   std::fs::create_dir_all(&dir).unwrap();
   let port = free_port();
   let mut server = server_command(&dir, port)
      .env(
         "FYRODB_PROXY_UPSTREAM_URL",
         format!("postgres://postgres:secret@{addr}/test"),
      )
      .env("FYRODB_PROXY_USERS", "bob:secret")
      .args([
         "--db-upstream",
         &format!("postgres://first:secret@{addr}/test"),
      ])
      .args([
         "--db-upstream",
         &format!("postgres://app:secret@{addr}/test"),
      ])
      .stdout(std::process::Stdio::null())
      .stderr(std::process::Stdio::null())
      .spawn()
      .expect("start the server");
   let deadline = Instant::now() + Duration::from_secs(10);
   while TcpStream::connect(("127.0.0.1", port)).is_err() && Instant::now() < deadline {
      thread::sleep(Duration::from_millis(20));
   }
   let let_in: Vec<&str> = ["app", "bob", "first", "postgres"]
      .into_iter()
      .filter(|name| connect_scram(port, name, "secret").is_ok())
      .collect();
   let _ = server.kill();
   let _ = server.wait();
   let _ = std::fs::remove_dir_all(&dir);
   assert_eq!(let_in, ["app", "bob"]);
}

/// Setups that worked before any of these checks, through to the origin.
#[test]
fn a_role_named_like_a_scheme_and_a_database_starting_with_a_slash_log_in() {
   for (url, user, password, database, opened) in [
      (
         "postgres:pa:ss@ADDR/shop",
         "postgres",
         "pa:ss",
         "shop",
         "shop",
      ),
      (
         "postgresql:pa:ss@ADDR/shop",
         "postgresql",
         "pa:ss",
         "shop",
         "shop",
      ),
      ("jdbc:pa:ss@ADDR/shop", "jdbc", "pa:ss", "shop", "shop"),
      // Asking for the database named like the user gets the URL's.
      (
         "postgres://alice:secret@ADDR//sales?sslmode=disable",
         "alice",
         "secret",
         "alice",
         "/sales",
      ),
      (
         "alice:secret@ADDR//sales",
         "alice",
         "secret",
         "alice",
         "/sales",
      ),
   ] {
      let (addr, stats) = FakePg::start_with_auth(Auth::Password(password));
      let config = DbCacheConfig {
         upstream_addr: Some(url.replace("ADDR", &addr)),
         ..DbCacheConfig::default()
      };
      on_both_listeners(&config, |port| {
         let params = [("user", user), ("database", database)];
         let mut client = connect_startup(port, password, &params).expect(url);
         let sql = "select id, username from users where id = 1";
         assert_eq!(client.simple(sql).rows, expected_rows(), "{url}");
         assert!(login_error(port, "mallory", password).contains("mallory"));
      });
      assert_eq!(*stats.databases.lock(), [opened, opened], "{url}");
   }
}

#[test]
fn a_role_name_postgres_would_cut_stops_the_proxy_from_starting() {
   let kept = "r".repeat(63);
   let cut = "r".repeat(64);
   let listed = |name: &str| {
      users_config(
         "127.0.0.1:1",
         "FYRODB_PROXY_USERS",
         &format!("{name}:secret"),
      )
   };
   let in_url = DbCacheConfig {
      upstream_addr: Some(format!("postgres://{cut}:secret@127.0.0.1:1/test")),
      ..DbCacheConfig::default()
   };
   for config in [listed(&cut), in_url] {
      for error in start_errors(&config) {
         let error = error.expect("started with a name PostgreSQL would cut");
         assert!(error.contains("63 bytes"), "{error}");
      }
   }
   assert_eq!(start_errors(&listed(&kept)), [None, None]);
}

#[test]
fn an_empty_users_variable_lets_nobody_in() {
   let (addr, stats) = FakePg::start();
   for name in ["FYRODB_PROXY_USERS", "FYRODB_DB_AUTH_USERS"] {
      for mode in [DbProxyMode::Dual, DbProxyMode::CacheOnly] {
         let config = DbCacheConfig {
            mode,
            ..users_config(&addr, name, "")
         };
         on_both_listeners(&config, |port| {
            assert_eq!(login_error(port, "postgres", "secret"), refusal("postgres"));
         });
      }
   }
   assert_eq!(stats.connections.load(Ordering::SeqCst), 0);
}

/// The variables of a proxy in front of `addr`, with `vars` set.
fn config_with(addr: &str, vars: &[(&str, &str)]) -> DbCacheConfig {
   DbCacheConfig::from_lookup(|wanted| match wanted {
      "FYRODB_PROXY_UPSTREAM_URL" => Some(format!("postgres://{addr}/test")),
      wanted => vars
         .iter()
         .find(|(name, _)| *name == wanted)
         .map(|(_, value)| value.to_string()),
   })
}

#[test]
fn a_variable_set_to_nothing_does_not_hand_over_to_its_legacy_name() {
   let (addr, stats) = FakePg::start();
   let config = config_with(
      &addr,
      &[
         ("FYRODB_PROXY_USERS", ""),
         ("FYRODB_DB_AUTH_USERS", "postgres:secret"),
      ],
   );
   on_both_listeners(&config, |port| {
      assert_eq!(login_error(port, "postgres", "secret"), refusal("postgres"));
   });
   assert_eq!(stats.connections.load(Ordering::SeqCst), 0);

   let file = std::env::temp_dir().join(format!("fyrodb-legacy-{}", std::process::id()));
   std::fs::write(&file, "postgres:secret\n").unwrap();
   let config = config_with(
      &addr,
      &[
         ("FYRODB_PROXY_USERS_FILE", ""),
         ("FYRODB_DB_AUTH_FILE", file.to_str().unwrap()),
      ],
   );
   let errors = start_errors(&config);
   std::fs::remove_file(&file).unwrap();
   for error in errors {
      let error = error.expect("started from the legacy file");
      assert!(error.contains("set to nothing"), "{error}");
   }

   let config = config_with(
      &addr,
      &[("FYRODB_PROXY_TRUST_AUTH", ""), ("FYRODB_DB_TRUST", "true")],
   );
   assert!(!config.trust_auth, "the password check stays on");
}

#[test]
fn a_nul_in_the_upstream_url_stops_the_proxy() {
   for url in [
      "postgres://alice:secret@db/tenant%00user%00postgres",
      "postgres://alice%00x:secret@db/tenant",
      "postgres://alice:se%00cret@db/tenant",
   ] {
      let config = DbCacheConfig {
         upstream_addr: Some(url.to_string()),
         ..DbCacheConfig::default()
      };
      for error in start_errors(&config) {
         let error = error.expect("started with a NUL in a protocol string");
         assert!(error.contains("%00"), "{error}");
         assert!(!error.contains("secret"), "{error}");
      }
   }
}

/// A client's driver reads the SQLSTATE field, not the message.
#[test]
fn the_origins_sqlstate_reaches_a_client_the_proxy_authenticated() {
   let addr = quoting_pg();
   for database in ["shop", "sales@east"] {
      let config = DbCacheConfig {
         upstream_addr: Some(format!("postgres://app:hunt@{addr}/{database}")),
         ..DbCacheConfig::default()
      };
      on_both_listeners(&config, |port| {
         let params = [("user", "app"), ("database", "app")];
         let Err(failure) = try_startup(port, "hunt", &params) else {
            panic!("let in");
         };
         assert_eq!(failure.code, "3D000", "{}", failure.message);
      });
   }
}

#[test]
fn a_user_listed_with_an_empty_password_cannot_prove_it() {
   let (addr, stats) = FakePg::start();
   let in_url = DbCacheConfig {
      upstream_addr: Some(format!("postgres://alice:@{addr}/test")),
      ..DbCacheConfig::default()
   };
   for config in [users_config(&addr, "FYRODB_PROXY_USERS", "alice:"), in_url] {
      on_both_listeners(&config, |port| {
         assert_eq!(login_error(port, "alice", ""), refusal("alice"));
      });
      assert_eq!(stats.connections.load(Ordering::SeqCst), 0);
   }
   // Trust auth asks for no password, so the listed name still gets through to
   // PostgreSQL, which here refuses the empty one.
   let trusting = DbCacheConfig {
      trust_auth: true,
      ..users_config(&addr, "FYRODB_PROXY_USERS", "alice:")
   };
   on_both_listeners(&trusting, |port| {
      let error = login_error(port, "alice", "");
      assert!(error.contains("upstream"), "{error}");
   });
   assert_eq!(stats.connections.load(Ordering::SeqCst), 2);
}

#[test]
fn a_repeated_database_parameter_cannot_mix_up_pooled_sessions() {
   let (addr, stats) = FakePg::start();
   let config = DbCacheConfig {
      upstream_addr: Some(format!("postgres://alice:secret@{addr}/tenant_a")),
      ..DbCacheConfig::default()
   };
   on_each_listener(&config, |port, manager| {
      let before = stats.connections.load(Ordering::SeqCst);
      let params = [
         ("user", "alice"),
         ("database", "ignored"),
         ("database", "alice"),
      ];
      let mut first = connect_startup(port, "secret", &params).expect("first login");
      first.send(b'X', &[]);
      drop(first);
      let deadline = Instant::now() + Duration::from_secs(5);
      while manager.metrics().pool_idle.load(Ordering::Relaxed) == 0 && Instant::now() < deadline {
         thread::sleep(Duration::from_millis(10));
      }
      let params = [("user", "alice"), ("database", "tenant_a")];
      let _second = connect_startup(port, "secret", &params).expect("pooled login");
      assert_eq!(
         stats.connections.load(Ordering::SeqCst),
         before + 1,
         "reused"
      );
   });
   assert_eq!(*stats.databases.lock(), ["tenant_a", "tenant_a"]);
}

/// An origin that lets no session start: after the authentication exchange it
/// sends a notice and an error, both quoting the database it was asked for.
fn quoting_pg() -> String {
   let listener = TcpListener::bind("127.0.0.1:0").expect("bind fake pg");
   let addr = listener.local_addr().unwrap().to_string();
   thread::spawn(move || {
      for stream in listener.incoming() {
         let Ok(stream) = stream else { break };
         thread::spawn(move || {
            let mut out = stream.try_clone()?;
            let mut reader = BufReader::new(stream);
            let startup = loop {
               let Some(payload) = read_initial(&mut reader) else {
                  return Ok(());
               };
               if payload[..4] == SSL_REQUEST_CODE.to_be_bytes() {
                  out.write_all(b"N")?;
                  continue;
               }
               break payload;
            };
            let database = startup_database(&startup);
            write_msg(&mut out, b'R', &0i32.to_be_bytes())?;
            let notice = format!("SNOTICE\0C00000\0Mabout \"{database}\"\0\0");
            write_msg(&mut out, b'N', notice.as_bytes())?;
            let error = format!("SFATAL\0C3D000\0Mdatabase \"{database}\" does not exist\0\0");
            write_msg(&mut out, b'E', error.as_bytes())?;
            io::Result::Ok(())
         });
      }
   });
   addr
}

/// Everything the proxy sends a client it asks for no password of its own.
fn relayed_refusal(port: u16) -> String {
   let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("connect proxy");
   stream
      .set_read_timeout(Some(Duration::from_secs(5)))
      .unwrap();
   let mut payload = PROTOCOL_VERSION_3.to_be_bytes().to_vec();
   payload.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
   stream
      .write_all(&((payload.len() + 4) as i32).to_be_bytes())
      .unwrap();
   stream.write_all(&payload).unwrap();
   let mut reply = Vec::new();
   let _ = stream.read_to_end(&mut reply);
   String::from_utf8_lossy(&reply).into_owned()
}

#[test]
fn upstream_errors_cannot_quote_a_password_cut_into_the_database_name() {
   let addr = quoting_pg();
   let configured = |url: String| DbCacheConfig {
      upstream_addr: Some(url),
      ..DbCacheConfig::default()
   };
   // The password was meant to be `hunt@er2/secret`.
   let held = format!("postgres://app:hunt@{addr}/secret@db.internal");
   on_both_listeners(&configured(held.clone()), |port| {
      let params = [("user", "app"), ("database", "app")];
      let Err(error) = connect_startup(port, "hunt", &params) else {
         panic!("let in");
      };
      assert!(error.contains("SQLSTATE 3D000"), "{error}");
      assert!(!error.contains("secret"), "{error}");
   });
   // What the external write poller logs.
   let startup = fyro_dbcache::protocol::encode_startup(&[
      ("user".to_string(), "app".to_string()),
      ("database".to_string(), "secret@db.internal".to_string()),
   ]);
   let Err(error) =
      fyro_dbcache::UpstreamConnection::connect_authenticated(&held, &startup, "app", "hunt")
   else {
      panic!("let in");
   };
   assert!(error.to_string().contains("3D000"), "{error}");
   assert!(!error.to_string().contains("secret"), "{error}");
   // With no password held, PostgreSQL's reply is relayed to the client.
   let relayed = configured(format!("postgres://postgres@{addr}/secret@db.internal"));
   on_both_listeners(&relayed, |port| {
      let reply = relayed_refusal(port);
      assert!(reply.contains("3D000"), "{reply}");
      assert!(!reply.contains("secret"), "{reply}");
   });
   // A URL that can only be read one way keeps PostgreSQL's own words, which
   // writing an `@` as `%40` gets back.
   for database in ["shop", "sales%40east"] {
      let plain = configured(format!("postgres://{addr}/{database}"));
      on_both_listeners(&plain, |port| {
         let reply = relayed_refusal(port);
         assert!(reply.contains("does not exist"), "{reply}");
      });
   }
}

/// The variables of a proxy in front of `addr`, with `name` set to `value`.
fn users_config(addr: &str, name: &str, value: &str) -> DbCacheConfig {
   DbCacheConfig::from_lookup(|wanted| match wanted {
      "FYRODB_PROXY_UPSTREAM_URL" => Some(format!("postgres://{addr}/test")),
      wanted => (wanted == name).then(|| value.to_string()),
   })
}

#[test]
fn a_users_list_naming_nobody_lets_nobody_in() {
   let (addr, stats) = FakePg::start();
   let dir = std::env::temp_dir().join(format!("fyrodb-users-{}", std::process::id()));
   std::fs::create_dir_all(&dir).unwrap();
   let mut configs = vec![users_config(&addr, "FYRODB_PROXY_USERS", "postgres")];
   for (file, contents) in [
      ("empty", ""),
      ("comments", "# postgres:secret\n\n"),
      ("no-colon", "postgres\n:secret\n"),
   ] {
      let path = dir.join(file);
      std::fs::write(&path, contents).unwrap();
      let path = path.to_str().unwrap();
      configs.push(users_config(&addr, "FYRODB_PROXY_USERS_FILE", path));
   }
   for config in &configs {
      for mode in [DbProxyMode::Dual, DbProxyMode::CacheOnly] {
         let config = DbCacheConfig {
            mode,
            ..config.clone()
         };
         on_both_listeners(&config, |port| {
            assert_eq!(login_error(port, "postgres", "secret"), refusal("postgres"));
         });
      }
   }
   assert_eq!(stats.connections.load(Ordering::SeqCst), 0);
   std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_users_file_that_cannot_be_read_stops_the_proxy_from_starting() {
   for (path, why) in [("/no/such/file", "/no/such/file"), ("", "set to nothing")] {
      let config = users_config("127.0.0.1:1", "FYRODB_PROXY_USERS_FILE", path);
      for error in start_errors(&config) {
         let error = error.expect("started without its users");
         assert!(error.contains(why), "{error}");
      }
   }
}

#[test]
fn a_url_user_is_taken_as_written() {
   for (encoded, role) in [("%20postgres", " postgres"), ("postgres%09", "postgres\t")] {
      let (addr, stats) = FakePg::start();
      let url = format!("postgres://{encoded}:secret@{addr}/test");
      let config = DbCacheConfig::from_lookup(|name| {
         (name == "FYRODB_PROXY_UPSTREAM_URL").then(|| url.clone())
      });
      on_both_listeners(&config, |port| {
         let before = stats.connections.load(Ordering::SeqCst);
         assert_eq!(login_error(port, "postgres", "secret"), refusal("postgres"));
         assert_eq!(stats.connections.load(Ordering::SeqCst), before);
         connect_scram(port, role, "secret").expect("the configured role");
      });
   }
}

#[test]
fn replication_asked_for_by_a_later_parameter_is_refused() {
   let (addr, stats) = FakePg::start();
   let config = DbCacheConfig {
      upstream_addr: Some(format!("postgres://alice:secret@{addr}/test")),
      ..DbCacheConfig::default()
   };
   on_both_listeners(&config, |port| {
      let error = login_error(
         port,
         "alice\0replication\0false\0replication\0database",
         "secret",
      );
      assert!(error.contains("replication connections"), "{error}");
   });
   assert_eq!(stats.connections.load(Ordering::SeqCst), 0);
}

/// The server binary with a proxy on `proxy_port` and no other `FYRODB_*`.
fn server_command(dir: &std::path::Path, proxy_port: u16) -> std::process::Command {
   let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_fyro_db"));
   for (name, _) in std::env::vars() {
      if name.starts_with("FYRODB_") {
         command.env_remove(name);
      }
   }
   command
      .env("FYRODB_BIND", "127.0.0.1")
      .env("FYRODB_PORT", free_port().to_string())
      .env("FYRODB_WORKERS", "1")
      .env("FYRODB_RDB_PATH", dir.join("dump.rdb"))
      .env("FYRODB_RDB_INTERVAL", "0")
      .env("FYRODB_PROXY_BIND", "127.0.0.1")
      .env("FYRODB_PROXY_PORT", proxy_port.to_string())
      .env("FYRODB_PROXY_BUS", "off")
      .current_dir(dir);
   command
}

#[test]
fn cache_only_exits_when_its_only_listener_cannot_bind() {
   let dir = std::env::temp_dir().join(format!("fyrodb-cache-only-bind-{}", std::process::id()));
   std::fs::create_dir_all(&dir).unwrap();
   let mut server = server_command(&dir, 0)
      .env("FYRODB_PROXY_MODE", "cache-only")
      .env("FYRODB_PROXY_BIND", "")
      .stderr(std::process::Stdio::piped())
      .spawn()
      .unwrap();
   let deadline = Instant::now() + Duration::from_secs(5);
   let status = loop {
      if let Some(status) = server.try_wait().unwrap() {
         break status;
      }
      if Instant::now() >= deadline {
         server.kill().unwrap();
         server.wait().unwrap();
         panic!("cache-only process stayed alive with no listener");
      }
      thread::sleep(Duration::from_millis(10));
   };
   let mut stderr = String::new();
   server
      .stderr
      .take()
      .unwrap()
      .read_to_string(&mut stderr)
      .unwrap();
   std::fs::remove_dir_all(dir).unwrap();
   assert!(!status.success());
   assert!(
      stderr.contains("the proxy's bind address is empty"),
      "{stderr}"
   );
}

#[cfg(unix)]
#[test]
fn a_users_variable_that_is_not_utf8_still_counts() {
   use std::os::unix::ffi::OsStrExt;
   let (addr, stats) = FakePg::start();
   let dir = std::env::temp_dir().join(format!("fyrodb-utf8-{}", std::process::id()));
   std::fs::create_dir_all(&dir).unwrap();
   let port = free_port();
   let mut server = server_command(&dir, port)
      .env(
         "FYRODB_PROXY_UPSTREAM_URL",
         format!("postgres://{addr}/test"),
      )
      .env("FYRODB_PROXY_USERS", std::ffi::OsStr::from_bytes(b"\xff"))
      .stdout(std::process::Stdio::null())
      .stderr(std::process::Stdio::null())
      .spawn()
      .expect("start the server");
   let deadline = Instant::now() + Duration::from_secs(10);
   while TcpStream::connect(("127.0.0.1", port)).is_err() && Instant::now() < deadline {
      thread::sleep(Duration::from_millis(20));
   }
   let login = connect_scram(port, "postgres", "secret").map(|_| ());
   let _ = server.kill();
   let _ = server.wait();
   let _ = std::fs::remove_dir_all(&dir);
   assert_eq!(login, Err(refusal("postgres")));
   assert_eq!(stats.connections.load(Ordering::SeqCst), 0);
}

#[test]
fn the_server_does_not_log_the_upstream_password() {
   for (url, said) in [
      (
         "postgres://app:hunter2@127.0.0.1:1/shop",
         "proxy_url=postgres://app@",
      ),
      (
         "app:hunter2://zq7@127.0.0.1:1/shop",
         "failed to start dbcache proxy",
      ),
      (
         "Postgres://app:hunter2@127.0.0.1:1/shop",
         "failed to start dbcache proxy",
      ),
   ] {
      let log = startup_log(url);
      assert!(log.contains(said), "{url}: {log}");
      for piece in ["hunter2", "zq7"] {
         assert!(!log.contains(piece), "{url}: {log}");
      }
   }
}

/// What the server prints about its proxy as it starts with `url`.
fn startup_log(url: &str) -> String {
   let dir = std::env::temp_dir().join(format!("fyrodb-log-{}", std::process::id()));
   std::fs::create_dir_all(&dir).unwrap();
   let mut server = server_command(&dir, free_port())
      .env("FYRODB_PROXY_UPSTREAM_URL", url)
      .stdout(std::process::Stdio::piped())
      .stderr(std::process::Stdio::piped())
      .spawn()
      .expect("start the server");

   let (lines, printed) = std::sync::mpsc::channel();
   let pipes: [Box<dyn Read + Send>; 2] = [
      Box::new(server.stdout.take().unwrap()),
      Box::new(server.stderr.take().unwrap()),
   ];
   for pipe in pipes {
      let lines = lines.clone();
      thread::spawn(move || {
         for line in io::BufRead::lines(BufReader::new(pipe)) {
            let Ok(line) = line else { break };
            let _ = lines.send(line);
         }
      });
   }
   drop(lines);
   let mut log = Vec::new();
   // The line after `proxy_url`, or the failure to start, is the last one about
   // the proxy.
   while !log
      .iter()
      .any(|line: &String| line.contains("auth_users=") || line.contains("failed to start"))
   {
      let Ok(line) = printed.recv_timeout(Duration::from_secs(10)) else {
         break;
      };
      log.push(line);
   }
   let _ = server.kill();
   let _ = server.wait();
   log.extend(printed.iter());
   let _ = std::fs::remove_dir_all(&dir);

   log.join("\n")
}
