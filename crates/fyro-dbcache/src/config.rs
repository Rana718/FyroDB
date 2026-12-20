use std::collections::HashMap;
use std::env;
use std::fmt;
use std::io;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DbProxyMode {
   Dual,
   CacheOnly,
}

// Plaintext credentials the proxy authenticates frontends against and reuses
// for upstream logins. The debug representation never prints passwords.
#[derive(Clone, Default)]
pub struct AuthUsers {
   users: HashMap<String, String>,
   // A users variable was set, if only to nothing, so naming nobody refuses
   // everyone.
   restricted: bool,
   // Why the users file could not be read. No listener starts with this set.
   unreadable: Option<String>,
}

impl AuthUsers {
   // Builds the credential map programmatically (tests, embedded servers).
   pub fn from_pairs<I, U, P>(users: I) -> Self
   where
      I: IntoIterator<Item = (U, P)>,
      U: AsRef<str>,
      P: AsRef<str>,
   {
      let mut auth = Self::default();
      for (user, password) in users {
         auth.insert(user.as_ref(), password.as_ref());
      }
      auth
   }

   pub fn password(&self, user: &str) -> Option<&str> {
      self.users.get(user).map(String::as_str)
   }

   pub fn len(&self) -> usize {
      self.users.len()
   }

   pub fn is_empty(&self) -> bool {
      self.users.is_empty()
   }

   /// Both are taken exactly: PostgreSQL holds `" postgres"` and `postgres` to
   /// be different roles.
   pub fn insert(&mut self, user: &str, password: &str) {
      if !user.is_empty() {
         self.users.insert(user.to_string(), password.to_string());
      }
   }

   fn parse_inline(&mut self, spec: &str) {
      self.restricted = true;
      for entry in spec.split([';', ',']) {
         if let Some((user, password)) = entry.split_once(':') {
            self.insert(user.trim(), password.trim());
         }
      }
   }

   fn parse_file(&mut self, path: &str) {
      self.restricted = true;
      if path.is_empty() {
         self.unreadable = Some("the users file variable is set to nothing".to_string());
         return;
      }
      let contents = match std::fs::read_to_string(path) {
         Ok(contents) => contents,
         Err(error) => {
            self.unreadable = Some(format!("cannot read the users file {path}: {error}"));
            return;
         }
      };
      for line in contents.lines() {
         let line = line.trim();
         if line.is_empty() || line.starts_with('#') {
            continue;
         }
         if let Some((user, password)) = line.split_once(':') {
            self.insert(user.trim(), password.trim());
         }
      }
   }
}

impl fmt::Debug for AuthUsers {
   fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      let mut users: Vec<&String> = self.users.keys().collect();
      users.sort();
      f.debug_struct("AuthUsers").field("users", &users).finish()
   }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SslMode {
   #[default]
   Disable,
   Prefer,
   Require,
   VerifyCa,
   VerifyFull,
}

#[derive(Clone, PartialEq, Eq)]
pub struct UpstreamTarget {
   pub host: String,
   pub port: u16,
   pub user: Option<String>,
   pub password: Option<String>,
   pub database: Option<String>,
   pub sslmode: SslMode,
}

// Host, port, user and database are left out: with a `/` or `?` unencoded in a
// password, any of them can hold a piece of it.
impl fmt::Debug for UpstreamTarget {
   fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      f.debug_struct("UpstreamTarget")
         .field("password", &self.password.as_ref().map(|_| "<redacted>"))
         .field("sslmode", &self.sslmode)
         .finish_non_exhaustive()
   }
}

impl UpstreamTarget {
   pub fn parse(input: &str) -> Self {
      let parts = UrlParts::split(input);

      let mut sslmode = if parts.has_scheme {
         SslMode::Prefer
      } else {
         SslMode::Disable
      };

      // `check_sslmode` refuses a value that names no mode; a caller that
      // connects without it gets the strictest one.
      for mode in parts.query.into_iter().flat_map(sslmodes) {
         sslmode = mode.unwrap_or(SslMode::VerifyFull);
      }

      // Read as libpq reads it: everything from the `/` to the query, `@`,
      // `:` and `/` included.
      let database = parts
         .path
         .map(|db| percent_decode(db.trim()))
         .filter(|db| !db.is_empty());

      let (user_pass, host_port) = parts.userinfo_and_hosts();
      let (user, password) = match user_pass.map(|both| (both, both.split_once(':'))) {
         Some((_, Some((u, p)))) => (Some(percent_decode(u)), Some(percent_decode(p))),
         Some((u, None)) => (Some(percent_decode(u)), None),
         None => (None, None),
      };

      let (host, port) = if host_port.starts_with('[') && host_port.contains(']') {
         let end = host_port.find(']').unwrap_or(host_port.len());
         let h = &host_port[1..end];
         let rest = &host_port[end + 1..];
         let p = rest
            .strip_prefix(':')
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap_or(5432);
         (h.to_string(), p)
      } else if let Some((h, p)) = host_port.split_once(':') {
         let p = p.parse::<u16>().unwrap_or(5432);
         (h.to_string(), p)
      } else {
         let h = if host_port.is_empty() {
            "127.0.0.1"
         } else {
            host_port
         };
         (h.to_string(), 5432)
      };

      Self {
         host,
         port,
         user,
         password,
         database,
         sslmode,
      }
   }

   pub fn addr(&self) -> String {
      format!("{}:{}", self.host, self.port)
   }

   /// The role the URL is for. A password without a user name is taken to be
   /// `postgres`'s.
   pub(crate) fn role(&self) -> Option<&str> {
      match self.user.as_deref() {
         Some(user) if !user.is_empty() => Some(user),
         _ => self.password.as_ref().map(|_| "postgres"),
      }
   }
}

/// Every `sslmode` in a URL's query, `None` for one that names no mode.
fn sslmodes(query: &str) -> impl Iterator<Item = Option<SslMode>> + '_ {
   query.split('&').filter_map(|pair| {
      let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
      key.eq_ignore_ascii_case("sslmode").then(|| {
         match percent_decode(value).to_ascii_lowercase().as_str() {
            "disable" => Some(SslMode::Disable),
            "prefer" | "allow" => Some(SslMode::Prefer),
            "require" => Some(SslMode::Require),
            "verify-ca" => Some(SslMode::VerifyCa),
            "verify-full" => Some(SslMode::VerifyFull),
            _ => None,
         }
      })
   })
}

/// Refuses a URL whose `sslmode` is mistyped or empty. The value is not quoted:
/// it may be a piece of the password.
pub(crate) fn check_sslmode(url: &str) -> io::Result<()> {
   match UrlParts::split(url).query {
      Some(query) if sslmodes(query).any(|mode| mode.is_none()) => Err(io::Error::new(
         io::ErrorKind::InvalidInput,
         "the upstream URL's sslmode is not one of disable, allow, prefer, require, verify-ca \
          or verify-full",
      )),
      _ => Ok(()),
   }
}

/// A URL as `UpstreamTarget::parse` cuts it. What may be printed is judged on
/// this same cut, so that the two cannot disagree.
struct UrlParts<'a> {
   /// It began with `postgres://` or `postgresql://`; anything else is read as
   /// part of the URL.
   has_scheme: bool,
   /// `[user[:password]@]host[:port]`, up to the first `/` or `?`.
   authority: &'a str,
   /// After that `/`, up to the `?`.
   path: Option<&'a str>,
   query: Option<&'a str>,
}

impl<'a> UrlParts<'a> {
   fn split(url: &'a str) -> Self {
      let url = url.trim();
      let after_scheme = url
         .strip_prefix("postgresql://")
         .or_else(|| url.strip_prefix("postgres://"));
      let rest = after_scheme.unwrap_or(url);
      let (base, query) = match rest.split_once('?') {
         Some((base, query)) => (base, Some(query)),
         None => (rest, None),
      };
      let (authority, path) = match base.split_once('/') {
         Some((authority, path)) => (authority, Some(path)),
         None => (base, None),
      };
      Self {
         has_scheme: after_scheme.is_some(),
         authority,
         path,
         query,
      }
   }

   fn userinfo_and_hosts(&self) -> (Option<&'a str>, &'a str) {
      match self.authority.rsplit_once('@') {
         Some((userinfo, hosts)) => (Some(userinfo), hosts),
         None => (None, self.authority),
      }
   }

   /// Whether an `@` follows the first `/` or `?`. Either one left unencoded in
   /// a password puts the rest of it there, along with the `@` that ends it, and
   /// the host, port and database may then all be pieces of the password. A
   /// database name holding `@` looks the same, so such a URL is read as
   /// written, and nothing it could have been cut into is printed or quoted.
   fn may_hold_password_pieces(&self) -> bool {
      [self.path, self.query]
         .into_iter()
         .flatten()
         .any(|part| part.contains('@'))
   }

   /// What keeps the proxy from being sure of what this URL says. Read wrongly,
   /// a URL can lose its user and password, and then every name gets in, so what
   /// only looks misread is refused just where neither is given: a user that is
   /// named is the only one let in. No reason quotes the URL.
   fn flaw(&self) -> Option<&'static str> {
      let (userinfo, hosts) = self.userinfo_and_hosts();
      if !hosts.split(',').all(is_host) {
         return Some("its scheme, host or port is not one the proxy knows");
      }
      // A list is read as its first host on port 5432.
      if let Some((first, _)) = hosts.split_once(',')
         && !first.ends_with(":5432")
      {
         return Some("of several hosts the proxy takes only a first one written host:5432");
      }
      if userinfo == Some("") {
         return Some("it has an '@' with no user before it");
      }
      if [userinfo, self.path]
         .into_iter()
         .flatten()
         .any(loses_characters)
      {
         return Some("a '%' in it is not followed by two hex digits");
      }
      // A user, a password or both, and a server: whatever follows is the
      // database and settings, however odd.
      if userinfo.is_some() {
         return None;
      }
      // A `/` or `?` in a password cuts the URL short, and the `@` that ended the
      // password is all that shows there ever was one.
      if self.may_hold_password_pieces() {
         return Some(
            "it names no user or password, yet has an '@' after the host: write that \
                      '@' as %40",
         );
      }
      // What `postgres//db` and `//db` turn into.
      let is_scheme = ["postgres", "postgresql", "jdbc"]
         .iter()
         .any(|scheme| hosts.eq_ignore_ascii_case(scheme));
      if !self.has_scheme
         && (hosts.is_empty() || is_scheme)
         && self.path.is_some_and(|path| path.starts_with('/'))
      {
         return Some("it reads as a misspelt scheme");
      }
      let settings = self.query.into_iter().flat_map(|query| query.split('&'));
      for pair in settings.filter(|pair| !pair.is_empty()) {
         let name = pair.split_once('=').map_or(pair, |(name, _)| name);
         if name.is_empty()
            || !name
               .bytes()
               .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
         {
            return Some("its query is not a list of name=value settings");
         }
         // libpq reads these from the query; the proxy would ignore them.
         if [
            "user", "password", "passfile", "service", "host", "hostaddr", "port",
         ]
         .iter()
         .any(|unread| name.eq_ignore_ascii_case(unread))
         {
            return Some(
               "its query names a user, password or server, which the proxy does not read",
            );
         }
      }
      None
   }
}

/// `name`, `name:port`, `[address]` or `[address]:port`; a name left out stands
/// for this host.
fn is_host(entry: &str) -> bool {
   let (port, named) = match entry.strip_prefix('[') {
      Some(bracketed) => {
         let Some((address, after)) = bracketed.split_once(']') else {
            return false;
         };
         let port = match after.strip_prefix(':') {
            Some(port) => Some(port),
            None if after.is_empty() => None,
            None => return false,
         };
         // IPv6, or IPv4, which libpq takes in brackets as well.
         let named = address.parse::<std::net::Ipv4Addr>().is_ok()
            || address.contains(':')
               && address
                  .chars()
                  .all(|c| c.is_ascii_alphanumeric() || ":.%-_".contains(c));
         (port, named)
      }
      None => {
         let (name, port) = match entry.split_once(':') {
            Some((name, port)) => (name, Some(port)),
            None => (entry, None),
         };
         let named = name
            .chars()
            .all(|c| c.is_alphanumeric() || ".-_".contains(c));
         (port, named)
      }
   };
   named
      && port.is_none_or(|port| {
         port.bytes().all(|b| b.is_ascii_digit()) && port.parse::<u16>().is_ok_and(|p| p > 0)
      })
}

/// Whether `percent_decode` would drop part of `text`: a `%` with something
/// other than two hex digits after it.
fn loses_characters(text: &str) -> bool {
   let bytes = text.as_bytes();
   bytes.iter().enumerate().any(|(at, &byte)| {
      byte == b'%'
         && at + 1 < bytes.len()
         && !bytes
            .get(at + 1..at + 3)
            .is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit))
   })
}

pub(crate) fn may_hold_password_pieces(url: &str) -> bool {
   UrlParts::split(url).may_hold_password_pieces()
}

fn percent_decode(s: &str) -> String {
   let mut bytes = Vec::with_capacity(s.len());
   let mut iter = s.as_bytes().iter();
   while let Some(&b) = iter.next() {
      if b == b'%' {
         let h1 = iter.next().copied();
         let h2 = iter.next().copied();
         if let (Some(h1), Some(h2)) = (h1, h2)
            && let Ok(val) = u8::from_str_radix(std::str::from_utf8(&[h1, h2]).unwrap_or(""), 16)
         {
            bytes.push(val);
            continue;
         }
      }
      bytes.push(b);
   }
   String::from_utf8_lossy(&bytes).into_owned()
}

// PostgreSQL cuts a longer name down to this many bytes, which makes it another
// name than the one the proxy compares.
const MAX_NAME_BYTES: usize = 63;

#[derive(Clone)]
pub struct DbCacheConfig {
   pub enabled: bool,
   pub mode: DbProxyMode,
   pub upstream_addr: Option<String>,
   // `address:port` the proxy listens on. The address comes from
   // FYRODB_PROXY_BIND, 0.0.0.0 when unset and refused when empty; --db-port
   // replaces only the port.
   pub listen_addr: String,
   pub default_ttl_ms: u64,
   pub key_prefix: String,
   // Drops persisted query results on startup. Keeping them is opt-in because
   // writes applied while FyroDB was down cannot be tracked.
   pub flush_on_start: bool,
   // Poll interval for writes that bypass the proxy, detected through the
   // pg_stat counters. Zero disables polling.
   pub sync_interval_ms: u64,
   // Hard cap on cached query results. Zero means unlimited.
   pub cache_max_keys: usize,
   // Randomizes entry lifetimes by up to +/- this percentage so a burst of
   // fills does not expire in lockstep.
   pub ttl_jitter_pct: u64,
   // Authenticated upstream sessions kept for reuse between client
   // connections. Zero disables the pool.
   pub pool_max_idle: usize,
   pub pool_idle_timeout_ms: u64,
   // Users besides the upstream URL's. For them and for it, the proxy terminates
   // frontend authentication with SCRAM-SHA-256 and logs in to the origin with
   // the same credentials; a password here wins over the URL's. Once
   // this or the upstream URL names a role, or a users variable is set, clients
   // using any other name are refused before the origin is contacted.
   pub auth_users: AuthUsers,
   // Disables the client password check: anyone who can reach the listener
   // queries the origin with the proxy's credentials, as any configured role.
   pub trust_auth: bool,
   // Unix socket used to broadcast invalidations to sibling processes.
   pub bus_path: Option<String>,
   // Number of mio worker threads for start_proxy_listener_mio.
   // 0 = auto (num_cpus / 2, min 1).
   pub proxy_workers: usize,
   // Concurrent client connections accepted; extra clients get PostgreSQL's
   // "too many clients" error. Zero means unlimited.
   pub max_connections: usize,
}

// Written out because the upstream URL carries a password.
impl fmt::Debug for DbCacheConfig {
   fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      let Self {
         enabled,
         mode,
         upstream_addr,
         listen_addr,
         default_ttl_ms,
         key_prefix,
         flush_on_start,
         sync_interval_ms,
         cache_max_keys,
         ttl_jitter_pct,
         pool_max_idle,
         pool_idle_timeout_ms,
         auth_users,
         trust_auth,
         bus_path,
         proxy_workers,
         max_connections,
      } = self;
      f.debug_struct("DbCacheConfig")
         .field("enabled", enabled)
         .field("mode", mode)
         .field(
            "upstream_addr",
            &upstream_addr.as_ref().map(|_| "<redacted>"),
         )
         .field("listen_addr", listen_addr)
         .field("default_ttl_ms", default_ttl_ms)
         .field("key_prefix", key_prefix)
         .field("flush_on_start", flush_on_start)
         .field("sync_interval_ms", sync_interval_ms)
         .field("cache_max_keys", cache_max_keys)
         .field("ttl_jitter_pct", ttl_jitter_pct)
         .field("pool_max_idle", pool_max_idle)
         .field("pool_idle_timeout_ms", pool_idle_timeout_ms)
         .field("auth_users", auth_users)
         .field("trust_auth", trust_auth)
         .field("bus_path", bus_path)
         .field("proxy_workers", proxy_workers)
         .field("max_connections", max_connections)
         .finish()
   }
}

impl Default for DbCacheConfig {
   fn default() -> Self {
      Self {
         enabled: false,
         mode: DbProxyMode::Dual,
         upstream_addr: None,
         listen_addr: "0.0.0.0:5433".to_string(),
         default_ttl_ms: 60_000,
         key_prefix: "db:".to_string(),
         flush_on_start: true,
         sync_interval_ms: 5_000,
         cache_max_keys: 100_000,
         ttl_jitter_pct: 10,
         pool_max_idle: 10,
         pool_idle_timeout_ms: 60_000,
         auth_users: AuthUsers::default(),
         trust_auth: false,
         bus_path: None,
         proxy_workers: 0,
         max_connections: DEFAULT_MAX_CONNECTIONS,
      }
   }
}

impl DbCacheConfig {
   /// The URL clients connect to. It is logged at startup, so it never carries
   /// the password.
   pub fn client_url(&self) -> String {
      let port = self
         .listen_addr
         .rsplit_once(':')
         .map(|(_, p)| p)
         .unwrap_or("5433");
      let url = self.upstream_addr.as_deref();
      let target = url.map(UpstreamTarget::parse);
      let target = target.as_ref();
      let user = target.and_then(UpstreamTarget::role).unwrap_or("postgres");
      // Left out when it may be a piece of the password. A client then asks for
      // the database named like its user, which the proxy swaps for the URL's.
      let db = if url.is_some_and(may_hold_password_pieces) {
         ""
      } else {
         target
            .and_then(|t| t.database.as_deref())
            .unwrap_or("postgres")
      };
      format!("postgres://{user}@127.0.0.1:{port}/{db}?sslmode=disable")
   }

   /// Whether a client may start a session as `user`. Once a role is configured,
   /// in the upstream URL or in `auth_users`, or a users variable is set, every
   /// other name is refused. Otherwise PostgreSQL authenticates the client.
   pub(crate) fn admits_user(&self, user: &str) -> bool {
      if self.auth_users.password(user).is_some() {
         return true;
      }
      let target = self.upstream_addr.as_deref().map(UpstreamTarget::parse);
      match target.as_ref().and_then(UpstreamTarget::role) {
         Some(role) => role == user,
         None => !self.auth_users.restricted && self.auth_users.is_empty(),
      }
   }

   /// The password held for `user`: the users list's, or the URL's if `user` is
   /// the URL's. Client logins and the poller both ask here, so they agree.
   pub(crate) fn password_for(&self, user: &str, target: &UpstreamTarget) -> Option<String> {
      let listed = self.auth_users.password(user);
      let in_url = target
         .password
         .as_deref()
         .filter(|_| target.role() == Some(user));
      listed.or(in_url).map(str::to_string)
   }

   /// Refuses what no listener may serve.
   pub(crate) fn check(&self) -> io::Result<()> {
      let refuse = |why: &str| Err(io::Error::new(io::ErrorKind::InvalidInput, why));
      // `:port`, as an empty bind variable leaves it.
      if self
         .listen_addr
         .rsplit_once(':')
         .is_some_and(|(host, _)| host.trim().is_empty())
      {
         return refuse(
            "the proxy's bind address is empty: give FYRODB_PROXY_BIND (or its legacy name \
             FYRODB_DB_BIND) an address, or unset it to listen on 0.0.0.0",
         );
      }
      // It may have named anyone.
      if let Some(error) = &self.auth_users.unreadable {
         return refuse(error);
      }
      if let Some(url) = self.upstream_addr.as_deref() {
         if url.trim().is_empty() {
            return refuse("the upstream URL is blank");
         }
         if let Some(flaw) = UrlParts::split(url).flaw() {
            return refuse(&format!(
               "the upstream URL cannot be read for certain: {flaw}. Write it as \
                postgres://user:password@host:port/database, and percent-encode any '%', '/', \
                '?', '@' or ':' in the user and password"
            ));
         }
      }
      let target = self.upstream_addr.as_deref().map(UpstreamTarget::parse);
      // The protocol ends a string at a NUL, so what follows one would be read
      // as further startup parameters.
      if let Some(target) = &target
         && [&target.user, &target.password, &target.database]
            .into_iter()
            .flatten()
            .any(|sent| sent.contains('\0'))
      {
         return refuse("the upstream URL holds a NUL (%00) in its user, password or database");
      }
      let role = target.as_ref().and_then(UpstreamTarget::role);
      let mut roles = self.auth_users.users.keys().map(String::as_str).chain(role);
      if roles.any(|name| name.len() > MAX_NAME_BYTES) {
         return refuse(
            "a user name is longer than the 63 bytes PostgreSQL keeps; give it as PostgreSQL \
             stores it",
         );
      }
      self.upstream_addr.as_deref().map_or(Ok(()), check_sslmode)
   }

   // Builds configuration from environment variables.
   pub fn from_env() -> Self {
      // A value that is not UTF-8 must not pass for one that was never set.
      Self::from_lookup(|name| env::var_os(name).map(|v| v.to_string_lossy().into_owned()))
   }

   /// Reads config via `get`, preferring `FYRODB_PROXY_*` and falling back to
   /// legacy `FYRODB_DB_*` env names.
   pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Self {
      let var = |names: &[&str]| -> Option<String> {
         names
            .iter()
            .find_map(|name| get(name).filter(|value| !value.is_empty()))
      };
      let is_on = |v: String| v == "1" || v.eq_ignore_ascii_case("true") || v == "yes";
      let flag = |names: &[&str]| -> Option<bool> { var(names).map(is_on) };
      let number = |names: &[&str]| -> Option<u64> { var(names).and_then(|v| v.parse().ok()) };
      // For who gets in and where to listen, the first name that is set decides,
      // even set to nothing: a template that filled in nothing must neither open
      // the proxy to every name or interface nor hand over to a leftover legacy
      // variable.
      let given = |names: &[&str]| names.iter().find_map(|name| get(name));

      let upstream = var(&["FYRODB_PROXY_UPSTREAM_URL", "FYRODB_DB_UPSTREAM"]);
      let cache_only = match var(&["FYRODB_PROXY_MODE"]) {
         Some(mode) => {
            mode.eq_ignore_ascii_case("cache-only") || mode.eq_ignore_ascii_case("cache_only")
         }
         None => flag(&["FYRODB_CACHE_ONLY"]).unwrap_or(false),
      };
      let mode = if cache_only {
         DbProxyMode::CacheOnly
      } else {
         DbProxyMode::Dual
      };
      let enabled = cache_only
         || upstream.is_some()
         || flag(&["FYRODB_PROXY_ENABLED", "FYRODB_DB_PROXY"]).unwrap_or(false);

      let port = var(&["FYRODB_PROXY_PORT", "FYRODB_DB_PORT"])
         .and_then(|p| p.parse::<u16>().ok())
         .unwrap_or(5433);
      // An empty address stays empty, for `check` to refuse.
      let bind =
         given(&["FYRODB_PROXY_BIND", "FYRODB_DB_BIND"]).unwrap_or_else(|| "0.0.0.0".to_string());
      let ttl = number(&["FYRODB_PROXY_CACHE_TTL_MS", "FYRODB_DB_TTL_MS"]).unwrap_or(60_000);
      let flush_on_start = match flag(&["FYRODB_PROXY_FLUSH_ON_START"]) {
         Some(flush) => flush,
         None => !flag(&["FYRODB_DB_KEEP_CACHE"]).unwrap_or(false),
      };
      let sync_interval = number(&["FYRODB_PROXY_SYNC_MS", "FYRODB_DB_SYNC_MS"]).unwrap_or(5_000);
      let max_keys =
         number(&["FYRODB_PROXY_CACHE_MAX_KEYS", "FYRODB_DB_MAX_KEYS"]).unwrap_or(100_000) as usize;
      let jitter = number(&["FYRODB_PROXY_CACHE_TTL_JITTER", "FYRODB_DB_TTL_JITTER_PCT"])
         .unwrap_or(10)
         .min(50);
      let pool_max_idle =
         number(&["FYRODB_PROXY_UPSTREAM_POOL", "FYRODB_DB_POOL_MAX_IDLE"]).unwrap_or(10) as usize;
      let pool_idle_timeout_ms =
         number(&["FYRODB_PROXY_UPSTREAM_IDLE_MS", "FYRODB_DB_POOL_IDLE_MS"]).unwrap_or(60_000);
      let key_prefix = var(&["FYRODB_PROXY_KEY_PREFIX"]).unwrap_or_else(|| "db:".to_string());

      // The users variables only: the URL's own user and password are read from
      // `upstream_addr`, so that replacing it replaces them.
      let mut auth_users = AuthUsers::default();
      if let Some(spec) = given(&["FYRODB_PROXY_USERS", "FYRODB_DB_AUTH_USERS"]) {
         auth_users.parse_inline(&spec);
      }
      if let Some(path) = given(&["FYRODB_PROXY_USERS_FILE", "FYRODB_DB_AUTH_FILE"]) {
         auth_users.parse_file(&path);
      }
      if auth_users.restricted && auth_users.is_empty() {
         eprintln!(
            "fyrodb: the dbcache users list names nobody, so it lets in nobody but the upstream \
             URL's user"
         );
      }
      let trust_auth = given(&["FYRODB_PROXY_TRUST_AUTH", "FYRODB_DB_TRUST"]).is_some_and(is_on);

      let bus_path = match get("FYRODB_PROXY_BUS").or_else(|| get("FYRODB_DB_BUS")) {
         Some(value)
            if value.is_empty()
               || value.eq_ignore_ascii_case("off")
               || value.eq_ignore_ascii_case("none") =>
         {
            None
         }
         Some(value) => Some(value),
         None => default_bus_path(),
      };

      Self {
         enabled,
         mode,
         upstream_addr: upstream,
         listen_addr: format!("{bind}:{port}"),
         default_ttl_ms: ttl,
         key_prefix,
         flush_on_start,
         sync_interval_ms: sync_interval,
         cache_max_keys: max_keys,
         ttl_jitter_pct: jitter,
         pool_max_idle,
         pool_idle_timeout_ms,
         auth_users,
         trust_auth,
         bus_path,
         proxy_workers: number(&["FYRODB_PROXY_WORKERS", "FYRODB_DB_PROXY_WORKERS"]).unwrap_or(0)
            as usize,
         max_connections: number(&["FYRODB_PROXY_MAX_CONNECTIONS", "FYRODB_DB_MAX_CONNECTIONS"])
            .unwrap_or(DEFAULT_MAX_CONNECTIONS as u64) as usize,
      }
   }
}

/// Default cap on concurrent proxy client connections; each one is served by
/// its own thread, so an unbounded flood meant unbounded threads.
pub const DEFAULT_MAX_CONNECTIONS: usize = 4_096;

fn default_bus_path() -> Option<String> {
   #[cfg(unix)]
   {
      let dir = env::var("XDG_RUNTIME_DIR")
         .ok()
         .filter(|value| !value.is_empty())
         .unwrap_or_else(|| "/tmp".to_string());
      Some(format!("{dir}/fyrodb-dbcache.bus"))
   }
   #[cfg(not(unix))]
   {
      None
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   fn config(vars: &[(&str, &str)]) -> DbCacheConfig {
      let vars: HashMap<String, String> = vars
         .iter()
         .map(|(k, v)| (k.to_string(), v.to_string()))
         .collect();
      DbCacheConfig::from_lookup(|name| vars.get(name).cloned())
   }

   #[test]
   fn documented_proxy_variables_configure_the_proxy() {
      let c = config(&[
         ("FYRODB_PROXY_ENABLED", "true"),
         ("FYRODB_PROXY_PORT", "5432"),
         ("FYRODB_PROXY_BIND", "127.0.0.1"),
         ("FYRODB_PROXY_MODE", "cache-only"),
         ("FYRODB_PROXY_CACHE_TTL_MS", "30000"),
         ("FYRODB_PROXY_CACHE_MAX_KEYS", "7"),
         ("FYRODB_PROXY_CACHE_TTL_JITTER", "5"),
         ("FYRODB_PROXY_UPSTREAM_POOL", "3"),
         ("FYRODB_PROXY_UPSTREAM_IDLE_MS", "1234"),
         ("FYRODB_PROXY_TRUST_AUTH", "true"),
         ("FYRODB_PROXY_USERS", "alice:pw1,bob:pw2"),
         ("FYRODB_PROXY_KEY_PREFIX", "pg:"),
         ("FYRODB_PROXY_FLUSH_ON_START", "false"),
         ("FYRODB_PROXY_MAX_CONNECTIONS", "99"),
         ("FYRODB_PROXY_BUS", "off"),
      ]);
      assert!(c.enabled);
      assert_eq!(c.listen_addr, "127.0.0.1:5432");
      assert_eq!(c.mode, DbProxyMode::CacheOnly);
      assert_eq!(c.default_ttl_ms, 30_000);
      assert_eq!(c.cache_max_keys, 7);
      assert_eq!(c.ttl_jitter_pct, 5);
      assert_eq!(c.pool_max_idle, 3);
      assert_eq!(c.pool_idle_timeout_ms, 1234);
      assert!(c.trust_auth);
      assert_eq!(c.auth_users.password("bob"), Some("pw2"));
      assert_eq!(c.key_prefix, "pg:");
      assert!(!c.flush_on_start);
      assert_eq!(c.max_connections, 99);
      assert_eq!(c.bus_path, None);

      let upstream = config(&[("FYRODB_PROXY_UPSTREAM_URL", "postgres://u:p@db:5432/app")]);
      assert!(upstream.enabled, "an upstream URL enables the proxy");
      assert_eq!(
         upstream.upstream_addr.as_deref(),
         Some("postgres://u:p@db:5432/app")
      );
      assert_eq!(upstream.mode, DbProxyMode::Dual);
   }

   #[test]
   fn legacy_names_still_work_and_documented_names_win() {
      let legacy = config(&[
         ("FYRODB_DB_PROXY", "1"),
         ("FYRODB_DB_PORT", "6000"),
         ("FYRODB_DB_KEEP_CACHE", "true"),
         ("FYRODB_CACHE_ONLY", "1"),
      ]);
      assert!(legacy.enabled);
      assert_eq!(legacy.listen_addr, "0.0.0.0:6000");
      assert!(!legacy.flush_on_start);
      assert_eq!(legacy.mode, DbProxyMode::CacheOnly);

      let both = config(&[("FYRODB_PROXY_PORT", "5432"), ("FYRODB_DB_PORT", "6000")]);
      assert_eq!(both.listen_addr, "0.0.0.0:5432");

      let defaults = config(&[]);
      assert!(!defaults.enabled);
      assert_eq!(defaults.listen_addr, "0.0.0.0:5433");
      assert!(defaults.flush_on_start);
      assert_eq!(defaults.pool_max_idle, 10);
      assert_eq!(defaults.max_connections, DEFAULT_MAX_CONNECTIONS);
   }

   fn served(url: &str) -> Option<DbCacheConfig> {
      let config = DbCacheConfig {
         upstream_addr: Some(url.to_string()),
         ..DbCacheConfig::default()
      };
      config.check().is_ok().then_some(config)
   }

   // `true`: served, for `app` alone. `false`: not served.
   #[test]
   fn an_unencoded_character_in_a_password_keeps_the_user_or_stops_the_proxy() {
      for (password, kept) in [
         ("pa/ss", false),
         ("12/ss", false),
         ("pa?ss", false),
         ("12?ss", false),
         ("5432?x=secret", false),
         ("pa#ss", true),
         ("12#ss", true),
         ("pa@ss", true),
         // Cut at the `@`: the host is wrong, the user still the only one.
         ("pa@ss/rest", true),
         ("pa@ss?rest", true),
         ("pa:ss", true),
         ("pa%ss", false),
         ("pa%41", true),
         ("pa%", true),
      ] {
         let url = format!("postgres://app:{password}@db/shop");
         let config = served(&url);
         assert_eq!(config.is_some(), kept, "{url}");
         if let Some(config) = config {
            assert!(config.admits_user("app"), "{url}");
            assert!(!config.admits_user("mallory"), "{url}");
         }
      }
   }

   #[test]
   fn no_password_can_cut_the_user_off_a_url() {
      const PIECES: [&str; 12] = [
         "", "a", "1", "5432", "/", "?", "#", "@", ":", "%", "=", "x=",
      ];
      let (mut kept, mut refused) = (0, 0);
      for [a, b, c] in
         (0..PIECES.len().pow(3)).map(|n| [n / 144, n / 12 % 12, n % 12].map(|at| PIECES[at]))
      {
         for scheme in ["postgres://", "postgresql://", ""] {
            for server in ["db", "db:5432/shop", "[::1]/shop?sslmode=disable"] {
               // A password with no user named is `postgres`'s.
               for (user, role) in [("app", "app"), ("jdbc", "jdbc"), ("", "postgres")] {
                  let url = format!("{scheme}{user}:{a}{b}{c}@{server}");
                  let Some(config) = served(&url) else {
                     refused += 1;
                     continue;
                  };
                  kept += 1;
                  assert!(config.admits_user(role), "{url}");
                  assert!(!config.admits_user("mallory"), "{url}");
               }
            }
         }
      }
      assert!(kept > 10_000 && refused > 10_000, "{kept} {refused}");
   }

   #[test]
   fn a_listen_address_without_a_host_is_refused() {
      let check = |listen_addr: &str| {
         DbCacheConfig {
            listen_addr: listen_addr.to_string(),
            ..DbCacheConfig::default()
         }
         .check()
      };
      assert!(check(":5433").is_err());
      for address in ["127.0.0.1:5433", "[::1]:5433", "::1:5433", ":::5433"] {
         assert!(check(address).is_ok(), "{address}");
      }
   }

   #[test]
   fn an_empty_bind_variable_is_refused_and_an_unset_one_is_not() {
      const PROXY: &str = "FYRODB_PROXY_BIND";
      const LEGACY: &str = "FYRODB_DB_BIND";
      for variables in [
         &[(PROXY, "")][..],
         &[(LEGACY, "")],
         &[(PROXY, " ")],
         &[(PROXY, ""), (LEGACY, "127.0.0.1")],
         &[(PROXY, ""), (LEGACY, "")],
      ] {
         assert!(config(variables).check().is_err(), "{variables:?}");
      }
      for (variables, listen_addr) in [
         (&[][..], "0.0.0.0:5433"),
         (&[(PROXY, "0.0.0.0")], "0.0.0.0:5433"),
         (&[(PROXY, "::")], ":::5433"),
         (&[(LEGACY, "127.0.0.1")], "127.0.0.1:5433"),
         (&[(PROXY, "127.0.0.1"), (LEGACY, "")], "127.0.0.1:5433"),
      ] {
         let config = config(variables);
         assert_eq!(config.listen_addr, listen_addr, "{variables:?}");
         assert!(config.check().is_ok(), "{variables:?}");
      }
   }

   #[test]
   fn a_mistyped_sslmode_is_refused() {
      let url = |query: &str| format!("postgres://u:hunter2@127.0.0.1:1/db?{query}");
      for query in [
         "sslmode=verfy-full",
         "sslmode=required",
         "sslmode=",
         "sslmode",
         "SSLMode=on",
         "sslmode=require%20",
         "sslmode=requre&sslmode=require",
      ] {
         let target = url(query);
         let config = DbCacheConfig {
            upstream_addr: Some(target.clone()),
            listen_addr: "127.0.0.1:0".to_string(),
            ..DbCacheConfig::default()
         };
         for error in [
            config.check().expect_err(query),
            crate::UpstreamConnection::connect(&target)
               .map(|_| ())
               .expect_err(query),
         ] {
            assert_eq!(
               error.kind(),
               io::ErrorKind::InvalidInput,
               "{query}: {error}"
            );
            assert!(error.to_string().contains("sslmode"), "{error}");
            assert!(!error.to_string().contains("hunter2"), "{error}");
         }
      }
      // A connection that skips the check must not be a weaker one.
      let target = UpstreamTarget::parse(&url("sslmode=verfy-full"));
      assert_eq!(target.sslmode, SslMode::VerifyFull);
   }

   #[test]
   fn every_sslmode_is_read_as_written() {
      for (query, mode) in [
         ("", SslMode::Prefer),
         ("sslmode=disable", SslMode::Disable),
         ("sslmode=allow", SslMode::Prefer),
         ("sslmode=prefer", SslMode::Prefer),
         ("sslmode=require", SslMode::Require),
         ("sslmode=verify-ca", SslMode::VerifyCa),
         ("SSLMode=Verify-Full", SslMode::VerifyFull),
         ("sslmode=verify%2Dfull", SslMode::VerifyFull),
         ("channel_binding=require&sslmode=require", SslMode::Require),
      ] {
         let url = format!("postgres://u:p@db/app?{query}");
         assert_eq!(UpstreamTarget::parse(&url).sslmode, mode, "{query}");
         assert!(check_sslmode(&url).is_ok(), "{query}");
      }
      assert!(check_sslmode("127.0.0.1:5432").is_ok());
   }

   #[test]
   fn test_upstream_target_parsing_neon_url() {
      let url = "postgresql://neondb_owner:npg_hVqDmCfj53rx@ep-solitary-water-b4uu6e7t.c-6.us-east-2.aws.neon.tech/neondb?sslmode=require&channel_binding=require";
      let target = UpstreamTarget::parse(url);
      assert_eq!(
         target.host,
         "ep-solitary-water-b4uu6e7t.c-6.us-east-2.aws.neon.tech"
      );
      assert_eq!(target.port, 5432);
      assert_eq!(target.user.as_deref(), Some("neondb_owner"));
      assert_eq!(target.password.as_deref(), Some("npg_hVqDmCfj53rx"));
      assert_eq!(target.database.as_deref(), Some("neondb"));
      assert_eq!(target.sslmode, SslMode::Require);
      assert_eq!(
         target.addr(),
         "ep-solitary-water-b4uu6e7t.c-6.us-east-2.aws.neon.tech:5432"
      );
   }

   #[test]
   fn test_upstream_target_parsing_plain_and_encoded() {
      let plain = UpstreamTarget::parse("127.0.0.1:5432");
      assert_eq!(plain.host, "127.0.0.1");
      assert_eq!(plain.port, 5432);
      assert_eq!(plain.sslmode, SslMode::Disable);
      assert!(plain.user.is_none());

      let enc = UpstreamTarget::parse("postgresql://user%40domain:pass%3Aword@host:5433/db%20name");
      assert_eq!(enc.host, "host");
      assert_eq!(enc.port, 5433);
      assert_eq!(enc.user.as_deref(), Some("user@domain"));
      assert_eq!(enc.password.as_deref(), Some("pass:word"));
      assert_eq!(enc.database.as_deref(), Some("db name"));
      assert_eq!(enc.sslmode, SslMode::Prefer);
   }
}
