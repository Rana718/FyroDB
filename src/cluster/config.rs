use super::{HASH_SLOTS, NodeInfo, NodeRole, Slot, SlotRange, Topology};
use std::time::Duration;

/// Prune-pin deadline for pending `CLUSTER MEET` handshakes (retries continue with backoff).
pub const DEFAULT_PENDING_MEET_TIMEOUT: Duration = Duration::from_secs(30);
/// All-times hard upper bound on retained forgotten-node tombstones.
pub const DEFAULT_TOMBSTONE_MAX_ENTRIES: usize = 4096;
/// Default max `CLUSTER MEET`/`FORGET` tombstone changes accepted per window.
pub const DEFAULT_TOMBSTONE_WINDOW_LIMIT: usize = 1024;
/// Default sliding window duration for `CLUSTER MEET`/`FORGET` tombstone rate limiting.
pub const DEFAULT_TOMBSTONE_WINDOW: Duration = Duration::from_secs(60);

#[derive(Debug, Clone)]
pub struct ClusterConfig {
   pub enabled: bool,
   pub local_id: String,
   pub listen_address: String,
   pub topology: Topology,
   pub peer_queue_capacity: usize,
   pub heartbeat_interval: Duration,
   pub suspect_timeout: Duration,
   pub pending_meet_timeout: Duration,
   pub tombstone_window_limit: usize,
   pub tombstone_window: Duration,
   pub failure_quorum: usize,
   pub max_inbound_peers: usize,
   pub auth_token: Option<String>,
   pub replication_log_capacity: usize,
   /// Local replica role in the startup configuration.
   pub is_replica: bool,
   /// Path where cluster topology is auto-saved (nodes.conf style).
   pub nodes_config_file: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterConfigError(pub String);

impl std::fmt::Display for ClusterConfigError {
   fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
      f.write_str(&self.0)
   }
}

impl std::error::Error for ClusterConfigError {}

impl ClusterConfig {
   pub fn disabled() -> Self {
      Self {
         enabled: false,
         local_id: String::new(),
         listen_address: String::new(),
         topology: Topology::default(),
         peer_queue_capacity: 1024,
         heartbeat_interval: Duration::from_secs(2),
         suspect_timeout: Duration::from_secs(6),
         pending_meet_timeout: DEFAULT_PENDING_MEET_TIMEOUT,
         tombstone_window_limit: DEFAULT_TOMBSTONE_WINDOW_LIMIT,
         tombstone_window: DEFAULT_TOMBSTONE_WINDOW,
         failure_quorum: 2,
         max_inbound_peers: 1024,
         auth_token: None,
         replication_log_capacity: 100_000,
         is_replica: false,
         nodes_config_file: "fyrodb-nodes.conf".to_string(),
      }
   }

   pub fn from_env() -> Result<Self, ClusterConfigError> {
      Self::from_env_with_state().map(|(config, _)| config)
   }

   /// `from_env`, also returning the persisted admission and topology state.
   /// That state is read from the same bytes as `topology`, in this one call,
   /// and is `None` when there is no nodes.conf.
   pub(crate) fn from_env_with_state() -> Result<(Self, Option<NodesConfState>), ClusterConfigError>
   {
      let enabled = std::env::var("FYRODB_CLUSTER_ENABLED")
         .ok()
         .is_some_and(|value| matches!(value.to_ascii_lowercase().as_str(), "1" | "true" | "yes"));
      if !enabled {
         return Ok((Self::disabled(), None));
      }

      let nodes_config_file = std::env::var("FYRODB_CLUSTER_CONFIG_FILE")
         .unwrap_or_else(|_| "fyrodb-nodes.conf".to_string());
      // Generated identities are persisted next to nodes.conf so a restart
      // keeps the same ID instead of failing to find itself in the saved
      // topology.
      // The identity, the topology and the admission state all come from one
      // read of nodes.conf (see `load_startup`).
      let startup = load_startup(std::env::var("FYRODB_NODE_ID").ok(), &nodes_config_file)?;
      let local_id = startup.local_id;
      let bind = std::env::var("FYRODB_BIND").unwrap_or_else(|_| "127.0.0.1".into());
      let client_port = env_port("FYRODB_PORT", 8000)?;
      let cluster_port = env_port("FYRODB_CLUSTER_PORT", 18000)?;
      let listen_address = format_host_port(&bind, cluster_port);
      let advertised = std::env::var("FYRODB_ADVERTISE_ADDR").unwrap_or(bind);
      let heartbeat_interval = env_duration("FYRODB_CLUSTER_HEARTBEAT_MS", 2000)?;
      let suspect_timeout = env_duration("FYRODB_CLUSTER_SUSPECT_MS", 6000)?;
      let pending_meet_timeout = env_duration(
         "FYRODB_CLUSTER_MEET_TIMEOUT_MS",
         DEFAULT_PENDING_MEET_TIMEOUT.as_millis() as u64,
      )?;
      let tombstone_window_limit = env_usize(
         "FYRODB_CLUSTER_TOMBSTONE_WINDOW_LIMIT",
         DEFAULT_TOMBSTONE_WINDOW_LIMIT,
      )?
      .max(1);
      if tombstone_window_limit > MAX_PERSISTED_WINDOW_EVENTS {
         return Err(ClusterConfigError(format!(
            "FYRODB_CLUSTER_TOMBSTONE_WINDOW_LIMIT cannot exceed the persisted admission-window cap of {MAX_PERSISTED_WINDOW_EVENTS}"
         )));
      }
      let tombstone_window = env_duration(
         "FYRODB_CLUSTER_TOMBSTONE_WINDOW_MS",
         DEFAULT_TOMBSTONE_WINDOW.as_millis() as u64,
      )?;
      let peer_queue_capacity = env_usize("FYRODB_CLUSTER_QUEUE_CAPACITY", 1024)?.max(1);
      let failure_quorum = env_usize("FYRODB_CLUSTER_FAILURE_QUORUM", 2)?.max(1);
      let max_inbound_peers = env_usize("FYRODB_CLUSTER_MAX_INBOUND", 1024)?.max(1);
      let auth_token = std::env::var("FYRODB_CLUSTER_AUTH")
         .ok()
         .filter(|v| !v.is_empty());
      let replication_log_capacity = env_usize("FYRODB_REPLICATION_LOG_CAPACITY", 100_000)?.max(1);
      if suspect_timeout <= heartbeat_interval {
         return Err(ClusterConfigError(
            "FYRODB_CLUSTER_SUSPECT_MS must exceed FYRODB_CLUSTER_HEARTBEAT_MS".into(),
         ));
      }
      let persisted = startup.state;
      // Without nodes.conf, start unconfigured; wire via CLUSTER MEET /
      // ADDSLOTS.
      let topology = if let Some(state) = &persisted {
         state.topology.clone()
      } else {
         Topology::new(
            1,
            vec![NodeInfo {
               id: local_id.clone(),
               address: format_host_port(&advertised, client_port),
               cluster_address: format_host_port(&advertised, cluster_port),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: Vec::new(),
            }],
         )
      };
      validate_primary_ranges(&topology)?;
      let is_replica = topology
         .nodes
         .iter()
         .any(|node| node.id == local_id && node.role == NodeRole::Replica);
      let config = Self {
         enabled: true,
         local_id,
         listen_address,
         topology,
         peer_queue_capacity,
         heartbeat_interval,
         suspect_timeout,
         pending_meet_timeout,
         tombstone_window_limit,
         tombstone_window,
         failure_quorum,
         max_inbound_peers,
         auth_token,
         replication_log_capacity,
         is_replica,
         nodes_config_file,
      };
      Ok((config, persisted))
   }

   pub fn local_node(&self) -> Option<&NodeInfo> {
      self
         .topology
         .nodes
         .iter()
         .find(|node| node.id == self.local_id)
   }
}

fn format_host_port(host: &str, port: u16) -> String {
   if matches!(
      host.parse::<std::net::IpAddr>(),
      Ok(std::net::IpAddr::V6(_))
   ) {
      format!("[{host}]:{port}")
   } else {
      format!("{host}:{port}")
   }
}

fn env_port(name: &str, default: u16) -> Result<u16, ClusterConfigError> {
   match std::env::var(name) {
      Ok(value) => value
         .parse()
         .map_err(|_| ClusterConfigError(format!("invalid {name}: {value}"))),
      Err(_) => Ok(default),
   }
}

fn env_usize(name: &str, default: usize) -> Result<usize, ClusterConfigError> {
   match std::env::var(name) {
      Ok(value) => value
         .parse()
         .map_err(|_| ClusterConfigError(format!("invalid {name}: {value}"))),
      Err(_) => Ok(default),
   }
}

fn env_duration(name: &str, default_ms: u64) -> Result<Duration, ClusterConfigError> {
   Ok(Duration::from_millis(
      env_usize(name, default_ms as usize)? as u64
   ))
}

fn validate_primary_ranges(topology: &Topology) -> Result<(), ClusterConfigError> {
   let mut owners = vec![None::<&str>; HASH_SLOTS as usize];
   for node in topology
      .nodes
      .iter()
      .filter(|node| node.role == NodeRole::Primary)
   {
      for range in &node.slots {
         for slot in range.start.value()..=range.end.value() {
            if let Some(existing) = owners[slot as usize] {
               return Err(ClusterConfigError(format!(
                  "slot {slot} is assigned to both {existing} and {}",
                  node.id
               )));
            }
            owners[slot as usize] = Some(&node.id);
         }
      }
   }
   Ok(())
}

fn default_node_id() -> String {
   use std::time::{SystemTime, UNIX_EPOCH};
   let nanos = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default()
      .as_nanos();
   format!("{nanos:040x}")
}

/// Upper bound on restored admission-window entries. Saves above this are
/// rejected at load so a damaged or hostile file cannot allocate unbounded
/// history.
pub const MAX_PERSISTED_WINDOW_EVENTS: usize = 100_000;

/// Longest line (newline included) that the loader and the writer accept. The
/// writer checks its own output against this same constant, so anything it
/// saves can be loaded again.
pub const MAX_NODES_CONF_LINE_BYTES: usize = 1024 * 1024;

/// Largest `nodes.conf` the loader reads or the writer produces. The window is
/// already capped in entries; this bounds the topology lines around it.
pub const MAX_NODES_CONF_BYTES: usize = 64 * 1024 * 1024;

/// Largest node-identity sidecar, newline included. A real identity is a short
/// token. The writer and the reader both enforce this one cap.
const MAX_IDENTITY_BYTES: u64 = 4096;

/// First line of every file written with a completeness marker. A file that
/// has this line or the completeness line is a current file and must be whole;
/// only a file with neither is a legacy file.
const NODES_CONF_FORMAT_LINE: &str = "# fyrodb-file-format 1";
/// Prefix shared by the format line and the completeness line.
const NODES_CONF_FILE_PREFIX: &str = "# fyrodb-file-";
const NODES_CONF_META_PREFIX: &str = "# fyrodb-file-meta ";

fn identity_path(nodes_config_file: &str) -> Option<String> {
   if nodes_config_file.is_empty() {
      None
   } else {
      Some(format!("{nodes_config_file}.id"))
   }
}

/// Resolves the local node ID. A generated ID is stored in a sibling
/// `<nodes.conf>.id` file on first start and reused on every later start. An
/// explicit `FYRODB_NODE_ID` must agree with that saved identity: silently
/// starting under a different ID would abandon the saved topology, so a
/// mismatch is a startup error. When the ID file is missing, a `myself` row in
/// an existing nodes.conf can supply the identity (and is then saved).
/// What startup takes from `nodes.conf` and its identity sidecar.
#[derive(Debug, Clone)]
pub(crate) struct StartupNodesConf {
   pub local_id: String,
   /// Topology and admission state from the same bytes that named `local_id`.
   /// `None` when there is no `nodes.conf`.
   pub state: Option<NodesConfState>,
}

/// Resolves the local node ID and loads the persisted state for startup. The
/// file is read once. Its bytes are validated once, and the `myself` check,
/// the topology and the admission state are all taken from that buffer, so a
/// replacement written during startup cannot be applied in part.
pub(crate) fn load_startup(
   explicit: Option<String>,
   nodes_config_file: &str,
) -> Result<StartupNodesConf, ClusterConfigError> {
   load_startup_with(explicit, nodes_config_file, || {})
}

/// `load_startup` with a hook that runs right after nodes.conf is read, so
/// tests can replace the file while startup is in progress.
fn load_startup_with<F: FnOnce()>(
   explicit: Option<String>,
   nodes_config_file: &str,
   after_read: F,
) -> Result<StartupNodesConf, ClusterConfigError> {
   let explicit = explicit
      .map(|id| id.trim().to_owned())
      .filter(|id| !id.is_empty());
   let Some(path) = identity_path(nodes_config_file) else {
      return Ok(StartupNodesConf {
         local_id: explicit.unwrap_or_else(default_node_id),
         state: None,
      });
   };
   let bytes = match read_nodes_conf_snapshot(nodes_config_file) {
      Ok(bytes) => Some(bytes),
      Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
      Err(error) => {
         return Err(ClusterConfigError(format!(
            "cannot read nodes.conf at {nodes_config_file}: {error}"
         )));
      }
   };
   after_read();
   let (legacy, myself) = match &bytes {
      Some(bytes) => {
         let current = validate_nodes_conf_bytes(bytes).map_err(|error| {
            ClusterConfigError(format!(
               "corrupt nodes.conf at {nodes_config_file}: {error}"
            ))
         })?;
         (!current, recover_local_id(bytes))
      }
      None => (false, None),
   };
   // Every way of choosing the ID is checked against the `myself` row of the
   // saved topology, so a sidecar, an explicit ID or a generated ID cannot
   // start the node as a different member than the one nodes.conf describes.
   let (local_id, save_identity) = choose_local_id(explicit, &path, nodes_config_file, myself)?;
   let state = match &bytes {
      Some(bytes) => {
         // Validation above has already checked that the bytes are UTF-8.
         let content = std::str::from_utf8(bytes).map_err(|_| {
            ClusterConfigError(format!(
               "corrupt nodes.conf at {nodes_config_file}: not UTF-8"
            ))
         })?;
         let state = parse_nodes_conf_state(content, &local_id).ok_or_else(|| {
            ClusterConfigError(format!(
               "corrupt nodes.conf at {nodes_config_file}: no valid topology containing local node {local_id}"
            ))
         })?;
         if legacy {
            eprintln!(
               "fyrodb: nodes.conf at {nodes_config_file} has no completeness marker; loading it as a legacy file (the next save writes the marker)"
            );
         }
         Some(state)
      }
      None => None,
   };
   // The identity is saved only after the topology it names has loaded.
   if save_identity {
      save_node_identity(&path, &local_id).map_err(|error| {
         ClusterConfigError(format!("cannot save node identity at {path}: {error}"))
      })?;
   }
   Ok(StartupNodesConf { local_id, state })
}

/// Picks the local ID from the sidecar, the explicit ID or the `myself` row,
/// and checks the choice against that row. Returns the ID and whether it still
/// has to be saved to the sidecar.
fn choose_local_id(
   explicit: Option<String>,
   path: &str,
   nodes_config_file: &str,
   myself: Option<String>,
) -> Result<(String, bool), ClusterConfigError> {
   let saved = read_saved_identity(path)?;
   let id = match (&saved, explicit) {
      (Some(saved), Some(id)) if id != *saved => {
         return Err(ClusterConfigError(format!(
            "FYRODB_NODE_ID {id} conflicts with the saved node identity {saved} at {path}; use {saved} or remove {path} to start a new identity"
         )));
      }
      (Some(saved), _) => saved.clone(),
      (None, Some(id)) => id,
      (None, None) => myself.clone().unwrap_or_else(default_node_id),
   };
   if let Some(myself) = &myself
      && *myself != id
   {
      return Err(ClusterConfigError(format!(
         "node identity {id} conflicts with the myself row {myself} in {nodes_config_file}; use {myself} or move {nodes_config_file} aside to start a new identity"
      )));
   }
   Ok((id, saved.is_none()))
}

/// Test wrapper: the local ID that startup would choose for this path.
#[cfg(test)]
fn resolve_local_id(
   explicit: Option<String>,
   nodes_config_file: &str,
) -> Result<String, ClusterConfigError> {
   load_startup(explicit, nodes_config_file).map(|startup| startup.local_id)
}

/// Reads the sidecar identity, if any. An empty or oversized sidecar is an
/// error rather than a reason to invent a new identity.
fn read_saved_identity(path: &str) -> Result<Option<String>, ClusterConfigError> {
   use std::io::Read;
   let file = match std::fs::File::open(path) {
      Ok(file) => file,
      Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
      Err(error) => {
         return Err(ClusterConfigError(format!(
            "cannot read node identity at {path}: {error}"
         )));
      }
   };
   let mut stored = String::new();
   file
      .take(MAX_IDENTITY_BYTES + 1)
      .read_to_string(&mut stored)
      .map_err(|error| {
         ClusterConfigError(format!("cannot read node identity at {path}: {error}"))
      })?;
   if identity_exceeds_cap(stored.len()) {
      return Err(ClusterConfigError(format!(
         "node identity at {path} is larger than {MAX_IDENTITY_BYTES} bytes; refusing to read it"
      )));
   }
   let saved = stored.trim();
   if saved.is_empty() {
      return Err(ClusterConfigError(format!(
         "empty node identity at {path}; refusing to invent a new ID"
      )));
   }
   Ok(Some(saved.to_owned()))
}

/// Whether a sidecar of this many bytes, newline included, is above the cap.
/// The writer and the reader both use it, so neither accepts what the other
/// refuses.
fn identity_exceeds_cap(len: usize) -> bool {
   len as u64 > MAX_IDENTITY_BYTES
}

/// The ID on the `myself` row of a nodes.conf image.
fn recover_local_id(bytes: &[u8]) -> Option<String> {
   let content = std::str::from_utf8(bytes).ok()?;
   for line in content.lines() {
      let line = line.trim();
      if line.is_empty() || line.starts_with('#') {
         continue;
      }
      let parts: Vec<&str> = line.split_whitespace().collect();
      if parts.len() < 7 {
         continue;
      }
      if parts[2].split(',').any(|flag| flag == "myself") {
         return Some(parts[0].to_owned());
      }
   }
   None
}

fn save_node_identity(path: &str, id: &str) -> std::io::Result<()> {
   let content = format!("{id}\n");
   // Refuse before anything is written, so the reader never sees a sidecar
   // that this node itself saved and then cannot start from.
   if identity_exceeds_cap(content.len()) {
      return Err(std::io::Error::new(
         std::io::ErrorKind::InvalidInput,
         format!(
            "node identity is {} bytes with its newline, above the {MAX_IDENTITY_BYTES}-byte sidecar cap",
            content.len()
         ),
      ));
   }
   let tmp = write_and_sync_temp(path, &content)?;
   if let Err(error) = std::fs::rename(&tmp, path) {
      let _ = std::fs::remove_file(&tmp);
      return Err(error);
   }
   sync_parent_dir(path)
}

fn file_checksum(bytes: &[u8]) -> u64 {
   let mut hash = 0xcbf2_9ce4_8422_2325u64;
   for byte in bytes {
      hash ^= u64::from(*byte);
      hash = hash.wrapping_mul(0x100_0000_01b3);
   }
   hash
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct NodesConfState {
   pub topology: Topology,
   pub pending_meets: std::collections::HashMap<String, u64>,
   pub pending_pin_remaining_ms: std::collections::HashMap<String, u64>,
   pub forgotten_tombstones: std::collections::HashMap<String, u64>,
   /// Ages (milliseconds before load) of recent MEET/FORGET admissions.
   pub tombstone_window_event_age_ms: Vec<u64>,
}

/// Redis-style lines: `<id> <addr>@<caddr> <flags> <master> <epoch>
/// connected <slots...>`; None if missing or unparseable.
pub fn load_nodes_conf(path: &str, local_id: &str) -> Option<Topology> {
   load_nodes_conf_with_pending(path, local_id).map(|(topology, _)| topology)
}

/// Loads `nodes.conf` along with the set of provisional `handshake` peers
/// awaiting their initial `CLUSTER MEET` ID discovery.
pub fn load_nodes_conf_with_pending(
   path: &str,
   local_id: &str,
) -> Option<(Topology, std::collections::HashSet<String>)> {
   load_nodes_conf_state(path, local_id)
      .map(|state| (state.topology, state.pending_meets.into_keys().collect()))
}

/// Loads `nodes.conf` along with pending `handshake` peers, their generations,
/// and persisted forgotten-node tombstones.
pub fn load_nodes_conf_state(path: &str, local_id: &str) -> Option<NodesConfState> {
   // Lenient callers treat corruption as "no state"; startup uses
   // `load_nodes_conf_state_checked` so corruption is rejected, not reset.
   let bytes = read_nodes_conf_snapshot(path).ok()?;
   load_from_snapshot(&bytes, local_id)
      .ok()
      .map(|(state, _)| state)
}

/// Reads a whole `nodes.conf` exactly once. The size is checked against
/// `MAX_NODES_CONF_BYTES` from the file metadata before any buffer is reserved,
/// and the read itself is capped, so a file that grows after the check still
/// cannot exceed the cap. The returned bytes are the only copy that validation
/// and parsing use, so the file cannot change between check and use.
fn read_nodes_conf_snapshot(path: &str) -> std::io::Result<Vec<u8>> {
   use std::io::Read;
   let file = std::fs::File::open(path)?;
   let len = file.metadata()?.len();
   if len > MAX_NODES_CONF_BYTES as u64 {
      return Err(std::io::Error::new(
         std::io::ErrorKind::InvalidData,
         format!("nodes.conf is {len} bytes, above the {MAX_NODES_CONF_BYTES}-byte size cap"),
      ));
   }
   let mut bytes = Vec::with_capacity(len as usize);
   file
      .take(MAX_NODES_CONF_BYTES as u64 + 1)
      .read_to_end(&mut bytes)?;
   if bytes.len() > MAX_NODES_CONF_BYTES {
      return Err(std::io::Error::new(
         std::io::ErrorKind::InvalidData,
         format!(
            "nodes.conf grew above the {MAX_NODES_CONF_BYTES}-byte size cap while it was read"
         ),
      ));
   }
   Ok(bytes)
}

/// Validates and parses one snapshot. Returns the state and whether the file
/// was legacy (no format line and no completeness line).
fn load_from_snapshot(bytes: &[u8], local_id: &str) -> Result<(NodesConfState, bool), String> {
   let current = validate_nodes_conf_bytes(bytes)?;
   // Every line was checked as UTF-8 during validation.
   let content = std::str::from_utf8(bytes).map_err(|_| "nodes.conf is not valid UTF-8")?;
   let state = parse_nodes_conf_state(content, local_id)
      .ok_or_else(|| format!("no valid topology containing local node {local_id}"))?;
   Ok((state, !current))
}

/// Strict loader for startup. A missing file means no persisted admission
/// window (start with an empty one); an unreadable or corrupt file is an error
/// so startup fails instead of silently resetting admission credit. A file
/// with neither the format line nor the completeness line is legacy and is
/// accepted; the next save writes both. Any file with either line must be
/// whole, and a file that fails validation is rejected.
pub fn load_nodes_conf_state_checked(
   path: &str,
   local_id: &str,
) -> Result<Option<NodesConfState>, String> {
   load_nodes_conf_state_checked_with(path, local_id, || {})
}

/// `load_nodes_conf_state_checked` with a hook that runs after the file is read
/// and before it is validated, so tests can change the file mid-load.
fn load_nodes_conf_state_checked_with<F: FnOnce()>(
   path: &str,
   local_id: &str,
   after_read: F,
) -> Result<Option<NodesConfState>, String> {
   let bytes = match read_nodes_conf_snapshot(path) {
      Ok(bytes) => bytes,
      Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
      Err(error) => return Err(format!("cannot read nodes.conf at {path}: {error}")),
   };
   after_read();
   let (state, legacy) = load_from_snapshot(&bytes, local_id)
      .map_err(|error| format!("corrupt nodes.conf at {path}: {error}"))?;
   if legacy {
      eprintln!(
         "fyrodb: nodes.conf at {path} has no completeness marker; loading it as a legacy file (the next save writes the marker)"
      );
   }
   Ok(Some(state))
}

/// Validates a complete `nodes.conf` image. Returns `Ok(true)` for a current
/// file (format line or completeness line present, and both verified) and
/// `Ok(false)` for a legacy file with neither. Every line is bounded before
/// it is inspected, and the marker count and checksum are checked before any
/// caller parses or allocates from the contents.
pub(crate) fn validate_nodes_conf_bytes(bytes: &[u8]) -> Result<bool, String> {
   if bytes.len() > MAX_NODES_CONF_BYTES {
      return Err(format!(
         "nodes.conf is {} bytes, above the {MAX_NODES_CONF_BYTES}-byte size cap",
         bytes.len()
      ));
   }
   let mut line_number = 0usize;
   let mut window_count = 0usize;
   let mut previous_age = None::<u64>;
   // (declared window count, declared checksum, checksum of the lines before it)
   let mut marker = None::<(u64, u64, u64)>;
   let mut file_marker_seen = false;
   let mut prefix_checksum = 0xcbf2_9ce4_8422_2325u64;
   for line in bytes.split_inclusive(|byte| *byte == b'\n') {
      line_number += 1;
      if marker.is_some() {
         return Err("nodes.conf completeness marker is not the last line".into());
      }
      if line.len() > MAX_NODES_CONF_LINE_BYTES {
         return Err(format!(
            "nodes.conf line {line_number} is {} bytes, above the {MAX_NODES_CONF_LINE_BYTES}-byte line cap",
            line.len()
         ));
      }
      let text = std::str::from_utf8(line)
         .map_err(|_| format!("nodes.conf line {line_number} is not valid UTF-8"))?;
      let trimmed = text.trim_end_matches(['\n', '\r']).trim();
      if line_number == 1 && trimmed == NODES_CONF_FORMAT_LINE {
         file_marker_seen = true;
         checksum_bytes(&mut prefix_checksum, line);
         continue;
      }
      if trimmed.is_empty() {
         checksum_bytes(&mut prefix_checksum, line);
         continue;
      }
      if let Some(rest) = trimmed.strip_prefix("# fyrodb-window ") {
         let age_ms = rest.trim().parse::<u64>().map_err(|_| {
            format!("invalid admission window age on line {line_number}: {trimmed:?}")
         })?;
         if let Some(previous) = previous_age
            && age_ms > previous
         {
            return Err(format!(
               "admission window ages are not oldest-first on line {line_number}: {age_ms} after {previous}"
            ));
         }
         previous_age = Some(age_ms);
         window_count += 1;
         if window_count > MAX_PERSISTED_WINDOW_EVENTS {
            return Err(format!(
               "admission window has {window_count} entries, above the persisted cap of {MAX_PERSISTED_WINDOW_EVENTS}"
            ));
         }
         checksum_bytes(&mut prefix_checksum, line);
         continue;
      }
      if trimmed.starts_with("# fyrodb-window") {
         return Err(format!(
            "invalid admission window age on line {line_number}: {trimmed:?}"
         ));
      }
      if trimmed.starts_with(NODES_CONF_FILE_PREFIX) {
         let Some(rest) = trimmed.strip_prefix(NODES_CONF_META_PREFIX) else {
            return Err(format!(
               "unexpected file marker on line {line_number}: {trimmed:?}"
            ));
         };
         // The writer always ends this line with a newline, so a line without
         // one was cut short.
         if !line.ends_with(b"\n") {
            return Err("completeness marker is cut short (truncated file)".into());
         }
         let mut parts = rest.split_whitespace();
         let count = parts
            .next()
            .ok_or_else(|| "missing window count in completeness marker".to_owned())?
            .parse::<u64>()
            .map_err(|_| "invalid window count in completeness marker".to_owned())?;
         let checksum_text = parts
            .next()
            .ok_or_else(|| "missing checksum in completeness marker".to_owned())?;
         if parts.next().is_some() {
            return Err("trailing fields in completeness marker".into());
         }
         let checksum = u64::from_str_radix(checksum_text.trim_start_matches("0x"), 16)
            .map_err(|_| "invalid checksum in completeness marker".to_owned())?;
         if count > MAX_PERSISTED_WINDOW_EVENTS as u64 {
            return Err(format!(
               "completeness marker declares {count} window entries, above the persisted cap of {MAX_PERSISTED_WINDOW_EVENTS}"
            ));
         }
         marker = Some((count, checksum, prefix_checksum));
         file_marker_seen = true;
         continue;
      }
      checksum_bytes(&mut prefix_checksum, line);
   }
   let Some((count, checksum, actual)) = marker else {
      if file_marker_seen {
         return Err(
            "nodes.conf is truncated: it has a format line but no completeness marker".into(),
         );
      }
      return Ok(false);
   };
   if count != window_count as u64 {
      return Err(format!(
         "completeness marker counts {count} window entries but found {window_count}"
      ));
   }
   if actual != checksum {
      return Err(format!(
         "nodes.conf checksum mismatch: marker {checksum:016x}, file {actual:016x}"
      ));
   }
   Ok(true)
}

/// Rejects output the loaders would refuse, so a save fails instead of
/// writing a `nodes.conf` that cannot be reloaded.
pub(crate) fn check_nodes_conf_loadable(content: &str) -> std::io::Result<()> {
   validate_nodes_conf_bytes(content.as_bytes())
      .map(|_| ())
      .map_err(|error| {
         std::io::Error::other(format!(
            "refusing to write nodes.conf that cannot be reloaded: {error}"
         ))
      })
}

fn checksum_bytes(hash: &mut u64, bytes: &[u8]) {
   for byte in bytes {
      *hash ^= u64::from(*byte);
      *hash = hash.wrapping_mul(0x100_0000_01b3);
   }
}

fn parse_nodes_conf_state(content: &str, local_id: &str) -> Option<NodesConfState> {
   let mut nodes = Vec::new();
   let mut pending_ids = std::collections::HashSet::new();
   let mut pending_gens = std::collections::HashMap::new();
   let mut pending_pin_remaining_ms = std::collections::HashMap::new();
   let mut forgotten_tombstones = std::collections::HashMap::new();
   let mut tombstone_window_event_age_ms = Vec::new();
   let mut epoch = 1u64;
   for line in content.lines() {
      let line = line.trim();
      if let Some(rest) = line.strip_prefix("# fyrodb-window ") {
         if let Ok(age_ms) = rest.trim().parse::<u64>() {
            tombstone_window_event_age_ms.push(age_ms);
         }
         continue;
      }
      if let Some(rest) = line.strip_prefix("# fyrodb-tombstone ") {
         let mut parts = rest.split_whitespace();
         if let Some(id) = parts.next()
            && !id.is_empty()
         {
            let gen_val = parts
               .next()
               .and_then(|g| g.parse().ok())
               .unwrap_or(1)
               .max(1);
            assert!(
               forgotten_tombstones.contains_key(id)
                  || forgotten_tombstones.len() < DEFAULT_TOMBSTONE_MAX_ENTRIES,
               "nodes.conf exceeds cluster tombstone capacity (4096); refusing startup rather than discarding FORGET exclusions"
            );
            forgotten_tombstones.insert(id.to_owned(), gen_val);
         }
         continue;
      }
      if let Some(rest) = line.strip_prefix("# fyrodb-pending ") {
         let mut parts = rest.split_whitespace();
         if let Some(id) = parts.next()
            && let Some(gen_s) = parts.next()
            && let Ok(gen_val) = gen_s.parse::<u64>()
            && gen_val > 0
         {
            pending_gens.insert(id.to_owned(), gen_val);
            if let Some(rem_s) = parts.next()
               && let Ok(rem_ms) = rem_s.parse::<u64>()
            {
               pending_pin_remaining_ms.insert(id.to_owned(), rem_ms);
            }
         }
         continue;
      }
      if line.is_empty() || line.starts_with('#') {
         continue;
      }
      let parts: Vec<&str> = line.split_whitespace().collect();
      if parts.len() < 7 {
         continue;
      }
      let id = parts[0];
      let addrs = parts[1];
      let flags = parts[2];
      let master_field = parts[3];
      let node_epoch: u64 = parts[4].parse().unwrap_or(1);
      epoch = epoch.max(node_epoch);
      let (address, cluster_address) = addrs
         .split_once('@')
         .map(|(a, b)| (a.to_owned(), b.to_owned()))
         .unwrap_or_else(|| (addrs.to_owned(), addrs.to_owned()));
      let is_replica = flags.contains("slave") || flags.contains("replica");
      if id != local_id && flags.split(',').any(|flag| flag == "handshake") {
         pending_ids.insert(id.to_owned());
      }
      let replica_of = if is_replica && master_field != "-" {
         Some(master_field.to_owned())
      } else {
         None
      };
      let role = if is_replica {
         NodeRole::Replica
      } else {
         NodeRole::Primary
      };
      let slots = if !is_replica {
         parts[7..]
            .iter()
            .filter_map(|s| {
               if let Some((start, end)) = s.split_once('-') {
                  let s: u16 = start.parse().ok()?;
                  let e: u16 = end.parse().ok()?;
                  SlotRange::new(Slot::new(s)?, Slot::new(e)?)
               } else {
                  let n: u16 = s.parse().ok()?;
                  let slot = Slot::new(n)?;
                  SlotRange::new(slot, slot)
               }
            })
            .collect()
      } else {
         Vec::new()
      };
      nodes.push(NodeInfo {
         id: id.to_owned(),
         address,
         cluster_address,
         role,
         replica_of,
         epoch: node_epoch,
         slots,
      });
   }
   if nodes.is_empty() || !nodes.iter().any(|n| n.id == local_id) {
      return None;
   }
   let pending_meets = pending_ids
      .into_iter()
      .map(|id| {
         let gen_val = pending_gens.get(&id).copied().unwrap_or(0);
         (id, gen_val)
      })
      .collect();
   Some(NodesConfState {
      topology: Topology::new(epoch, nodes),
      pending_meets,
      pending_pin_remaining_ms,
      forgotten_tombstones,
      tombstone_window_event_age_ms,
   })
}

/// Save topology to nodes.conf in Redis-compatible format.
pub fn save_nodes_conf(path: &str, topology: &Topology, local_id: &str) -> std::io::Result<()> {
   save_nodes_conf_with_pending(path, topology, local_id, &std::collections::HashSet::new())
}

/// Save topology to nodes.conf, preserving the `handshake` flag on provisional
/// `CLUSTER MEET` peers so custom-ID discovery survives restarts.
pub fn save_nodes_conf_with_pending(
   path: &str,
   topology: &Topology,
   local_id: &str,
   pending_meets: &std::collections::HashSet<String>,
) -> std::io::Result<()> {
   let pending_map: std::collections::HashMap<String, u64> =
      pending_meets.iter().map(|id| (id.clone(), 0)).collect();
   save_nodes_conf_state(
      path,
      topology,
      local_id,
      &pending_map,
      &std::collections::HashMap::new(),
   )
}

/// Save topology, pending `CLUSTER MEET` metadata, and forgotten-node tombstones
/// atomically and durably (`fsync` temp file + `rename` + `fsync` parent dir).
pub fn save_nodes_conf_state(
   path: &str,
   topology: &Topology,
   local_id: &str,
   pending_meets: &std::collections::HashMap<String, u64>,
   forgotten_tombstones: &std::collections::HashMap<String, u64>,
) -> std::io::Result<()> {
   let content = format_nodes_conf(topology, local_id, pending_meets, forgotten_tombstones);
   save_nodes_conf_durable(path, &content)
}

pub(crate) fn format_nodes_conf(
   topology: &Topology,
   local_id: &str,
   pending_meets: &std::collections::HashMap<String, u64>,
   forgotten_tombstones: &std::collections::HashMap<String, u64>,
) -> String {
   format_nodes_conf_with_pins(
      topology,
      local_id,
      pending_meets,
      None,
      forgotten_tombstones,
      &[],
   )
}

pub(crate) fn format_nodes_conf_with_pins(
   topology: &Topology,
   local_id: &str,
   pending_meets: &std::collections::HashMap<String, u64>,
   pending_pin_remaining_ms: Option<&std::collections::HashMap<String, u64>>,
   forgotten_tombstones: &std::collections::HashMap<String, u64>,
   tombstone_window_event_age_ms: &[u64],
) -> String {
   use std::fmt::Write as FmtWrite;
   let mut content = String::new();
   let _ = writeln!(content, "{NODES_CONF_FORMAT_LINE}");
   for node in &topology.nodes {
      let mut flags = if node.id == local_id {
         if node.role == NodeRole::Replica {
            "myself,slave".to_owned()
         } else {
            "myself,master".to_owned()
         }
      } else if node.role == NodeRole::Replica {
         "slave".to_owned()
      } else {
         "master".to_owned()
      };
      if node.id != local_id && pending_meets.contains_key(&node.id) {
         flags.push_str(",handshake");
      }
      let master = node.replica_of.as_deref().unwrap_or("-");
      let slots: Vec<String> = node
         .slots
         .iter()
         .map(|r| {
            if r.start == r.end {
               r.start.value().to_string()
            } else {
               format!("{}-{}", r.start.value(), r.end.value())
            }
         })
         .collect();
      let _ = writeln!(
         content,
         "{} {}@{} {} {} {} 0 connected {}",
         node.id,
         node.address,
         node.cluster_address,
         flags,
         master,
         node.epoch,
         slots.join(" ")
      );
   }
   let mut sorted_pending: Vec<(&String, u64)> = pending_meets
      .iter()
      .filter(|(id, g)| {
         **g > 0 && id.as_str() != local_id && topology.nodes.iter().any(|n| &n.id == *id)
      })
      .map(|(id, g)| (id, *g))
      .collect();
   sorted_pending.sort_by(|a, b| a.0.cmp(b.0));
   for (id, gen_val) in sorted_pending {
      if let Some(pins) = pending_pin_remaining_ms {
         let rem_ms = pins.get(id.as_str()).copied().unwrap_or(0);
         let _ = writeln!(content, "# fyrodb-pending {id} {gen_val} {rem_ms}");
      } else {
         let _ = writeln!(content, "# fyrodb-pending {id} {gen_val}");
      }
   }
   let mut sorted_tombstones: Vec<(&String, u64)> = forgotten_tombstones
      .iter()
      .map(|(id, g)| (id, *g))
      .collect();
   sorted_tombstones.sort_by(|a, b| a.0.cmp(b.0));
   for (id, gen_val) in sorted_tombstones {
      let _ = writeln!(content, "# fyrodb-tombstone {id} {gen_val}");
   }
   for age_ms in tombstone_window_event_age_ms {
      let _ = writeln!(content, "# fyrodb-window {age_ms}");
   }
   let checksum = file_checksum(content.as_bytes());
   let _ = writeln!(
      content,
      "{NODES_CONF_META_PREFIX}{} {checksum:016x}",
      tombstone_window_event_age_ms.len()
   );
   content
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PersistStep {
   TempWritten,
   FileSynced,
   Renamed,
   DirSynced,
}

fn next_temp_path(path: &str) -> String {
   static NEXT_TMP_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
   let tmp_id = NEXT_TMP_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
   format!("{path}.{}.{tmp_id}.tmp", std::process::id())
}

pub(crate) fn write_and_sync_temp(path: &str, content: &str) -> std::io::Result<String> {
   use std::io::Write;
   let tmp = next_temp_path(path);
   let res = (|| -> std::io::Result<()> {
      let mut file = std::fs::File::create(&tmp)?;
      file.write_all(content.as_bytes())?;
      file.flush()?;
      file.sync_all()
   })();
   if let Err(err) = res {
      let _ = std::fs::remove_file(&tmp);
      return Err(err);
   }
   Ok(tmp)
}

pub(crate) fn sync_parent_dir(path: &str) -> std::io::Result<()> {
   let parent = match std::path::Path::new(path).parent() {
      Some(p) if !p.as_os_str().is_empty() => p,
      _ => std::path::Path::new("."),
   };
   let dir = std::fs::File::open(parent)?;
   #[cfg(unix)]
   dir.sync_all()?;
   #[cfg(not(unix))]
   let _ = dir.sync_all();
   Ok(())
}

fn save_nodes_conf_durable(path: &str, content: &str) -> std::io::Result<()> {
   check_nodes_conf_loadable(content)?;
   let tmp = write_and_sync_temp(path, content)?;
   if let Err(err) = std::fs::rename(&tmp, path) {
      let _ = std::fs::remove_file(&tmp);
      return Err(err);
   }
   sync_parent_dir(path)
}

#[cfg(test)]
pub(crate) fn save_nodes_conf_with_step_hook<F>(
   path: &str,
   topology: &Topology,
   local_id: &str,
   pending_meets: &std::collections::HashMap<String, u64>,
   forgotten_tombstones: &std::collections::HashMap<String, u64>,
   mut on_step: F,
) -> std::io::Result<()>
where
   F: FnMut(PersistStep) -> std::io::Result<()>,
{
   use std::io::Write;
   let content = format_nodes_conf(topology, local_id, pending_meets, forgotten_tombstones);
   let tmp = next_temp_path(path);
   let res = (|| -> std::io::Result<()> {
      let mut file = std::fs::File::create(&tmp)?;
      file.write_all(content.as_bytes())?;
      file.flush()?;
      on_step(PersistStep::TempWritten)?;
      file.sync_all()?;
      on_step(PersistStep::FileSynced)?;
      drop(file);
      std::fs::rename(&tmp, path)?;
      on_step(PersistStep::Renamed)?;
      sync_parent_dir(path)?;
      on_step(PersistStep::DirSynced)?;
      Ok(())
   })();
   if res.is_err() {
      let _ = std::fs::remove_file(&tmp);
   }
   res
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn nodes_conf_round_trip() {
      let topology = Topology::new(
         3,
         vec![
            NodeInfo {
               id: "node-a".into(),
               address: "10.0.0.1:8000".into(),
               cluster_address: "10.0.0.1:18000".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 3,
               slots: vec![SlotRange::new(Slot(0), Slot(8191)).unwrap()],
            },
            NodeInfo {
               id: "node-b".into(),
               address: "10.0.0.2:8000".into(),
               cluster_address: "10.0.0.2:18000".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 3,
               slots: vec![SlotRange::new(Slot(8192), Slot(16383)).unwrap()],
            },
         ],
      );
      let path =
         std::env::temp_dir().join(format!("fyrodb-test-nodes-{}.conf", std::process::id()));
      let path = path.to_str().unwrap();
      save_nodes_conf(path, &topology, "node-a").unwrap();
      let loaded = load_nodes_conf(path, "node-a").unwrap();
      assert_eq!(loaded.nodes.len(), 2);
      assert!(loaded.is_complete());
      let _ = std::fs::remove_file(path);
   }

   #[test]
   fn nodes_conf_round_trips_pending_handshake_flag() {
      let topology = Topology::new(
         2,
         vec![
            NodeInfo {
               id: "joiner".into(),
               address: "127.0.0.1:8000".into(),
               cluster_address: "127.0.0.1:18000".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            },
            NodeInfo {
               id: "127.0.0.1:8001".into(),
               address: "127.0.0.1:8001".into(),
               cluster_address: "127.0.0.1:18001".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 2,
               slots: vec![],
            },
         ],
      );
      let mut pending = std::collections::HashSet::new();
      pending.insert("127.0.0.1:8001".to_owned());
      let path =
         std::env::temp_dir().join(format!("fyrodb-test-handshake-{}.conf", std::process::id()));
      let path_str = path.to_str().unwrap();
      save_nodes_conf_with_pending(path_str, &topology, "joiner", &pending).unwrap();
      let (loaded, loaded_pending) = load_nodes_conf_with_pending(path_str, "joiner").unwrap();
      assert_eq!(loaded.nodes.len(), 2);
      assert_eq!(loaded_pending, pending);
      let _ = std::fs::remove_file(path);
   }

   #[test]
   fn validate_primary_ranges_rejects_overlaps() {
      let topology = Topology::new(
         1,
         vec![
            NodeInfo {
               id: "a".into(),
               address: "a:8000".into(),
               cluster_address: "a:18000".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![SlotRange::new(Slot(0), Slot(9000)).unwrap()],
            },
            NodeInfo {
               id: "b".into(),
               address: "b:8000".into(),
               cluster_address: "b:18000".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![SlotRange::new(Slot(9000), Slot(16383)).unwrap()],
            },
         ],
      );
      assert!(validate_primary_ranges(&topology).is_err());
   }

   #[test]
   fn nodes_conf_durable_write_survives_interruption_at_each_step() {
      let topo_v1 = Topology::new(
         2,
         vec![NodeInfo {
            id: "node-a".into(),
            address: "127.0.0.1:8000".into(),
            cluster_address: "127.0.0.1:18000".into(),
            role: NodeRole::Primary,
            replica_of: None,
            epoch: 2,
            slots: vec![SlotRange::new(Slot(0), Slot(16383)).unwrap()],
         }],
      );
      let topo_v2 = Topology::new(
         3,
         vec![
            topo_v1.nodes[0].clone(),
            NodeInfo {
               id: "node-b".into(),
               address: "127.0.0.1:8001".into(),
               cluster_address: "127.0.0.1:18001".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 3,
               slots: vec![],
            },
         ],
      );
      let path = std::env::temp_dir().join(format!(
         "fyrodb-test-durable-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap();

      let mut recorded_steps = Vec::new();
      save_nodes_conf_with_step_hook(
         path_str,
         &topo_v1,
         "node-a",
         &std::collections::HashMap::new(),
         &std::collections::HashMap::new(),
         |step| {
            recorded_steps.push(step);
            Ok(())
         },
      )
      .unwrap();
      assert_eq!(
         recorded_steps,
         vec![
            PersistStep::TempWritten,
            PersistStep::FileSynced,
            PersistStep::Renamed,
            PersistStep::DirSynced,
         ]
      );

      for (fail_at, expect_v2) in [
         (PersistStep::TempWritten, false),
         (PersistStep::FileSynced, false),
         (PersistStep::Renamed, true),
         (PersistStep::DirSynced, true),
      ] {
         save_nodes_conf(path_str, &topo_v1, "node-a").unwrap();
         let err = save_nodes_conf_with_step_hook(
            path_str,
            &topo_v2,
            "node-a",
            &std::collections::HashMap::new(),
            &std::collections::HashMap::new(),
            |step| {
               if step == fail_at {
                  Err(std::io::Error::other("simulated interruption"))
               } else {
                  Ok(())
               }
            },
         );
         assert!(err.is_err(), "expected failure at {fail_at:?}");
         let loaded = load_nodes_conf(path_str, "node-a")
            .expect("nodes.conf must remain complete after simulated interruption");
         if expect_v2 {
            assert_eq!(loaded.nodes.len(), 2, "expected v2 after {fail_at:?}");
         } else {
            assert_eq!(
               loaded.nodes.len(),
               1,
               "expected v1 before rename at {fail_at:?}"
            );
         }
         assert!(loaded.is_complete());
      }
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn nodes_conf_round_trips_tombstones_and_pending_gens() {
      let topology = Topology::new(
         4,
         vec![
            NodeInfo {
               id: "joiner".into(),
               address: "127.0.0.1:8000".into(),
               cluster_address: "127.0.0.1:18000".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 4,
               slots: vec![],
            },
            NodeInfo {
               id: "127.0.0.1:8002".into(),
               address: "127.0.0.1:8002".into(),
               cluster_address: "127.0.0.1:18002".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 4,
               slots: vec![],
            },
         ],
      );
      let mut pending = std::collections::HashMap::new();
      pending.insert("127.0.0.1:8002".to_owned(), 7);
      let mut tombstones = std::collections::HashMap::new();
      tombstones.insert("node-a".to_owned(), 5);
      let path = std::env::temp_dir().join(format!(
         "fyrodb-test-tombstones-{}.conf",
         std::process::id()
      ));
      let path_str = path.to_str().unwrap();
      save_nodes_conf_state(path_str, &topology, "joiner", &pending, &tombstones).unwrap();
      let loaded = load_nodes_conf_state(path_str, "joiner").unwrap();
      assert_eq!(loaded.topology.nodes.len(), 2);
      assert_eq!(loaded.pending_meets, pending);
      assert_eq!(loaded.forgotten_tombstones, tombstones);
      let _ = std::fs::remove_file(&path);
   }

   fn admission_test_path(tag: &str) -> std::path::PathBuf {
      std::env::temp_dir().join(format!(
         "fyrodb-{tag}-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ))
   }

   fn single_node_topology(id: &str) -> Topology {
      Topology::new(
         1,
         vec![NodeInfo {
            id: id.into(),
            address: "127.0.0.1:8000".into(),
            cluster_address: "127.0.0.1:18000".into(),
            role: NodeRole::Primary,
            replica_of: None,
            epoch: 1,
            slots: vec![],
         }],
      )
   }

   #[test]
   fn missing_admission_file_starts_with_an_empty_window() {
      let path = admission_test_path("missing-window");
      let _ = std::fs::remove_file(&path);
      let loaded = load_nodes_conf_state_checked(path.to_str().unwrap(), "joiner")
         .expect("a missing nodes.conf must be allowed");
      assert!(
         loaded.is_none(),
         "a missing file must not restore any admission events"
      );
   }

   #[test]
   fn corrupt_admission_file_is_rejected_instead_of_reset() {
      let path = admission_test_path("corrupt-window");
      let path_str = path.to_str().unwrap();
      let _ = std::fs::remove_file(&path);
      save_nodes_conf(path_str, &single_node_topology("joiner"), "joiner").unwrap();
      let mut content = std::fs::read_to_string(&path).unwrap();
      content.push_str("# fyrodb-window not-a-number\n");
      std::fs::write(&path, content).unwrap();

      let error = load_nodes_conf_state_checked(path_str, "joiner")
         .expect_err("a corrupt admission window must be rejected at startup");
      assert!(
         error.contains("admission window") || error.contains("marker"),
         "the error must name the corrupt admission metadata: {error}"
      );
      assert!(
         load_nodes_conf_state(path_str, "joiner").is_none(),
         "corrupt admission metadata must not be silently accepted and reset"
      );
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn generated_node_identity_is_persisted_and_reused_across_restarts() {
      let path = admission_test_path("identity");
      let config_path = path.to_str().unwrap();
      let first = resolve_local_id(None, config_path)
         .expect("first start without FYRODB_NODE_ID must generate an identity");
      let identity_path = format!("{config_path}.id");
      assert!(
         std::fs::metadata(&identity_path).is_ok(),
         "the generated identity must be persisted for the next start"
      );
      let second = resolve_local_id(None, config_path)
         .expect("a restart without FYRODB_NODE_ID must reuse its identity");
      assert_eq!(
         first, second,
         "a restart must keep the same generated node ID"
      );
      let _ = std::fs::remove_file(&identity_path);
   }

   fn window_fixture(ages: &[u64]) -> String {
      format_nodes_conf_with_pins(
         &single_node_topology("joiner"),
         "joiner",
         &std::collections::HashMap::new(),
         Some(&std::collections::HashMap::new()),
         &std::collections::HashMap::new(),
         ages,
      )
   }

   fn legacy_content(ages: &[u64]) -> String {
      // Previous-format files ended after the window lines and had neither the
      // format line nor the completeness marker.
      let full = window_fixture(ages);
      let marker = full
         .rfind(NODES_CONF_META_PREFIX)
         .expect("fixture must contain the marker");
      full[..marker]
         .strip_prefix(&format!("{NODES_CONF_FORMAT_LINE}\n"))
         .expect("fixture must start with the format line")
         .to_owned()
   }

   #[test]
   fn markerless_legacy_file_loads_topology_and_window() {
      let path = admission_test_path("legacy-window");
      let path_str = path.to_str().unwrap();
      let ages = [100u64, 80, 60, 40, 20];
      std::fs::write(&path, legacy_content(&ages)).unwrap();
      let loaded = load_nodes_conf_state_checked(path_str, "joiner")
         .expect("a previous-format file must be accepted on upgrade")
         .expect("the legacy file has a valid topology");
      assert_eq!(loaded.topology.nodes.len(), 1);
      assert_eq!(loaded.topology.nodes[0].id, "joiner");
      assert_eq!(loaded.tombstone_window_event_age_ms, ages);
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn wrong_completeness_marker_is_rejected() {
      let path = admission_test_path("wrong-marker");
      let path_str = path.to_str().unwrap();
      let content = window_fixture(&[100, 80]);
      let marker_start = content.rfind(NODES_CONF_META_PREFIX).unwrap();
      let replaced = format!(
         "{}# fyrodb-file-meta 99 deadbeefdeadbeef\n",
         &content[..marker_start]
      );
      std::fs::write(&path, replaced).unwrap();
      let error = load_nodes_conf_state_checked(path_str, "joiner")
         .expect_err("a present but wrong marker must be rejected");
      assert!(
         error.contains("counts") || error.contains("checksum"),
         "the error must name the marker mismatch: {error}"
      );
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn next_save_after_a_legacy_file_writes_the_marker() {
      let path = admission_test_path("legacy-then-save");
      let path_str = path.to_str().unwrap();
      std::fs::write(&path, legacy_content(&[100, 80])).unwrap();
      assert!(
         !std::fs::read_to_string(&path)
            .unwrap()
            .contains(NODES_CONF_META_PREFIX),
         "fixture must start without a marker"
      );
      save_nodes_conf(path_str, &single_node_topology("joiner"), "joiner").unwrap();
      let saved = std::fs::read_to_string(&path).unwrap();
      assert!(
         saved.contains(NODES_CONF_META_PREFIX),
         "the next save must write the completeness marker"
      );
      load_nodes_conf_state_checked(path_str, "joiner")
         .expect("the newly saved file must pass the strict loader");
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn oversized_window_is_rejected_before_the_rest_of_the_file_is_read() {
      let path = admission_test_path("oversized-early");
      let path_str = path.to_str().unwrap();
      let count = MAX_PERSISTED_WINDOW_EVENTS + 1;
      let mut content = Vec::with_capacity(count * 19 + 8);
      for _ in 0..count {
         content.extend_from_slice(b"# fyrodb-window 1\n");
      }
      // Corrupt tail that must never be reached: an implementation that reads
      // the whole file first fails on the invalid UTF-8 instead of the cap.
      content.extend_from_slice(&[0xff, 0xfe]);
      std::fs::write(&path, &content).unwrap();
      let error = load_nodes_conf_state_checked(path_str, "joiner")
         .expect_err("an oversized window must be rejected");
      assert!(
         error.contains("above the persisted cap"),
         "oversized windows must be rejected on the streaming cap check, got: {error}"
      );
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn explicit_identity_matching_the_saved_identity_is_accepted() {
      let path = admission_test_path("identity-match");
      let config_path = path.to_str().unwrap();
      let saved = resolve_local_id(None, config_path).unwrap();
      let explicit = resolve_local_id(Some(saved.clone()), config_path)
         .expect("an explicit ID equal to the saved ID must be accepted");
      assert_eq!(explicit, saved);
      let _ = std::fs::remove_file(format!("{config_path}.id"));
   }

   #[test]
   fn explicit_identity_conflicting_with_the_saved_identity_is_rejected() {
      let path = admission_test_path("identity-conflict");
      let config_path = path.to_str().unwrap();
      let _saved = resolve_local_id(None, config_path).unwrap();
      let error = resolve_local_id(Some("different-node".to_owned()), config_path)
         .expect_err("an explicit ID that differs from the saved ID must be rejected");
      assert!(
         error.0.contains("conflicts with the saved node identity"),
         "the error must explain the identity conflict: {error}"
      );
      let _ = std::fs::remove_file(format!("{config_path}.id"));
   }

   #[test]
   fn oversized_admission_window_is_rejected_on_load() {
      let path = admission_test_path("oversized-window");
      let path_str = path.to_str().unwrap();
      let count = MAX_PERSISTED_WINDOW_EVENTS + 100;
      let ages: Vec<u64> = (0..count).map(|i| (count - i) as u64).collect();
      std::fs::write(&path, window_fixture(&ages)).unwrap();
      let error = load_nodes_conf_state_checked(path_str, "joiner")
         .expect_err("an oversized admission window must be rejected");
      assert!(
         error.contains("above the persisted cap"),
         "the error must name the window cap: {error}"
      );
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn unordered_admission_window_ages_are_rejected() {
      let path = admission_test_path("unordered-window");
      let path_str = path.to_str().unwrap();
      std::fs::write(&path, window_fixture(&[10, 20])).unwrap();
      let error = load_nodes_conf_state_checked(path_str, "joiner")
         .expect_err("out-of-order ages must be rejected or sorted");
      assert!(
         error.contains("oldest-first"),
         "the error must explain the ordering problem: {error}"
      );
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn truncated_current_file_is_rejected_at_every_offset() {
      let path = admission_test_path("truncated-current");
      let path_str = path.to_str().unwrap();
      let content = window_fixture(&[100, 80, 60]);
      std::fs::write(&path, &content).unwrap();
      assert!(
         load_nodes_conf_state_checked(path_str, "joiner")
            .unwrap()
            .is_some(),
         "the complete file must load"
      );
      for cut in 0..content.len() {
         std::fs::write(&path, &content.as_bytes()[..cut]).unwrap();
         let result = load_nodes_conf_state_checked(path_str, "joiner");
         assert!(
            result.is_err(),
            "a current file cut to {cut} of {} bytes loaded instead of being rejected: {:?}",
            content.len(),
            result.map(|state| state.map(|state| state.tombstone_window_event_age_ms))
         );
      }
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn file_over_the_size_cap_is_rejected_before_it_is_read() {
      let path = admission_test_path("size-cap");
      let path_str = path.to_str().unwrap();
      // A sparse file of cap + 1 bytes: rejecting it must not depend on
      // reading or buffering its contents.
      let file = std::fs::File::create(&path).unwrap();
      file.set_len(MAX_NODES_CONF_BYTES as u64 + 1).unwrap();
      drop(file);
      let error = load_nodes_conf_state_checked(path_str, "joiner")
         .expect_err("a file over the size cap must be rejected");
      assert!(
         error.contains("size cap"),
         "the error must name the size cap: {error}"
      );
      assert!(load_nodes_conf_state(path_str, "joiner").is_none());
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn marker_declaring_a_huge_window_count_is_rejected_before_parsing() {
      let path = admission_test_path("huge-count");
      let path_str = path.to_str().unwrap();
      let full = window_fixture(&[100]);
      let marker = full.rfind(NODES_CONF_META_PREFIX).unwrap();
      let content = format!(
         "{}{NODES_CONF_META_PREFIX}{} 0000000000000000\n",
         &full[..marker],
         u64::MAX
      );
      std::fs::write(&path, content).unwrap();
      let error = load_nodes_conf_state_checked(path_str, "joiner")
         .expect_err("a huge declared count must be rejected");
      assert!(
         error.contains("above the persisted cap"),
         "the declared count must be rejected by the cap: {error}"
      );
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn file_changed_after_it_was_read_is_not_applied() {
      let path = admission_test_path("changed-after-read");
      let path_str = path.to_str().unwrap();
      std::fs::write(&path, window_fixture(&[100, 80])).unwrap();
      let loaded = load_nodes_conf_state_checked_with(path_str, "joiner", || {
         // Another writer replaces the file between the read and the use.
         std::fs::write(&path, window_fixture(&[50, 40, 30])).unwrap();
      })
      .expect("the snapshot that was read is valid")
      .expect("the file exists");
      assert_eq!(
         loaded.tombstone_window_event_age_ms,
         vec![100, 80],
         "the loader must apply the bytes it validated, not the replacement"
      );
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn sidecar_identity_that_disagrees_with_nodes_conf_is_rejected_at_start() {
      let path = admission_test_path("sidecar-mismatch");
      let config_path = path.to_str().unwrap();
      save_nodes_conf(config_path, &single_node_topology("node-a"), "node-a").unwrap();
      std::fs::write(format!("{config_path}.id"), "node-b\n").unwrap();
      let error = resolve_local_id(None, config_path)
         .expect_err("a sidecar that names another member must stop startup");
      assert!(
         error.0.contains("myself row node-a"),
         "the error must name the saved member: {error}"
      );
      let _ = std::fs::remove_file(format!("{config_path}.id"));
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn explicit_identity_that_disagrees_with_nodes_conf_is_rejected_without_a_sidecar() {
      let path = admission_test_path("explicit-mismatch");
      let config_path = path.to_str().unwrap();
      save_nodes_conf(config_path, &single_node_topology("node-a"), "node-a").unwrap();
      let error = resolve_local_id(Some("node-b".to_owned()), config_path)
         .expect_err("an explicit ID that is not the saved member must stop startup");
      assert!(
         error.0.contains("myself row node-a"),
         "the error must name the saved member: {error}"
      );
      assert!(
         std::fs::metadata(format!("{config_path}.id")).is_err(),
         "a rejected identity must not be persisted"
      );
      let _ = std::fs::remove_file(&path);
   }

   fn saved_row_len(id: &str) -> usize {
      let content = format_nodes_conf(
         &single_node_topology(id),
         id,
         &std::collections::HashMap::new(),
         &std::collections::HashMap::new(),
      );
      content
         .split_inclusive('\n')
         .find(|line| line.starts_with(id))
         .expect("the node row is present")
         .len()
   }

   #[test]
   fn node_line_over_the_line_cap_is_rejected_before_it_is_written() {
      let path = admission_test_path("line-cap-write");
      let path_str = path.to_str().unwrap();
      let id = "x".repeat(MAX_NODES_CONF_LINE_BYTES);
      let error = save_nodes_conf(path_str, &single_node_topology(&id), &id)
         .expect_err("a node row above the line cap must not be written");
      assert!(
         error.to_string().contains("line cap"),
         "the error must name the line cap: {error}"
      );
      assert!(
         !path.exists(),
         "nothing may be written for an unloadable file"
      );
   }

   #[test]
   fn node_line_at_the_line_cap_round_trips() {
      let path = admission_test_path("line-cap-exact");
      let path_str = path.to_str().unwrap();
      // Size the identity so its whole row, newline included, is exactly the cap.
      let base = saved_row_len("x") - 1;
      let id = "x".repeat(MAX_NODES_CONF_LINE_BYTES - base);
      assert_eq!(saved_row_len(&id), MAX_NODES_CONF_LINE_BYTES);
      save_nodes_conf(path_str, &single_node_topology(&id), &id)
         .expect("a row at the cap must be written");
      let loaded = load_nodes_conf_state_checked(path_str, &id)
         .expect("a row at the cap must load")
         .expect("the file exists");
      assert_eq!(loaded.topology.nodes[0].id, id);
      let _ = std::fs::remove_file(&path);
   }

   fn descending_ages(count: usize) -> Vec<u64> {
      (0..count).map(|i| (count - i) as u64).collect()
   }

   #[test]
   fn window_at_the_persisted_cap_is_written_and_loads() {
      let path = admission_test_path("window-at-cap");
      let path_str = path.to_str().unwrap();
      let content = window_fixture(&descending_ages(MAX_PERSISTED_WINDOW_EVENTS));
      save_nodes_conf_durable(path_str, &content).expect("a window at the cap must be written");
      let loaded = load_nodes_conf_state_checked(path_str, "joiner")
         .expect("a window at the cap must load")
         .expect("the file exists");
      assert_eq!(
         loaded.tombstone_window_event_age_ms.len(),
         MAX_PERSISTED_WINDOW_EVENTS
      );
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn window_over_the_persisted_cap_is_rejected_by_writer_and_reader() {
      let path = admission_test_path("window-over-cap");
      let path_str = path.to_str().unwrap();
      let content = window_fixture(&descending_ages(MAX_PERSISTED_WINDOW_EVENTS + 1));
      let error = save_nodes_conf_durable(path_str, &content)
         .expect_err("a window one over the cap must not be written");
      assert!(
         error.to_string().contains("persisted cap"),
         "the writer must name the cap: {error}"
      );
      assert!(!path.exists());
      // The reader rejects the same image if it is presented anyway.
      assert!(
         validate_nodes_conf_bytes(content.as_bytes())
            .unwrap_err()
            .contains("persisted cap")
      );
   }

   fn startup_topology(epoch: u64, split: u16) -> Topology {
      Topology::new(
         epoch,
         vec![
            NodeInfo {
               id: "node-a".into(),
               address: "127.0.0.1:8000".into(),
               cluster_address: "127.0.0.1:18000".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch,
               slots: vec![SlotRange::new(Slot(0), Slot(split)).unwrap()],
            },
            NodeInfo {
               id: "node-b".into(),
               address: "127.0.0.2:8000".into(),
               cluster_address: "127.0.0.2:18000".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch,
               slots: vec![SlotRange::new(Slot(split + 1), Slot(16383)).unwrap()],
            },
         ],
      )
   }

   fn startup_fixture(epoch: u64, split: u16, pending: bool, window: &[u64]) -> String {
      let mut pending_meets = std::collections::HashMap::new();
      let mut tombstones = std::collections::HashMap::new();
      if pending {
         pending_meets.insert("node-b".to_owned(), 1u64);
         tombstones.insert("gone".to_owned(), 2u64);
      }
      format_nodes_conf_with_pins(
         &startup_topology(epoch, split),
         "node-a",
         &pending_meets,
         Some(&std::collections::HashMap::new()),
         &tombstones,
         window,
      )
   }

   #[test]
   fn startup_applies_one_read_when_the_file_is_replaced_during_startup() {
      let path = admission_test_path("startup-one-read");
      let path_str = path.to_str().unwrap();
      let sidecar = format!("{path_str}.id");
      let original = startup_fixture(5, 8191, true, &[100, 80]);
      let replacement = startup_fixture(9, 100, false, &[50, 40, 30]);
      std::fs::write(&path, &original).unwrap();
      let expected = load_nodes_conf_state_checked(path_str, "node-a")
         .expect("the original file is valid")
         .expect("the file exists");
      let startup = load_startup_with(Some("node-a".to_owned()), path_str, || {
         // Another writer replaces the file while startup is running.
         std::fs::write(&path, &replacement).unwrap();
      })
      .expect("startup must load the snapshot it read");
      assert_eq!(startup.local_id, "node-a");
      assert_eq!(
         startup.state,
         Some(expected),
         "startup must apply one consistent version: the bytes it read, not a mix or the replacement"
      );
      let _ = std::fs::remove_file(&sidecar);
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn identity_sidecar_cap_is_enforced_by_writer_and_reader() {
      let path = admission_test_path("identity-cap");
      let config_path = path.to_str().unwrap();
      let sidecar = format!("{config_path}.id");
      // A sidecar of exactly the cap, newline included, must round-trip.
      let at_cap = "a".repeat(MAX_IDENTITY_BYTES as usize - 1);
      save_node_identity(&sidecar, &at_cap).expect("a sidecar at the cap must be written");
      assert_eq!(
         read_saved_identity(&sidecar).expect("a sidecar at the cap must be read"),
         Some(at_cap.clone())
      );
      assert_eq!(
         resolve_local_id(None, config_path).expect("startup must accept a sidecar at the cap"),
         at_cap
      );
      // One byte over the cap is refused by the writer before anything is written.
      let over = "a".repeat(MAX_IDENTITY_BYTES as usize);
      let over_sidecar = format!("{config_path}.over.id");
      save_node_identity(&over_sidecar, &over)
         .expect_err("a sidecar over the cap must not be written");
      assert!(
         !std::path::Path::new(&over_sidecar).exists(),
         "nothing may be written for an unreadable sidecar"
      );
      // The reader refuses the same over-cap sidecar if it is already on disk.
      std::fs::write(&over_sidecar, format!("{over}\n")).unwrap();
      read_saved_identity(&over_sidecar).expect_err("a sidecar over the cap must not be read");
      // Startup with an over-cap explicit identity fails and persists nothing.
      let fresh = admission_test_path("identity-cap-explicit");
      let fresh_str = fresh.to_str().unwrap();
      resolve_local_id(Some(over.clone()), fresh_str)
         .expect_err("an over-cap identity must stop startup");
      assert!(
         !std::path::Path::new(&format!("{fresh_str}.id")).exists(),
         "an over-cap identity must not be persisted"
      );
      let _ = std::fs::remove_file(&sidecar);
      let _ = std::fs::remove_file(&over_sidecar);
      let _ = std::fs::remove_file(&path);
   }
}
