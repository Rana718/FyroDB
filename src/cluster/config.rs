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
      let enabled = std::env::var("FYRODB_CLUSTER_ENABLED")
         .ok()
         .is_some_and(|value| matches!(value.to_ascii_lowercase().as_str(), "1" | "true" | "yes"));
      if !enabled {
         return Ok(Self::disabled());
      }

      let nodes_config_file = std::env::var("FYRODB_CLUSTER_CONFIG_FILE")
         .unwrap_or_else(|_| "fyrodb-nodes.conf".to_string());
      // Generated identities are persisted next to nodes.conf so a restart
      // keeps the same ID instead of failing to find itself in the saved
      // topology.
      let local_id = resolve_local_id(std::env::var("FYRODB_NODE_ID").ok(), &nodes_config_file)?;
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
      // Without nodes.conf, start unconfigured; wire via CLUSTER MEET /
      // ADDSLOTS.
      let topology = if let Some(t) = load_nodes_conf(&nodes_config_file, &local_id) {
         t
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
      Ok(Self {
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
      })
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

const NODES_CONF_META_PREFIX: &str = "# fyrodb-file-meta ";

fn identity_path(nodes_config_file: &str) -> Option<String> {
   if nodes_config_file.is_empty() {
      None
   } else {
      Some(format!("{nodes_config_file}.id"))
   }
}

/// Resolves the local node ID. An explicit `FYRODB_NODE_ID` always wins; a
/// generated ID is stored in a sibling `<nodes.conf>.id` file on first start
/// and reused on every later start. When the ID file is missing, a `myself`
/// row in an existing nodes.conf can supply the identity (and is then saved).
fn resolve_local_id(
   explicit: Option<String>,
   nodes_config_file: &str,
) -> Result<String, ClusterConfigError> {
   if let Some(id) = explicit {
      let id = id.trim();
      if !id.is_empty() {
         return Ok(id.to_owned());
      }
   }
   if let Some(path) = identity_path(nodes_config_file) {
      match std::fs::read_to_string(&path) {
         Ok(stored) => {
            let id = stored.trim();
            if id.is_empty() {
               return Err(ClusterConfigError(format!(
                  "empty node identity at {path}; refusing to invent a new ID"
               )));
            }
            return Ok(id.to_owned());
         }
         Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
         Err(error) => {
            return Err(ClusterConfigError(format!(
               "cannot read node identity at {path}: {error}"
            )));
         }
      }
      if let Some(recovered) = recover_local_id_from_nodes_conf(nodes_config_file) {
         save_node_identity(&path, &recovered).map_err(|error| {
            ClusterConfigError(format!("cannot save node identity at {path}: {error}"))
         })?;
         return Ok(recovered);
      }
   }
   let id = default_node_id();
   if let Some(path) = identity_path(nodes_config_file) {
      save_node_identity(&path, &id).map_err(|error| {
         ClusterConfigError(format!("cannot save node identity at {path}: {error}"))
      })?;
   }
   Ok(id)
}

fn recover_local_id_from_nodes_conf(path: &str) -> Option<String> {
   let content = std::fs::read_to_string(path).ok()?;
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
   let tmp = write_and_sync_temp(path, &format!("{id}\n"))?;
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

#[derive(Debug, Clone, Default)]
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
   // Legacy fixtures without the completeness marker stay readable here; a
   // marker that is present is always verified.
   let content = std::fs::read_to_string(path).ok()?;
   validate_admission_metadata(&content, false).ok()?;
   parse_nodes_conf_state(&content, local_id)
}

/// Strict loader for startup. A missing file means no persisted admission
/// window (start with an empty one); an unreadable or corrupt file is an error
/// so startup fails instead of silently resetting admission credit.
pub fn load_nodes_conf_state_checked(
   path: &str,
   local_id: &str,
) -> Result<Option<NodesConfState>, String> {
   let content = match std::fs::read_to_string(path) {
      Ok(content) => content,
      Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
      Err(error) => return Err(format!("cannot read nodes.conf at {path}: {error}")),
   };
   validate_admission_metadata(&content, true)
      .map_err(|error| format!("corrupt nodes.conf at {path}: {error}"))?;
   match parse_nodes_conf_state(&content, local_id) {
      Some(state) => Ok(Some(state)),
      None => Err(format!(
         "corrupt nodes.conf at {path}: no valid topology containing local node {local_id}"
      )),
   }
}

/// Rejects malformed admission-window metadata instead of silently dropping
/// the line and replenishing credit on restart. When `require_marker` is set,
/// the trailing completeness marker must be present, last, and match both the
/// window-entry count and the checksum of the file before it, so a truncated
/// file can never silently restore a partial window.
fn validate_admission_metadata(content: &str, require_marker: bool) -> Result<(), String> {
   let chunks: Vec<&str> = content.split_inclusive('\n').collect();
   let mut window_count = 0usize;
   let mut previous_age = None::<u64>;
   let mut marker = None::<(usize, u64, u64)>;
   for (index, chunk) in chunks.iter().enumerate() {
      let line = chunk.trim_end_matches(['\n', '\r']).trim();
      if line.is_empty() {
         continue;
      }
      if let Some(rest) = line.strip_prefix("# fyrodb-window ") {
         let age_ms = rest.trim().parse::<u64>().map_err(|_| {
            format!(
               "invalid admission window age on line {}: {line:?}",
               index + 1
            )
         })?;
         if let Some(previous) = previous_age
            && age_ms > previous
         {
            return Err(format!(
               "admission window ages are not oldest-first on line {}: {age_ms} after {previous}",
               index + 1
            ));
         }
         previous_age = Some(age_ms);
         window_count += 1;
         continue;
      }
      if line.starts_with("# fyrodb-window") {
         return Err(format!(
            "invalid admission window age on line {}: {line:?}",
            index + 1
         ));
      }
      if let Some(rest) = line.strip_prefix(NODES_CONF_META_PREFIX) {
         if marker.is_some() {
            return Err("multiple nodes.conf completeness markers".into());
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
         marker = Some((index, count, checksum));
      }
   }
   if window_count > MAX_PERSISTED_WINDOW_EVENTS {
      return Err(format!(
         "admission window has {window_count} entries, above the persisted cap of {MAX_PERSISTED_WINDOW_EVENTS}"
      ));
   }
   let Some((index, count, checksum)) = marker else {
      if require_marker {
         return Err("missing nodes.conf completeness marker".into());
      }
      return Ok(());
   };
   if index + 1 != chunks.len() {
      return Err("nodes.conf completeness marker is not the last line".into());
   }
   if count != window_count as u64 {
      return Err(format!(
         "completeness marker counts {count} window entries but found {window_count}"
      ));
   }
   let prefix_len: usize = chunks[..index].iter().map(|chunk| chunk.len()).sum();
   let actual = file_checksum(&content.as_bytes()[..prefix_len]);
   if actual != checksum {
      return Err(format!(
         "nodes.conf checksum mismatch: marker {checksum:016x}, file {actual:016x}"
      ));
   }
   Ok(())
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
         error.contains("admission window"),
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

   #[test]
   fn truncated_admission_files_are_rejected_or_restore_the_full_window() {
      let path = admission_test_path("truncated-window");
      let path_str = path.to_str().unwrap();
      let ages = [100u64, 80, 60, 40, 20];
      let content = window_fixture(&ages);
      for cut in 1..content.len() {
         std::fs::write(&path, &content[..cut]).unwrap();
         match load_nodes_conf_state_checked(path_str, "joiner") {
            Ok(Some(state)) => assert_eq!(
               state.tombstone_window_event_age_ms.len(),
               ages.len(),
               "a truncated file at byte {cut} restored a partial window"
            ),
            Ok(None) => panic!("truncated file at byte {cut} was treated as missing"),
            Err(_) => {}
         }
      }
      std::fs::write(&path, &content).unwrap();
      let loaded =
         load_nodes_conf_state_checked(path_str, "joiner").expect("the complete file must load");
      assert_eq!(
         loaded.unwrap().tombstone_window_event_age_ms.len(),
         ages.len()
      );
      let _ = std::fs::remove_file(&path);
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
}
