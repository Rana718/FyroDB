use crate::parse_int;
use crate::storage::rdb;
use crate::storage::store::{Policy, Store};
use crate::utils::resp;
use crate::utils::util::{glob_match, parse_memory_size};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

static BGSAVE_IN_PROGRESS: AtomicBool = AtomicBool::new(false);

/// Ends the background save however it ends, also when it never began.
struct BgsaveRunning;

impl Drop for BgsaveRunning {
   fn drop(&mut self) {
      BGSAVE_IN_PROGRESS.store(false, Ordering::Release);
   }
}

pub(crate) fn bgsave_in_progress() -> bool {
   BGSAVE_IN_PROGRESS.load(Ordering::Relaxed)
}

pub fn ping(parts: &[&str], out: &mut Vec<u8>) {
   match parts {
      [_] => out.extend_from_slice(resp::PONG),
      [_, msg] => resp::write_bulk(out, msg),
      _ => resp::write_wrong_args(out, "ping"),
   }
}

pub fn echo(parts: &[&str], out: &mut Vec<u8>) {
   match parts {
      [_, msg] => resp::write_bulk(out, msg),
      _ => resp::write_wrong_args(out, "echo"),
   }
}

pub fn info(store: &Store, out: &mut Vec<u8>) {
   resp::write_bulk(out, &store.info());
}

// DBCACHE STATS exposes the PostgreSQL proxy's cache counters over RESP.
// DBCACHE PURGE drops all cached database query entries and index markers.
pub fn dbcache_cmd(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let Some(manager) = store.dbcache_manager() else {
      resp::write_err(out, "dbcache is not enabled");
      return;
   };
   let Some(sub) = parts.get(1) else {
      return resp::write_err(out, "unknown DBCACHE subcommand");
   };
   if sub.eq_ignore_ascii_case("STATS") && parts.len() == 2 {
      let stats = manager.stats();
      resp::write_array_header(out, stats.len() * 2);
      for (name, value) in stats {
         resp::write_bulk(out, name);
         resp::write_integer(out, i64::try_from(value).unwrap_or(i64::MAX));
      }
   } else if sub.eq_ignore_ascii_case("STATS") {
      resp::write_wrong_args(out, "dbcache stats");
   } else if sub.eq_ignore_ascii_case("PURGE") || sub.eq_ignore_ascii_case("FLUSH") {
      let flushed = manager.flush_all("db:");
      resp::write_integer(out, flushed as i64);
   } else {
      resp::write_err(out, "unknown DBCACHE subcommand");
   }
}

// PURGE DB purges all database query cache entries without affecting normal keys.
pub fn purge_cmd(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let Some(manager) = store.dbcache_manager() else {
      resp::write_err(out, "dbcache is not enabled");
      return;
   };
   match parts {
      [_, target]
         if target.eq_ignore_ascii_case("DB") || target.eq_ignore_ascii_case("DBCACHE") =>
      {
         let flushed = manager.flush_all("db:");
         resp::write_integer(out, flushed as i64);
      }
      [_] => {
         let flushed = manager.flush_all("db:");
         resp::write_integer(out, flushed as i64);
      }
      _ => resp::write_wrong_args(out, "purge db"),
   }
}

pub fn flush(store: &Store, out: &mut Vec<u8>) {
   store.flush();
   resp::write_ok(out);
}

pub fn dbsize(store: &Store, out: &mut Vec<u8>) {
   resp::write_integer(out, store.dbsize() as i64);
}

pub fn type_of(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key] => resp::write_simple(out, store.type_of(key)),
      _ => resp::write_wrong_args(out, "type"),
   }
}

pub fn bgsave(store: &Arc<Store>, out: &mut Vec<u8>) {
   if BGSAVE_IN_PROGRESS.swap(true, Ordering::AcqRel) {
      return resp::write_err(out, "Background save already in progress");
   }
   let store = Arc::clone(store);
   let path = std::env::var("FYRODB_RDB_PATH").unwrap_or_else(|_| "fyrodb.rdb".to_string());
   let running = BgsaveRunning;
   let started = std::thread::Builder::new()
      .name("fyrodb-bgsave".into())
      .spawn(move || {
         let _running = running;
         match rdb::save(&store, &path) {
            Ok(()) => eprintln!("[rdb] BGSAVE complete"),
            Err(e) => eprintln!("[rdb] BGSAVE error: {e}"),
         }
      });
   match started {
      Ok(_) => resp::write_simple(out, "Background saving started"),
      Err(e) => {
         rdb::note_save_result(false);
         eprintln!("[rdb] BGSAVE could not start: {e}");
         resp::write_err(out, &format!("Background save could not start: {e}"));
      }
   }
}

pub fn time(_parts: &[&str], out: &mut Vec<u8>) {
   use std::time::{SystemTime, UNIX_EPOCH};
   let now = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default();
   let mut buf1 = [0u8; 20];
   let mut buf2 = [0u8; 20];
   let secs = crate::utils::int_format::write_u64_to(&mut buf1, now.as_secs());
   let micros = crate::utils::int_format::write_u64_to(&mut buf2, now.subsec_micros() as u64);
   resp::write_array_header(out, 2);
   resp::write_bulk(out, secs);
   resp::write_bulk(out, micros);
}

pub fn flushall(store: &Store, out: &mut Vec<u8>) {
   store.flush();
   resp::write_ok(out);
}

pub fn flushdb(store: &Store, out: &mut Vec<u8>) {
   store.flush();
   resp::write_ok(out);
}

pub fn save(store: &Arc<Store>, out: &mut Vec<u8>) {
   let path = std::env::var("FYRODB_RDB_PATH").unwrap_or_else(|_| "fyrodb.rdb".to_string());
   match crate::storage::rdb::save(store, &path) {
      Ok(()) => resp::write_ok(out),
      Err(e) => resp::write_err(out, &format!("save failed: {e}")),
   }
}

pub fn lastsave(_parts: &[&str], out: &mut Vec<u8>) {
   resp::write_integer(out, rdb::last_save() as i64);
}

pub fn command_cmd(parts: &[&str], out: &mut Vec<u8>) {
   match parts {
      [_] => {
         resp::write_array_header(out, 0);
      }
      [_, sub] if sub.eq_ignore_ascii_case("COUNT") => {
         let total = crate::commands::ComdType::COUNT + crate::commands::registry::command_count();
         resp::write_integer(out, total as i64);
      }
      [_, sub, ..] if sub.eq_ignore_ascii_case("INFO") => {
         resp::write_array_header(out, 0);
      }
      [_, sub, ..] if sub.eq_ignore_ascii_case("DOCS") => {
         resp::write_array_header(out, 0);
      }
      _ => resp::write_array_header(out, 0),
   }
}

pub(crate) fn resolve_socket_addrs(address: &str) -> Vec<std::net::SocketAddr> {
   if let Ok(parsed) = address.parse::<std::net::SocketAddr>() {
      return vec![parsed];
   }
   use std::net::ToSocketAddrs;
   address
      .to_socket_addrs()
      .map(|iter| iter.collect())
      .unwrap_or_default()
}

fn canonical_ip(ip: std::net::IpAddr) -> std::net::IpAddr {
   match ip {
      std::net::IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
         Some(v4) => std::net::IpAddr::V4(v4),
         None => std::net::IpAddr::V6(v6),
      },
      v4 => v4,
   }
}

#[allow(unsafe_code)]
fn local_interface_ips() -> Vec<std::net::IpAddr> {
   #[cfg(unix)]
   {
      let mut ips = Vec::new();
      let mut ifap: *mut libc::ifaddrs = std::ptr::null_mut();
      // SAFETY: `getifaddrs` initializes `ifap` on success (0) and `freeifaddrs` frees it.
      if unsafe { libc::getifaddrs(&mut ifap) } != 0 || ifap.is_null() {
         return ips;
      }
      let mut cur = ifap;
      while !cur.is_null() {
         // SAFETY: `cur` is a non-null node in the linked list returned by `getifaddrs`.
         let ifa = unsafe { &*cur };
         if !ifa.ifa_addr.is_null() {
            // SAFETY: `ifa_addr` points to a valid `sockaddr` whose `sa_family` selects its layout.
            let family = i32::from(unsafe { (*ifa.ifa_addr).sa_family });
            if family == libc::AF_INET {
               // SAFETY: `sa_family == AF_INET` guarantees `sockaddr_in` layout.
               let addr = unsafe { &*(ifa.ifa_addr as *const libc::sockaddr_in) };
               ips.push(std::net::IpAddr::V4(std::net::Ipv4Addr::from(
                  u32::from_be(addr.sin_addr.s_addr),
               )));
            } else if family == libc::AF_INET6 {
               // SAFETY: `sa_family == AF_INET6` guarantees `sockaddr_in6` layout.
               let addr = unsafe { &*(ifa.ifa_addr as *const libc::sockaddr_in6) };
               ips.push(std::net::IpAddr::V6(std::net::Ipv6Addr::from(
                  addr.sin6_addr.s6_addr,
               )));
            }
         }
         cur = ifa.ifa_next;
      }
      // SAFETY: `ifap` was allocated by `getifaddrs`.
      unsafe { libc::freeifaddrs(ifap) };
      ips
   }
   #[cfg(not(unix))]
   {
      vec![
         std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
         std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST),
      ]
   }
}

// Wildcard listeners treat all 127.0.0.0/8 (and ::1) plus getifaddrs() IPs
// as local, matching kernel loopback routing without netlink enumeration.
fn socket_addrs_match(
   target: std::net::SocketAddr,
   existing: std::net::SocketAddr,
   existing_is_listener: bool,
   local_ips: &[std::net::IpAddr],
) -> bool {
   if target.port() != existing.port() {
      return false;
   }
   let target_ip = canonical_ip(target.ip());
   let existing_ip = canonical_ip(existing.ip());
   if target_ip == existing_ip {
      return true;
   }
   if existing_is_listener {
      match existing.ip() {
         std::net::IpAddr::V4(ip) if ip.is_unspecified() => {
            return target_ip.is_ipv4()
               && (target_ip.is_unspecified()
                  || target_ip.is_loopback()
                  || local_ips
                     .iter()
                     .any(|&local| canonical_ip(local) == target_ip));
         }
         std::net::IpAddr::V6(ip) if ip.is_unspecified() => {
            return target_ip.is_unspecified()
               || target_ip.is_loopback()
               || local_ips
                  .iter()
                  .any(|&local| canonical_ip(local) == target_ip);
         }
         _ => {}
      }
   }
   false
}

fn parse_slots(parts: &[&str]) -> Option<Vec<crate::cluster::Slot>> {
   let slot = |raw: &&str| crate::cluster::Slot::new(raw.parse().ok()?);
   parts.iter().map(slot).collect()
}

/// Every slot of the `start end` pairs, `None` for a number past the last slot.
fn parse_slot_ranges(parts: &[&str]) -> Option<Vec<Option<crate::cluster::Slot>>> {
   let mut slots = Vec::new();
   for [start, end] in parts.as_chunks::<2>().0 {
      let range = start.parse::<u16>().ok()?..=end.parse().ok()?;
      slots.extend(range.map(crate::cluster::Slot::new));
   }
   Some(slots)
}

pub fn cluster_cmd(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let cluster = &store.cluster;
   if !cluster.enabled {
      return resp::write_err(out, "This instance has cluster support disabled");
   }

   let sub = match parts.get(1) {
      Some(s) => *s,
      None => return resp::write_wrong_args(out, "cluster"),
   };

   if sub.eq_ignore_ascii_case("MYID") {
      return resp::write_bulk(out, &cluster.local_id);
   }

   if sub.eq_ignore_ascii_case("INFO") {
      let topology = store.cluster_topology();
      let (mut healthy, mut suspect, mut failed) = (0, 0, 0);
      let (mut primary_count, mut links, mut my_epoch) = (0, 0, 0);
      let has_peers = store.has_peer_manager();
      for node in &topology.nodes {
         let local = node.id == cluster.local_id;
         if local {
            my_epoch = node.epoch;
         }
         let connected = !local
            && store.peer_health(&node.id).is_some_and(|health| {
               matches!(
                  health.state,
                  crate::cluster::PeerState::Connected | crate::cluster::PeerState::Healthy
               ) && health
                  .last_pong_at
                  .or(health.connected_at)
                  .is_some_and(|at| at.elapsed() < cluster.suspect_timeout)
            });
         links += usize::from(connected);
         if node.role != crate::cluster::NodeRole::Primary {
            continue;
         }
         primary_count += 1;
         let slots: usize = node
            .slots
            .iter()
            .map(|r| usize::from(r.end.value() - r.start.value()) + 1)
            .sum();
         if local || !has_peers || connected {
            healthy += slots;
         } else if store
            .cluster_state_ref()
            .failure_report_count(&node.id, topology.epoch)
            >= store.cluster_state_ref().votes_needed()
         {
            failed += slots;
         } else {
            suspect += slots;
         }
      }
      let assigned = healthy + suspect + failed;
      let state_str =
         if suspect == 0 && failed == 0 && topology.is_complete() && !store.is_cut_off() {
            "ok"
         } else {
            "fail"
         };
      let total_nodes = topology.nodes.len();
      let info = format!(
         "cluster_enabled:1\r\ncluster_state:{state_str}\r\ncluster_slots_assigned:{assigned}\r\ncluster_slots_ok:{healthy}\r\ncluster_slots_pfail:{suspect}\r\ncluster_slots_fail:{failed}\r\ncluster_known_nodes:{total_nodes}\r\ncluster_size:{primary_count}\r\ncluster_current_epoch:{}\r\ncluster_my_epoch:{my_epoch}\r\ntotal_cluster_links_established:{links}\r\n",
         topology.epoch,
      );
      return resp::write_bulk(out, &info);
   }

   if sub.eq_ignore_ascii_case("NODES") {
      let topology = store.cluster_topology();
      let has_pm = store.has_peer_manager();
      let mut text = String::new();
      for node in &topology.nodes {
         let flags = match (
            node.id == cluster.local_id,
            node.role == crate::cluster::NodeRole::Replica,
         ) {
            (true, true) => "myself,slave",
            (true, false) => "myself,master",
            (false, true) => "slave",
            (false, false) => "master",
         };
         let master = node.replica_of.as_deref().unwrap_or("-");
         let link_state = if node.id == cluster.local_id || !has_pm {
            "connected"
         } else {
            match store.peer_health(&node.id) {
               Some(health)
                  if matches!(
                     health.state,
                     crate::cluster::PeerState::Connected | crate::cluster::PeerState::Healthy
                  ) =>
               {
                  "connected"
               }
               _ => "disconnected",
            }
         };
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
         text.push_str(&format!(
            "{} {}@{} {} {} {} 0 {} {} {}\n",
            node.id,
            node.address,
            node.cluster_address,
            flags,
            master,
            node.epoch,
            node.epoch,
            link_state,
            slots.join(" ")
         ));
      }
      return resp::write_bulk(out, &text);
   }

   if sub.eq_ignore_ascii_case("SLOTS") {
      return write_cluster_slots(&store.cluster_state_ref().topology_arc(), out);
   }

   if sub.eq_ignore_ascii_case("SHARDS") {
      return write_cluster_shards(store, out);
   }

   if sub.eq_ignore_ascii_case("MEET") {
      // CLUSTER MEET <ip> <port> [cluster-port]
      if parts.len() < 4 || parts.len() > 5 {
         return resp::write_wrong_args(out, "cluster meet");
      }
      let ip = parts[2];
      let port = parts[3];
      if ip.is_empty() || ip.chars().any(char::is_whitespace) || ip.contains('@') {
         return resp::write_err(out, "invalid ip address");
      }
      let client_port: u16 = match port.parse() {
         Ok(p) if p > 0 => p,
         _ => return resp::write_err(out, "invalid port"),
      };
      let cluster_port: u16 = match parts.get(4) {
         Some(p) => match p.parse() {
            Ok(cp) if cp > 0 => cp,
            _ => return resp::write_err(out, "invalid cluster port"),
         },
         None => client_port.saturating_add(10000),
      };
      let format_addr = |port: u16| {
         if matches!(ip.parse::<std::net::IpAddr>(), Ok(std::net::IpAddr::V6(_))) {
            format!("[{ip}]:{port}")
         } else {
            format!("{ip}:{port}")
         }
      };
      let address = format_addr(client_port);
      let cluster_address = format_addr(cluster_port);
      let new_id = address.clone();

      if new_id == cluster.local_id {
         return resp::write_ok(out);
      }

      let target_cluster_addrs = resolve_socket_addrs(&cluster_address);
      let listen_addrs = resolve_socket_addrs(&cluster.listen_address);
      let has_unspecified_listener = listen_addrs.iter().any(|addr| addr.ip().is_unspecified());
      let local_ips = if has_unspecified_listener {
         local_interface_ips()
      } else {
         Vec::new()
      };
      if !target_cluster_addrs.is_empty()
         && listen_addrs.iter().any(|&listen_addr| {
            target_cluster_addrs
               .iter()
               .any(|&target_addr| socket_addrs_match(target_addr, listen_addr, true, &local_ips))
         })
      {
         return resp::write_ok(out);
      }

      if store.cluster_state_ref().expire_pending_meets() {
         store.persist_cluster_topology();
         store.sync_cluster_peers();
      }
      let topology = store.cluster_topology_arc();
      if let Some(existing) = topology.nodes.iter().find(|n| {
         n.id == new_id
            || n.cluster_address == cluster_address
            || (!target_cluster_addrs.is_empty()
               && resolve_socket_addrs(&n.cluster_address)
                  .into_iter()
                  .any(|existing_addr| {
                     target_cluster_addrs.iter().any(|&target_addr| {
                        socket_addrs_match(target_addr, existing_addr, false, &[])
                     })
                  }))
      }) {
         if existing.id != cluster.local_id {
            store.wake_cluster_peer(&existing.id);
         }
         return resp::write_ok(out);
      }

      let new_node =
         crate::cluster::NodeInfo::primary(new_id.clone(), address, cluster_address, 1, Vec::new());
      match store.cluster_state_ref().try_meet_node(new_node) {
         Ok(Some(_)) => {
            store.persist_cluster_topology();
            store.sync_cluster_peers();
            return resp::write_ok(out);
         }
         Ok(None) => return resp::write_ok(out),
         Err(err) => return resp::write_err(out, &err.to_string()),
      }
   }

   if sub.eq_ignore_ascii_case("ADDSLOTS") {
      if parts.len() < 3 {
         return resp::write_wrong_args(out, "cluster addslots");
      }
      let Some(slots) = parse_slots(&parts[2..]) else {
         return resp::write_err(out, "Invalid slot number");
      };
      match store
         .cluster_state_ref()
         .add_slots(&cluster.local_id, &slots)
      {
         Some(_) => {
            store.persist_cluster_topology();
            return resp::write_ok(out);
         }
         None => return resp::write_err(out, "Slot already assigned or node not found"),
      }
   }

   if sub.eq_ignore_ascii_case("ADDSLOTSRANGE") {
      if parts.len() < 4 || !(parts.len() - 2).is_multiple_of(2) {
         return resp::write_wrong_args(out, "cluster addslotsrange");
      }
      let Some(slots) = parse_slot_ranges(&parts[2..])
         .and_then(|slots| slots.into_iter().collect::<Option<Vec<_>>>())
      else {
         return resp::write_err(out, "Invalid slot number");
      };
      match store
         .cluster_state_ref()
         .add_slots(&cluster.local_id, &slots)
      {
         Some(_) => {
            store.persist_cluster_topology();
            return resp::write_ok(out);
         }
         None => return resp::write_err(out, "Slot already assigned or node not found"),
      }
   }

   if sub.eq_ignore_ascii_case("DELSLOTS") {
      if parts.len() < 3 {
         return resp::write_wrong_args(out, "cluster delslots");
      }
      let Some(slots) = parse_slots(&parts[2..]) else {
         return resp::write_err(out, "Invalid slot number");
      };
      if store
         .cluster_state_ref()
         .del_slots(&cluster.local_id, &slots)
         .is_some()
      {
         store.persist_cluster_topology();
      }
      return resp::write_ok(out);
   }

   if sub.eq_ignore_ascii_case("DELSLOTSRANGE") {
      if parts.len() < 4 || !(parts.len() - 2).is_multiple_of(2) {
         return resp::write_wrong_args(out, "cluster delslotsrange");
      }
      let Some(slots) = parse_slot_ranges(&parts[2..]) else {
         return resp::write_err(out, "Invalid slot number");
      };
      let slots: Vec<_> = slots.into_iter().flatten().collect();
      if store
         .cluster_state_ref()
         .del_slots(&cluster.local_id, &slots)
         .is_some()
      {
         store.persist_cluster_topology();
      }
      return resp::write_ok(out);
   }

   if sub.eq_ignore_ascii_case("FORGET") {
      let node_id = match parts.get(2) {
         Some(id) => *id,
         None => return resp::write_wrong_args(out, "cluster forget"),
      };
      if node_id == cluster.local_id {
         return resp::write_err(out, "Can't forget myself");
      }
      // Atomic FORGET+pin-expiry check so an elapsed pin is never left unpersisted.
      let (result, persist) = store.cluster_state_ref().try_forget_node_tracked(node_id);
      if persist {
         store.persist_cluster_topology();
         store.sync_cluster_peers();
      }
      match result {
         Ok(_) => return resp::write_ok(out),
         Err(err) => return resp::write_err(out, &err.to_string()),
      }
   }

   if sub.eq_ignore_ascii_case("RESET") {
      let hard = parts.get(2).is_some_and(|m| m.eq_ignore_ascii_case("HARD"));
      if hard {
         store.flush();
      }
      store.cluster_state_ref().reset_slots(&cluster.local_id);
      store.persist_cluster_topology();
      return resp::write_ok(out);
   }

   if sub.eq_ignore_ascii_case("KEYSLOT") {
      let key = match parts.get(2) {
         Some(k) => *k,
         None => return resp::write_wrong_args(out, "cluster keyslot"),
      };
      let slot = crate::cluster::hash_slot(key.as_bytes());
      return resp::write_integer(out, slot.value() as i64);
   }

   if sub.eq_ignore_ascii_case("COUNTKEYSINSLOT") {
      let slot_n: u16 = match parts.get(2).and_then(|s| s.parse().ok()) {
         Some(n) => n,
         None => return resp::write_wrong_args(out, "cluster countkeysinslot"),
      };
      let slot = match crate::cluster::Slot::new(slot_n) {
         Some(s) => s,
         None => return resp::write_err(out, "Invalid slot number"),
      };
      let count = store.count_keys_in_slot(slot);
      return resp::write_integer(out, count as i64);
   }

   if sub.eq_ignore_ascii_case("GETKEYSINSLOT") {
      let slot_n: u16 = match parts.get(2).and_then(|s| s.parse().ok()) {
         Some(n) => n,
         None => return resp::write_wrong_args(out, "cluster getkeysinslot"),
      };
      let count: usize = match parts.get(3).and_then(|s| s.parse().ok()) {
         Some(n) => n,
         None => return resp::write_wrong_args(out, "cluster getkeysinslot"),
      };
      let slot = match crate::cluster::Slot::new(slot_n) {
         Some(s) => s,
         None => return resp::write_err(out, "Invalid slot number"),
      };
      let keys = store.keys_in_slot(slot, count);
      resp::write_array_header(out, keys.len());
      for k in &keys {
         resp::write_bulk(out, k);
      }
      return;
   }

   if sub.eq_ignore_ascii_case("REPLICATE") {
      let Some(&primary) = parts.get(2) else {
         return resp::write_wrong_args(out, "cluster replicate");
      };
      let state = store.cluster_state_ref();
      let is_primary =
         state.topology_arc().nodes.iter().any(|node| {
            node.id == cluster.local_id && node.role == crate::cluster::NodeRole::Primary
         });
      if is_primary && store.dbsize() != 0 {
         return resp::write_err(
            out,
            "To set a master the node must be empty and without assigned slots.",
         );
      }
      if let Err(error) = state.follow(&cluster.local_id, primary) {
         return resp::write_err(out, error);
      }
      store.persist_cluster_topology();
      store.share_cluster_topology();
      return resp::write_ok(out);
   }

   if sub.eq_ignore_ascii_case("SETSLOT") {
      // CLUSTER SETSLOT <slot> IMPORTING|MIGRATING|STABLE|NODE <node-id>
      let slot_n: u16 = match parts.get(2).and_then(|s| s.parse().ok()) {
         Some(n) => n,
         None => return resp::write_wrong_args(out, "cluster setslot"),
      };
      let slot = match crate::cluster::Slot::new(slot_n) {
         Some(s) => s,
         None => return resp::write_err(out, "Invalid slot number"),
      };
      let state_arg = match parts.get(3) {
         Some(s) => *s,
         None => return resp::write_wrong_args(out, "cluster setslot"),
      };
      if state_arg.eq_ignore_ascii_case("STABLE") {
         store.cluster_state_ref().finish_slot_migration(slot);
         store.cluster_state_ref().finish_slot_import(slot);
      } else if state_arg.eq_ignore_ascii_case("IMPORTING") {
         let source = parts.get(4).copied().unwrap_or("");
         if !store
            .cluster_state_ref()
            .begin_slot_import(slot, source.to_owned())
         {
            return resp::write_err(out, "I don't know about that node");
         }
      } else if state_arg.eq_ignore_ascii_case("MIGRATING") {
         let target = parts.get(4).copied().unwrap_or("");
         if !store
            .cluster_state_ref()
            .begin_slot_migration(slot, target.to_owned())
         {
            return resp::write_err(out, "I don't know about that node, or nobody owns the slot");
         }
      } else if state_arg.eq_ignore_ascii_case("NODE") {
         let target = match parts.get(4) {
            Some(id) => *id,
            None => return resp::write_wrong_args(out, "cluster setslot"),
         };
         let state = store.cluster_state_ref();
         let topology = state.topology_arc();
         if !topology.nodes.iter().any(|node| node.id == target) {
            return resp::write_err(out, &format!("Unknown node {target}"));
         }
         // Nobody could reach these keys any more.
         if target != cluster.local_id
            && topology
               .owner(slot)
               .is_some_and(|node| node.id == cluster.local_id)
            && !store.keys_in_slot(slot, 1).is_empty()
         {
            return resp::write_err(
               out,
               "Can't assign hashslot to a different node while I still hold keys for this hash slot.",
            );
         }
         // Update non-source nodes with the new owner so routing matches bus topology.
         let committed = state.migrating_target(slot).as_deref() == Some(target)
            && state.commit_slot_migration(slot).is_some();
         let changed = committed || state.assign_slot(slot, target).is_some();
         state.finish_slot_migration(slot);
         if target == cluster.local_id {
            state.finish_slot_import(slot);
         }
         if changed {
            store.persist_cluster_topology();
            store.share_cluster_topology();
         }
      }
      return resp::write_ok(out);
   }

   if sub.eq_ignore_ascii_case("FAILOVER") {
      return resp::write_err(out, "Manual failover is not supported");
   }

   if sub.eq_ignore_ascii_case("SAVECONFIG") {
      match store
         .cluster_state_ref()
         .persist_nodes_conf(&cluster.nodes_config_file, &cluster.local_id)
      {
         Ok(()) => return resp::write_ok(out),
         Err(e) => return resp::write_err(out, &format!("save failed: {e}")),
      }
   }

   if sub.eq_ignore_ascii_case("FLUSHSLOTS") {
      store.cluster_state_ref().reset_slots(&cluster.local_id);
      store.persist_cluster_topology();
      return resp::write_ok(out);
   }

   resp::write_err(
      out,
      "Unknown CLUSTER subcommand or wrong number of arguments",
   )
}

fn write_cluster_slots(topology: &crate::cluster::Topology, out: &mut Vec<u8>) {
   let primaries = topology
      .nodes
      .iter()
      .filter(|n| n.role == crate::cluster::NodeRole::Primary);
   resp::write_array_header(out, primaries.clone().map(|n| n.slots.len()).sum());
   for (node, range) in primaries.flat_map(|node| node.slots.iter().map(move |range| (node, range)))
   {
      let (host, port) = split_advertised_address(&node.address);
      resp::write_array_header(out, 3);
      resp::write_integer(out, range.start.value() as i64);
      resp::write_integer(out, range.end.value() as i64);
      resp::write_array_header(out, 3);
      resp::write_bulk(out, host);
      resp::write_integer(out, port as i64);
      resp::write_bulk(out, &node.id);
   }
}

fn write_cluster_shards(store: &Store, out: &mut Vec<u8>) {
   let topology = store.cluster_state_ref().topology_arc();
   let primaries = topology
      .nodes
      .iter()
      .filter(|n| n.role == crate::cluster::NodeRole::Primary);
   resp::write_array_header(out, primaries.clone().count());
   for node in primaries {
      let replicas = topology
         .nodes
         .iter()
         .filter(|n| n.replica_of.as_deref() == Some(node.id.as_str()));
      resp::write_array_header(out, 4);
      resp::write_bulk(out, "slots");
      resp::write_array_header(out, node.slots.len() * 2);
      for r in &node.slots {
         resp::write_integer(out, r.start.value() as i64);
         resp::write_integer(out, r.end.value() as i64);
      }
      resp::write_bulk(out, "nodes");
      resp::write_array_header(out, 1 + replicas.clone().count());
      for n in std::iter::once(node).chain(replicas) {
         let (host, port) = split_advertised_address(&n.address);
         resp::write_array_header(out, 8);
         resp::write_bulk(out, "id");
         resp::write_bulk(out, &n.id);
         resp::write_bulk(out, "endpoint");
         resp::write_bulk(out, host);
         resp::write_bulk(out, "port");
         resp::write_integer(out, port as i64);
         resp::write_bulk(out, "role");
         resp::write_bulk(
            out,
            if n.role == crate::cluster::NodeRole::Replica {
               "replica"
            } else {
               "master"
            },
         );
      }
   }
}

fn split_advertised_address(address: &str) -> (&str, u16) {
   address
      .rsplit_once(':')
      .and_then(|(host, port)| port.parse().ok().map(|port| (host, port)))
      .unwrap_or((address, 0))
}

pub fn quit(out: &mut Vec<u8>) {
   resp::write_ok(out);
}

pub fn hello(_parts: &[&str], out: &mut Vec<u8>) {
   let proto = _parts
      .get(1)
      .and_then(|p| p.parse::<u32>().ok())
      .unwrap_or(2);
   if proto == 3 {
      crate::utils::resp3::write_hello_resp3(out, "standalone", "master");
   } else {
      resp::write_array_header(out, 14);
      resp::write_bulk(out, "server");
      resp::write_bulk(out, "fyrodb");
      resp::write_bulk(out, "version");
      resp::write_bulk(out, "8.2.0");
      resp::write_bulk(out, "proto");
      resp::write_integer(out, 2);
      resp::write_bulk(out, "id");
      resp::write_integer(out, 1);
      resp::write_bulk(out, "mode");
      resp::write_bulk(out, "standalone");
      resp::write_bulk(out, "role");
      resp::write_bulk(out, "master");
      resp::write_bulk(out, "modules");
      resp::write_array_header(out, 0);
   }
}

pub fn select(parts: &[&str], out: &mut Vec<u8>) {
   match parts {
      [_, idx] => match idx.parse::<u32>() {
         Ok(0) => resp::write_ok(out),
         Ok(_) => resp::write_err(out, "FyroDB only supports DB 0"),
         Err(_) => resp::write_err(out, "value is not an integer or out of range"),
      },
      _ => resp::write_wrong_args(out, "select"),
   }
}

pub fn auth(parts: &[&str], out: &mut Vec<u8>) {
   if parts.len() == 2 || parts.len() == 3 {
      resp::write_ok(out);
   } else {
      resp::write_wrong_args(out, "auth");
   }
}

pub fn reset(out: &mut Vec<u8>) {
   resp::write_simple(out, "RESET");
}

pub fn client_cmd(parts: &[&str], out: &mut Vec<u8>) {
   match parts {
      [_, sub] if sub.eq_ignore_ascii_case("ID") => resp::write_integer(out, 1),
      [_, sub] if sub.eq_ignore_ascii_case("GETNAME") => resp::write_nil(out),
      [_, sub, ..] if sub.eq_ignore_ascii_case("SETNAME") => resp::write_ok(out),
      [_, sub] if sub.eq_ignore_ascii_case("LIST") => {
         resp::write_bulk(out, "id=1 fd=0 name= db=0 cmd=client\r\n")
      }
      [_, sub] if sub.eq_ignore_ascii_case("INFO") => {
         resp::write_bulk(out, "id=1 fd=0 name= db=0 cmd=client\r\n")
      }
      [_, sub, ..] if sub.eq_ignore_ascii_case("KILL") => resp::write_ok(out),
      [_, sub, ..] if sub.eq_ignore_ascii_case("TRACKING") => resp::write_ok(out),
      [_, sub, ..] if sub.eq_ignore_ascii_case("CACHING") => resp::write_ok(out),
      _ => resp::write_ok(out),
   }
}

/// `CONFIG GET|SET` of the `maxmemory` settings. `GET` finds no other parameter, and
/// `SET` answers `OK` to one without doing anything.
pub fn config_cmd(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, sub, args @ ..] = parts else {
      return resp::write_wrong_args(out, "config");
   };
   if sub.eq_ignore_ascii_case("GET") {
      if args.is_empty() {
         return resp::write_wrong_args(out, "config|get");
      }
      let mut found = vec![
         ("maxmemory", store.maxmemory().to_string()),
         ("maxmemory-policy", store.maxmemory_policy().name().into()),
         ("maxmemory-samples", store.maxmemory_samples().to_string()),
      ];
      found.retain(|(name, _)| {
         let matches = |pattern: &&str| glob_match(&pattern.to_ascii_lowercase(), name);
         args.iter().any(matches)
      });
      resp::write_array_header(out, found.len() * 2);
      for (name, value) in found {
         resp::write_bulk(out, name);
         resp::write_bulk(out, &value);
      }
   } else if sub.eq_ignore_ascii_case("SET") {
      let (pairs, []) = args.as_chunks::<2>() else {
         return resp::write_wrong_args(out, "config|set");
      };
      if pairs.is_empty() {
         return resp::write_wrong_args(out, "config|set");
      }
      let mut limit = store.maxmemory();
      let mut policy = store.maxmemory_policy();
      let mut samples = store.maxmemory_samples();
      let mut changed = false;
      // Nothing changes unless every value is valid.
      for [name, value] in pairs {
         let name = name.to_ascii_lowercase();
         let problem = match name.as_str() {
            "maxmemory" => parse_memory_size(value)
               .map(|bytes| limit = bytes)
               .ok_or("argument must be a memory value"),
            "maxmemory-policy" => Policy::parse(value).map(|known| policy = known).ok_or(
               "argument must be one of: noeviction, volatile-lru, allkeys-lru, volatile-ttl",
            ),
            "maxmemory-samples" => (value.parse().ok().filter(|n| (1..=64).contains(n)))
               .map(|n| samples = n)
               .ok_or("argument must be between 1 and 64"),
            _ => continue,
         };
         if let Err(problem) = problem {
            let error =
               format!("CONFIG SET failed (possibly related to argument '{name}') - {problem}");
            return resp::write_err(out, &error);
         }
         changed = true;
      }
      if changed {
         store.set_maxmemory(limit, policy, samples);
      }
      resp::write_ok(out);
   } else {
      resp::write_ok(out);
   }
}

pub fn slowlog_cmd(parts: &[&str], out: &mut Vec<u8>) {
   match parts {
      [_, sub] if sub.eq_ignore_ascii_case("LEN") => resp::write_integer(out, 0),
      [_, sub] if sub.eq_ignore_ascii_case("RESET") => resp::write_ok(out),
      [_, sub, ..] if sub.eq_ignore_ascii_case("GET") => {
         resp::write_array_header(out, 0);
      }
      _ => resp::write_ok(out),
   }
}

pub fn acl_cmd(parts: &[&str], out: &mut Vec<u8>) {
   match parts {
      [_, sub] if sub.eq_ignore_ascii_case("WHOAMI") => resp::write_bulk(out, "default"),
      [_, sub] if sub.eq_ignore_ascii_case("LIST") => {
         resp::write_array_header(out, 1);
         resp::write_bulk(out, "user default on ~* &* +@all");
      }
      _ => resp::write_ok(out),
   }
}

pub fn object_cmd(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, sub, key] if sub.eq_ignore_ascii_case("ENCODING") => match store.data.get_ref(key) {
         None => resp::write_err(out, "no such key"),
         Some(e) if e.is_expired() => resp::write_err(out, "no such key"),
         Some(e) => {
            let encoding = match &e.value {
               crate::storage::value::FyroDB::String(s) => {
                  if s.try_as_str().is_ok_and(|s| s.parse::<i64>().is_ok()) {
                     "int"
                  } else {
                     "embstr"
                  }
               }
               crate::storage::value::FyroDB::Hash(h) => {
                  if h.len() <= 128 {
                     "listpack"
                  } else {
                     "hashtable"
                  }
               }
               crate::storage::value::FyroDB::List(l) => {
                  if l.len() <= 128 {
                     "listpack"
                  } else {
                     "quicklist"
                  }
               }
               crate::storage::value::FyroDB::Set(s) => {
                  if s.len() <= 128 {
                     "listpack"
                  } else {
                     "hashtable"
                  }
               }
               crate::storage::value::FyroDB::ZSet(z) => {
                  if z.len() <= 128 {
                     "listpack"
                  } else {
                     "skiplist"
                  }
               }
               crate::storage::value::FyroDB::Json(_) => "raw",
               crate::storage::value::FyroDB::Stream(_) => "stream",
               crate::storage::value::FyroDB::VectorSet(_) => "hnsw",
               crate::storage::value::FyroDB::Sketch(s) => s.encoding(),
            };
            resp::write_bulk(out, encoding);
         }
      },
      [_, sub, _key] if sub.eq_ignore_ascii_case("REFCOUNT") => {
         resp::write_integer(out, 1);
      }
      [_, sub, _key] if sub.eq_ignore_ascii_case("IDLETIME") => {
         resp::write_integer(out, 0);
      }
      [_, sub, _key] if sub.eq_ignore_ascii_case("FREQ") => {
         resp::write_integer(out, 0);
      }
      [_, sub] if sub.eq_ignore_ascii_case("HELP") => {
         resp::write_array_header(out, 0);
      }
      _ => resp::write_wrong_args(out, "object"),
   }
}

pub fn sort_cmd(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "sort");
   };
   let mut alpha = false;
   let mut desc = false;
   let mut limit_offset = 0usize;
   let mut limit_count = 0usize;
   let mut by = None;
   let mut get = Vec::new();
   let mut store_dst: Option<&str> = None;
   let mut i = 0;

   while i < rest.len() {
      if rest[i].eq_ignore_ascii_case("ALPHA") {
         alpha = true;
      } else if rest[i].eq_ignore_ascii_case("DESC") {
         desc = true;
      } else if rest[i].eq_ignore_ascii_case("ASC") {
         desc = false;
      } else if rest[i].eq_ignore_ascii_case("LIMIT") {
         if i + 2 >= rest.len() {
            return resp::write_err(out, "syntax error");
         }
         limit_offset = parse_int!(out, rest[i + 1], usize);
         limit_count = parse_int!(out, rest[i + 2], usize);
         i += 2;
      } else if rest[i].eq_ignore_ascii_case("STORE") {
         i += 1;
         if i >= rest.len() {
            return resp::write_err(out, "syntax error");
         }
         store_dst = Some(rest[i]);
      } else if (rest[i].eq_ignore_ascii_case("BY") || rest[i].eq_ignore_ascii_case("GET"))
         && i + 1 < rest.len()
      {
         let pattern = rest[i + 1];
         if store.cluster.enabled && pattern.contains('*') {
            return resp::write_err(out, "BY and GET patterns are denied in cluster mode");
         }
         if rest[i].eq_ignore_ascii_case("BY") {
            by = Some(pattern);
         } else {
            get.push(pattern);
         }
         i += 1;
      } else {
         return resp::write_err(out, "syntax error");
      }
      i += 1;
   }

   let mut items: Vec<crate::storage::value::SmallStr> = match store.data.get_ref(key) {
      None => vec![],
      Some(e) if e.is_expired() => vec![],
      Some(e) => match &e.value {
         crate::storage::value::FyroDB::List(l) => {
            l.iter().map(crate::storage::value::SmallStr::new).collect()
         }
         crate::storage::value::FyroDB::Set(s) => s.iter().map(|m| m.to_small_str()).collect(),
         crate::storage::value::FyroDB::ZSet(z) => z.members().cloned().collect(),
         _ => {
            return resp::write_wrong_type(out);
         }
      },
   };

   // A pattern that names no element asks for no sorting.
   let sorted = by.is_none_or(|pattern| pattern.contains('*'));
   if sorted && by.is_none() && alpha {
      items.sort_unstable();
   } else if sorted && alpha {
      let pattern = by.unwrap_or("#");
      items.sort_by_cached_key(|item| (sort_lookup(store, pattern, item), item.clone()));
   } else if sorted {
      let mut keyed = Vec::with_capacity(items.len());
      for item in items {
         // What is missing or not a number counts as 0.
         let number = |text: &crate::storage::value::SmallStr| {
            crate::utils::resp::fast_parse_f64_bytes(text.as_bytes())
         };
         let weight = match by {
            None => number(&item),
            Some(pattern) => sort_lookup(store, pattern, &item).as_ref().and_then(number),
         };
         keyed.push((weight.unwrap_or(0.0), item));
      }
      keyed.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
      items = keyed.into_iter().map(|(_, item)| item).collect();
   }

   if desc && sorted {
      items.reverse();
   }

   if limit_offset > 0 || limit_count > 0 {
      if limit_offset >= items.len() {
         items.clear();
      } else {
         if limit_offset > 0 {
            items.drain(..limit_offset);
         }
         if limit_count > 0 && items.len() > limit_count {
            items.truncate(limit_count);
         }
      }
   }

   let per_item = get.len().max(1);
   let values = |item: &crate::storage::value::SmallStr, at: usize| match get.get(at) {
      Some(pattern) => sort_lookup(store, pattern, item),
      None => Some(item.clone()),
   };
   if let Some(dst) = store_dst {
      let l: std::collections::VecDeque<String> = items
         .iter()
         .flat_map(|item| (0..per_item).map(move |at| (item, at)))
         .map(|(item, at)| values(item, at).unwrap_or_default().into_string())
         .collect();
      let len = l.len();
      store.store_collection(dst, crate::storage::value::StoreValue::list(l));
      resp::write_integer(out, len as i64);
      return;
   }
   resp::write_array_header(out, items.len() * per_item);
   for item in &items {
      if get.is_empty() {
         item.write_resp(out);
         continue;
      }
      for pattern in &get {
         match sort_lookup(store, pattern, item) {
            Some(value) => value.write_resp(out),
            None => resp::write_nil(out),
         }
      }
   }
}

/// What a `BY` or `GET` pattern of `SORT` stands for with `item` in place of its
/// `*`: the string at that key, or a field of the hash there after a `->`.
fn sort_lookup(
   store: &Store,
   pattern: &str,
   item: &crate::storage::value::SmallStr,
) -> Option<crate::storage::value::SmallStr> {
   if pattern == "#" {
      return Some(item.clone());
   }
   let (before, after) = pattern.split_once('*')?;
   let (after, field) = match after.split_once("->") {
      Some((after, field)) if !field.is_empty() => (after, Some(field)),
      _ => (after, None),
   };
   let key = [before.as_bytes(), item.as_bytes(), after.as_bytes()].concat();
   let entry = store.data.get_ref_bytes(&key)?;
   if entry.is_expired() {
      return None;
   }
   match (&entry.value, field) {
      (crate::storage::value::FyroDB::String(value), None) => Some(value.clone()),
      (crate::storage::value::FyroDB::Hash(hash), Some(field)) => hash.get(field).cloned(),
      _ => None,
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::cluster::{NodeInfo, Topology};
   use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener};

   #[test]
   fn wildcard_self_check_matches_loopback_aliases_and_host_interfaces_only() {
      let port = 18000;
      let v4_wild = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port);
      let v6_wild = SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), port);
      let host_ips = local_interface_ips();

      for addr in [
         "127.0.0.1:18000",
         "127.0.0.2:18000",
         "127.255.255.254:18000",
         "[::ffff:127.0.0.2]:18000",
      ] {
         let target: SocketAddr = addr.parse().unwrap();
         assert!(
            socket_addrs_match(target, v4_wild, true, &host_ips),
            "0.0.0.0 must treat loopback alias {addr} as local"
         );
         assert!(
            socket_addrs_match(target, v6_wild, true, &host_ips),
            ":: must treat loopback alias {addr} as local"
         );
      }

      for &ip in &host_ips {
         let target = SocketAddr::new(ip, port);
         if canonical_ip(ip).is_ipv4() {
            assert!(socket_addrs_match(target, v4_wild, true, &host_ips));
         }
         assert!(socket_addrs_match(target, v6_wild, true, &host_ips));
      }

      let remote_v4: SocketAddr = "203.0.113.10:18000".parse().unwrap();
      let remote_v6: SocketAddr = "[2001:db8::10]:18000".parse().unwrap();
      assert!(!socket_addrs_match(remote_v4, v4_wild, true, &host_ips));
      assert!(!socket_addrs_match(remote_v4, v6_wild, true, &host_ips));
      assert!(!socket_addrs_match(remote_v6, v4_wild, true, &host_ips));
      assert!(!socket_addrs_match(remote_v6, v6_wild, true, &host_ips));
   }

   #[test]
   fn wildcard_cluster_meet_rejects_loopback_alias_and_local_ips_with_real_listener() {
      let listener = TcpListener::bind("0.0.0.0:0").unwrap();
      let bus_port = listener.local_addr().unwrap().port();
      let client_port = bus_port.saturating_sub(10000).max(1);

      let mut store = Store::with_config_workers(2, usize::MAX, 1);
      store.cluster.enabled = true;
      store.cluster.local_id = "wild-local".into();
      store.cluster.listen_address = format!("0.0.0.0:{bus_port}");
      store.cluster.nodes_config_file = String::new();
      store.cluster.topology = Topology::new(
         1,
         vec![NodeInfo::primary(
            "wild-local",
            format!("0.0.0.0:{client_port}"),
            format!("0.0.0.0:{bus_port}"),
            1,
            vec![],
         )],
      );
      assert!(
         store
            .cluster_state()
            .replace_topology(store.cluster.topology.clone())
      );

      let bus_s = bus_port.to_string();
      let cport_s = client_port.to_string();
      let mut candidates = vec!["127.0.0.1".to_owned(), "127.0.0.2".to_owned()];
      for ip in local_interface_ips() {
         if let IpAddr::V4(v4) = canonical_ip(ip) {
            candidates.push(v4.to_string());
         }
      }

      let mut out = Vec::new();
      for ip in candidates {
         out.clear();
         cluster_cmd(
            &["CLUSTER", "MEET", &ip, &cport_s, &bus_s],
            &store,
            &mut out,
         );
         assert_eq!(out, b"+OK\r\n");
         assert_eq!(
            store.cluster_topology().nodes.len(),
            1,
            "0.0.0.0 listener must reject local address {ip}:{bus_port} as self"
         );
      }

      out.clear();
      cluster_cmd(
         &["CLUSTER", "MEET", "203.0.113.10", &cport_s, &bus_s],
         &store,
         &mut out,
      );
      assert_eq!(out, b"+OK\r\n");
      assert_eq!(
         store.cluster_topology().nodes.len(),
         2,
         "0.0.0.0 listener must allow non-local remote address on same bus port"
      );
      drop(listener);
   }
}
