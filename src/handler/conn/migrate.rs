//! `MIGRATE`: hands keys of a slot being moved to the node that imports it.

use super::*;
use crate::cluster::{MutationRecord, PeerRequestError, Slot, hash_slot};
use crate::storage::persistence::aof;
use crate::utils::resp;
use std::time::Duration;

const BATCH_KEYS: usize = 128;
const BATCH_BYTES: usize = 1024 * 1024;

struct Request {
   host: String,
   port: String,
   keys: Vec<Vec<u8>>,
   timeout: Duration,
   copy: bool,
}

pub(super) fn is_migrate(cmd: &[u8]) -> bool {
   cmd.len() == 7 && cmd.eq_ignore_ascii_case(b"MIGRATE")
}

/// Runs off the worker: other clients of this node are served meanwhile.
pub(super) fn dispatch(conn: &mut Conn<'_>, raw: &[(*const u8, usize)]) {
   let args: Vec<&[u8]> = raw
      .iter()
      .map(|&part| unsafe { part_bytes(part) })
      .collect();
   let request = match parse(&args) {
      Ok(request) => request,
      Err(error) => return resp::write_store_err(&mut conn.parser.wbuf, error),
   };
   if !conn.store.cluster.enabled {
      return resp::write_err(
         &mut conn.parser.wbuf,
         "This instance has cluster support disabled",
      );
   }
   let store = Arc::clone(conn.store);
   conn.submit_remote(move |out| match run(&store, &request) {
      Ok(0) => out.extend_from_slice(b"+NOKEY\r\n"),
      Ok(_) => resp::write_ok(out),
      Err(error) => resp::write_store_err(out, &error),
   });
}

/// `MIGRATE host port key|"" 0 timeout [COPY] [REPLACE] [AUTH password]
/// [AUTH2 username password] [KEYS key [key ...]]`
fn parse(args: &[&[u8]]) -> Result<Request, &'static str> {
   const SYNTAX: &str = "ERR syntax error";
   if args.len() < 6 {
      return Err("ERR wrong number of arguments for 'migrate' command");
   }
   let text = |i: usize| std::str::from_utf8(args[i]).map_err(|_| SYNTAX);
   if text(4)?.parse::<u32>() != Ok(0) {
      return Err("ERR DB index is out of range");
   }
   let timeout: i64 = text(5)?
      .parse()
      .map_err(|_| "ERR timeout is not an integer or out of range")?;
   let mut request = Request {
      host: text(1)?.to_owned(),
      port: text(2)?.to_owned(),
      keys: Vec::new(),
      timeout: Duration::from_millis(if timeout <= 0 { 1000 } else { timeout as u64 }),
      copy: false,
   };
   let mut i = 6;
   while i < args.len() {
      let is = |name: &[u8]| args[i].eq_ignore_ascii_case(name);
      if is(b"COPY") {
         request.copy = true;
      } else if is(b"REPLACE") {
         // The node a slot moves away from has the current value, always.
      } else if is(b"AUTH") {
         // Nodes authenticate to each other on the cluster bus.
         i += 1;
      } else if is(b"AUTH2") {
         i += 2;
      } else if is(b"KEYS") {
         if !args[3].is_empty() {
            return Err(
               "ERR When using MIGRATE KEYS option, the key argument must be set to the empty string",
            );
         }
         request.keys = args[i + 1..].iter().map(|key| key.to_vec()).collect();
         i = args.len();
      } else {
         return Err(SYNTAX);
      }
      i += 1;
   }
   if request.keys.is_empty() {
      if args[3].is_empty() {
         return Err(SYNTAX);
      }
      request.keys.push(args[3].to_vec());
   }
   Ok(request)
}

/// The importing node that `host:port` names, if every key's slot moves there.
fn target_of(store: &Store, request: &Request) -> Result<String, String> {
   let topology = store.cluster_topology_arc();
   let mut target: Option<String> = None;
   let mut checked: Option<Slot> = None;
   for key in &request.keys {
      let slot = hash_slot(key);
      if checked == Some(slot) {
         continue;
      }
      let owned = topology
         .owner(slot)
         .is_some_and(|node| node.id == store.cluster.local_id);
      let to = store
         .cluster_state_ref()
         .migrating_target(slot)
         .filter(|to| owned && target.as_ref().is_none_or(|target| target == to));
      let Some(to) = to else {
         return Err(format!(
            "ERR slot {} is not migrating from this node to that one, see CLUSTER SETSLOT",
            slot.value()
         ));
      };
      target = Some(to);
      checked = Some(slot);
   }
   let target = target.ok_or("ERR syntax error")?;
   let address = format!("{}:{}", request.host, request.port);
   let known = topology
      .nodes
      .iter()
      .find(|node| node.id == target)
      .is_some_and(|node| {
         node.address == address || {
            let named = crate::commands::connection::resolve_socket_addrs(&address);
            crate::commands::connection::resolve_socket_addrs(&node.address)
               .iter()
               .any(|addr| named.contains(addr))
         }
      });
   if known {
      Ok(target)
   } else {
      Err(format!(
         "ERR the slot is migrating to node {target}, which is not at {address}"
      ))
   }
}

/// Returns how many keys the target has now.
fn run(store: &Store, request: &Request) -> Result<usize, String> {
   let target = target_of(store, request)?;
   let mut moved = 0;
   for keys in request.keys.chunks(BATCH_KEYS) {
      // Reads go on, writes to these keys are told to try again.
      let Some(_hold) = store.hold_for_move(keys) else {
         return Err("TRYAGAIN A key is being moved by another MIGRATE".to_owned());
      };
      let mut batch: Vec<MutationRecord> = Vec::with_capacity(keys.len());
      let mut bytes = 0;
      for key in keys {
         let record = {
            let _isolation = store.command_guard(usize::MAX);
            store.key_record(key)
         };
         let Some(record) = record else { continue };
         let record = record.map_err(|error| format!("ERR cannot encode a value: {error}"))?;
         if crate::cluster::is_oversized(&record) {
            return Err(format!(
               "ERR the value of {} is too large to move, it takes {} bytes",
               String::from_utf8_lossy(key).escape_debug(),
               record.value.len()
            ));
         }
         let size = record.key.len() + record.value.len();
         if !batch.is_empty() && bytes + size > BATCH_BYTES {
            moved += hand_over(store, request, &target, &batch)?;
            batch.clear();
            bytes = 0;
         }
         bytes += size;
         batch.push(record);
      }
      if !batch.is_empty() {
         moved += hand_over(store, request, &target, &batch)?;
      }
   }
   Ok(moved)
}

/// Sends a batch, and deletes it here once the target has it.
fn hand_over(
   store: &Store,
   request: &Request,
   target: &str,
   batch: &[MutationRecord],
) -> Result<usize, String> {
   if !request.copy && aof::is_full() {
      let refusal = String::from_utf8_lossy(aof::FULL_REPLY);
      return Err(refusal.trim_start_matches('-').trim_end().to_owned());
   }
   let manager = store
      .peer_manager()
      .ok_or("CLUSTERDOWN The cluster bus is not running")?;
   manager
      .send_keys(&store.cluster.local_id, target, batch, request.timeout)
      .map_err(|error| match error {
         PeerRequestError::UnknownPeer => "IOERR the target node is not connected".to_owned(),
         _ => "IOERR error or timeout reading from the target node, the keys are still here"
            .to_owned(),
      })?;
   if !request.copy {
      {
         // A read that found its key here must not miss the value.
         let _isolation = store.atomic_command_guard();
         for record in batch {
            store.del_bytes(&record.key);
         }
      }
      // Threads of the pool are reused: what an earlier job left does not count.
      aof::replies_dropped();
      store.settle_records();
      store.write_replication_journal();
      if aof::withholds_replies() {
         aof::replies_dropped();
         return Err(
            "IOERR the target node has the keys, but the disk is full: this node may find them again after a restart"
               .to_owned(),
         );
      }
   }
   Ok(batch.len())
}
