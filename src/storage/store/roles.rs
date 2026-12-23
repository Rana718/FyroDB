//! What a node keeps when it becomes a primary or a replica while running, and
//! the keys it is handing to another node.

use super::*;

/// The keys of `CLUSTER` slots being moved that are on the wire right now.
#[derive(Default)]
pub(crate) struct MovingKeys {
   count: AtomicUsize,
   keys: parking_lot::Mutex<foldhash::HashSet<Box<[u8]>>>,
}

/// Keeps writers off some keys while they are sent to another node.
pub struct KeysOnTheMove<'a> {
   moving: &'a MovingKeys,
   keys: &'a [Vec<u8>],
}

impl Drop for KeysOnTheMove<'_> {
   fn drop(&mut self) {
      let mut held = self.moving.keys.lock();
      for key in self.keys {
         held.remove(key.as_slice());
      }
      self.moving.count.store(held.len(), Ordering::Release);
   }
}

fn monotonic_ms() -> u64 {
   static START: OnceLock<std::time::Instant> = OnceLock::new();
   START
      .get_or_init(std::time::Instant::now)
      .elapsed()
      .as_millis() as u64
}

impl Store {
   /// From here on writes to `keys` are refused, and those that began before
   /// are done. `None`: one of them is being moved already.
   pub(crate) fn hold_for_move<'a>(&'a self, keys: &'a [Vec<u8>]) -> Option<KeysOnTheMove<'a>> {
      let mut held = self.moving.keys.lock();
      if keys.iter().any(|key| held.contains(key.as_slice())) {
         return None;
      }
      held.extend(keys.iter().map(|key| key.as_slice().into()));
      self.moving.count.store(held.len(), Ordering::Release);
      drop(held);
      let hold = KeysOnTheMove {
         moving: &self.moving,
         keys,
      };
      drop(self.atomic_command_guard());
      Some(hold)
   }

   /// Whether one of `keys` is on its way to another node. The caller holds the
   /// command guard until its write is done.
   pub(crate) fn any_moving<'k>(&self, mut keys: impl Iterator<Item = &'k [u8]>) -> bool {
      if self.moving.count.load(Ordering::Acquire) == 0 {
         return false;
      }
      let held = self.moving.keys.lock();
      keys.any(|key| held.contains(key))
   }

   /// `key`'s live value as a record another node can apply.
   pub(crate) fn key_record(
      &self,
      key: &[u8],
   ) -> Option<std::io::Result<crate::cluster::MutationRecord>> {
      let value = self.data.get_ref_bytes(key)?;
      if value.is_expired() {
         return None;
      }
      let expiry = Some(value.expires_ms).filter(|expiry| *expiry != 0);
      Some(
         crate::storage::rdb::encode_single_value(&value).map(|encoded| {
            crate::cluster::MutationRecord::replace(
               crate::cluster::hash_slot(key),
               key.to_vec(),
               encoded,
               expiry,
            )
         }),
      )
   }

   pub(crate) fn replication_identity(&self) -> [u8; 16] {
      use std::hash::{BuildHasher, Hash, Hasher};
      let mut hasher = std::collections::hash_map::DefaultHasher::new();
      self.cluster.local_id.hash(&mut hasher);
      let digest = hasher.finish();
      // A log started from nothing numbers its records from 1 again, so a
      // replica must not take it for the one it followed before.
      let fresh = std::hash::RandomState::new().hash_one(digest);
      let mut identity = [0u8; 16];
      identity[..4].copy_from_slice(&digest.to_le_bytes()[..4]);
      identity[4..8].copy_from_slice(&fresh.to_le_bytes()[..4]);
      identity[8..].copy_from_slice(&self.cluster_state.topology_arc().epoch.to_le_bytes());
      identity
   }

   /// The path of the RDB file that a restart loads.
   fn rdb_path(&self) -> Option<String> {
      let path = self.cluster_meta_path.load_full()?;
      path.strip_suffix(".cluster").map(str::to_owned)
   }

   pub(super) fn remove_replication_journal(&self) {
      if let Some(path) = self.rdb_path() {
         let path = format!("{path}.repllog");
         let _ = std::fs::remove_file(&path);
         let _ = std::fs::remove_file(crate::cluster::older_journal(path.as_ref()));
      }
   }

   pub(super) fn open_replication_journal(&self, log: &crate::cluster::ReplicationCoordinator) {
      let Some(path) = self.rdb_path() else {
         return;
      };
      let path = format!("{path}.repllog");
      let identity = self.replication_identity();
      if log.open_journal(&path, identity).is_err() {
         self.remove_replication_journal();
         let _ = log.open_journal(&path, identity);
      }
   }

   /// The log that replicas are fed from, created with the first of them.
   pub(crate) fn replication_log(&self) -> crate::cluster::ReplicationCoordinator {
      if let Some(log) = self.replication.get() {
         return log.clone();
      }
      let log = self.replication.get_or_init(|| {
         let log =
            crate::cluster::ReplicationCoordinator::new(self.cluster.replication_log_capacity);
         self.open_replication_journal(&log);
         log
      });
      // Commands that began without it log nothing. With them done, whatever
      // they wrote is in the snapshot every replica starts from.
      drop(self.atomic_command_guard());
      log.clone()
   }

   /// This node is a primary now: its data is its own from here on.
   pub(crate) fn start_leading(&self) {
      if self.replica_identity().is_some() {
         {
            // The log ended when this node began to follow another one.
            let _isolation = self.atomic_command_guard();
            self.remove_replication_journal();
            if let Some(log) = self.replication.get() {
               log.restart();
               self.open_replication_journal(log);
            }
         }
         // Records from here on count by this node's log, not by that one's.
         self.replica_installs.fetch_add(1, Ordering::AcqRel);
         self.replica_applied_offset.store(0, Ordering::Release);
         self.replica_identity.store(None);
         if let Some(path) = self.replica_meta_path.load().as_deref() {
            let _ = std::fs::remove_file(path);
            let _ = std::fs::remove_file(format!("{path}.id"));
         }
         // What was replicated is in no append-only file.
         if crate::storage::persistence::aof::enabled()
            && let Some(path) = self.rdb_path()
            && let Err(error) = crate::storage::rdb::save(self, &path)
         {
            eprintln!("[cluster] cannot save the data taken over: {error}");
         }
      }
      self.replica_in_sync.store(false, Ordering::Release);
      self.own_data.store(true, Ordering::Release);
   }

   /// This node is a replica now. Data of its own goes to a file before the
   /// primary's replaces it: writes that never reached the primary are in it.
   pub(crate) fn start_following(&self) -> std::io::Result<()> {
      if !self.own_data.load(Ordering::Acquire) {
         return Ok(());
      }
      // Waits for writes admitted while this node was a primary.
      drop(self.atomic_command_guard());
      if self.dbsize() != 0
         && let Some(path) = self.rdb_path()
      {
         let path = format!("{path}.replaced");
         crate::storage::rdb::save_copy(self, &path, self.command_guard(usize::MAX))?;
         eprintln!("[cluster] this node is a replica now, its own data was saved to {path}");
      }
      self.replica_in_sync.store(false, Ordering::Release);
      self.own_data.store(false, Ordering::Release);
      Ok(())
   }

   /// Whether a primary may replace this node's data.
   pub(crate) fn may_follow(&self) -> bool {
      !self.own_data.load(Ordering::Acquire)
   }

   pub(crate) fn set_replica_in_sync(&self, in_sync: bool) {
      self.replica_in_sync.store(in_sync, Ordering::Release);
   }

   /// Whether this replica has had everything its primary has.
   pub(crate) fn is_replica_in_sync(&self) -> bool {
      self.replica_in_sync.load(Ordering::Acquire) && self.may_follow()
   }

   /// The primary is alive, as far as this replica can tell.
   pub(crate) fn note_replica_fed(&self) {
      self
         .replica_fed_at_ms
         .store(monotonic_ms(), Ordering::Release);
   }

   /// Whether this replica may take over: it was brought up to date, and has
   /// not heard from its primary lately. The nodes that vote may still count a
   /// primary as lost that is back already.
   pub(crate) fn can_take_over(&self) -> bool {
      let silence = monotonic_ms().saturating_sub(self.replica_fed_at_ms.load(Ordering::Acquire));
      self.replica_in_sync.load(Ordering::Acquire)
         && self.may_follow()
         && silence >= self.cluster.suspect_timeout.as_millis() as u64
   }

   /// Whether replica `id` can take over from its primary without losing data
   /// that was replicated.
   pub(crate) fn can_be_promoted(&self, id: &str) -> bool {
      if id == self.cluster.local_id {
         return self.can_take_over();
      }
      self.peer_health(id).is_some_and(|peer| {
         peer.can_take_over
            && peer.state == crate::cluster::PeerState::Healthy
            && peer.unavailable_since.is_none()
      })
   }

   /// Whether this primary may still accept writes: `false` once most nodes and
   /// a replica have been out of reach for so long that they may replace it.
   #[inline]
   pub(crate) fn holds_write_lease(&self) -> bool {
      crate::cluster::lease::mono_ms() < self.write_lease_until.load(Ordering::Relaxed)
         || self.renew_write_lease()
   }

   #[cold]
   #[inline(never)]
   fn renew_write_lease(&self) -> bool {
      let Some(manager) = self.peer_manager.get() else {
         return true;
      };
      let now = crate::cluster::lease::mono_ms();
      let until = manager.write_lease(now);
      self.write_lease_until.store(until, Ordering::Relaxed);
      now < until
   }

   /// A primary that had to stop accepting writes.
   pub(crate) fn is_cut_off(&self) -> bool {
      self.cluster.enabled
         && self.cluster_topology_arc().nodes.iter().any(|node| {
            node.id == self.cluster.local_id && node.role == crate::cluster::NodeRole::Primary
         })
         && !self.holds_write_lease()
   }

   /// Sends the current topology to every peer.
   pub fn share_cluster_topology(&self) {
      if let Some(manager) = self.peer_manager.get() {
         manager.send_topology(&self.cluster_topology_arc());
      }
   }

   pub(crate) fn peer_manager(&self) -> Option<&Arc<crate::cluster::PeerManager>> {
      self.peer_manager.get()
   }
}
