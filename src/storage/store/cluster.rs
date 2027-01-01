use super::*;

pub(super) struct ClusterMetrics {
   pub(super) peers_total: AtomicUsize,
   pub(super) peers_healthy: AtomicUsize,
   pub(super) peers_suspect: AtomicUsize,
   pub(super) queue_full: AtomicU64,
   pub(super) reconnects: AtomicU64,
   pub(super) snapshot_attempts: AtomicU64,
   pub(super) replication_lag_total: AtomicU64,
   pub(super) replication_lag_max: AtomicU64,
}

impl ClusterMetrics {
   pub(super) fn new() -> Self {
      Self {
         peers_total: AtomicUsize::new(0),
         peers_healthy: AtomicUsize::new(0),
         peers_suspect: AtomicUsize::new(0),
         queue_full: AtomicU64::new(0),
         reconnects: AtomicU64::new(0),
         snapshot_attempts: AtomicU64::new(0),
         replication_lag_total: AtomicU64::new(0),
         replication_lag_max: AtomicU64::new(0),
      }
   }
}

thread_local! {
   static DEFER_RECORDS: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
   static DEFERRED: std::cell::RefCell<foldhash::HashSet<Box<[u8]>>> =
      std::cell::RefCell::new(Default::default());
}

impl Store {
   /// Lets this thread log a bulky value once per reply batch instead of once
   /// per write; it must call `settle_records` before any reply leaves.
   pub fn defer_bulky_records(on: bool) {
      DEFER_RECORDS.set(on);
   }

   #[inline(always)]
   pub fn has_unsettled_records(&self) -> bool {
      self.has_replication()
         && (crate::storage::persistence::aof::has_uncommitted()
            || DEFERRED.with_borrow(|keys| !keys.is_empty())
            || self
               .replication
               .get()
               .is_some_and(|log| log.has_journal_buffer()))
   }

   /// Logs and commits everything this thread still owes the AOF, the replicas
   /// and the replication journal. No reply to a write may leave before.
   #[inline]
   pub fn settle_records(&self) {
      if self.has_replication() {
         DEFERRED.with_borrow_mut(|keys| {
            for key in keys.drain() {
               self.record_now(&key);
            }
         });
         crate::storage::persistence::aof::commit_before_reply();
         if let Some(log) = self.replication.get()
            && !log.write_journal_buffer()
         {
            crate::storage::persistence::aof::withhold_replies();
            crate::storage::persistence::aof::set_journal_full(true);
         }
      }
   }

   fn defer_record(&self, key: &[u8]) -> bool {
      DEFERRED.with_borrow_mut(|keys| {
         let Some(value) = self.data.get_ref_bytes(key) else {
            // Publish a deletion before any later edit can reuse the key.
            keys.remove(key);
            return false;
         };
         keys.contains(key) || (value.value.is_bulky() && keys.insert(key.into()))
      })
   }

   /// A pending full image may introduce a key or change its type. An edit
   /// cannot precede that image in the log. Let settlement cover both.
   pub(crate) fn has_deferred_image(&self, keys: &[&str]) -> bool {
      DEFER_RECORDS.get()
         && DEFERRED.with_borrow(|pending| {
            !pending.is_empty() && keys.iter().any(|key| pending.contains(key.as_bytes()))
         })
   }

   pub fn cluster_state(&self) -> crate::cluster::ClusterState {
      self.cluster_state.clone()
   }

   pub fn install_peer_manager(&self, manager: Arc<crate::cluster::PeerManager>) {
      let _ = self.peer_manager.set(manager);
   }

   pub fn has_peer_manager(&self) -> bool {
      self.peer_manager.get().is_some()
   }

   pub fn peer_health(&self, peer_id: &str) -> Option<crate::cluster::PeerHealthSnapshot> {
      self
         .peer_manager
         .get()
         .and_then(|manager| manager.health(peer_id))
   }

   pub fn sync_cluster_peers(&self) {
      if let Some(manager) = self.peer_manager.get() {
         manager.sync_peers();
      }
   }

   pub fn wake_cluster_peer(&self, node_id: &str) {
      if let Some(manager) = self.peer_manager.get() {
         manager.wake_peer(node_id);
      }
   }

   #[inline(always)]
   pub fn cluster_state_ref(&self) -> &crate::cluster::ClusterState {
      &self.cluster_state
   }

   #[inline(always)]
   pub fn has_replication(&self) -> bool {
      self.replication.get().is_some() || crate::storage::persistence::aof::enabled()
   }

   /// Logs `key`'s live state to AOF and replication under read guard (or
   /// post-assign absent re-check) so per-key log order matches apply order.
   pub fn record_current_value_bytes(&self, key: &[u8]) {
      if self.has_replication() && !(DEFER_RECORDS.get() && self.defer_record(key)) {
         self.record_now(key);
      }
   }

   fn record_now(&self, key: &[u8]) {
      let aof = crate::storage::persistence::aof::get();
      let log = self.replication.get();
      if aof.is_none() && log.is_none() {
         return;
      }
      loop {
         if let Some(value) = self.data.get_ref_bytes(key) {
            let live = !value.is_expired();
            let encoded = if live && log.is_some() {
               match crate::storage::rdb::encode_single_value(&value) {
                  Ok(bytes) => Some(bytes),
                  Err(error) => {
                     if let Some(aof) = aof {
                        aof.stop_on_error("encode value", error);
                     }
                     None
                  }
               }
            } else {
               None
            };
            if let Some(aof) = aof {
               if live && log.is_none() {
                  aof.record_value(key, &value);
               } else {
                  aof.record_encoded_bytes(key, encoded.as_deref());
               }
            }
            if let Some(log) = log {
               let expiry = Some(value.expires_ms).filter(|expiry| live && *expiry != 0);
               let count = (live && Self::can_edit_value(&value) && encoded.is_some())
                  .then(|| self.write_count())
                  .flatten();
               log.lock_append()
                  .append_collection(Self::mutation_record(key, encoded, expiry), count);
            }
            // The read guard is released only after both numbers are assigned.
            drop(value);
            return;
         }
         let seq = aof.map(|aof| aof.reserve_seq());
         let mut appender = log.map(|log| log.lock_append());
         if self.data.get_ref_bytes(key).is_some() {
            // Inserted meanwhile. The reserved AOF number becomes a gap.
            continue;
         }
         if let (Some(aof), Some(seq)) = (aof, seq) {
            aof.record_reserved_bytes(seq, key, None);
         }
         if let Some(appender) = appender.as_mut() {
            let _ = appender.append(Self::mutation_record(key, None, None));
         }
         return;
      }
   }

   #[inline]
   pub fn record_current_value(&self, key: &str) {
      self.record_current_value_bytes(key.as_bytes());
   }

   fn mutation_record(
      key: &[u8],
      encoded: Option<Vec<u8>>,
      expire_at_ms: Option<u64>,
   ) -> crate::cluster::MutationRecord {
      let slot = crate::cluster::hash_slot(key);
      match encoded {
         Some(encoded) => {
            crate::cluster::MutationRecord::replace(slot, key.to_vec(), encoded, expire_at_ms)
         }
         None => crate::cluster::MutationRecord {
            offset: 0,
            slot,
            kind: crate::cluster::MutationKind::Delete,
            key: key.to_vec(),
            value: Vec::new(),
            expire_at_ms: None,
         },
      }
   }

   pub fn cluster_topology(&self) -> crate::cluster::Topology {
      self.cluster_state.topology()
   }

   pub fn cluster_topology_arc(&self) -> std::sync::Arc<crate::cluster::Topology> {
      self.cluster_state.topology_arc()
   }

   pub fn load_cluster_metadata(&self, rdb_path: &str) {
      let path = format!("{rdb_path}.cluster");
      if let Ok(Some((node_id, epoch))) = crate::storage::rdb::load_cluster_metadata(&path)
         && node_id == self.cluster.local_id
         && epoch > self.cluster_state.topology().epoch
      {
         let mut topology = self.cluster_state.topology();
         topology.epoch = epoch;
         for node in &mut topology.nodes {
            node.epoch = node.epoch.max(epoch);
         }
         let _ = self.cluster_state.replace_topology(topology);
      }
      self.cluster_meta_path.store(Some(Arc::new(path)));
      let _ = self.persist_cluster_metadata();
      self.remove_snapshot_transfers();
      match self.replication.get() {
         Some(log) => self.restore_replication_journal(log),
         // Writes made from here on are in no log, so nothing may go on from it.
         None => self.remove_replication_journal(),
      }
      let primary = self
         .cluster
         .local_node()
         .is_none_or(|node| node.role == crate::cluster::NodeRole::Primary);
      let own = primary || (self.replica_identity().is_none() && self.dbsize() != 0);
      self.own_data.store(own, Ordering::Release);
   }

   /// Installs a topology learned from a peer (newer, or merged with a
   /// concurrent change) and persists whatever ended up installed.
   pub fn install_cluster_topology(&self, topology: crate::cluster::Topology) -> bool {
      let seq_before = self.cluster_state.persist_seq();
      let changed = self.cluster_state.replace_topology(topology);
      if changed || self.cluster_state.persist_seq() != seq_before {
         self.persist_cluster_topology();
      }
      if changed {
         self.sync_cluster_peers();
      }
      changed
   }

   /// Persists in-place local topology changes (failover, SETSLOT, migration)
   /// that `install_cluster_topology` would skip as not newer.
   pub fn persist_cluster_topology(&self) {
      let meta_path = self.cluster_meta_path.load_full();
      let _ = self.cluster_state.persist_with_extra(
         &self.cluster.nodes_config_file,
         &self.cluster.local_id,
         |topology| {
            if let Some(path) = meta_path.as_deref() {
               let _ = crate::storage::rdb::save_cluster_metadata(
                  path,
                  &self.cluster.local_id,
                  topology.epoch,
               );
            }
            Ok(())
         },
      );
   }

   fn persist_cluster_metadata(&self) -> std::io::Result<()> {
      let Some(path) = self.cluster_meta_path.load_full() else {
         return Ok(());
      };
      self
         .cluster_state
         .persist_with_extra("", &self.cluster.local_id, |topology| {
            crate::storage::rdb::save_cluster_metadata(
               &path,
               &self.cluster.local_id,
               topology.epoch,
            )
         })
   }

   /// Apply an already-ordered primary mutation without appending it to the
   /// local replication log. Replica transport validates offsets separately.
   pub fn apply_replica_mutation(
      &self,
      record: &crate::cluster::MutationRecord,
   ) -> Result<(), crate::cluster::ApplyError> {
      let _guard = self.command_guard(usize::MAX);
      let key = record.key.as_slice();
      if crate::cluster::hash_slot(key) != record.slot {
         return Err(crate::cluster::ApplyError::WrongSlot);
      }
      match record.kind {
         crate::cluster::MutationKind::Edit => self.apply_collection_edit(record)?,
         crate::cluster::MutationKind::Replace => {
            let value = crate::storage::rdb::decode_single_value(&record.value)
               .map_err(|_| crate::cluster::ApplyError::InvalidValue)?;
            let old_has_ttl = self
               .data
               .get_ref_bytes(key)
               .is_some_and(|old| old.expires_ms != 0);
            if value.is_expired() {
               self.data.remove_no_clone_bytes(key);
               if old_has_ttl {
                  self.sub_ttl();
               }
            } else {
               let new_has_ttl = value.expires_ms != 0;
               self.data.insert_bytes(key, value);
               self.adjust_replaced_ttl(old_has_ttl, new_has_ttl);
            }
         }
         crate::cluster::MutationKind::Set => {
            let expires_ms = record.expire_at_ms.unwrap_or(0);
            let store_value = StoreValue {
               value: crate::storage::value::FyroDB::String(
                  crate::storage::value::SmallStr::from_slice(&record.value),
               ),
               expires_ms,
            };
            let old_has_ttl = self
               .data
               .get_ref_bytes(key)
               .is_some_and(|old| old.expires_ms != 0);
            if store_value.is_expired() {
               self.data.remove_no_clone_bytes(key);
               if old_has_ttl {
                  self.sub_ttl();
               }
            } else {
               self.data.insert_bytes(key, store_value);
               self.adjust_replaced_ttl(old_has_ttl, expires_ms != 0);
            }
         }
         crate::cluster::MutationKind::Delete => {
            let old_has_ttl = self
               .data
               .get_ref_bytes(key)
               .is_some_and(|old| old.expires_ms != 0);
            self.data.remove_no_clone_bytes(key);
            if old_has_ttl {
               self.sub_ttl();
            }
         }
         crate::cluster::MutationKind::Expire => {
            let expires_ms = record
               .expire_at_ms
               .ok_or(crate::cluster::ApplyError::InvalidValue)?;
            let became_ttl = self
               .data
               .update_with_hinted_bytes(key, None, |value| {
                  let persistent = value.expires_ms == 0;
                  value.expires_ms = expires_ms;
                  persistent
               })
               .unwrap_or(false);
            if became_ttl {
               self.add_ttl();
            }
         }
      }
      Ok(())
   }

   #[inline]
   fn adjust_replaced_ttl(&self, old_has_ttl: bool, new_has_ttl: bool) {
      match (old_has_ttl, new_has_ttl) {
         (false, true) => self.add_ttl(),
         (true, false) => self.sub_ttl(),
         _ => {}
      }
   }

   pub fn replica_applied_offset(&self) -> u64 {
      self.replica_applied_offset.load(Ordering::Acquire)
   }

   pub fn replication_coordinator(&self) -> Option<crate::cluster::ReplicationCoordinator> {
      self.replication.get().cloned()
   }

   pub fn set_replica_identity(&self, identity: [u8; 16]) {
      if self.replica_identity() != Some(identity) {
         // Whatever a save under way covers was counted by the other log.
         self.replica_installs.fetch_add(1, Ordering::AcqRel);
         self.replica_applied_offset.store(0, Ordering::Release);
         if let Some(path) = self.replica_meta_path.load().as_ref() {
            let _ = crate::storage::rdb::save_replication_metadata(
               path,
               self.cluster_state.topology().epoch,
               0,
            );
            let _ = std::fs::write(format!("{path}.id"), identity);
         }
         self.replica_identity.store(Some(Arc::new(identity)));
      }
   }

   pub fn replica_identity(&self) -> Option<[u8; 16]> {
      self.replica_identity.load().as_ref().map(|id| **id)
   }

   pub fn count_keys_in_slot(&self, slot: crate::cluster::Slot) -> usize {
      let now = crate::storage::value::approx_now_ms();
      let shards = self.data.shard_count();
      if shards < 2 {
         let mut count = 0usize;
         self.data.for_each(|key, value| {
            if !value.is_expired_at(now) && crate::cluster::hash_slot(key.as_bytes()) == slot {
               count += 1;
            }
         });
         return count;
      }
      const MAX_SCAN_THREADS: usize = 16;
      let threads = std::thread::available_parallelism()
         .map_or(1, |count| count.get())
         .min(MAX_SCAN_THREADS)
         .min(shards)
         .max(1);
      let per = shards.div_ceil(threads);
      std::thread::scope(|scope| {
         let mut handles = Vec::with_capacity(threads);
         for index in 0..threads {
            let from = index * per;
            let to = (from + per).min(shards);
            if from >= to {
               continue;
            }
            let data = &self.data;
            handles.push(scope.spawn(move || {
               let mut local = 0usize;
               data.for_each_shard_range(from, to, |key, value| {
                  if !value.is_expired_at(now) && crate::cluster::hash_slot(key.as_bytes()) == slot
                  {
                     local += 1;
                  }
               });
               local
            }));
         }
         handles
            .into_iter()
            .map(|handle| handle.join().expect("slot count thread panicked"))
            .sum()
      })
   }

   pub fn keys_in_slot(&self, slot: crate::cluster::Slot, limit: usize) -> Vec<String> {
      if limit == 0 {
         return Vec::new();
      }
      let now = crate::storage::value::approx_now_ms();
      let shards = self.data.shard_count();
      if shards < 2 {
         let mut keys = Vec::with_capacity(limit.min(1024));
         self.data.for_each(|key, value| {
            if keys.len() < limit
               && !value.is_expired_at(now)
               && crate::cluster::hash_slot(key.as_bytes()) == slot
            {
               keys.push(key.to_owned());
            }
         });
         return keys;
      }
      const MAX_SCAN_THREADS: usize = 16;
      let threads = std::thread::available_parallelism()
         .map_or(1, |count| count.get())
         .min(MAX_SCAN_THREADS)
         .min(shards)
         .max(1);
      let per = shards.div_ceil(threads);
      let global_found = std::sync::atomic::AtomicUsize::new(0);
      let mut keys = std::thread::scope(|scope| {
         let mut handles = Vec::with_capacity(threads);
         for index in 0..threads {
            let from = index * per;
            let to = (from + per).min(shards);
            if from >= to {
               continue;
            }
            let data = &self.data;
            let global = &global_found;
            handles.push(scope.spawn(move || {
               let mut found = Vec::new();
               data.for_each_shard_range(from, to, |key, value| {
                  if global.load(Ordering::Relaxed) >= limit {
                     return;
                  }
                  if !value.is_expired_at(now) && crate::cluster::hash_slot(key.as_bytes()) == slot
                  {
                     found.push(key.to_owned());
                     global.fetch_add(1, Ordering::Relaxed);
                  }
               });
               found
            }));
         }
         handles
            .into_iter()
            .flat_map(|handle| handle.join().expect("slot scan thread panicked"))
            .collect::<Vec<String>>()
      });
      keys.truncate(limit);
      keys
   }

   #[inline]
   pub fn set_replica_applied_offset(&self, offset: u64) {
      self.replica_applied_offset.store(offset, Ordering::Release);
   }

   /// Taken before a save reads the keyspace: the offset the save will cover
   /// at least, unless a snapshot from the primary is installed meanwhile.
   pub(crate) fn replica_save_mark(&self) -> Option<(u64, u64)> {
      let installs = self.replica_installs.load(Ordering::Acquire);
      let offset = self.replica_applied_offset();
      (!self.replica_installing()).then_some((offset, installs))
   }

   /// Records what the keyspace just saved to `rdb_path` covers. A restarted
   /// replica continues from there, so this never runs ahead of the data.
   pub(crate) fn persist_replica_offset(&self, rdb_path: &str, mark: Option<(u64, u64)>) {
      let meta_path = self.replica_meta_path.load();
      let Some(path) = meta_path.as_deref() else {
         return;
      };
      if self.replica_identity().is_none() || path.strip_suffix(".repl") != Some(rdb_path) {
         return;
      }
      let offset = mark
         .filter(|&(_, installs)| {
            installs == self.replica_installs.load(Ordering::Acquire) && !self.replica_installing()
         })
         .map_or(0, |(offset, _)| offset);
      if offset == 0 && !std::path::Path::new(path).exists() {
         return;
      }
      let _ = crate::storage::rdb::save_replication_metadata(
         path,
         self.cluster_state.topology_arc().epoch,
         offset,
      );
   }

   pub fn load_replication_metadata(&self, rdb_path: &str) {
      let path = format!("{rdb_path}.repl");
      if let Ok(Some((epoch, offset))) = crate::storage::rdb::load_replication_metadata(&path)
         && epoch == self.cluster.topology.epoch
         // Without the data it counts, everything has to be sent again.
         && self.dbsize() != 0
      {
         self.replica_applied_offset.store(offset, Ordering::Release);
      }
      if let Ok(bytes) = std::fs::read(format!("{path}.id"))
         && bytes.len() == 16
      {
         self
            .replica_identity
            .store(Some(Arc::new(bytes.try_into().unwrap())));
      }
      self.replica_meta_path.store(Some(Arc::new(path)));
   }

   pub fn update_cluster_health(&self, total: usize, healthy: usize, suspect: usize) {
      self.metrics.peers_total.store(total, Ordering::Relaxed);
      self.metrics.peers_healthy.store(healthy, Ordering::Relaxed);
      self.metrics.peers_suspect.store(suspect, Ordering::Relaxed);
   }

   pub fn cluster_health_counts(&self) -> (usize, usize, usize) {
      (
         self.metrics.peers_total.load(Ordering::Relaxed),
         self.metrics.peers_healthy.load(Ordering::Relaxed),
         self.metrics.peers_suspect.load(Ordering::Relaxed),
      )
   }

   pub fn update_cluster_transport_metrics(&self, queue_full: u64, reconnects: u64) {
      self.metrics.queue_full.store(queue_full, Ordering::Relaxed);
      self.metrics.reconnects.store(reconnects, Ordering::Relaxed);
   }

   pub fn record_snapshot_attempt(&self) {
      self
         .metrics
         .snapshot_attempts
         .fetch_add(1, Ordering::Relaxed);
   }

   pub fn cluster_snapshot_attempts(&self) -> u64 {
      self.metrics.snapshot_attempts.load(Ordering::Relaxed)
   }

   pub fn update_cluster_replication_lag(&self, total: u64, max: u64) {
      self
         .metrics
         .replication_lag_total
         .store(total, Ordering::Relaxed);
      self
         .metrics
         .replication_lag_max
         .store(max, Ordering::Relaxed);
   }

   pub fn cluster_replication_lag(&self) -> (u64, u64) {
      (
         self.metrics.replication_lag_total.load(Ordering::Relaxed),
         self.metrics.replication_lag_max.load(Ordering::Relaxed),
      )
   }

   pub fn cluster_transport_metrics(&self) -> (u64, u64) {
      (
         self.metrics.queue_full.load(Ordering::Relaxed),
         self.metrics.reconnects.load(Ordering::Relaxed),
      )
   }

   pub fn replica_installing(&self) -> bool {
      self.replica_installing.load(Ordering::Acquire)
   }

   pub fn set_replica_installing(&self, installing: bool) {
      if installing {
         self.replica_installs.fetch_add(1, Ordering::AcqRel);
      }
      self.replica_installing.store(installing, Ordering::Release);
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn a_reply_waits_until_the_journal_file_has_the_write() {
      let rdb = std::env::temp_dir().join(format!("fyrodb-settle-{}.rdb", std::process::id()));
      let rdb = rdb.to_str().unwrap();
      let journal = format!("{rdb}.repllog");
      let store = Store::with_config_workers(1, 16, 2);
      store
         .cluster_meta_path
         .store(Some(Arc::new(format!("{rdb}.cluster"))));
      store.replication_log();
      store.settle_records();
      let before = std::fs::metadata(&journal).unwrap().len();
      assert!(!store.has_unsettled_records());

      store.record_current_value_bytes(b"key");
      assert!(
         store.has_unsettled_records(),
         "the reply must not leave yet"
      );
      store.settle_records();
      assert!(!store.has_unsettled_records());
      let after = std::fs::metadata(&journal).unwrap().len();
      store.remove_replication_journal();
      assert!(
         after > before,
         "the reply may leave, the write is not on file"
      );
   }
}
