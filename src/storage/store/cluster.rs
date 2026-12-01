use super::*;
use std::num::NonZeroU64;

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

impl Store {
   pub fn cluster_state(&self) -> crate::cluster::ClusterState {
      self.cluster_state.clone()
   }

   #[inline(always)]
   pub fn cluster_state_ref(&self) -> &crate::cluster::ClusterState {
      &self.cluster_state
   }

   #[inline(always)]
   pub fn has_replication(&self) -> bool {
      self.replication.is_some() || crate::storage::persistence::aof::enabled()
   }

   /// Log `key`'s current state to the AOF and the replication log.
   ///
   /// Writers call this after releasing the entry lock, so two writers of one
   /// key can reach it in either order. Each call therefore logs the state it
   /// observes, and takes its AOF sequence number and replication offset at a
   /// point where that state cannot change:
   /// - a present key: while holding the entry read guard, which excludes
   ///   writers until both numbers are assigned;
   /// - an absent key: after taking both numbers, it re-checks that the key is
   ///   still absent. An insert after the re-check is logged by its own writer
   ///   with later numbers; an insert before it fails the re-check and the
   ///   call starts over.
   ///
   /// Per key, log order therefore matches apply order and the last record is
   /// the key's latest state, so replay and replicas converge on the live value.
   pub fn record_current_value_bytes(&self, key: &[u8]) {
      let aof = crate::storage::persistence::aof::get();
      let log = self.replication.as_ref();
      if aof.is_none() && log.is_none() {
         return;
      }
      loop {
         if let Some(value) = self.data.get_ref_bytes(key) {
            let mut encoded: Option<Vec<u8>> = None;
            let mut expire_at_ms: Option<NonZeroU64> = None;
            let live = !value.is_expired();
            if live {
               if aof.is_some() {
                  encoded = crate::storage::persistence::aof::encode_live(&value);
               }
               expire_at_ms = value.expires_ms().and_then(NonZeroU64::new);
               if log.is_some() && encoded.is_none() {
                  encoded = crate::storage::rdb::encode_single_value(&value).ok();
               }
            }
            if let Some(aof) = aof {
               aof.record_encoded_bytes(key, encoded.as_deref());
            }
            if let Some(log) = log {
               let _ = log.append(Self::mutation_record(
                  key,
                  if live { encoded } else { None },
                  expire_at_ms,
               ));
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
      expire_at_ms: Option<NonZeroU64>,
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

   pub fn cluster_topology_arc(&self) -> Arc<crate::cluster::Topology> {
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
      if let Some(log) = &self.replication {
         let journal_path = format!("{rdb_path}.repllog");
         let mut identity = [0u8; 16];
         use std::hash::{Hash, Hasher};
         let mut hasher = std::collections::hash_map::DefaultHasher::new();
         self.cluster.local_id.hash(&mut hasher);
         let digest = hasher.finish();
         identity[..8].copy_from_slice(&digest.to_le_bytes());
         identity[8..].copy_from_slice(&self.cluster_state.topology().epoch.to_le_bytes());
         if log.open_journal(&journal_path, identity).is_err() {
            let _ = std::fs::remove_file(&journal_path);
            let _ = log.open_journal(&journal_path, identity);
         }
      }
   }

   /// Writes the replication journal's buffered entries; called by workers
   /// once per event-loop pass, just before the AOF flush.
   #[inline]
   pub fn write_replication_journal(&self) {
      if let Some(log) = &self.replication {
         log.write_journal_buffer();
      }
   }

   /// Installs a topology learned from a peer (newer, or merged with a
   /// concurrent change) and persists whatever ended up installed.
   pub fn install_cluster_topology(&self, topology: crate::cluster::Topology) -> bool {
      if !self.cluster_state.replace_topology(topology) {
         return false;
      }
      self.persist_cluster_topology();
      true
   }

   /// Persists the installed topology. Local changes (failover, SETSLOT,
   /// migration commit) are applied to the cluster state in place, so
   /// `install_cluster_topology` would reject them as "not newer" and they
   /// were never written to nodes.conf or the epoch metadata.
   pub fn persist_cluster_topology(&self) {
      let topology = self.cluster_state.topology_arc();
      let _ = self.persist_cluster_metadata();
      let _ = crate::cluster::save_nodes_conf(
         &self.cluster.nodes_config_file,
         &topology,
         &self.cluster.local_id,
      );
   }

   fn persist_cluster_metadata(&self) -> std::io::Result<()> {
      let Some(path) = self.cluster_meta_path.load_full() else {
         return Ok(());
      };
      crate::storage::rdb::save_cluster_metadata(
         &path,
         &self.cluster.local_id,
         self.cluster_state.topology().epoch,
      )
   }

   /// Apply an already-ordered primary mutation without appending it to the
   /// local replication log. Replica transport validates offsets separately.
   pub fn apply_replica_mutation(
      &self,
      record: &crate::cluster::MutationRecord,
   ) -> Result<(), crate::cluster::ApplyError> {
      let _guard = self.command_guard(usize::MAX);
      let key =
         std::str::from_utf8(&record.key).map_err(|_| crate::cluster::ApplyError::InvalidKey)?;
      if crate::cluster::hash_slot(record.key.as_slice()) != record.slot {
         return Err(crate::cluster::ApplyError::WrongSlot);
      }
      if !cfg!(feature = "expiration") && record.expire_at_ms.is_some() {
         return Err(crate::cluster::ApplyError::InvalidValue);
      }
      match record.kind {
         crate::cluster::MutationKind::Replace => {
            let value = crate::storage::rdb::decode_single_value(&record.value)
               .map_err(|_| crate::cluster::ApplyError::InvalidValue)?;
            let old_has_ttl = self
               .data
               .get_ref(key)
               .is_some_and(|old| old.expires_ms().is_some());
            if value.is_expired() {
               self.data.remove_no_clone(key);
               if old_has_ttl {
                  self.sub_ttl();
               }
            } else {
               let new_has_ttl = value.expires_ms().is_some();
               self.data.insert_str(key, value);
               self.adjust_replaced_ttl(old_has_ttl, new_has_ttl);
            }
         }
         crate::cluster::MutationKind::Set => {
            let value = std::str::from_utf8(&record.value)
               .map_err(|_| crate::cluster::ApplyError::InvalidValue)?;
            let expires_ms = record.expire_at_ms;
            let store_value = StoreValue::with_expiry(
               crate::storage::value::FyroDB::String(crate::storage::value::SmallStr::new(value)),
               expires_ms.map_or(0, NonZeroU64::get),
            );
            let old_has_ttl = self
               .data
               .get_ref(key)
               .is_some_and(|old| old.expires_ms().is_some());
            if store_value.is_expired() {
               self.data.remove_no_clone(key);
               if old_has_ttl {
                  self.sub_ttl();
               }
            } else {
               self.data.set_str(key, store_value);
               self.adjust_replaced_ttl(old_has_ttl, expires_ms.is_some());
            }
         }
         crate::cluster::MutationKind::Delete => {
            let old_has_ttl = self
               .data
               .get_ref(key)
               .is_some_and(|old| old.expires_ms().is_some());
            self.data.remove_no_clone(key);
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
               .update_with(key, |value| {
                  let persistent = value.expires_ms().is_none();
                  value.set_expires_ms(expires_ms.get());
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
      self.replication.clone()
   }

   pub fn replication_identity(&self) -> Option<[u8; 16]> {
      self.replication.as_ref().and_then(|log| log.identity())
   }

   pub fn set_replica_identity(&self, identity: [u8; 16]) {
      if self.replica_identity() != Some(identity) {
         self.replica_applied_offset.store(0, Ordering::Release);
         if let Some(path) = self.replica_meta_path.load().as_ref() {
            let _ = crate::storage::rdb::save_replication_metadata(
               path,
               self.cluster_state.topology().epoch,
               0,
            );
         }
      }
      self.replica_identity.store(Some(Arc::new(identity)));
      if let Some(path) = self.replica_meta_path.load().as_ref() {
         let _ = std::fs::write(format!("{path}.id"), identity);
      }
   }

   pub fn replica_identity(&self) -> Option<[u8; 16]> {
      self.replica_identity.load().as_ref().map(|id| **id)
   }

   /// Visit live values in one hash slot. The callback receives an owned
   /// mutation record, keeping migration payloads bounded to one key.
   pub fn for_each_slot_record(
      &self,
      slot: crate::cluster::Slot,
      mut visit: impl FnMut(crate::cluster::MutationRecord),
   ) {
      self.data.for_each(|key, value| {
         if crate::cluster::hash_slot(key.as_bytes()) != slot || value.is_expired() {
            return;
         }
         if let Ok(encoded) = crate::storage::rdb::encode_single_value(value) {
            visit(crate::cluster::MutationRecord::replace(
               slot,
               key.as_bytes().to_vec(),
               encoded,
               value.expires_ms().and_then(NonZeroU64::new),
            ));
         }
      });
   }

   pub fn remove_migrated_key(&self, key: &str) {
      let _ = self.data.remove_no_clone(key);
   }

   pub fn remove_slot_values(&self, slot: crate::cluster::Slot) -> usize {
      let mut removed = 0usize;
      self.data.retain(|key, value| {
         if crate::cluster::hash_slot(key.as_bytes()) != slot {
            return true;
         }
         if value.expires_ms().is_some() {
            self.sub_ttl();
         }
         removed += 1;
         false
      });
      removed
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
      let global_found = AtomicUsize::new(0);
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

   /// Updates the replica applied offset in memory.
   #[inline]
   pub fn set_replica_applied_offset(&self, offset: u64) {
      self.replica_applied_offset.store(offset, Ordering::Release);
   }

   pub fn persist_replica_offset(&self) {
      let offset = self.replica_applied_offset();
      if let Some(path) = self.replica_meta_path.load().as_deref() {
         let _ = crate::storage::rdb::save_replication_metadata(
            path,
            self.cluster_state.topology_arc().epoch,
            offset,
         );
      }
   }

   pub fn load_replication_metadata(&self, rdb_path: &str) {
      let path = format!("{rdb_path}.repl");
      if let Ok(Some((epoch, offset))) = crate::storage::rdb::load_replication_metadata(&path)
         && epoch == self.cluster.topology.epoch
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
      self.replica_installing.store(installing, Ordering::Release);
   }
}

#[cfg(test)]
mod expiration_tests {
   use super::*;
   #[cfg(not(feature = "expiration"))]
   use crate::cluster::ApplyError;
   use crate::cluster::{MutationKind, MutationRecord};

   #[test]
   fn slot_records_preserve_expiration_deadlines() {
      let store = Store::new();
      let persistent = "persistent{slot}";
      let expiring = "expiring{slot}";
      let slot = crate::cluster::hash_slot(persistent.as_bytes());
      store.set(persistent, StoreValue::string("value".to_owned()));
      if cfg!(feature = "expiration") {
         let mut value = StoreValue::string("value".to_owned());
         value.set_expires_ms(u64::MAX);
         store.set(expiring, value);
      }

      let mut records = Vec::new();
      store.for_each_slot_record(slot, |record| records.push(record));
      assert_eq!(
         records.len(),
         if cfg!(feature = "expiration") { 2 } else { 1 }
      );
      for record in records {
         let expected = if record.key == expiring.as_bytes() {
            NonZeroU64::new(u64::MAX)
         } else {
            assert_eq!(record.key, persistent.as_bytes());
            None
         };
         assert_eq!(record.expire_at_ms, expected);
         let value = crate::storage::rdb::decode_single_value(&record.value).unwrap();
         assert_eq!(value.expires_ms(), expected.map(NonZeroU64::get));
      }
   }

   #[test]
   #[cfg(not(feature = "expiration"))]
   fn replica_rejects_deadlines_without_mutating_existing_values() {
      let store = Store::new();
      let key = b"key";
      let mut record = MutationRecord {
         offset: 1,
         slot: crate::cluster::hash_slot(key),
         kind: MutationKind::Set,
         key: key.to_vec(),
         value: b"old".to_vec(),
         expire_at_ms: None,
      };
      store.apply_replica_mutation(&record).unwrap();
      for deadline in [1, u64::MAX] {
         for kind in [
            MutationKind::Set,
            MutationKind::Expire,
            MutationKind::Replace,
            MutationKind::Delete,
         ] {
            record.kind = kind;
            record.value = if kind == MutationKind::Replace {
               crate::storage::rdb::encode_string_value(b"new", 0)
            } else {
               b"new".to_vec()
            };
            record.expire_at_ms = NonZeroU64::new(deadline);
            assert_eq!(
               store.apply_replica_mutation(&record),
               Err(ApplyError::InvalidValue)
            );
            assert_eq!(store.get("key").as_deref(), Some("old"));
         }
         record.kind = MutationKind::Replace;
         record.expire_at_ms = None;
         record.value = crate::storage::rdb::encode_string_value(b"new", deadline);
         assert_eq!(
            store.apply_replica_mutation(&record),
            Err(ApplyError::InvalidValue)
         );
         assert_eq!(store.get("key").as_deref(), Some("old"));
      }
      record.value = crate::storage::rdb::encode_string_value(b"new", 0);
      store.apply_replica_mutation(&record).unwrap();
      assert_eq!(store.get("key").as_deref(), Some("new"));
      record.kind = MutationKind::Expire;
      assert_eq!(
         store.apply_replica_mutation(&record),
         Err(ApplyError::InvalidValue)
      );
      record.kind = MutationKind::Delete;
      store.apply_replica_mutation(&record).unwrap();
      assert_eq!(store.get("key"), None);
   }

   #[test]
   #[cfg(feature = "expiration")]
   fn replica_applies_expiring_values_when_enabled() {
      let store = Store::new();
      let key = b"key";
      let mut record = MutationRecord {
         offset: 1,
         slot: crate::cluster::hash_slot(key),
         kind: MutationKind::Set,
         key: key.to_vec(),
         value: b"one".to_vec(),
         expire_at_ms: NonZeroU64::new(u64::MAX),
      };
      store.apply_replica_mutation(&record).unwrap();
      assert_eq!(store.get("key").as_deref(), Some("one"));
      assert_eq!(store.ttl_live(), 1);

      record.kind = MutationKind::Replace;
      record.value = crate::storage::rdb::encode_string_value(b"two", u64::MAX);
      store.apply_replica_mutation(&record).unwrap();
      assert_eq!(store.get("key").as_deref(), Some("two"));
      assert_eq!(store.ttl_live(), 1);

      record.kind = MutationKind::Set;
      record.expire_at_ms = NonZeroU64::new(1);
      record.value = b"expired".to_vec();
      store.apply_replica_mutation(&record).unwrap();
      assert_eq!(store.get("key"), None);
      assert_eq!(store.ttl_live(), 0);

      record.expire_at_ms = None;
      record.value = b"three".to_vec();
      store.apply_replica_mutation(&record).unwrap();
      record.kind = MutationKind::Expire;
      record.expire_at_ms = NonZeroU64::new(u64::MAX);
      store.apply_replica_mutation(&record).unwrap();
      assert_eq!(store.get("key").as_deref(), Some("three"));
      assert_eq!(store.ttl_live(), 1);
      record.kind = MutationKind::Delete;
      record.expire_at_ms = None;
      store.apply_replica_mutation(&record).unwrap();
      assert_eq!(store.ttl_live(), 0);
   }
}
