use arc_swap::ArcSwap;
use parking_lot::{Mutex, RwLock};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use super::{FailureReport, FailureTracker};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MeetHandshakeOutcome {
   /// The pending MEET was cancelled, superseded, or the peer topology was invalid.
   Aborted,
   /// Handshake succeeded and cleared pending status; local topology did not change.
   Unchanged,
   /// Handshake succeeded and updated local topology (`id_replaced` indicates provisional ID was replaced).
   Applied { id_replaced: bool },
}

type PersistSnapshot = (
   u64,
   Arc<super::Topology>,
   HashMap<String, u64>,
   HashMap<String, u64>,
   HashMap<String, u64>,
   Vec<u64>,
);

pub(crate) type PendingDeadlinesMap = HashMap<String, (u64, Option<Instant>)>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TombstoneLimitError {
   WindowExceeded,
   CapacityExceeded,
}

impl std::fmt::Display for TombstoneLimitError {
   fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
      match self {
         Self::WindowExceeded => {
            f.write_str("cluster MEET/FORGET tombstone window limit exceeded; retry later")
         }
         Self::CapacityExceeded => {
            f.write_str("cluster tombstone capacity limit reached; cannot accept more tombstones")
         }
      }
   }
}

impl std::error::Error for TombstoneLimitError {}

#[derive(Debug, Clone, Copy)]
struct PendingMeet {
   generation: u64,
   pin_deadline: Option<Instant>,
}

struct PublishedTopology {
   topology: Arc<super::Topology>,
   routing: Arc<super::RoutingTable>,
   /// Provisional `CLUSTER MEET` nodes awaiting handshake, mapped to a monotonic
   /// generation and optional prune-pin deadline.
   pending_meets: HashMap<String, PendingMeet>,
   /// Forgotten node IDs mapped to the generation at which they were forgotten,
   /// never evicted automatically so later gossip cannot resurrect them.
   forgotten_tombstones: HashMap<String, u64>,
   /// Timestamps of accepted MEET/FORGET tombstone changes within the window.
   tombstone_window_events: VecDeque<Instant>,
   next_meet_gen: u64,
}

#[derive(Clone)]
pub struct ClusterState {
   /// Votes needed to replace a primary; 0 for a majority of the known nodes.
   votes: usize,
   /// When this node last took over from its primary, on the `mono_ms` clock.
   took_over_at: Arc<AtomicU64>,
   failures: Arc<Mutex<FailureTracker>>,
   published: Arc<RwLock<PublishedTopology>>,
   persist_lock: Arc<Mutex<()>>,
   persist_seq: Arc<AtomicU64>,
   version: Arc<AtomicU64>,
   /// Epoch of the installed topology, readable without the lock: every
   /// outbound bus frame is stamped with it.
   epoch: Arc<AtomicU64>,
   meet_timeout: Duration,
   tombstone_window_limit: usize,
   tombstone_window: Duration,
   max_tombstones: usize,
   migrations: Arc<ArcSwap<std::collections::HashMap<u16, String>>>,
   imports: Arc<ArcSwap<std::collections::HashMap<u16, String>>>,
   has_imports: Arc<AtomicBool>,
   has_migrations: Arc<AtomicBool>,
}

impl ClusterState {
   pub fn new(quorum: usize, retention: Duration) -> Self {
      Self::build(quorum, retention, super::Topology::default())
   }

   pub fn with_topology(quorum: usize, retention: Duration, topology: super::Topology) -> Self {
      Self::build(quorum, retention, topology)
   }

   pub fn with_meet_timeout(mut self, meet_timeout: Duration) -> Self {
      self.meet_timeout = meet_timeout;
      self
   }

   pub fn with_tombstone_limits(mut self, window_limit: usize, window: Duration) -> Self {
      self.tombstone_window_limit = window_limit;
      self.tombstone_window = window;
      self
   }

   pub fn with_max_tombstones(mut self, max_tombstones: usize) -> Self {
      self.max_tombstones = max_tombstones;
      self
   }

   fn build(quorum: usize, retention: Duration, topology: super::Topology) -> Self {
      let routing = super::RoutingTable::build(&topology);
      let epoch = topology.epoch;
      Self {
         votes: quorum,
         took_over_at: Arc::default(),
         failures: Arc::new(Mutex::new(FailureTracker::new(quorum, retention))),
         published: Arc::new(RwLock::new(PublishedTopology {
            topology: Arc::new(topology),
            routing: Arc::new(routing),
            pending_meets: HashMap::new(),
            forgotten_tombstones: HashMap::new(),
            tombstone_window_events: VecDeque::new(),
            next_meet_gen: 1,
         })),
         persist_lock: Arc::new(Mutex::new(())),
         persist_seq: Arc::new(AtomicU64::new(1)),
         version: Arc::new(AtomicU64::new(1)),
         epoch: Arc::new(AtomicU64::new(epoch)),
         meet_timeout: super::DEFAULT_PENDING_MEET_TIMEOUT,
         tombstone_window_limit: super::DEFAULT_TOMBSTONE_WINDOW_LIMIT,
         tombstone_window: super::DEFAULT_TOMBSTONE_WINDOW,
         max_tombstones: super::DEFAULT_TOMBSTONE_MAX_ENTRIES,
         migrations: Arc::new(ArcSwap::default()),
         imports: Arc::new(ArcSwap::default()),
         has_imports: Arc::new(AtomicBool::new(false)),
         has_migrations: Arc::new(AtomicBool::new(false)),
      }
   }

   pub fn topology(&self) -> super::Topology {
      self.topology_arc().as_ref().clone()
   }

   pub fn topology_arc(&self) -> Arc<super::Topology> {
      Arc::clone(&self.published.read().topology)
   }

   pub fn seed_pending_meets(&self, pending: &HashSet<String>) {
      let pending_map: HashMap<String, u64> = pending.iter().map(|id| (id.clone(), 0)).collect();
      self.restore_persisted_state(&pending_map, &HashMap::new());
   }

   pub fn restore_persisted_state(
      &self,
      pending: &HashMap<String, u64>,
      tombstones: &HashMap<String, u64>,
   ) {
      self.restore_persisted_state_with_pins(pending, &HashMap::new(), tombstones);
   }

   pub fn restore_persisted_state_with_pins(
      &self,
      pending: &HashMap<String, u64>,
      pin_remaining_ms: &HashMap<String, u64>,
      tombstones: &HashMap<String, u64>,
   ) {
      if pending.is_empty() && tombstones.is_empty() {
         return;
      }
      let mut snapshot = self.published.write();
      let max_gen = pending
         .values()
         .copied()
         .chain(tombstones.values().copied())
         .max()
         .unwrap_or(0);
      snapshot.next_meet_gen = snapshot.next_meet_gen.max(max_gen.saturating_add(1)).max(1);

      let additional = tombstones
         .keys()
         .filter(|id| !snapshot.forgotten_tombstones.contains_key(*id))
         .count();
      assert!(
         snapshot
            .forgotten_tombstones
            .len()
            .saturating_add(additional)
            <= self.max_tombstones,
         "persisted cluster tombstones exceed capacity; refusing to discard FORGET exclusions"
      );
      for (id, gen_val) in tombstones {
         snapshot
            .forgotten_tombstones
            .insert(id.clone(), (*gen_val).max(1));
      }
      // A restart cannot replenish admission credit. Conservatively charge a
      // full window when restoring changes; no wall clock or downtime assumption.
      snapshot.tombstone_window_events =
         std::iter::repeat_n(Instant::now(), self.tombstone_window_limit).collect();

      let ids: Vec<String> = snapshot
         .topology
         .nodes
         .iter()
         .filter(|n| pending.contains_key(&n.id))
         .map(|n| n.id.clone())
         .collect();
      let now = Instant::now();
      for id in ids {
         let saved_gen = pending.get(&id).copied().unwrap_or(0);
         let generation = if saved_gen > 0 {
            saved_gen
         } else {
            alloc_gen(&mut snapshot)
         };
         if saved_gen == 0 {
            snapshot.forgotten_tombstones.remove(&id);
         }
         let pin_deadline = match pin_remaining_ms.get(&id).copied() {
            Some(0) => None,
            Some(ms) => Some(meet_deadline(
               now,
               Duration::from_millis(ms).min(self.meet_timeout),
            )),
            None => (saved_gen > 0).then(|| meet_deadline(now, self.meet_timeout)),
         };
         snapshot.pending_meets.insert(
            id,
            PendingMeet {
               generation,
               pin_deadline,
            },
         );
      }
      self.persist_seq.fetch_add(1, Ordering::Release);
   }

   /// Restores persisted admission ages to prevent credit replenishment across
   /// restarts; empty slice preserves any conservative full window.
   pub fn restore_admission_window_events(&self, event_age_ms: &[u64]) {
      if event_age_ms.is_empty() {
         return;
      }
      let now = Instant::now();
      let mut snapshot = self.published.write();
      snapshot.tombstone_window_events = event_age_ms
         .iter()
         .map(|age_ms| {
            now.checked_sub(Duration::from_millis(*age_ms))
               .unwrap_or(now)
         })
         .collect();
      prune_window_events(
         &mut snapshot.tombstone_window_events,
         now,
         self.tombstone_window,
      );
      self.persist_seq.fetch_add(1, Ordering::Release);
   }

   pub fn pending_meet_generation(&self, node_id: &str) -> Option<u64> {
      self
         .published
         .read()
         .pending_meets
         .get(node_id)
         .map(|p| p.generation)
   }

   pub fn pending_meet_count(&self) -> usize {
      self.published.read().pending_meets.len()
   }

   pub fn pinned_meet_count(&self) -> usize {
      self
         .published
         .read()
         .pending_meets
         .values()
         .filter(|p| p.pin_deadline.is_some())
         .count()
   }

   pub fn persist_seq(&self) -> u64 {
      self.persist_seq.load(Ordering::Acquire)
   }

   pub fn topology_and_pending_meets(&self) -> (Arc<super::Topology>, HashSet<String>) {
      let snapshot = self.published.read();
      (
         Arc::clone(&snapshot.topology),
         snapshot.pending_meets.keys().cloned().collect(),
      )
   }

   fn snapshot_for_persist(&self) -> PersistSnapshot {
      let snapshot = self.published.read();
      let now = Instant::now();
      let mut pending_gens = HashMap::with_capacity(snapshot.pending_meets.len());
      let mut pin_remaining_ms = HashMap::with_capacity(snapshot.pending_meets.len());
      for (id, p) in &snapshot.pending_meets {
         pending_gens.insert(id.clone(), p.generation);
         let rem_ms = p.pin_deadline.map_or(0, |d| {
            if d > now {
               d.duration_since(now).as_millis().clamp(1, u64::MAX as u128) as u64
            } else {
               0
            }
         });
         pin_remaining_ms.insert(id.clone(), rem_ms);
      }
      let window_event_age_ms: Vec<u64> = snapshot
         .tombstone_window_events
         .iter()
         .map(|event| {
            now.saturating_duration_since(*event)
               .as_millis()
               .min(u64::MAX as u128) as u64
         })
         .collect();
      (
         self.persist_seq.load(Ordering::Acquire),
         Arc::clone(&snapshot.topology),
         pending_gens,
         pin_remaining_ms,
         snapshot.forgotten_tombstones.clone(),
         window_event_age_ms,
      )
   }

   pub fn persist_nodes_conf(&self, path: &str, local_id: &str) -> std::io::Result<()> {
      self.persist_nodes_conf_with_hooks(path, local_id, || {}, || {})
   }

   /// Serializes persistence under `persist_lock`, re-checking `persist_seq`
   /// under `published.read()` so concurrent `FORGET` cannot be overwritten.
   pub fn persist_nodes_conf_with_hook<F>(
      &self,
      path: &str,
      local_id: &str,
      before_write: F,
   ) -> std::io::Result<()>
   where
      F: FnOnce(),
   {
      self.persist_nodes_conf_with_hooks(path, local_id, before_write, || {})
   }

   pub fn persist_nodes_conf_with_hooks<F, G>(
      &self,
      path: &str,
      local_id: &str,
      before_write: F,
      before_rename: G,
   ) -> std::io::Result<()>
   where
      F: FnOnce(),
      G: FnOnce(),
   {
      self.persist_with_hooks(path, local_id, before_write, before_rename, |_| Ok(()))
   }

   pub fn persist_with_extra(
      &self,
      path: &str,
      local_id: &str,
      write_extra: impl FnMut(&super::Topology) -> std::io::Result<()>,
   ) -> std::io::Result<()> {
      self.persist_with_hooks(path, local_id, || {}, || {}, write_extra)
   }

   pub(crate) fn persist_with_hooks<F, G, E>(
      &self,
      path: &str,
      local_id: &str,
      before_write: F,
      before_rename: G,
      mut write_extra: E,
   ) -> std::io::Result<()>
   where
      F: FnOnce(),
      G: FnOnce(),
      E: FnMut(&super::Topology) -> std::io::Result<()>,
   {
      let _persist = self.persist_lock.lock();
      let mut before_write = Some(before_write);
      let mut before_rename = Some(before_rename);
      loop {
         let (seq, topology, pending_meets, pin_remaining_ms, tombstones, window_event_age_ms) =
            self.snapshot_for_persist();
         if window_event_age_ms.len() > crate::cluster::config::MAX_PERSISTED_WINDOW_EVENTS {
            return Err(std::io::Error::other(format!(
               "admission window has {} entries, above the persisted cap of {}; refusing to write a nodes.conf that cannot be reloaded",
               window_event_age_ms.len(),
               crate::cluster::config::MAX_PERSISTED_WINDOW_EVENTS
            )));
         }
         if let Some(hook) = before_write.take() {
            hook();
         }
         write_extra(&topology)?;
         if self.persist_seq.load(Ordering::Acquire) != seq {
            continue;
         }
         if path.is_empty() {
            return Ok(());
         }
         let content = super::config::format_nodes_conf_with_pins(
            &topology,
            local_id,
            &pending_meets,
            Some(&pin_remaining_ms),
            &tombstones,
            &window_event_age_ms,
         );
         super::config::check_nodes_conf_loadable(&content)?;
         let tmp = super::config::write_and_sync_temp(path, &content)?;
         if let Some(hook) = before_rename.take() {
            hook();
         }
         let rename_res = {
            // Hold `published.read()` across final sequence check and rename so
            // topology mutations cannot land between the check and rename.
            let _guard = self.published.read();
            if self.persist_seq.load(Ordering::Acquire) != seq {
               Ok(false)
            } else {
               std::fs::rename(&tmp, path).map(|()| true)
            }
         };
         match rename_res {
            Ok(true) => {
               super::config::sync_parent_dir(path)?;
               return Ok(());
            }
            Ok(false) => {
               let _ = std::fs::remove_file(&tmp);
               continue;
            }
            Err(err) => {
               let _ = std::fs::remove_file(&tmp);
               return Err(err);
            }
         }
      }
   }

   pub fn topology_and_pending_map(&self) -> (Arc<super::Topology>, HashMap<String, u64>) {
      let snapshot = self.published.read();
      (
         Arc::clone(&snapshot.topology),
         snapshot
            .pending_meets
            .iter()
            .map(|(id, p)| (id.clone(), p.generation))
            .collect(),
      )
   }

   pub(crate) fn topology_and_pending_deadlines(
      &self,
   ) -> (Arc<super::Topology>, PendingDeadlinesMap) {
      let snapshot = self.published.read();
      (
         Arc::clone(&snapshot.topology),
         snapshot
            .pending_meets
            .iter()
            .map(|(id, p)| (id.clone(), (p.generation, p.pin_deadline)))
            .collect(),
      )
   }

   pub fn topology_and_routing_arc(&self) -> (Arc<super::Topology>, Arc<super::RoutingTable>) {
      let snapshot = self.published.read();
      (
         Arc::clone(&snapshot.topology),
         Arc::clone(&snapshot.routing),
      )
   }

   #[inline]
   pub fn epoch(&self) -> u64 {
      self.epoch.load(Ordering::Acquire)
   }

   #[inline(always)]
   pub fn topology_version(&self) -> u64 {
      self.version.load(Ordering::Acquire)
   }

   /// Version is checked before the lock: steady state is one Acquire load.
   /// The table rides along, so generations cannot be mixed.
   pub fn topology_if_newer(
      &self,
      cached: u64,
   ) -> Option<(u64, Arc<super::Topology>, Arc<super::RoutingTable>)> {
      if self.version.load(Ordering::Acquire) == cached {
         return None;
      }
      let snapshot = self.published.read();
      Some((
         self.topology_version(),
         Arc::clone(&snapshot.topology),
         Arc::clone(&snapshot.routing),
      ))
   }

   fn install_topology(&self, snapshot: &mut PublishedTopology, topology: Arc<super::Topology>) {
      snapshot.routing = Arc::new(super::RoutingTable::build(&topology));
      self.epoch.store(topology.epoch, Ordering::Release);
      snapshot.topology = topology;
      self.persist_seq.fetch_add(1, Ordering::Release);
      self.version.fetch_add(1, Ordering::Release);
   }

   pub fn begin_slot_migration(&self, slot: super::Slot, target: String) -> bool {
      if target.is_empty() || target.len() > 256 {
         return false;
      }
      let snapshot = self.published.write();
      let topology = &snapshot.topology;
      if topology.owner(slot).is_none() || !topology.nodes.iter().any(|node| node.id == target) {
         return false;
      }
      let mut map = self.migrations.load_full();
      Arc::make_mut(&mut map).insert(slot.value(), target);
      self.migrations.store(map);
      self.has_migrations.store(true, Ordering::Release);
      true
   }

   pub fn finish_slot_migration(&self, slot: super::Slot) {
      let _update = self.published.write();
      self.clear_migration(slot);
   }

   fn clear_migration(&self, slot: super::Slot) {
      let mut map = self.migrations.load_full();
      let map_mut = Arc::make_mut(&mut map);
      map_mut.remove(&slot.value());
      let empty = map_mut.is_empty();
      self.migrations.store(map);
      if empty {
         self.has_migrations.store(false, Ordering::Release);
      }
   }

   pub fn commit_slot_migration(&self, slot: super::Slot) -> Option<super::Topology> {
      let mut snapshot = self.published.write();
      let target = self.migrations.load().get(&slot.value()).cloned()?;
      let mut topology = snapshot.topology.as_ref().clone();
      let source_index = topology.nodes.iter().position(|node| {
         node.role == super::NodeRole::Primary
            && node.slots.iter().any(|range| range.contains(slot))
      })?;
      let target_index = topology.nodes.iter().position(|node| node.id == target)?;
      remove_slot(&mut topology.nodes[source_index].slots, slot);
      topology.nodes[target_index].role = super::NodeRole::Primary;
      topology.nodes[target_index].replica_of = None;
      topology.nodes[target_index]
         .slots
         .push(super::SlotRange::new(slot, slot)?);
      topology.epoch = topology.epoch.saturating_add(1);
      topology.nodes[source_index].epoch = topology.epoch;
      topology.nodes[target_index].epoch = topology.epoch;
      self.install_topology(&mut snapshot, Arc::new(topology.clone()));
      self.clear_migration(slot);
      Some(topology)
   }

   pub fn migrating_target(&self, slot: super::Slot) -> Option<String> {
      if !self.has_migrations.load(Ordering::Acquire) {
         return None;
      }
      self.migrations.load().get(&slot.value()).cloned()
   }

   #[inline]
   pub fn is_migrating(&self, slot: super::Slot) -> bool {
      self.has_migrations.load(Ordering::Acquire)
         && self.migrations.load().contains_key(&slot.value())
   }

   pub fn begin_slot_import(&self, slot: super::Slot, source: String) -> bool {
      if source.is_empty() || source.len() > 256 {
         return false;
      }
      let _update = self.published.write();
      let mut map = self.imports.load_full();
      Arc::make_mut(&mut map).insert(slot.value(), source);
      self.imports.store(map);
      self.has_imports.store(true, Ordering::Release);
      true
   }

   pub fn finish_slot_import(&self, slot: super::Slot) {
      let _update = self.published.write();
      let mut map = self.imports.load_full();
      let map_mut = Arc::make_mut(&mut map);
      map_mut.remove(&slot.value());
      let empty = map_mut.is_empty();
      self.imports.store(map);
      if empty {
         self.has_imports.store(false, Ordering::Release);
      }
   }

   pub fn is_importing(&self, slot: super::Slot) -> bool {
      if !self.has_imports.load(Ordering::Acquire) {
         return false;
      }
      self.imports.load().contains_key(&slot.value())
   }

   pub fn import_source(&self, slot: super::Slot) -> Option<String> {
      if !self.has_imports.load(Ordering::Acquire) {
         return None;
      }
      self.imports.load().get(&slot.value()).cloned()
   }

   /// Installs peer/disk topology; same-epoch conflicts merge concurrently via
   /// `Topology::merge_concurrent` instead of splitting. Returns true if changed.
   pub fn replace_topology(&self, mut topology: super::Topology) -> bool {
      if !topology.is_valid() {
         return false;
      }
      let mut snapshot = self.published.write();
      self.expire_pending_meets_locked(&mut snapshot, Instant::now());
      if !snapshot.forgotten_tombstones.is_empty() {
         topology
            .nodes
            .retain(|n| !snapshot.forgotten_tombstones.contains_key(&n.id));
      }
      let current = snapshot.topology.as_ref();
      let next = if topology.epoch > current.epoch {
         topology
      } else if topology.epoch == current.epoch && topology.nodes != current.nodes {
         let merged = super::Topology::merge_concurrent(current, &topology);
         if !merged.is_valid() {
            return false;
         }
         merged
      } else {
         return false;
      };
      snapshot
         .pending_meets
         .retain(|id, _| next.nodes.iter().any(|n| &n.id == id));
      self.install_topology(&mut snapshot, Arc::new(next));
      true
   }

   /// How many nodes have to report a primary before it is replaced.
   pub fn votes_needed(&self) -> usize {
      match self.votes {
         0 => self.majority(),
         votes => votes,
      }
   }

   pub(crate) fn took_over_at(&self) -> u64 {
      self.took_over_at.load(Ordering::Relaxed)
   }

   pub(crate) fn majority(&self) -> usize {
      self.published.read().topology.nodes.len() / 2 + 1
   }

   pub fn promote_replica(&self, failed_id: &str, epoch: u64) -> Option<super::Topology> {
      self.promote_replica_if(failed_id, epoch, |_| true)
   }

   /// Promote the best replica for a quorum-confirmed failed primary, out of
   /// those `eligible`. The greatest node epoch wins; ties are deterministic.
   /// The failed node and its other replicas follow the promoted one.
   pub fn promote_replica_if(
      &self,
      failed_id: &str,
      epoch: u64,
      eligible: impl Fn(&str) -> bool,
   ) -> Option<super::Topology> {
      self.promote(failed_id, epoch, eligible, None)
   }

   /// `promote_replica_if`, but only when `local_id` is the one to promote. It
   /// alone knows whether the primary is still in touch with it, and two nodes
   /// cannot pick different replicas.
   pub(crate) fn take_over(
      &self,
      local_id: &str,
      failed_id: &str,
      epoch: u64,
      eligible: impl Fn(&str) -> bool,
   ) -> Option<super::Topology> {
      let promoted = self.promote(failed_id, epoch, eligible, Some(local_id));
      if promoted.is_some() {
         let now = super::lease::mono_ms();
         self.took_over_at.store(now, Ordering::Relaxed);
      }
      promoted
   }

   fn promote(
      &self,
      failed_id: &str,
      epoch: u64,
      eligible: impl Fn(&str) -> bool,
      only: Option<&str>,
   ) -> Option<super::Topology> {
      let votes = self.votes_needed();
      if self.failure_report_count(failed_id, epoch) < votes {
         return None;
      }
      let mut snapshot = self.published.write();
      let mut topology = snapshot.topology.as_ref().clone();
      if topology.epoch != epoch {
         return None;
      }
      let failed_index = topology
         .nodes
         .iter()
         .position(|node| node.id == failed_id)?;
      if topology.nodes[failed_index].role != super::NodeRole::Primary {
         return None;
      }
      let replica_index = topology
         .nodes
         .iter()
         .enumerate()
         .filter(|(_, node)| {
            node.role == super::NodeRole::Replica
               && node.replica_of.as_deref() == Some(failed_id)
               && eligible(&node.id)
         })
         .max_by_key(|(_, node)| (node.epoch, std::cmp::Reverse(node.id.as_str())))
         .map(|(index, _)| index)?;
      if only.is_some_and(|id| topology.nodes[replica_index].id != id) {
         return None;
      }
      let slots = topology.nodes[failed_index].slots.clone();
      let next_epoch = epoch.saturating_add(1);
      let promoted_id = topology.nodes[replica_index].id.clone();
      // Their node epoch stays: were another of them promoted at the same time,
      // its own claim has to outrank this view of it.
      for node in &mut topology.nodes {
         if node.replica_of.as_deref() == Some(failed_id) {
            node.replica_of = Some(promoted_id.clone());
         }
      }
      topology.nodes[failed_index].role = super::NodeRole::Replica;
      topology.nodes[failed_index].replica_of = Some(promoted_id);
      topology.nodes[failed_index].slots.clear();
      topology.nodes[failed_index].epoch = next_epoch;
      topology.nodes[replica_index].role = super::NodeRole::Primary;
      topology.nodes[replica_index].replica_of = None;
      topology.nodes[replica_index].slots = slots;
      topology.nodes[replica_index].epoch = next_epoch;
      topology.epoch = next_epoch;
      self.install_topology(&mut snapshot, Arc::new(topology.clone()));
      Some(topology)
   }

   /// Makes `local_id` a replica of `primary_id` (CLUSTER REPLICATE).
   pub fn follow(&self, local_id: &str, primary_id: &str) -> Result<super::Topology, &'static str> {
      let mut snapshot = self.published.write();
      let mut topology = snapshot.topology.as_ref().clone();
      let position = |id: &str| topology.nodes.iter().position(|node| node.id == id);
      let primary = position(primary_id).ok_or("Unknown node")?;
      let local = position(local_id).ok_or("Unknown node")?;
      if primary == local {
         return Err("Can't replicate myself");
      }
      if topology.nodes[primary].role != super::NodeRole::Primary {
         return Err("I can only replicate a master, not a replica.");
      }
      if !topology.nodes[local].slots.is_empty() {
         return Err("To set a master the node must be empty and without assigned slots.");
      }
      topology.epoch = topology.epoch.saturating_add(1);
      let epoch = topology.epoch;
      for node in &mut topology.nodes {
         if node.id == local_id || node.replica_of.as_deref() == Some(local_id) {
            node.role = super::NodeRole::Replica;
            node.replica_of = Some(primary_id.to_owned());
            node.epoch = epoch;
         }
      }
      self.install_topology(&mut snapshot, Arc::new(topology.clone()));
      Ok(topology)
   }

   pub fn record_failure(&self, report: FailureReport) -> bool {
      let votes = self.votes_needed();
      let (target, epoch) = (report.target_id.clone(), report.epoch);
      let mut failures = self.failures.lock();
      failures.report(report);
      failures.report_count(&target, epoch) >= votes
   }

   pub fn failure_report_count(&self, target_id: &str, epoch: u64) -> usize {
      self.failures.lock().report_count(target_id, epoch)
   }

   /// SETSLOT NODE must also land on non-source nodes; the old add_slots
   /// fallback caused MOVED loops. None if target unknown or already owner.
   pub fn assign_slot(&self, slot: super::Slot, target: &str) -> Option<super::Topology> {
      let mut snapshot = self.published.write();
      let mut topology = snapshot.topology.as_ref().clone();
      let target_index = topology.nodes.iter().position(|node| node.id == target)?;
      if topology.nodes[target_index]
         .slots
         .iter()
         .any(|range| range.contains(slot))
      {
         return None;
      }

      for node in topology.nodes.iter_mut() {
         if node.slots.iter().any(|range| range.contains(slot)) {
            remove_slot(&mut node.slots, slot);
         }
      }

      topology.epoch = topology.epoch.saturating_add(1);
      let epoch = topology.epoch;
      let target_node = &mut topology.nodes[target_index];
      target_node.role = super::NodeRole::Primary;
      target_node.replica_of = None;
      target_node.slots.push(super::SlotRange::new(slot, slot)?);
      target_node.slots.sort_by_key(|range| range.start.value());
      compact_ranges(&mut target_node.slots);
      target_node.epoch = epoch;
      self.install_topology(&mut snapshot, Arc::new(topology.clone()));
      Some(topology)
   }

   /// Add a new node to the topology (CLUSTER MEET), enforcing tombstone window
   /// and capacity limits. Returns `Ok(None)` if node already exists.
   pub fn try_meet_node(
      &self,
      node: super::NodeInfo,
   ) -> Result<Option<super::Topology>, TombstoneLimitError> {
      let mut snapshot = self.published.write();
      let now = Instant::now();
      // Only `expire_pending_meets` persists cleared pins, so rate-limited or
      // duplicate MEETs must not clear an elapsed pin as a side effect.
      if snapshot
         .topology
         .nodes
         .iter()
         .any(|n| n.id == node.id || n.cluster_address == node.cluster_address)
      {
         return Ok(None);
      }
      let was_forgotten = snapshot.forgotten_tombstones.contains_key(&node.id);
      prune_window_events(
         &mut snapshot.tombstone_window_events,
         now,
         self.tombstone_window,
      );
      if snapshot.tombstone_window_events.len() >= self.tombstone_window_limit {
         return Err(TombstoneLimitError::WindowExceeded);
      }
      if !was_forgotten
         && snapshot
            .forgotten_tombstones
            .len()
            .saturating_add(snapshot.pending_meets.len())
            >= self.max_tombstones
      {
         return Err(TombstoneLimitError::CapacityExceeded);
      }
      if was_forgotten {
         snapshot.tombstone_window_events.push_back(now);
      }

      let mut topology = snapshot.topology.as_ref().clone();
      topology.epoch = topology.epoch.saturating_add(1);
      let mut node = node;
      // Stamped with the change's epoch, so a concurrent merge keeps it.
      node.epoch = topology.epoch;
      let node_id = node.id.clone();
      topology.nodes.push(node);
      let generation = alloc_gen(&mut snapshot);
      snapshot.forgotten_tombstones.remove(&node_id);
      snapshot.pending_meets.insert(
         node_id,
         PendingMeet {
            generation,
            pin_deadline: Some(meet_deadline(now, self.meet_timeout)),
         },
      );
      let new_topo = Arc::new(topology.clone());
      self.install_topology(&mut snapshot, new_topo);
      Ok(Some(topology))
   }

   /// Add a new node to the topology (CLUSTER MEET).
   /// Returns the updated topology on success, None if node already exists or limited.
   pub fn meet_node(&self, node: super::NodeInfo) -> Option<super::Topology> {
      self.try_meet_node(node).ok().flatten()
   }

   /// Reconciles local topology with seed peer after handshake if pending peer
   /// still matches `expected_gen`, adopting real ID and bumping epoch.
   pub fn apply_meet_handshake(
      &self,
      local_id: &str,
      provisional_id: &str,
      expected_gen: u64,
      remote_id: &str,
      mut peer_topology: super::Topology,
   ) -> MeetHandshakeOutcome {
      if !peer_topology.is_valid() || remote_id.is_empty() || remote_id == local_id {
         return MeetHandshakeOutcome::Aborted;
      }
      let mut snapshot = self.published.write();
      let now = Instant::now();
      self.expire_pending_meets_locked(&mut snapshot, now);
      if snapshot
         .pending_meets
         .get(provisional_id)
         .map(|p| p.generation)
         != Some(expected_gen)
      {
         return MeetHandshakeOutcome::Aborted;
      }
      if !snapshot
         .topology
         .nodes
         .iter()
         .any(|n| n.id == provisional_id)
      {
         snapshot.pending_meets.remove(provisional_id);
         self.persist_seq.fetch_add(1, Ordering::Release);
         return MeetHandshakeOutcome::Aborted;
      }
      if snapshot
         .forgotten_tombstones
         .get(remote_id)
         .is_some_and(|&forget_gen| forget_gen > expected_gen)
      {
         snapshot.pending_meets.remove(provisional_id);
         let mut topology = snapshot.topology.as_ref().clone();
         let prev_len = topology.nodes.len();
         topology.nodes.retain(|n| n.id != provisional_id);
         if topology.nodes.len() != prev_len {
            topology.epoch = topology.epoch.saturating_add(1);
            self.install_topology(&mut snapshot, Arc::new(topology));
         } else {
            self.persist_seq.fetch_add(1, Ordering::Release);
         }
         return MeetHandshakeOutcome::Aborted;
      }
      let id_replaced = provisional_id != remote_id;
      let peer_knows_us = peer_topology.nodes.iter().any(|n| n.id == local_id);
      let peer_has_remote = peer_topology.nodes.iter().any(|n| n.id == remote_id);
      if id_replaced && !peer_has_remote {
         return MeetHandshakeOutcome::Aborted;
      }
      if !snapshot.forgotten_tombstones.is_empty() {
         peer_topology.nodes.retain(|n| {
            if n.id == local_id {
               return true;
            }
            match snapshot.forgotten_tombstones.get(&n.id) {
               Some(&forget_gen) => n.id == remote_id && expected_gen > forget_gen,
               None => true,
            }
         });
      }
      let current = snapshot.topology.as_ref();
      if !id_replaced && peer_knows_us {
         let next = if peer_topology.epoch > current.epoch {
            peer_topology
         } else if peer_topology.epoch == current.epoch && peer_topology.nodes != current.nodes {
            let merged = super::Topology::merge_concurrent(current, &peer_topology);
            if !merged.is_valid() {
               return MeetHandshakeOutcome::Aborted;
            }
            merged
         } else {
            if snapshot.forgotten_tombstones.contains_key(remote_id)
               && !self.charge_tombstone_change_locked(&mut snapshot, now)
            {
               return MeetHandshakeOutcome::Aborted;
            }
            snapshot.forgotten_tombstones.remove(remote_id);
            snapshot.pending_meets.remove(provisional_id);
            self.persist_seq.fetch_add(1, Ordering::Release);
            return MeetHandshakeOutcome::Unchanged;
         };
         if snapshot.forgotten_tombstones.contains_key(remote_id)
            && !self.charge_tombstone_change_locked(&mut snapshot, now)
         {
            return MeetHandshakeOutcome::Aborted;
         }
         snapshot.forgotten_tombstones.remove(remote_id);
         snapshot.pending_meets.remove(provisional_id);
         snapshot
            .pending_meets
            .retain(|id, _| next.nodes.iter().any(|n| &n.id == id));
         self.install_topology(&mut snapshot, Arc::new(next));
         return MeetHandshakeOutcome::Applied { id_replaced: false };
      }

      let new_epoch = current.epoch.max(peer_topology.epoch).saturating_add(1);
      let mut merged_nodes = peer_topology.nodes;
      for node in &current.nodes {
         if id_replaced && peer_has_remote && node.id == provisional_id && node.id != local_id {
            continue;
         }
         if !merged_nodes.iter().any(|n| n.id == node.id) {
            let mut kept = node.clone();
            kept.epoch = new_epoch;
            merged_nodes.push(kept);
         }
      }
      merged_nodes.sort_by(|a, b| a.id.cmp(&b.id));
      let next = super::Topology::new(new_epoch, merged_nodes);
      if !next.is_valid() {
         return MeetHandshakeOutcome::Aborted;
      }
      if snapshot.forgotten_tombstones.contains_key(remote_id)
         && !self.charge_tombstone_change_locked(&mut snapshot, now)
      {
         return MeetHandshakeOutcome::Aborted;
      }
      snapshot.forgotten_tombstones.remove(remote_id);
      snapshot.pending_meets.remove(provisional_id);
      snapshot
         .pending_meets
         .retain(|id, _| next.nodes.iter().any(|n| &n.id == id));
      self.install_topology(&mut snapshot, Arc::new(next));
      MeetHandshakeOutcome::Applied {
         id_replaced: id_replaced && peer_has_remote,
      }
   }

   /// Returns updated topology, or None if node not found or slots already owned.
   pub fn add_slots(&self, node_id: &str, slots: &[super::Slot]) -> Option<super::Topology> {
      let mut snapshot = self.published.write();
      let mut topology = snapshot.topology.as_ref().clone();
      let idx = topology.nodes.iter().position(|n| n.id == node_id)?;
      for &slot in slots {
         if topology
            .nodes
            .iter()
            .any(|n| n.slots.iter().any(|r| r.contains(slot)))
         {
            return None;
         }
         topology.nodes[idx]
            .slots
            .push(super::SlotRange::new(slot, slot).unwrap());
      }
      topology.nodes[idx].slots.sort_by_key(|r| r.start.value());
      compact_ranges(&mut topology.nodes[idx].slots);
      topology.epoch = topology.epoch.saturating_add(1);
      topology.nodes[idx].epoch = topology.epoch;
      self.install_topology(&mut snapshot, Arc::new(topology.clone()));
      Some(topology)
   }

   pub fn del_slots(&self, node_id: &str, slots: &[super::Slot]) -> Option<super::Topology> {
      let mut snapshot = self.published.write();
      let mut topology = snapshot.topology.as_ref().clone();
      let idx = topology.nodes.iter().position(|n| n.id == node_id)?;
      for &slot in slots {
         remove_slot(&mut topology.nodes[idx].slots, slot);
      }
      topology.epoch = topology.epoch.saturating_add(1);
      topology.nodes[idx].epoch = topology.epoch;
      self.install_topology(&mut snapshot, Arc::new(topology.clone()));
      Some(topology)
   }

   /// Remove a node from the topology (CLUSTER FORGET), enforcing tombstone
   /// window and capacity bounds.
   pub fn try_forget_node(
      &self,
      node_id: &str,
   ) -> Result<Option<super::Topology>, TombstoneLimitError> {
      let mut snapshot = self.published.write();
      let now = Instant::now();
      self.expire_pending_meets_locked(&mut snapshot, now);
      let Some(idx) = snapshot.topology.nodes.iter().position(|n| n.id == node_id) else {
         return Ok(None);
      };
      if !snapshot.forgotten_tombstones.contains_key(node_id)
         && snapshot.forgotten_tombstones.len() >= self.max_tombstones
      {
         return Err(TombstoneLimitError::CapacityExceeded);
      }
      prune_window_events(
         &mut snapshot.tombstone_window_events,
         now,
         self.tombstone_window,
      );
      if snapshot.tombstone_window_events.len() >= self.tombstone_window_limit {
         return Err(TombstoneLimitError::WindowExceeded);
      }
      snapshot.tombstone_window_events.push_back(now);

      let mut topology = snapshot.topology.as_ref().clone();
      topology.nodes.remove(idx);
      snapshot.pending_meets.remove(node_id);
      record_tombstone(&mut snapshot, node_id);
      topology.epoch = topology.epoch.saturating_add(1);
      self.install_topology(&mut snapshot, Arc::new(topology.clone()));
      Ok(Some(topology))
   }

   pub fn forget_node(&self, node_id: &str) -> Option<super::Topology> {
      self.try_forget_node(node_id).ok().flatten()
   }

   /// Atomically runs `FORGET` and decides persistence: both successful removal
   /// and any elapsed pin released during the locked step require persistence.
   pub fn try_forget_node_tracked(
      &self,
      node_id: &str,
   ) -> (Result<Option<super::Topology>, TombstoneLimitError>, bool) {
      let seq_before = self.persist_seq.load(Ordering::Acquire);
      let result = self.try_forget_node(node_id);
      let persist =
         matches!(&result, Ok(Some(_))) || self.persist_seq.load(Ordering::Acquire) != seq_before;
      (result, persist)
   }

   /// Remove a pending MEET node only if it is still at `expected_gen`.
   pub fn forget_pending_meet(&self, node_id: &str, expected_gen: u64) -> bool {
      let mut snapshot = self.published.write();
      if snapshot.pending_meets.get(node_id).map(|p| p.generation) != Some(expected_gen) {
         return false;
      }
      snapshot.pending_meets.remove(node_id);
      self.expire_pending_meets_locked(&mut snapshot, Instant::now());
      let mut topology = snapshot.topology.as_ref().clone();
      let Some(idx) = topology.nodes.iter().position(|n| n.id == node_id) else {
         self.persist_seq.fetch_add(1, Ordering::Release);
         return false;
      };
      topology.nodes.remove(idx);
      topology.epoch = topology.epoch.saturating_add(1);
      self.install_topology(&mut snapshot, Arc::new(topology));
      true
   }

   /// Releases expired prune-pin deadlines while keeping reachable seeds
   /// active so retries continue with backoff.
   pub fn expire_pending_meets(&self) -> bool {
      let now = Instant::now();
      {
         let snapshot = self.published.read();
         if !snapshot
            .pending_meets
            .values()
            .any(|p| p.pin_deadline.is_some_and(|d| d <= now))
         {
            return false;
         }
      }
      let mut snapshot = self.published.write();
      self.expire_pending_meets_locked(&mut snapshot, now)
   }

   /// Charges one tombstone add/remove against the admission window. Returns
   /// false when the window is full, so callers must leave the tombstone alone.
   fn charge_tombstone_change_locked(
      &self,
      snapshot: &mut PublishedTopology,
      now: Instant,
   ) -> bool {
      prune_window_events(
         &mut snapshot.tombstone_window_events,
         now,
         self.tombstone_window,
      );
      if snapshot.tombstone_window_events.len() >= self.tombstone_window_limit {
         return false;
      }
      snapshot.tombstone_window_events.push_back(now);
      true
   }

   fn expire_pending_meets_locked(&self, snapshot: &mut PublishedTopology, now: Instant) -> bool {
      let mut expired_any = false;
      for pending in snapshot.pending_meets.values_mut() {
         if pending.pin_deadline.is_some_and(|d| d <= now) {
            pending.pin_deadline = None;
            expired_any = true;
         }
      }
      if !expired_any {
         return false;
      }
      self.persist_seq.fetch_add(1, Ordering::Release);
      true
   }

   pub fn reset_slots(&self, node_id: &str) -> super::Topology {
      let mut snapshot = self.published.write();
      let mut topology = snapshot.topology.as_ref().clone();
      topology.epoch = topology.epoch.saturating_add(1);
      let epoch = topology.epoch;
      if let Some(node) = topology.nodes.iter_mut().find(|n| n.id == node_id) {
         node.slots.clear();
         // Stamped so a concurrent merge prefers this (empty) entry over an
         // older one that still lists the released slots.
         node.epoch = epoch;
      }
      self.install_topology(&mut snapshot, Arc::new(topology.clone()));
      topology
   }
}

fn meet_deadline(now: Instant, timeout: Duration) -> Instant {
   now.checked_add(timeout)
      .unwrap_or_else(|| now + Duration::from_secs(365 * 86_400))
}

fn alloc_gen(snapshot: &mut PublishedTopology) -> u64 {
   let generation = snapshot.next_meet_gen;
   snapshot.next_meet_gen = snapshot.next_meet_gen.saturating_add(1).max(1);
   generation
}

fn prune_window_events(events: &mut VecDeque<Instant>, now: Instant, window: Duration) {
   while let Some(&front) = events.front() {
      if now.saturating_duration_since(front) >= window {
         events.pop_front();
      } else {
         break;
      }
   }
}

fn record_tombstone(snapshot: &mut PublishedTopology, node_id: &str) {
   let generation = alloc_gen(snapshot);
   snapshot
      .forgotten_tombstones
      .insert(node_id.to_owned(), generation);
}

fn remove_slot(ranges: &mut Vec<super::SlotRange>, slot: super::Slot) {
   let mut replacement = Vec::with_capacity(ranges.len().saturating_add(1));
   for range in ranges.drain(..) {
      if !range.contains(slot) {
         replacement.push(range);
         continue;
      }
      if range.start < slot {
         replacement
            .push(super::SlotRange::new(range.start, super::Slot(slot.value() - 1)).unwrap());
      }
      if slot < range.end {
         replacement.push(super::SlotRange::new(super::Slot(slot.value() + 1), range.end).unwrap());
      }
   }
   *ranges = replacement;
}

fn compact_ranges(ranges: &mut Vec<super::SlotRange>) {
   if ranges.len() < 2 {
      return;
   }
   let mut out: Vec<super::SlotRange> = Vec::with_capacity(ranges.len());
   for r in ranges.drain(..) {
      if let Some(last) = out.last_mut()
         && last.end.value() + 1 == r.start.value()
      {
         last.end = r.end;
         continue;
      }
      out.push(r);
   }
   *ranges = out;
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::cluster::{NodeInfo, NodeRole, Slot, SlotRange, Topology};

   fn topology() -> Topology {
      Topology::new(
         1,
         vec![
            NodeInfo {
               id: "p".into(),
               address: "p:8000".into(),
               cluster_address: "p:18000".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![SlotRange::new(Slot(0), Slot(16383)).unwrap()],
            },
            NodeInfo {
               id: "r".into(),
               address: "r:8000".into(),
               cluster_address: "r:18000".into(),
               role: NodeRole::Replica,
               replica_of: Some("p".into()),
               epoch: 7,
               slots: vec![],
            },
         ],
      )
   }

   #[test]
   fn quorum_promotes_replica_and_bumps_epoch() {
      let state = ClusterState::with_topology(2, Duration::from_secs(30), topology());
      state.record_failure(FailureReport {
         target_id: "p".into(),
         reporter_id: "a".into(),
         epoch: 1,
      });
      state.record_failure(FailureReport {
         target_id: "p".into(),
         reporter_id: "b".into(),
         epoch: 1,
      });
      let promoted = state.promote_replica("p", 1).unwrap();
      assert_eq!(promoted.epoch, 2);
      assert_eq!(promoted.owner(Slot(42)).unwrap().id, "r");
      assert_eq!(promoted.owner(Slot(42)).unwrap().role, NodeRole::Primary);
      let failed = &promoted.nodes[0];
      assert_eq!(failed.role, NodeRole::Replica);
      assert_eq!(failed.replica_of.as_deref(), Some("r"));
   }

   fn with_two_replicas() -> ClusterState {
      let mut nodes = topology();
      nodes.nodes[1].epoch = 1;
      let mut other = nodes.nodes[1].clone();
      other.id = "s".into();
      other.cluster_address = "s:18000".into();
      nodes.nodes.push(other);
      let state = ClusterState::with_topology(1, Duration::from_secs(30), nodes);
      state.record_failure(FailureReport {
         target_id: "p".into(),
         reporter_id: "a".into(),
         epoch: 1,
      });
      state
   }

   #[test]
   fn by_default_a_majority_has_to_report_and_the_replica_promotes_itself() {
      let mut nodes = topology();
      for id in ["x", "y"] {
         let mut node = nodes.nodes[1].clone();
         (node.id, node.role, node.replica_of) = (id.into(), super::super::NodeRole::Primary, None);
         node.slots.clear();
         nodes.nodes.push(node);
      }
      let total = nodes.nodes.len();
      let replica = nodes.nodes[1].id.clone();
      let state = ClusterState::with_topology(0, Duration::from_secs(30), nodes);
      let votes = total / 2 + 1;
      assert_eq!(state.votes_needed(), votes);
      for vote in 1..=votes {
         assert!(
            state
               .take_over(&replica, "p", 1, |id| id == replica)
               .is_none()
         );
         let confirmed = state.record_failure(FailureReport {
            target_id: "p".into(),
            reporter_id: format!("voter-{vote}"),
            epoch: 1,
         });
         assert_eq!(confirmed, vote == votes);
      }
      assert!(state.take_over("x", "p", 1, |id| id == replica).is_none());
      assert!(
         state
            .take_over(&replica, "p", 1, |id| id == replica)
            .is_some()
      );
   }

   #[test]
   fn only_an_eligible_replica_is_promoted_and_the_others_follow_it() {
      let state = with_two_replicas();
      assert!(state.promote_replica_if("p", 1, |_| false).is_none());
      let promoted = state.promote_replica_if("p", 1, |id| id == "s").unwrap();
      assert_eq!(promoted.owner(Slot(42)).unwrap().id, "s");
      for node in promoted.nodes.iter().filter(|node| node.id != "s") {
         assert_eq!(node.role, NodeRole::Replica, "{}", node.id);
         assert_eq!(node.replica_of.as_deref(), Some("s"), "{}", node.id);
      }
   }

   #[test]
   fn concurrent_promotions_of_two_replicas_leave_one_owner() {
      let (a, b) = (with_two_replicas(), with_two_replicas());
      let first = a.promote_replica_if("p", 1, |id| id == "r").unwrap();
      let second = b.promote_replica_if("p", 1, |id| id == "s").unwrap();
      assert!(a.replace_topology(second));
      assert!(b.replace_topology(first));
      assert_eq!(a.topology(), b.topology());
      assert!(a.topology().is_complete());
   }

   #[test]
   fn following_needs_a_primary_and_no_slots() {
      let state = ClusterState::with_topology(1, Duration::from_secs(30), topology());
      assert!(state.follow("p", "r").is_err());
      assert!(state.follow("r", "r").is_err());
      assert!(state.follow("r", "nobody").is_err());
      let followed = state.follow("r", "p").unwrap();
      assert_eq!(followed.epoch, 2);
      assert_eq!(followed.nodes[1].replica_of.as_deref(), Some("p"));
   }

   #[test]
   fn migration_returns_target_until_finished() {
      let state = ClusterState::with_topology(2, Duration::from_secs(30), topology());
      assert!(state.begin_slot_migration(Slot(42), "r".into()));
      assert_eq!(state.migrating_target(Slot(42)).as_deref(), Some("r"));
      state.finish_slot_migration(Slot(42));
      assert!(state.migrating_target(Slot(42)).is_none());
   }

   #[test]
   fn concurrent_slot_assignments_publish_matching_owner_tables() {
      let state = ClusterState::with_topology(2, Duration::from_secs(30), topology());
      std::thread::scope(|scope| {
         for start in [0, 32] {
            let state = &state;
            scope.spawn(move || {
               for n in start..start + 32 {
                  assert!(state.assign_slot(Slot(n), "r").is_some());
                  let (_, topology, routing) = state.topology_if_newer(0).unwrap();
                  for slot in [Slot(0), Slot(32), Slot(n)] {
                     let owner = routing.owner_index(slot).unwrap();
                     assert_eq!(topology.nodes[owner].id, topology.owner(slot).unwrap().id);
                  }
               }
            });
         }
      });
      let topology = state.topology();
      assert!((0..64).all(|n| topology.owner(Slot(n)).unwrap().id == "r"));
   }

   #[test]
   fn removing_and_restoring_slot_boundaries_preserves_the_live_route_table() {
      for cut in [0, 1, 8192, 16382, 16383] {
         let state = ClusterState::with_topology(2, Duration::from_secs(30), topology());
         for target in ["r", "p"] {
            state.assign_slot(Slot(cut), target).unwrap();
            let (topology, routing) = state.topology_and_routing_arc();
            for key_slot in 0..crate::cluster::HASH_SLOTS {
               let slot = Slot(key_slot);
               let id = if key_slot == cut { target } else { "p" };
               assert_eq!(topology.owner(slot).unwrap().id, id);
               assert_eq!(topology.nodes[routing.owner_index(slot).unwrap()].id, id);
            }
         }
         assert_eq!(
            state.topology().nodes[0].slots,
            [SlotRange::new(Slot(0), Slot(16383)).unwrap()]
         );
      }
   }

   #[test]
   fn a_concurrent_change_at_the_same_epoch_is_merged_not_ignored() {
      let node = |id: &str, ranges: &[(u16, u16)]| NodeInfo {
         id: id.into(),
         address: format!("{id}:8000"),
         cluster_address: format!("{id}:18000"),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: ranges
            .iter()
            .map(|&(start, end)| SlotRange::new(Slot(start), Slot(end)).unwrap())
            .collect(),
      };
      let base = Topology::new(
         1,
         vec![node("p", &[(0, 16383)]), node("q", &[]), node("r", &[])],
      );
      let state = ClusterState::with_topology(2, Duration::from_secs(30), base.clone());
      // This node hands slot 100 to q while another node hands slot 7 to r.
      let local = state.assign_slot(Slot(100), "q").unwrap();
      let remote = ClusterState::with_topology(2, Duration::from_secs(30), base)
         .assign_slot(Slot(7), "r")
         .unwrap();
      assert_eq!(local.epoch, remote.epoch);

      assert!(
         state.replace_topology(remote.clone()),
         "same epoch, different table"
      );
      let merged = state.topology();
      assert_eq!(merged.epoch, local.epoch + 1);
      assert_eq!(state.epoch(), merged.epoch);
      assert_eq!(merged.owner(Slot(100)).unwrap().id, "q");
      assert_eq!(merged.owner(Slot(7)).unwrap().id, "r");
      assert_eq!(merged.owner(Slot(8)).unwrap().id, "p");
      assert!(merged.is_complete());
      assert!(
         !state.replace_topology(merged.clone()),
         "re-delivery is a no-op"
      );

      // The other node merges the same pair and lands on the same table.
      let other = ClusterState::with_topology(2, Duration::from_secs(30), remote);
      assert!(other.replace_topology(local));
      assert_eq!(other.topology(), merged);
   }

   fn three_primaries() -> Topology {
      let node = |id: &str, ranges: &[(u16, u16)]| NodeInfo {
         id: id.into(),
         address: format!("{id}:8000"),
         cluster_address: format!("{id}:18000"),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: ranges
            .iter()
            .map(|&(start, end)| SlotRange::new(Slot(start), Slot(end)).unwrap())
            .collect(),
      };
      Topology::new(
         1,
         vec![
            node("p", &[(0, 9999)]),
            node("q", &[(10000, 16000)]),
            node("x", &[]),
         ],
      )
   }

   /// Applies `left` on one node and `right` on another from the same start,
   /// then lets the first node learn the second's version.
   fn race(left: impl Fn(&ClusterState), right: impl Fn(&ClusterState)) -> Topology {
      let a = ClusterState::with_topology(2, Duration::from_secs(30), three_primaries());
      let b = ClusterState::with_topology(2, Duration::from_secs(30), three_primaries());
      left(&a);
      right(&b);
      assert_eq!(
         a.topology().epoch,
         b.topology().epoch,
         "a concurrent change"
      );
      assert!(a.replace_topology(b.topology()));
      // Order independence: merging the other way gives the same table.
      let c = ClusterState::with_topology(2, Duration::from_secs(30), three_primaries());
      right(&c);
      let mut left_view = three_primaries();
      let d = ClusterState::with_topology(2, Duration::from_secs(30), left_view.clone());
      left(&d);
      left_view = d.topology();
      assert!(c.replace_topology(left_view));
      assert_eq!(a.topology(), c.topology());
      a.topology()
   }

   #[test]
   fn a_concurrent_merge_keeps_a_forget() {
      let merged = race(
         |s| assert!(s.forget_node("x").is_some()),
         |s| assert!(s.add_slots("q", &[Slot(16001)]).is_some()),
      );
      assert!(
         !merged.nodes.iter().any(|n| n.id == "x"),
         "forgotten node came back"
      );
      assert_eq!(merged.owner(Slot(16001)).unwrap().id, "q");
   }

   #[test]
   fn a_concurrent_merge_keeps_a_meet_and_a_delslots() {
      let newcomer = NodeInfo {
         id: "y".into(),
         address: "y:8000".into(),
         cluster_address: "y:18000".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 0,
         slots: Vec::new(),
      };
      let merged = race(
         |s| assert!(s.meet_node(newcomer.clone()).is_some()),
         |s| assert!(s.del_slots("p", &[Slot(5)]).is_some()),
      );
      assert!(
         merged.nodes.iter().any(|n| n.id == "y"),
         "a node met concurrently is kept"
      );
      assert!(merged.owner(Slot(5)).is_none(), "released slot came back");
      assert_eq!(merged.owner(Slot(6)).unwrap().id, "p");
   }

   #[test]
   fn a_concurrent_merge_keeps_a_reset() {
      let merged = race(
         |s| {
            s.reset_slots("q");
         },
         |s| assert!(s.add_slots("x", &[Slot(16100)]).is_some()),
      );
      assert!(
         merged.owner(Slot(10000)).is_none(),
         "reset node's slots came back"
      );
      assert_eq!(merged.owner(Slot(16100)).unwrap().id, "x");
   }

   #[test]
   fn stale_topology_is_rejected() {
      let state = ClusterState::with_topology(2, Duration::from_secs(30), topology());
      assert!(!state.replace_topology(topology()));
      let mut newer = topology();
      newer.epoch = 2;
      assert!(state.replace_topology(newer));
      assert!(!state.replace_topology(topology()));
   }

   #[test]
   fn migration_commit_moves_only_one_slot() {
      let state = ClusterState::with_topology(2, Duration::from_secs(30), topology());
      assert!(state.begin_slot_migration(Slot(42), "r".into()));
      let committed = state.commit_slot_migration(Slot(42)).unwrap();
      assert_eq!(committed.owner(Slot(42)).unwrap().id, "r");
      assert_eq!(committed.owner(Slot(41)).unwrap().id, "p");
   }

   /// A missed bump pins a connection to a stale topology.
   #[test]
   fn every_topology_install_advances_the_version() {
      let state = ClusterState::with_topology(2, Duration::from_secs(30), topology());
      let mut seen = state.topology_version();

      let mut expect_bump = |label: &str, state: &ClusterState| {
         let now = state.topology_version();
         assert!(now > seen, "{label} did not advance the topology version");
         seen = now;
      };

      let mut newer = topology();
      newer.epoch = 5;
      assert!(state.replace_topology(newer));
      expect_bump("replace_topology", &state);

      assert!(state.begin_slot_migration(Slot(42), "r".into()));
      assert!(state.commit_slot_migration(Slot(42)).is_some());
      expect_bump("commit_slot_migration", &state);

      assert!(state.del_slots("p", &[Slot(7)]).is_some());
      expect_bump("del_slots", &state);

      assert!(state.add_slots("p", &[Slot(7)]).is_some());
      expect_bump("add_slots", &state);

      assert!(
         state
            .meet_node(NodeInfo {
               id: "n".into(),
               address: "n:8000".into(),
               cluster_address: "n:18000".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            })
            .is_some()
      );
      expect_bump("meet_node", &state);

      assert!(state.forget_node("n").is_some());
      expect_bump("forget_node", &state);

      state.reset_slots("p");
      expect_bump("reset_slots", &state);
   }

   /// Old add_slots fallback refused still-owned slots: MOVED loops.
   #[test]
   fn assign_slot_takes_the_slot_from_its_current_owner() {
      let state = ClusterState::with_topology(2, Duration::from_secs(30), topology());
      let before_version = state.topology_version();
      let before_epoch = state.topology().epoch;

      let moved = state
         .assign_slot(Slot(6399), "r")
         .expect("target is a known node that does not own the slot");

      assert_eq!(moved.owner(Slot(6399)).unwrap().id, "r");
      assert_eq!(moved.owner(Slot(6398)).unwrap().id, "p");
      assert_eq!(moved.owner(Slot(6400)).unwrap().id, "p");
      assert_eq!(
         moved.nodes.iter().find(|n| n.id == "r").unwrap().role,
         NodeRole::Primary
      );
      assert!(moved.epoch > before_epoch);
      assert!(state.topology_version() > before_version);

      // Idempotent: re-applying it is a no-op rather than a duplicate range.
      assert!(state.assign_slot(Slot(6399), "r").is_none());
      assert!(state.assign_slot(Slot(6399), "does-not-exist").is_none());
   }

   #[test]
   fn assign_slot_leaves_the_rest_of_the_keyspace_owned() {
      let state = ClusterState::with_topology(2, Duration::from_secs(30), topology());
      assert!(state.assign_slot(Slot(0), "r").is_some());
      let after = state.topology();
      for slot in [1u16, 500, 6399, 16383] {
         assert!(
            after.owner(Slot(slot)).is_some(),
            "slot {slot} lost its owner"
         );
      }
      assert_eq!(after.owner(Slot(0)).unwrap().id, "r");
   }

   #[test]
   fn a_rejected_topology_leaves_the_version_alone() {
      let state = ClusterState::with_topology(2, Duration::from_secs(30), topology());
      let before = state.topology_version();
      assert!(!state.replace_topology(topology()), "stale epoch");
      assert_eq!(state.topology_version(), before);
   }

   #[test]
   fn cached_readers_only_refetch_after_a_change() {
      let state = ClusterState::with_topology(2, Duration::from_secs(30), topology());
      let (version, snapshot, routing) = state
         .topology_if_newer(0)
         .expect("first fetch always returns a snapshot");
      assert!(state.topology_if_newer(version).is_none());

      let mut newer = topology();
      newer.epoch = 9;
      assert!(state.replace_topology(newer));

      let (next_version, next_snapshot, next_routing) = state
         .topology_if_newer(version)
         .expect("an install must invalidate the cache");
      assert!(next_version > version);
      assert_eq!(snapshot.epoch, 1);
      assert_eq!(next_snapshot.epoch, 9);

      // The table must describe the topology it was handed out with, or a
      // reader would index the wrong generation's node list.
      for (topology, table) in [(&snapshot, &routing), (&next_snapshot, &next_routing)] {
         for raw in [0u16, 42, 5461, 16383] {
            let slot = Slot(raw);
            assert_eq!(
               topology.owner(slot).map(|node| node.id.as_str()),
               table
                  .owner_index(slot)
                  .map(|index| topology.nodes[index].id.as_str())
            );
         }
      }
   }

   #[test]
   fn meet_handshake_replaces_provisional_id_and_preserves_seed_slots() {
      let joiner = NodeInfo {
         id: "joiner".into(),
         address: "127.0.0.1:8002".into(),
         cluster_address: "127.0.0.1:18002".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      let state =
         ClusterState::with_topology(2, Duration::from_secs(30), Topology::new(1, vec![joiner]));
      let provisional = NodeInfo {
         id: "127.0.0.1:8001".into(),
         address: "127.0.0.1:8001".into(),
         cluster_address: "127.0.0.1:18001".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      assert!(state.meet_node(provisional).is_some());
      let expected_gen = state.pending_meet_generation("127.0.0.1:8001").unwrap();

      let seed_topo = Topology::new(
         4,
         vec![NodeInfo {
            id: "seed".into(),
            address: "127.0.0.1:8001".into(),
            cluster_address: "127.0.0.1:18001".into(),
            role: NodeRole::Primary,
            replica_of: None,
            epoch: 4,
            slots: vec![SlotRange::new(Slot(0), Slot(8191)).unwrap()],
         }],
      );
      let outcome =
         state.apply_meet_handshake("joiner", "127.0.0.1:8001", expected_gen, "seed", seed_topo);
      assert_eq!(outcome, MeetHandshakeOutcome::Applied { id_replaced: true });
      assert_eq!(state.pending_meet_count(), 0);
      let merged = state.topology();
      assert_eq!(merged.epoch, 5);
      assert_eq!(merged.nodes.len(), 2);
      assert!(
         merged
            .nodes
            .iter()
            .any(|n| n.id == "joiner" && n.epoch == 5)
      );
      assert!(merged.nodes.iter().all(|n| n.id != "127.0.0.1:8001"));
      assert_eq!(merged.owner(Slot(100)).unwrap().id, "seed");
   }

   #[test]
   fn meet_handshake_aborts_if_peer_was_forgotten_or_superseded() {
      let joiner = NodeInfo {
         id: "joiner".into(),
         address: "127.0.0.1:8002".into(),
         cluster_address: "127.0.0.1:18002".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      let state =
         ClusterState::with_topology(2, Duration::from_secs(30), Topology::new(1, vec![joiner]));
      let provisional = NodeInfo {
         id: "127.0.0.1:8001".into(),
         address: "127.0.0.1:8001".into(),
         cluster_address: "127.0.0.1:18001".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      assert!(state.meet_node(provisional.clone()).is_some());
      let gen1 = state.pending_meet_generation("127.0.0.1:8001").unwrap();
      assert!(state.forget_node("127.0.0.1:8001").is_some());
      assert_eq!(state.pending_meet_count(), 0);

      let seed_topo = Topology::new(
         4,
         vec![NodeInfo {
            id: "seed".into(),
            address: "127.0.0.1:8001".into(),
            cluster_address: "127.0.0.1:18001".into(),
            role: NodeRole::Primary,
            replica_of: None,
            epoch: 4,
            slots: vec![SlotRange::new(Slot(0), Slot(8191)).unwrap()],
         }],
      );

      // Forgotten peer must not be resurrected by an in-flight handshake.
      assert_eq!(
         state.apply_meet_handshake("joiner", "127.0.0.1:8001", gen1, "seed", seed_topo.clone()),
         MeetHandshakeOutcome::Aborted
      );
      let after_forget = state.topology();
      assert_eq!(after_forget.nodes.len(), 1);
      assert_eq!(after_forget.nodes[0].id, "joiner");

      // Re-MEET creates gen2; stale gen1 must abort without clearing gen2.
      assert!(state.meet_node(provisional).is_some());
      let gen2 = state.pending_meet_generation("127.0.0.1:8001").unwrap();
      assert_ne!(gen1, gen2);
      assert_eq!(
         state.apply_meet_handshake("joiner", "127.0.0.1:8001", gen1, "seed", seed_topo.clone()),
         MeetHandshakeOutcome::Aborted
      );
      assert_eq!(state.pending_meet_generation("127.0.0.1:8001"), Some(gen2));

      assert_eq!(
         state.apply_meet_handshake("joiner", "127.0.0.1:8001", gen2, "seed", seed_topo),
         MeetHandshakeOutcome::Applied { id_replaced: true }
      );
      assert_eq!(state.pending_meet_count(), 0);
      assert!(state.topology().nodes.iter().any(|n| n.id == "seed"));
   }

   #[test]
   fn repeated_meet_and_forget_does_not_grow_pending_meets() {
      let joiner = NodeInfo {
         id: "joiner".into(),
         address: "127.0.0.1:8000".into(),
         cluster_address: "127.0.0.1:18000".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      let state =
         ClusterState::with_topology(2, Duration::from_secs(30), Topology::new(1, vec![joiner]));
      for port in 9000u16..9050 {
         let id = format!("127.0.0.1:{port}");
         assert!(
            state
               .meet_node(NodeInfo {
                  id: id.clone(),
                  address: id.clone(),
                  cluster_address: format!("127.0.0.1:{}", port + 10000),
                  role: NodeRole::Primary,
                  replica_of: None,
                  epoch: 1,
                  slots: vec![],
               })
               .is_some()
         );
         assert_eq!(state.pending_meet_count(), 1);
         assert!(state.forget_node(&id).is_some());
         assert_eq!(state.pending_meet_count(), 0);
      }
   }

   #[test]
   fn handshake_paused_before_nodes_conf_write_does_not_resurrect_forgotten_peer() {
      use std::sync::mpsc;

      let path = std::env::temp_dir().join(format!(
         "fyrodb-paused-write-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let _ = std::fs::remove_file(&path);

      let joiner = NodeInfo {
         id: "joiner".into(),
         address: "127.0.0.1:8000".into(),
         cluster_address: "127.0.0.1:18000".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      let state =
         ClusterState::with_topology(2, Duration::from_secs(30), Topology::new(1, vec![joiner]));
      let provisional = NodeInfo {
         id: "127.0.0.1:8001".into(),
         address: "127.0.0.1:8001".into(),
         cluster_address: "127.0.0.1:18001".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      assert!(state.meet_node(provisional).is_some());
      let expected_gen = state.pending_meet_generation("127.0.0.1:8001").unwrap();
      let seed_topo = Topology::new(
         3,
         vec![NodeInfo {
            id: "seed-custom".into(),
            address: "127.0.0.1:8001".into(),
            cluster_address: "127.0.0.1:18001".into(),
            role: NodeRole::Primary,
            replica_of: None,
            epoch: 3,
            slots: vec![SlotRange::new(Slot(0), Slot(8191)).unwrap()],
         }],
      );
      assert_eq!(
         state.apply_meet_handshake(
            "joiner",
            "127.0.0.1:8001",
            expected_gen,
            "seed-custom",
            seed_topo
         ),
         MeetHandshakeOutcome::Applied { id_replaced: true }
      );

      let (paused_tx, paused_rx) = mpsc::channel();
      let (release_tx, release_rx) = mpsc::channel();
      let state_handshake = state.clone();
      let path_handshake = path_str.clone();
      let writer = std::thread::spawn(move || {
         state_handshake
            .persist_nodes_conf_with_hook(&path_handshake, "joiner", || {
               paused_tx.send(()).unwrap();
               release_rx.recv().unwrap();
            })
            .unwrap();
      });

      paused_rx.recv_timeout(Duration::from_secs(3)).unwrap();
      assert!(state.forget_node("seed-custom").is_some());
      let state_forget = state.clone();
      let path_forget = path_str.clone();
      let forget_writer = std::thread::spawn(move || {
         state_forget
            .persist_nodes_conf(&path_forget, "joiner")
            .unwrap();
      });
      std::thread::sleep(Duration::from_millis(50));
      release_tx.send(()).unwrap();
      writer.join().unwrap();
      forget_writer.join().unwrap();

      let on_disk = std::fs::read_to_string(&path_str).unwrap();
      assert!(
         !on_disk
            .lines()
            .filter(|l| !l.trim_start().starts_with('#'))
            .any(|l| l.contains("seed-custom")),
         "forgotten peer resurrected in nodes.conf:\n{on_disk}"
      );
      let (restarted, pending) =
         crate::cluster::load_nodes_conf_with_pending(&path_str, "joiner").unwrap();
      assert_eq!(restarted.nodes.len(), 1);
      assert_eq!(restarted.nodes[0].id, "joiner");
      assert!(pending.is_empty());
      let _ = std::fs::remove_file(&path_str);
   }

   #[test]
   fn forget_between_seq_check_and_rename_does_not_publish_stale_snapshot() {
      use std::sync::mpsc;

      let path = std::env::temp_dir().join(format!(
         "fyrodb-before-rename-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let _ = std::fs::remove_file(&path);

      let joiner = NodeInfo {
         id: "joiner".into(),
         address: "127.0.0.1:8000".into(),
         cluster_address: "127.0.0.1:18000".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      let peer = NodeInfo {
         id: "seed-custom".into(),
         address: "127.0.0.1:8001".into(),
         cluster_address: "127.0.0.1:18001".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 2,
         slots: vec![],
      };
      let state = ClusterState::with_topology(
         2,
         Duration::from_secs(30),
         Topology::new(2, vec![joiner, peer]),
      );

      let (paused_tx, paused_rx) = mpsc::channel();
      let (release_tx, release_rx) = mpsc::channel();
      let writer_state = state.clone();
      let writer_path = path_str.clone();
      let writer = std::thread::spawn(move || {
         writer_state
            .persist_nodes_conf_with_hooks(
               &writer_path,
               "joiner",
               || {},
               || {
                  paused_tx.send(()).unwrap();
                  release_rx.recv().unwrap();
               },
            )
            .unwrap();
      });

      paused_rx.recv_timeout(Duration::from_secs(3)).unwrap();
      assert!(state.forget_node("seed-custom").is_some());
      release_tx.send(()).unwrap();
      writer.join().unwrap();

      let loaded = crate::cluster::load_nodes_conf_state(&path_str, "joiner").unwrap();
      assert!(
         !loaded.topology.nodes.iter().any(|n| n.id == "seed-custom"),
         "stale snapshot published forgotten node: {:?}",
         loaded.topology
      );
      assert!(loaded.forgotten_tombstones.contains_key("seed-custom"));
      let _ = std::fs::remove_file(&path_str);
   }

   #[test]
   fn forget_tracked_persists_pin_expiry_that_lands_inside_locked_forget() {
      use std::sync::mpsc;

      let node = |id: &str, port: u16| NodeInfo {
         id: id.into(),
         address: format!("127.0.0.1:{port}"),
         cluster_address: format!("127.0.0.1:{}", port + 10000),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      let local = node("local", 8000);
      let peer = node("peer", 8001);
      let state = ClusterState::with_topology(
         2,
         Duration::from_secs(30),
         Topology::new(1, vec![local, peer]),
      )
      .with_meet_timeout(Duration::from_secs(30));
      let mut pending = HashMap::new();
      pending.insert("peer".to_owned(), 1u64);
      let mut pins = HashMap::new();
      pins.insert("peer".to_owned(), 100u64);
      state.restore_persisted_state_with_pins(&pending, &pins, &HashMap::new());
      assert_eq!(state.pinned_meet_count(), 1);

      // Hold the publication write lock while the pin deadline passes, so the
      // command's earlier expiry check would have seen it as not yet due.
      let (locked_tx, locked_rx) = mpsc::channel();
      let writer_state = state.clone();
      let writer = std::thread::spawn(move || {
         let _guard = writer_state.published.write();
         locked_tx.send(()).unwrap();
         std::thread::sleep(Duration::from_millis(250));
      });
      locked_rx.recv_timeout(Duration::from_secs(2)).unwrap();
      let (result, persist) = state.try_forget_node_tracked("unknown");
      writer.join().unwrap();
      assert!(matches!(result, Ok(None)));
      assert!(
         persist,
         "FORGET must persist a pin expiry that happened inside its locked step"
      );
      assert_eq!(state.pinned_meet_count(), 0);

      let path = std::env::temp_dir().join(format!(
         "fyrodb-forget-pin-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let _ = std::fs::remove_file(&path);
      state.persist_nodes_conf(&path_str, "local").unwrap();
      let loaded = crate::cluster::load_nodes_conf_state(&path_str, "local").unwrap();
      assert_eq!(
         loaded.pending_pin_remaining_ms.get("peer"),
         Some(&0),
         "restart must not re-arm a pin cleared by FORGET"
      );
      let restarted =
         ClusterState::with_topology(2, Duration::from_secs(30), loaded.topology.clone())
            .with_meet_timeout(Duration::from_secs(30));
      restarted.restore_persisted_state_with_pins(
         &loaded.pending_meets,
         &loaded.pending_pin_remaining_ms,
         &loaded.forgotten_tombstones,
      );
      assert_eq!(restarted.pinned_meet_count(), 0);
      let _ = std::fs::remove_file(&path_str);
   }

   #[test]
   fn admission_window_survives_restart_with_empty_persisted_maps() {
      let path = std::env::temp_dir().join(format!(
         "fyrodb-restart-window-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let _ = std::fs::remove_file(&path);

      let node = |id: &str, port: u16| NodeInfo {
         id: id.into(),
         address: format!("127.0.0.1:{port}"),
         cluster_address: format!("127.0.0.1:{}", port + 10000),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 2,
         slots: vec![],
      };
      let joiner = node("joiner", 8000);
      let peer = node("node-b", 8002);
      let state = ClusterState::with_topology(
         2,
         Duration::from_secs(30),
         Topology::new(1, vec![joiner.clone()]),
      )
      .with_tombstone_limits(2, Duration::from_secs(60));
      assert!(state.meet_node(peer.clone()).is_some());
      assert!(state.forget_node("node-b").is_some());
      assert!(state.meet_node(peer.clone()).is_some());
      let generation = state.pending_meet_generation("node-b").unwrap();
      let peer_topology = Topology::new(1, vec![joiner.clone(), peer.clone()]);
      assert_ne!(
         state.apply_meet_handshake("joiner", "node-b", generation, "node-b", peer_topology),
         MeetHandshakeOutcome::Aborted
      );
      assert_eq!(state.pending_meet_count(), 0);
      assert_eq!(state.topology_and_pending_map().1.len(), 0);

      state.persist_nodes_conf(&path_str, "joiner").unwrap();
      let loaded = crate::cluster::load_nodes_conf_state(&path_str, "joiner").unwrap();
      assert!(
         loaded.forgotten_tombstones.is_empty(),
         "test must leave no persisted tombstones"
      );
      assert_eq!(
         loaded.tombstone_window_event_age_ms.len(),
         2,
         "MEET/FORGET admission history must be persisted even with empty maps"
      );

      let restarted =
         ClusterState::with_topology(2, Duration::from_secs(30), loaded.topology.clone())
            .with_tombstone_limits(2, Duration::from_secs(60));
      restarted.restore_persisted_state_with_pins(
         &loaded.pending_meets,
         &loaded.pending_pin_remaining_ms,
         &loaded.forgotten_tombstones,
      );
      restarted.restore_admission_window_events(&loaded.tombstone_window_event_age_ms);
      assert!(
         matches!(
            restarted.try_forget_node("node-b"),
            Err(TombstoneLimitError::WindowExceeded)
         ),
         "restart must not replenish admission credit while the window is still full"
      );
      let _ = std::fs::remove_file(&path_str);
   }

   #[test]
   fn persisted_admission_window_round_trips_same_ages() {
      let path = std::env::temp_dir().join(format!(
         "fyrodb-roundtrip-window-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let node = NodeInfo {
         id: "joiner".into(),
         address: "127.0.0.1:8000".into(),
         cluster_address: "127.0.0.1:18000".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      let state =
         ClusterState::with_topology(2, Duration::from_secs(30), Topology::new(1, vec![node]))
            .with_tombstone_limits(16, Duration::from_secs(3600));
      let ages = [3_000u64, 2_000, 1_000, 500];
      state.restore_admission_window_events(&ages);
      state.persist_nodes_conf(&path_str, "joiner").unwrap();

      let loaded = crate::cluster::load_nodes_conf_state(&path_str, "joiner").unwrap();
      assert_eq!(
         loaded.tombstone_window_event_age_ms.len(),
         ages.len(),
         "save then load must preserve the whole window"
      );
      for (saved, loaded) in ages.iter().zip(&loaded.tombstone_window_event_age_ms) {
         assert!(
            saved.abs_diff(*loaded) <= 2,
            "saved age {saved} did not round-trip (got {loaded})"
         );
      }
      let _ = std::fs::remove_file(&path_str);
   }

   #[test]
   fn oversized_runtime_window_is_rejected_instead_of_written() {
      let path = std::env::temp_dir().join(format!(
         "fyrodb-oversized-persist-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let node = NodeInfo {
         id: "joiner".into(),
         address: "127.0.0.1:8000".into(),
         cluster_address: "127.0.0.1:18000".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      let state =
         ClusterState::with_topology(2, Duration::from_secs(30), Topology::new(1, vec![node]))
            .with_tombstone_limits(
               crate::cluster::config::MAX_PERSISTED_WINDOW_EVENTS + 1,
               Duration::from_secs(3600),
            );
      let ages = vec![1u64; crate::cluster::config::MAX_PERSISTED_WINDOW_EVENTS + 1];
      state.restore_admission_window_events(&ages);
      let error = state
         .persist_nodes_conf(&path_str, "joiner")
         .expect_err("a runtime window above the persisted cap must not be written");
      assert!(
         error.to_string().contains("above the persisted cap"),
         "the error must name the persisted cap: {error}"
      );
      assert!(
         !path.exists(),
         "nothing may be written when the window cannot round-trip"
      );
      let _ = std::fs::remove_file(&path_str);
   }

   #[test]
   fn forgotten_node_tombstone_survives_restart_and_blocks_gossip() {
      let path = std::env::temp_dir().join(format!(
         "fyrodb-restart-tombstone-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let _ = std::fs::remove_file(&path);

      let node = |id: &str, port: u16| NodeInfo {
         id: id.into(),
         address: format!("127.0.0.1:{port}"),
         cluster_address: format!("127.0.0.1:{}", port + 10000),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 2,
         slots: vec![],
      };
      let joiner = node("joiner", 8000);
      let node_a = node("node-a", 8001);
      let node_b = node("node-b", 8002);
      let state = ClusterState::with_topology(
         2,
         Duration::from_secs(30),
         Topology::new(2, vec![joiner.clone(), node_a.clone(), node_b.clone()]),
      );

      assert!(state.forget_node("node-a").is_some());
      state.persist_nodes_conf(&path_str, "joiner").unwrap();

      let loaded = crate::cluster::load_nodes_conf_state(&path_str, "joiner").unwrap();
      let restarted = ClusterState::with_topology(2, Duration::from_secs(30), loaded.topology);
      restarted.restore_persisted_state(&loaded.pending_meets, &loaded.forgotten_tombstones);

      // Gossip from another node at higher epoch still listing A must not reinstall A.
      assert!(restarted.replace_topology(Topology::new(20, vec![joiner, node_b, node_a])));
      assert!(
         !restarted.topology().nodes.iter().any(|n| n.id == "node-a"),
         "forgotten node-a resurrected by gossip after restart"
      );
      let _ = std::fs::remove_file(&path_str);
   }

   #[test]
   fn forgetting_past_cap_while_handshake_paused_does_not_evict_tombstone_or_resurrect() {
      let node = |id: &str, port: u16| NodeInfo {
         id: id.into(),
         address: format!("127.0.0.1:{port}"),
         cluster_address: format!("127.0.0.1:{}", port + 10000),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 2,
         slots: vec![],
      };
      let joiner = node("joiner", 8000);
      let node_a = node("node-a", 8001);
      let node_b = node("node-b", 8002);
      let state = ClusterState::with_topology(
         2,
         Duration::from_secs(30),
         Topology::new(2, vec![joiner, node_a.clone()]),
      );

      let prov_b = NodeInfo {
         id: "127.0.0.1:8002".into(),
         address: "127.0.0.1:8002".into(),
         cluster_address: "127.0.0.1:18002".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      assert!(state.meet_node(prov_b).is_some());
      let gen_b = state.pending_meet_generation("127.0.0.1:8002").unwrap();

      // Forget A, then try to forget past the cap while B is paused: excess is
      // rejected, the set never exceeds the hard bound, and A is never evicted.
      assert!(state.forget_node("node-a").is_some());
      let mut rejected = false;
      for i in 0..=super::super::DEFAULT_TOMBSTONE_MAX_ENTRIES {
         let id = format!("churn-{i}");
         match state.try_meet_node(NodeInfo {
            id: id.clone(),
            address: format!("127.0.0.2:{}", 10000 + (i % 50000)),
            cluster_address: format!("127.0.0.2:{}", 20000 + (i % 40000)),
            role: NodeRole::Primary,
            replica_of: None,
            epoch: 1,
            slots: vec![],
         }) {
            Ok(Some(_)) => {}
            Err(_) => {
               rejected = true;
               break;
            }
            Ok(None) => unreachable!(),
         }
         if state.try_forget_node(&id).is_err() {
            rejected = true;
            break;
         }
         assert!(
            state.published.read().forgotten_tombstones.len()
               <= super::super::DEFAULT_TOMBSTONE_MAX_ENTRIES
         );
      }
      assert!(rejected, "excess churn in one window must be rejected");
      assert!(
         state.published.read().forgotten_tombstones.len()
            <= super::super::DEFAULT_TOMBSTONE_MAX_ENTRIES
      );

      // Releasing paused handshake B carrying A must still filter out A.
      let seed_b_topo = Topology::new(10, vec![node_b, node_a]);
      assert_eq!(
         state.apply_meet_handshake("joiner", "127.0.0.1:8002", gen_b, "node-b", seed_b_topo),
         MeetHandshakeOutcome::Applied { id_replaced: true }
      );
      let topo = state.topology();
      assert!(topo.nodes.iter().any(|n| n.id == "node-b"));
      assert!(
         !topo.nodes.iter().any(|n| n.id == "node-a"),
         "forgotten node-a resurrected during paused handshake"
      );
      assert!(
         state.published.read().forgotten_tombstones.len()
            <= super::super::DEFAULT_TOMBSTONE_MAX_ENTRIES
      );
   }

   #[test]
   fn forgotten_node_tombstone_blocks_reinstall_from_other_seed_and_gossip_until_remeet() {
      let node = |id: &str, port: u16| NodeInfo {
         id: id.into(),
         address: format!("127.0.0.1:{port}"),
         cluster_address: format!("127.0.0.1:{}", port + 10000),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 2,
         slots: vec![],
      };
      let joiner = node("joiner", 8000);
      let node_a = node("node-a", 8001);
      let node_b = node("node-b", 8002);
      let state = ClusterState::with_topology(
         2,
         Duration::from_secs(30),
         Topology::new(2, vec![joiner.clone(), node_a.clone()]),
      );

      let prov_b = NodeInfo {
         id: "127.0.0.1:8002".into(),
         address: "127.0.0.1:8002".into(),
         cluster_address: "127.0.0.1:18002".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      assert!(state.meet_node(prov_b).is_some());
      let gen_b = state.pending_meet_generation("127.0.0.1:8002").unwrap();

      // Forget A while B's handshake (whose topology includes A) is in flight.
      assert!(state.forget_node("node-a").is_some());

      let seed_b_topo = Topology::new(4, vec![node_b.clone(), node_a.clone()]);
      assert_eq!(
         state.apply_meet_handshake("joiner", "127.0.0.1:8002", gen_b, "node-b", seed_b_topo),
         MeetHandshakeOutcome::Applied { id_replaced: true }
      );
      let topo = state.topology();
      assert!(topo.nodes.iter().any(|n| n.id == "node-b"));
      assert!(
         !topo.nodes.iter().any(|n| n.id == "node-a"),
         "forgotten node-a was reinstalled by seed B: {topo:?}"
      );

      // Higher-epoch gossip containing A must also not reinstall A.
      assert!(state.replace_topology(Topology::new(10, vec![joiner, node_b, node_a.clone()])));
      assert!(
         !state.topology().nodes.iter().any(|n| n.id == "node-a"),
         "forgotten node-a was reinstalled by gossip"
      );

      // Explicit re-MEET clears the tombstone and allows A back in.
      assert!(state.meet_node(node_a).is_some());
      assert!(state.topology().nodes.iter().any(|n| n.id == "node-a"));
   }

   #[test]
   fn persist_with_extra_restarts_when_forget_runs_during_extra_write() {
      let path = std::env::temp_dir().join(format!(
         "fyrodb-persist-extra-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let _ = std::fs::remove_file(&path);

      let joiner = NodeInfo {
         id: "joiner".into(),
         address: "127.0.0.1:8000".into(),
         cluster_address: "127.0.0.1:18000".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      let peer = NodeInfo {
         id: "peer-a".into(),
         address: "127.0.0.1:8001".into(),
         cluster_address: "127.0.0.1:18001".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 2,
         slots: vec![],
      };
      let state = ClusterState::with_topology(
         2,
         Duration::from_secs(30),
         Topology::new(2, vec![joiner, peer]),
      );

      let mut recorded_epochs = Vec::new();
      let mut forgot = false;
      state
         .persist_with_extra(&path_str, "joiner", |topology| {
            recorded_epochs.push(topology.epoch);
            if !forgot {
               forgot = true;
               assert!(state.forget_node("peer-a").is_some());
            }
            Ok(())
         })
         .unwrap();

      assert_eq!(recorded_epochs, vec![2, 3]);
      let loaded = crate::cluster::load_nodes_conf_state(&path_str, "joiner").unwrap();
      assert_eq!(loaded.topology.nodes.len(), 1);
      assert!(!loaded.topology.nodes.iter().any(|n| n.id == "peer-a"));
      assert!(loaded.forgotten_tombstones.contains_key("peer-a"));
      let _ = std::fs::remove_file(&path_str);
   }

   #[test]
   fn ten_thousand_forgets_with_unreachable_pending_meet_stays_bounded() {
      let path = std::env::temp_dir().join(format!(
         "fyrodb-bounded-tombstones-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let _ = std::fs::remove_file(&path);

      let joiner = NodeInfo {
         id: "joiner".into(),
         address: "127.0.0.1:8000".into(),
         cluster_address: "127.0.0.1:18000".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      let state =
         ClusterState::with_topology(2, Duration::from_secs(30), Topology::new(1, vec![joiner]))
            .with_meet_timeout(Duration::from_millis(50));

      assert!(
         state
            .meet_node(NodeInfo {
               id: "198.51.100.77:23456".into(),
               address: "198.51.100.77:23456".into(),
               cluster_address: "198.51.100.77:33456".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            })
            .is_some()
      );

      let mut rejected_count = 0usize;
      for i in 0..10_000usize {
         if i == 5_000 {
            std::thread::sleep(Duration::from_millis(70));
         }
         let id = format!("198.51.100.{}:{}", (i % 254) + 1, 25_000 + (i / 254));
         match state.try_meet_node(NodeInfo {
            id: id.clone(),
            address: id.clone(),
            cluster_address: format!("198.51.100.{}:{}", (i % 254) + 1, 35_000 + (i / 254)),
            role: NodeRole::Primary,
            replica_of: None,
            epoch: 1,
            slots: vec![],
         }) {
            Ok(Some(_)) => {
               if state.try_forget_node(&id).is_err() {
                  rejected_count += 1;
               }
            }
            Ok(None) => {}
            Err(_) => rejected_count += 1,
         }
         assert!(
            state.published.read().forgotten_tombstones.len()
               <= super::super::DEFAULT_TOMBSTONE_MAX_ENTRIES
         );
      }
      assert!(rejected_count > 0);

      std::thread::sleep(Duration::from_millis(70));
      let _ = state.expire_pending_meets();
      state.persist_nodes_conf(&path_str, "joiner").unwrap();

      let loaded = crate::cluster::load_nodes_conf_state(&path_str, "joiner").unwrap();
      let file_bytes = std::fs::metadata(&path).unwrap().len();
      assert_eq!(state.pinned_meet_count(), 0);
      assert_eq!(state.pending_meet_count(), 1);
      assert_eq!(
         loaded.pending_pin_remaining_ms.get("198.51.100.77:23456"),
         Some(&0)
      );
      assert!(
         loaded.forgotten_tombstones.len() <= super::super::DEFAULT_TOMBSTONE_MAX_ENTRIES,
         "tombstones exceeded cap: {}",
         loaded.forgotten_tombstones.len()
      );
      assert!(
         file_bytes <= 256 * 1024,
         "nodes.conf grew too large: {file_bytes} bytes"
      );
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn expired_pending_meet_releases_pin_but_joins_live_seed_without_resurrecting_forgotten_node() {
      let node = |id: &str, port: u16| NodeInfo {
         id: id.into(),
         address: format!("127.0.0.1:{port}"),
         cluster_address: format!("127.0.0.1:{}", port + 10000),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 2,
         slots: vec![],
      };
      let joiner = node("joiner", 8000);
      let node_a = node("node-a", 8001);
      let node_b = node("node-b", 8002);
      let state = ClusterState::with_topology(
         2,
         Duration::from_secs(30),
         Topology::new(2, vec![joiner, node_a.clone()]),
      )
      .with_meet_timeout(Duration::from_millis(50));

      let prov_b = NodeInfo {
         id: "127.0.0.1:8002".into(),
         address: "127.0.0.1:8002".into(),
         cluster_address: "127.0.0.1:18002".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      assert!(state.meet_node(prov_b).is_some());
      let gen_b = state.pending_meet_generation("127.0.0.1:8002").unwrap();
      assert!(state.forget_node("node-a").is_some());

      std::thread::sleep(Duration::from_millis(75));
      let _ = state.expire_pending_meets();
      assert_eq!(state.pinned_meet_count(), 0);
      assert_eq!(state.pending_meet_count(), 1);

      let seed_b_topo = Topology::new(10, vec![node_b, node_a]);
      assert_eq!(
         state.apply_meet_handshake("joiner", "127.0.0.1:8002", gen_b, "node-b", seed_b_topo),
         MeetHandshakeOutcome::Applied { id_replaced: true }
      );
      assert_eq!(state.pending_meet_count(), 0);
      let topo = state.topology();
      assert!(!topo.nodes.iter().any(|n| n.id == "node-a"));
      assert!(topo.nodes.iter().any(|n| n.id == "node-b"));
      assert!(!topo.nodes.iter().any(|n| n.id == "127.0.0.1:8002"));
   }

   #[test]
   fn expired_pending_seed_with_connected_peer_gossip_keeps_forgotten_node_excluded() {
      let node = |id: &str, port: u16| NodeInfo {
         id: id.into(),
         address: format!("127.0.0.1:{port}"),
         cluster_address: format!("127.0.0.1:{}", port + 10000),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 2,
         slots: vec![],
      };
      let joiner = node("joiner", 8000);
      let node_a = node("node-a", 8001);
      let node_c = node("node-c", 8003);
      let state = ClusterState::with_topology(
         2,
         Duration::from_secs(30),
         Topology::new(2, vec![joiner.clone(), node_a.clone(), node_c.clone()]),
      )
      .with_meet_timeout(Duration::from_millis(40))
      // Raise the window above the retained-entry cap so the churn can reach
      // the capacity boundary instead of stopping at the rate limit.
      .with_tombstone_limits(
         super::super::DEFAULT_TOMBSTONE_MAX_ENTRIES * 2,
         Duration::from_secs(60),
      );

      // Pending seed B starts before A is forgotten, pinning A's generation.
      assert!(
         state
            .meet_node(NodeInfo {
               id: "127.0.0.1:8002".into(),
               address: "127.0.0.1:8002".into(),
               cluster_address: "127.0.0.1:18002".into(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            })
            .is_some()
      );
      assert!(state.forget_node("node-a").is_some());

      let mut capacity_rejected = false;
      for i in 0..super::super::DEFAULT_TOMBSTONE_MAX_ENTRIES * 2 {
         let id = format!("churn-{i}");
         match state.try_meet_node(NodeInfo {
            id: id.clone(),
            address: format!("127.0.0.3:{}", 10000 + (i % 50000)),
            cluster_address: format!("127.0.0.3:{}", 20000 + (i % 40000)),
            role: NodeRole::Primary,
            replica_of: None,
            epoch: 1,
            slots: vec![],
         }) {
            Ok(Some(_)) => {
               assert!(state.try_forget_node(&id).unwrap().is_some());
            }
            Ok(None) => panic!("unexpected duplicate churn id {id}"),
            Err(TombstoneLimitError::CapacityExceeded) => {
               capacity_rejected = true;
               break;
            }
            Err(err) => panic!("unexpected churn error {err:?}"),
         }
      }
      assert!(
         capacity_rejected,
         "gossip churn must reach the retained-tombstone capacity boundary"
      );
      assert!(
         state
            .published
            .read()
            .forgotten_tombstones
            .contains_key("node-a"),
         "capacity churn evicted the forgotten node"
      );

      std::thread::sleep(Duration::from_millis(60));
      let _ = state.expire_pending_meets();
      assert_eq!(state.pinned_meet_count(), 0);

      // Connected peer C still carries A in a higher-epoch topology; A must stay forgotten.
      let higher_epoch = state.topology().epoch.saturating_add(10);
      assert!(state.replace_topology(Topology::new(higher_epoch, vec![joiner, node_c, node_a])));
      assert!(
         !state.topology().nodes.iter().any(|n| n.id == "node-a"),
         "forgotten node-a resurrected by gossip after pending seed expiry"
      );
   }

   #[test]
   fn tombstone_window_limit_rejects_excess_and_never_exceeds_bound() {
      let make_node = |id: &str, port: u16| NodeInfo {
         id: id.into(),
         address: format!("127.0.0.1:{port}"),
         cluster_address: format!("127.0.0.1:{}", port + 10000),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      let mut nodes = vec![make_node("joiner", 8000)];
      for i in 0..20usize {
         nodes.push(make_node(&format!("peer-{i}"), 9000 + i as u16));
      }
      let state = ClusterState::with_topology(2, Duration::from_secs(30), Topology::new(1, nodes))
         .with_tombstone_limits(4, Duration::from_millis(80))
         .with_max_tombstones(6);

      for i in 0..4 {
         assert!(
            state
               .try_forget_node(&format!("peer-{i}"))
               .unwrap()
               .is_some()
         );
      }
      assert_eq!(
         state.try_forget_node("peer-4"),
         Err(TombstoneLimitError::WindowExceeded)
      );
      assert_eq!(state.published.read().forgotten_tombstones.len(), 4);

      std::thread::sleep(Duration::from_millis(95));
      assert!(state.try_forget_node("peer-4").unwrap().is_some());
      assert!(state.try_forget_node("peer-5").unwrap().is_some());
      assert_eq!(
         state.try_forget_node("peer-6"),
         Err(TombstoneLimitError::CapacityExceeded)
      );
      assert_eq!(state.published.read().forgotten_tombstones.len(), 6);
   }

   #[test]
   fn restart_reload_bounds_oversized_tombstones_and_preserves_expired_pin() {
      let path = std::env::temp_dir().join(format!(
         "fyrodb-oversized-reload-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let _ = std::fs::remove_file(&path);

      let header = "joiner 127.0.0.1:8000@127.0.0.1:18000 myself,master - 10 0 connected\n\
          127.0.0.1:8002 127.0.0.1:8002@127.0.0.1:18002 master,handshake - 10 0 connected\n\
          # fyrodb-pending 127.0.0.1:8002 5 0\n";
      let build_fixture = |tombstones: usize| {
         use std::fmt::Write;
         let mut content = String::from(header);
         for i in 0..tombstones {
            let _ = writeln!(content, "# fyrodb-tombstone old-{i} {}", i + 10);
         }
         content
      };

      // The oversized fixture really has one entry past the cap.
      std::fs::write(
         &path_str,
         build_fixture(super::super::DEFAULT_TOMBSTONE_MAX_ENTRIES + 1),
      )
      .unwrap();
      assert!(
         std::panic::catch_unwind(|| {
            crate::cluster::load_nodes_conf_state(&path_str, "joiner")
         })
         .is_err(),
         "oversized tombstone state must refuse startup"
      );

      // An exactly-at-capacity fixture still reloads and keeps the expired pin.
      std::fs::write(
         &path_str,
         build_fixture(super::super::DEFAULT_TOMBSTONE_MAX_ENTRIES),
      )
      .unwrap();
      let loaded = crate::cluster::load_nodes_conf_state(&path_str, "joiner").unwrap();
      assert!(
         loaded.forgotten_tombstones.len() <= super::super::DEFAULT_TOMBSTONE_MAX_ENTRIES,
         "load_nodes_conf_state exceeded cap: {}",
         loaded.forgotten_tombstones.len()
      );
      let state = ClusterState::with_topology(2, Duration::from_secs(30), loaded.topology)
         .with_meet_timeout(Duration::from_secs(30));
      state.restore_persisted_state_with_pins(
         &loaded.pending_meets,
         &loaded.pending_pin_remaining_ms,
         &loaded.forgotten_tombstones,
      );
      assert!(
         state.published.read().forgotten_tombstones.len()
            <= super::super::DEFAULT_TOMBSTONE_MAX_ENTRIES
      );
      assert_eq!(state.pending_meet_count(), 1);
      assert_eq!(
         state.pinned_meet_count(),
         0,
         "expired pin must not be re-armed on restart"
      );

      // Excess legacy exclusions must fail closed, never silently discard IDs.
      let mut huge = HashMap::new();
      for i in 0..5000usize {
         huge.insert(format!("extra-{i}"), (i + 1) as u64);
      }
      assert!(
         std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            state.restore_persisted_state(&HashMap::new(), &huge);
         }))
         .is_err()
      );
      use std::io::Write;
      let mut file = std::fs::OpenOptions::new()
         .append(true)
         .open(&path_str)
         .unwrap();
      writeln!(file, "# fyrodb-tombstone excess 9000").unwrap();
      assert!(
         std::panic::catch_unwind(|| {
            crate::cluster::load_nodes_conf_state(&path_str, "joiner")
         })
         .is_err()
      );
      assert!(
         state.published.read().forgotten_tombstones.len()
            <= super::super::DEFAULT_TOMBSTONE_MAX_ENTRIES
      );
      let _ = std::fs::remove_file(&path_str);
   }
   #[test]
   fn duplicate_meet_leaves_elapsed_pin_for_the_persisted_expiry_path() {
      let node = |id: &str, port: u16| NodeInfo {
         id: id.into(),
         address: format!("127.0.0.1:{port}"),
         cluster_address: format!("127.0.0.1:{}", port + 10000),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      let local = node("local", 8000);
      let unreachable = NodeInfo {
         id: "198.51.100.9:28000".into(),
         address: "198.51.100.9:28000".into(),
         cluster_address: "198.51.100.9:38000".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      let state =
         ClusterState::with_topology(2, Duration::from_secs(30), Topology::new(1, vec![local]))
            .with_meet_timeout(Duration::from_millis(40));
      assert!(state.try_meet_node(unreachable.clone()).unwrap().is_some());

      let path = std::env::temp_dir().join(format!(
         "fyrodb-duplicate-meet-pin-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      state.persist_nodes_conf(&path_str, "local").unwrap();

      std::thread::sleep(Duration::from_millis(75));
      // A duplicate MEET must not clear the elapsed pin as a side effect: only
      // expire_pending_meets has a caller that persists the cleared pin.
      assert!(state.try_meet_node(unreachable).unwrap().is_none());
      assert_eq!(
         state.pinned_meet_count(),
         1,
         "duplicate MEET silently cleared an elapsed pin"
      );
      assert!(state.expire_pending_meets());
      state.persist_nodes_conf(&path_str, "local").unwrap();

      let loaded = crate::cluster::load_nodes_conf_state(&path_str, "local").unwrap();
      assert_eq!(
         loaded.pending_pin_remaining_ms.get("198.51.100.9:28000"),
         Some(&0),
         "cleared pin was not persisted"
      );
      let restarted = ClusterState::with_topology(2, Duration::from_secs(30), loaded.topology)
         .with_meet_timeout(Duration::from_secs(30));
      restarted.restore_persisted_state_with_pins(
         &loaded.pending_meets,
         &loaded.pending_pin_remaining_ms,
         &loaded.forgotten_tombstones,
      );
      assert_eq!(
         restarted.pinned_meet_count(),
         0,
         "restart re-armed a pin that was already cleared"
      );
      let _ = std::fs::remove_file(&path_str);
   }

   #[test]
   fn alias_handshake_cannot_remove_tombstone_without_window_credit() {
      let node = |id: &str, port: u16| NodeInfo {
         id: id.into(),
         address: format!("127.0.0.1:{port}"),
         cluster_address: format!("127.0.0.1:{}", port + 10000),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 2,
         slots: vec![],
      };
      let local = node("joiner", 8000);
      let seed = node("custom-seed", 8001);
      let filler_a = node("filler-a", 8101);
      let filler_b = node("filler-b", 8102);
      let state = ClusterState::with_topology(
         2,
         Duration::from_secs(30),
         Topology::new(1, vec![local.clone(), seed.clone(), filler_a, filler_b]),
      )
      .with_tombstone_limits(3, Duration::from_millis(50))
      .with_meet_timeout(Duration::from_secs(30));

      assert!(state.try_forget_node("custom-seed").unwrap().is_some());
      let alias = seed.cluster_address.clone();
      assert!(
         state
            .try_meet_node(NodeInfo {
               id: alias.clone(),
               address: alias.clone(),
               cluster_address: alias.clone(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            })
            .unwrap()
            .is_some()
      );
      let generation = state.pending_meet_generation(&alias).unwrap();
      // Fill the admission window: two more charged tombstones (the alias MEET
      // of a fresh address itself is not a tombstone change).
      assert!(state.try_forget_node("filler-a").unwrap().is_some());
      assert!(state.try_forget_node("filler-b").unwrap().is_some());

      let peer_topology = Topology::new(2, vec![seed.clone(), local.clone()]);
      assert_eq!(
         state.apply_meet_handshake(
            "joiner",
            &alias,
            generation,
            "custom-seed",
            peer_topology.clone(),
         ),
         MeetHandshakeOutcome::Aborted,
         "alias handshake removed a tombstone while the admission window was full"
      );
      assert!(
         state
            .published
            .read()
            .forgotten_tombstones
            .contains_key("custom-seed")
      );

      std::thread::sleep(Duration::from_millis(75));
      assert_eq!(
         state.apply_meet_handshake("joiner", &alias, generation, "custom-seed", peer_topology,),
         MeetHandshakeOutcome::Applied { id_replaced: true }
      );
      assert!(
         !state
            .published
            .read()
            .forgotten_tombstones
            .contains_key("custom-seed")
      );
   }
}
