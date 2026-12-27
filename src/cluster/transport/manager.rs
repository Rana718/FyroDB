use std::collections::{HashMap, VecDeque};
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, SyncSender, TrySendError};
use std::sync::{Arc, Weak};
use std::thread;
use std::time::{Duration, Instant};

use arc_swap::ArcSwap;
use parking_lot::Mutex;

use super::health::PeerHealth;
use super::{
   Frame, FrameCodec, MessageType, PeerConnection, PeerHealthSnapshot, RequestError,
   RequestRegistry, decode_topology,
};
use crate::cluster::lease;
use crate::cluster::server::stable_id;
use crate::cluster::{
   ClusterConfig, ClusterState, MeetHandshakeOutcome, NodeInfo, ReplicationCoordinator,
   ReplicationMessage, decode_failure_report, decode_replication_message,
   encode_replication_message,
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const MIN_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(5);
const DNS_MAX_CONCURRENT: usize = 4;
const DNS_SHUTDOWN_GRACE: Duration = Duration::from_millis(250);
const SNAPSHOT_START: u16 = 1;
const SNAPSHOT_END: u16 = 2;
const SNAPSHOT_CHUNK: usize = 1024 * 1024;

/// Owns exactly one bounded outbound queue and connection worker per peer.
/// Dropping the manager closes the queues and lets the workers exit.
pub struct PeerManager {
   inner: Arc<PeerManagerInner>,
}

struct PeerManagerInner {
   /// Lock-free snapshot keyed by `stable_id` so readers never take a lock on
   /// the command or replication send path.
   peers: ArcSwap<HashMap<u64, PeerHandle>>,
   next_request_id: AtomicU64,
   workers: Mutex<HashMap<u64, PeerWorkerSlot>>,
   sync_lock: Mutex<()>,
   local_id: String,
   nodes_config_file: String,
   peer_queue_capacity: usize,
   heartbeat_interval: Duration,
   suspect_timeout: Duration,
   /// How old a replica's data may be, where writes need replicas.
   min_replicas_max_lag: Option<Duration>,
   connect_timeout: Duration,
   auth_token: Option<String>,
   state: ClusterState,
   queue_full_count: AtomicU64,
   reconnect_count: Arc<AtomicU64>,
   live_workers: Arc<AtomicUsize>,
}

struct PeerWorkerSlot {
   cluster_address: String,
   meet_gen: Option<u64>,
   shutdown: Arc<AtomicBool>,
   handle: thread::JoinHandle<()>,
}

#[derive(Clone)]
struct PeerHandle {
   id: String,
   sender: SyncSender<Frame>,
   requests: RequestRegistry,
   health: PeerHealth,
   replication_lag: Arc<AtomicU64>,
   replication: Arc<Followed>,
}

/// How far a replica of this node has followed it.
#[derive(Default)]
struct Followed {
   /// The connection on which it confirmed what follows; without that one, it
   /// may have restarted with less.
   connection: AtomicU64,
   /// The last offset it has confirmed, 0 for nothing.
   offset: AtomicU64,
   /// When it had everything, on the `mono_ms` clock.
   complete_at: AtomicU64,
   /// It has everything, as long as it is in touch.
   complete: AtomicBool,
   /// The thread that feeds it.
   stream: Mutex<Option<thread::Thread>>,
}

impl PeerHandle {
   /// When this replica last had everything, on the `mono_ms` clock.
   fn complete_at(&self) -> u64 {
      let known = self.replication.complete_at.load(Ordering::Acquire);
      if !self.replication.complete.load(Ordering::Acquire) {
         return known;
      }
      // In this order, the answer is one of the connection that is checked.
      let seen = self.health.in_touch();
      let seen = seen.filter(|_| self.is_same_connection());
      known.max(seen.map_or(0, |(last, _)| last))
   }

   fn is_same_connection(&self) -> bool {
      self.health.connection() == Some(self.replication.connection.load(Ordering::Acquire))
   }

   /// What it has for certain; 0 for nothing.
   fn confirmed_offset(&self) -> u64 {
      if self.is_same_connection() {
         self.replication.offset.load(Ordering::Acquire)
      } else {
         0
      }
   }

   /// It confirmed everything that was written before `at`.
   fn had_everything(&self, at: u64) {
      self.replication.complete_at.fetch_max(at, Ordering::AcqRel);
   }

   /// It has nothing that counts until it confirms something.
   fn starts_over(&self) {
      self.replication.complete.store(false, Ordering::Release);
      self.replication.offset.store(0, Ordering::Release);
   }

   /// There is something it does not have yet, or may not have.
   fn is_behind(&self) {
      self.had_everything(self.complete_at());
      self.replication.complete.store(false, Ordering::Release);
   }
}

impl Drop for PeerManager {
   fn drop(&mut self) {
      for slot in self.inner.workers.lock().values() {
         slot.shutdown.store(true, Ordering::Release);
      }
      self.inner.peers.store(Arc::new(HashMap::new()));
   }
}

const SNAPSHOT_WINDOW: usize = 8;
const REPLICATION_WINDOW: usize = 64;
/// Upper bounds for one replication frame (records, key + value bytes).
const REPLICATION_BATCH_RECORDS: usize = 512;
const REPLICATION_BATCH_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerSendError {
   UnknownPeer,
   QueueFull,
   Disconnected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicationSendError {
   UnknownPeer,
   QueueFull,
   Disconnected,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerRequestError {
   UnknownPeer,
   QueueFull,
   Disconnected,
   Codec,
   Registry(RequestError),
}

impl PeerManagerInner {
   fn try_send(&self, peer_id: &str, frame: Frame) -> Result<(), PeerSendError> {
      let peers = self.peers.load();
      let sender = &peers
         .get(&stable_id(peer_id))
         .ok_or(PeerSendError::UnknownPeer)?
         .sender;
      sender.try_send(frame).map_err(|error| match error {
         TrySendError::Full(_) => {
            self.queue_full_count.fetch_add(1, Ordering::Relaxed);
            PeerSendError::QueueFull
         }
         TrySendError::Disconnected(_) => PeerSendError::Disconnected,
      })
   }

   fn wake_peer(&self, peer_id: &str) {
      let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed).max(1);
      let _ = self.try_send(
         peer_id,
         Frame {
            message_type: MessageType::Ping,
            flags: 0,
            request_id,
            source_id: stable_id(&self.local_id),
            target_id: stable_id(peer_id),
            epoch: self.state.epoch(),
            payload: Vec::new(),
         },
      );
   }

   fn spawn_worker(
      self: &Arc<Self>,
      node: &NodeInfo,
      initial_meet: Option<(u64, Option<Instant>)>,
   ) -> Option<(PeerHandle, PeerWorkerSlot)> {
      let meet_gen = initial_meet.map(|(generation, _)| generation);
      let (sender, receiver) = mpsc::sync_channel(self.peer_queue_capacity);
      let requests = RequestRegistry::new(self.peer_queue_capacity);
      let health = PeerHealth::new();
      let replication_lag = Arc::new(AtomicU64::new(0));
      let shutdown = Arc::new(AtomicBool::new(false));
      let handle_data = PeerHandle {
         id: node.id.clone(),
         sender,
         requests: requests.clone(),
         health: health.clone(),
         replication_lag,
         replication: Arc::default(),
      };
      let local_id = self.local_id.clone();
      let nodes_config_file = self.nodes_config_file.clone();
      let worker_state = self.state.clone();
      let suspect_timeout = self.suspect_timeout;
      let mut heartbeat_interval = lease::ping_interval(self.heartbeat_interval, suspect_timeout);
      if let Some(lag) = self.min_replicas_max_lag {
         heartbeat_interval = heartbeat_interval
            .min(lag / 4)
            .max(Duration::from_millis(1));
      }
      let connect_timeout = self.connect_timeout;
      let auth_token = self.auth_token.clone();
      let worker_reconnect_count = Arc::clone(&self.reconnect_count);
      let worker_shutdown = Arc::clone(&shutdown);
      let weak_inner = Arc::downgrade(self);
      let live_workers = Arc::clone(&self.live_workers);
      let cluster_address = node.cluster_address.clone();
      let worker_node = node.clone();
      live_workers.fetch_add(1, Ordering::AcqRel);
      let thread_handle = match thread::Builder::new()
         .name(format!("fyrodb-cluster-out-{}", node.id))
         .stack_size(64 * 1024)
         .spawn(move || {
            let _live_guard = WorkerLiveGuard(live_workers);
            let ctx = PeerWorkerContext {
               local_id: &local_id,
               nodes_config_file: &nodes_config_file,
               state: worker_state,
               heartbeat_interval,
               suspect_timeout,
               connect_timeout,
               auth_token: auth_token.as_deref(),
            };
            run_peer_worker(
               receiver,
               requests,
               health,
               &ctx,
               &worker_node,
               initial_meet,
               worker_reconnect_count,
               worker_shutdown,
               weak_inner,
            )
         }) {
         Ok(h) => h,
         Err(_) => {
            self.live_workers.fetch_sub(1, Ordering::AcqRel);
            return None;
         }
      };
      Some((
         handle_data,
         PeerWorkerSlot {
            cluster_address,
            meet_gen,
            shutdown,
            handle: thread_handle,
         },
      ))
   }

   fn sync_peers(self: &Arc<Self>) {
      let _sync = self.sync_lock.lock();
      let (topology, pending_meets) = self.state.topology_and_pending_deadlines();
      let desired: HashMap<u64, &NodeInfo> = topology
         .nodes
         .iter()
         .filter(|node| node.id != self.local_id)
         .map(|node| (stable_id(&node.id), node))
         .collect();

      let worker_stale = |slot: &PeerWorkerSlot, node: &NodeInfo| {
         slot.cluster_address != node.cluster_address
            || slot.handle.is_finished()
            || pending_meets
               .get(&node.id)
               .map(|(generation, _)| *generation)
               .is_some_and(|generation| slot.meet_gen != Some(generation))
      };

      let old_peers = self.peers.load();
      let mut workers = self.workers.lock();
      let needs_update = old_peers.len() != desired.len()
         || desired.iter().any(|(key, node)| {
            !old_peers.contains_key(key) || workers.get(key).is_some_and(|w| worker_stale(w, node))
         });
      if !needs_update {
         return;
      }

      let mut new_peers = HashMap::with_capacity(desired.len());
      let mut added_ids = Vec::new();
      let mut existing_ids = Vec::new();

      for (key, handle) in old_peers.iter() {
         let keep = desired
            .get(key)
            .is_some_and(|node| workers.get(key).is_some_and(|w| !worker_stale(w, node)));
         if keep {
            new_peers.insert(*key, handle.clone());
            existing_ids.push(handle.id.clone());
         } else if let Some(slot) = workers.remove(key) {
            slot.shutdown.store(true, Ordering::Release);
         }
      }

      for (key, node) in &desired {
         if new_peers.contains_key(key) {
            continue;
         }
         let initial_meet = pending_meets.get(&node.id).copied();
         if let Some((handle, slot)) = self.spawn_worker(node, initial_meet) {
            new_peers.insert(*key, handle);
            workers.insert(*key, slot);
            added_ids.push(node.id.clone());
         }
      }

      self.peers.store(Arc::new(new_peers));
      drop(workers);
      drop(_sync);

      for peer_id in added_ids {
         self.wake_peer(&peer_id);
      }
      for peer_id in existing_ids {
         self.wake_peer(&peer_id);
      }
   }
}

impl PeerManager {
   pub fn sync_peers(&self) {
      self.inner.sync_peers();
   }

   pub fn pending_meet_count(&self) -> usize {
      self.inner.state.pending_meet_count()
   }

   #[cfg(test)]
   pub(crate) fn live_worker_count(&self) -> usize {
      self.inner.live_workers.load(Ordering::Acquire)
   }

   pub fn wake_peer(&self, peer_id: &str) {
      self.inner.wake_peer(peer_id);
   }

   pub fn try_send(&self, peer_id: &str, frame: Frame) -> Result<(), PeerSendError> {
      self.inner.try_send(peer_id, frame)
   }

   pub fn try_send_replication(
      &self,
      peer_id: &str,
      frame: Frame,
   ) -> Result<(), ReplicationSendError> {
      self.try_send(peer_id, frame).map_err(|error| match error {
         PeerSendError::UnknownPeer => ReplicationSendError::UnknownPeer,
         PeerSendError::QueueFull => ReplicationSendError::QueueFull,
         PeerSendError::Disconnected => ReplicationSendError::Disconnected,
      })
   }

   /// Register and queue a request without waiting for its reply. Pipelined
   /// callers pair this with [`PeerManager::wait_request`].
   pub fn send_request(&self, peer_id: &str, mut frame: Frame) -> Result<u64, PeerRequestError> {
      let peers = self.inner.peers.load();
      let peer = peers
         .get(&stable_id(peer_id))
         .ok_or(PeerRequestError::UnknownPeer)?;
      let request_id = self.inner.next_request_id.fetch_add(1, Ordering::Relaxed);
      frame.request_id = request_id;
      peer
         .requests
         .register(request_id)
         .map_err(PeerRequestError::Registry)?;
      if let Err(error) = peer.sender.try_send(frame) {
         let _ = peer.requests.cancel(request_id);
         return Err(match error {
            TrySendError::Full(_) => {
               self.inner.queue_full_count.fetch_add(1, Ordering::Relaxed);
               PeerRequestError::QueueFull
            }
            TrySendError::Disconnected(_) => PeerRequestError::Disconnected,
         });
      }
      Ok(request_id)
   }

   pub fn wait_request(
      &self,
      peer_id: &str,
      request_id: u64,
      timeout: Duration,
   ) -> Result<Frame, PeerRequestError> {
      let requests = {
         let peers = self.inner.peers.load();
         peers
            .get(&stable_id(peer_id))
            .ok_or(PeerRequestError::UnknownPeer)?
            .requests
            .clone()
      };
      requests
         .wait(request_id, timeout)
         .map_err(PeerRequestError::Registry)
   }

   pub fn cancel_request(&self, peer_id: &str, request_id: u64) {
      let peers = self.inner.peers.load();
      if let Some(peer) = peers.get(&stable_id(peer_id)) {
         let _ = peer.requests.cancel(request_id);
      }
   }

   pub fn request(
      &self,
      peer_id: &str,
      frame: Frame,
      timeout: Duration,
   ) -> Result<Frame, PeerRequestError> {
      let request_id = self.send_request(peer_id, frame)?;
      self.wait_request(peer_id, request_id, timeout)
   }

   pub fn peer_count(&self) -> usize {
      self.inner.peers.load().len()
   }

   pub fn peer_ids(&self) -> Vec<String> {
      self
         .inner
         .peers
         .load()
         .values()
         .map(|peer| peer.id.clone())
         .collect()
   }

   pub fn health(&self, peer_id: &str) -> Option<PeerHealthSnapshot> {
      self
         .inner
         .peers
         .load()
         .get(&stable_id(peer_id))
         .map(|peer| peer.health.snapshot())
   }

   /// `health`, after counting `peer_id` as lost if it fell silent.
   fn checked_health(&self, peer_id: &str, timeout: Duration) -> Option<PeerHealthSnapshot> {
      let peers = self.inner.peers.load();
      let health = &peers.get(&stable_id(peer_id))?.health;
      health.note_silence(timeout);
      Some(health.snapshot())
   }

   /// Until when this node may accept writes as a primary, on the `mono_ms`
   /// clock. Past `now`: it cannot have been replaced without knowing.
   pub(crate) fn write_lease(&self, now: u64) -> u64 {
      let inner = &self.inner;
      let lasts = lease::answer_lasts(inner.suspect_timeout);
      let free = now + lasts;
      let topology = inner.state.topology_arc();
      // The caller may have looked just before this node was replaced.
      let leads = |node: &NodeInfo| {
         node.id == inner.local_id && node.role == crate::cluster::NodeRole::Primary
      };
      if !topology.nodes.iter().any(leads) {
         return 0;
      }
      let votes = inner.state.votes_needed();
      // With fewer votes than a majority, both sides of a cut can go on, and
      // whoever set that prefers it to stopping.
      if votes < inner.state.majority() {
         return free;
      }
      let settled = lease::report_lasts(inner.heartbeat_interval, inner.suspect_timeout);
      let settled = settled.as_millis() as u64;
      let took_over_at = inner.state.took_over_at();
      let peers = inner.peers.load();
      let others: Vec<lease::Contact> = topology
         .nodes
         .iter()
         .filter(|node| node.id != inner.local_id)
         .map(|node| {
            let seen = peers
               .get(&stable_id(&node.id))
               .and_then(|peer| peer.health.in_touch());
            lease::Contact {
               until: seen.map_or(0, |(last, _)| last + lasts),
               shaky: seen.is_none_or(|(_, steady_since)| {
                  // A takeover begins an epoch, and reports of earlier ones are void.
                  steady_since > took_over_at && now < steady_since + settled
               }),
               follows_us: follows(node, &inner.local_id),
            }
         })
         .collect();
      lease::lease_until(&others, votes, free)
   }

   pub fn record_failure_report(&self, payload: &[u8]) -> bool {
      decode_failure_report(payload).is_some_and(|report| self.inner.state.record_failure(report))
   }

   pub fn suspect_peers(&self, timeout: Duration) -> Vec<String> {
      self
         .inner
         .peers
         .load()
         .values()
         .filter(|peer| peer.health.is_suspect(timeout))
         .map(|peer| peer.id.clone())
         .collect()
   }

   pub fn transport_counters(&self) -> (u64, u64) {
      (
         self.inner.queue_full_count.load(Ordering::Relaxed),
         self.inner.reconnect_count.load(Ordering::Relaxed),
      )
   }

   pub fn replication_lag_totals(&self) -> (u64, u64) {
      self
         .inner
         .peers
         .load()
         .values()
         .fold((0, 0), |(total, max), peer| {
            let lag = peer.replication_lag.load(Ordering::Relaxed);
            (total.saturating_add(lag), max.max(lag))
         })
   }

   fn peer(&self, id: &str) -> Option<PeerHandle> {
      self.inner.peers.load().get(&stable_id(id)).cloned()
   }

   /// The connection to `peer`, unless the peer was forgotten and added again.
   fn connection(&self, peer: &PeerHandle) -> Option<u64> {
      let peers = self.inner.peers.load();
      let current = peers.get(&stable_id(&peer.id))?;
      Arc::ptr_eq(&current.replication, &peer.replication)
         .then(|| current.health.connection())
         .flatten()
   }

   /// `f` of every replica of this node.
   fn of_replicas<T>(&self, f: impl Fn(&PeerHandle) -> T) -> Vec<T> {
      let inner = &self.inner;
      let topology = inner.state.topology_arc();
      let peers = inner.peers.load();
      let followers = topology
         .nodes
         .iter()
         .filter(|node| follows(node, &inner.local_id));
      followers
         .filter_map(|node| peers.get(&stable_id(&node.id)).map(&f))
         .collect()
   }

   /// How many replicas have confirmed everything up to `offset`. A log without
   /// records says nothing about what this node holds, so 0 does not count.
   pub(crate) fn replicas_with(&self, offset: u64) -> usize {
      let offsets = self.of_replicas(PeerHandle::confirmed_offset);
      offsets.iter().filter(|&&has| has >= offset.max(1)).count()
   }

   /// The last record that a replica has confirmed.
   pub(crate) fn most_replicated(&self) -> u64 {
      let offsets = self.of_replicas(PeerHandle::confirmed_offset);
      offsets.into_iter().max().unwrap_or(0)
   }

   /// The last time at which `count` replicas had everything; 0 for never.
   pub(crate) fn replicated_at(&self, count: usize) -> u64 {
      let mut times = self.of_replicas(PeerHandle::complete_at);
      times.sort_unstable_by(|a, b| b.cmp(a));
      count
         .checked_sub(1)
         .and_then(|last| times.get(last).copied())
         .unwrap_or(0)
   }

   /// Whether enough nodes are there to vote this one out, and a replica that
   /// had everything lately, which alone may take over.
   pub(crate) fn would_be_replaced(&self) -> bool {
      let inner = &self.inner;
      let healthy =
         |peer: &&PeerHandle| peer.health.snapshot().state == crate::cluster::PeerState::Healthy;
      let voters = inner.peers.load().values().filter(healthy).count();
      let lately = inner.suspect_timeout.as_millis() as u64;
      voters >= inner.state.votes_needed() && lease::mono_ms() < self.replicated_at(1) + lately
   }

   /// Has the replicas fed now, for a client that waits for them.
   pub(crate) fn hurry_replicas(&self) {
      self.of_replicas(|peer| {
         if let Some(stream) = peer.replication.stream.lock().as_ref() {
            stream.unpark();
         }
      });
   }

   fn set_replication_lag(&self, peer_id: &str, lag: u64) {
      if let Some(peer) = self.inner.peers.load().get(&stable_id(peer_id)) {
         peer.replication_lag.store(lag, Ordering::Relaxed);
      }
   }

   /// Hands `records` to the node importing their slots; `Ok` once it has them.
   pub(crate) fn send_keys(
      &self,
      local_id: &str,
      target_id: &str,
      records: &[crate::cluster::MutationRecord],
      timeout: Duration,
   ) -> Result<(), PeerRequestError> {
      let payload =
         crate::cluster::encode_mutation_batch(records).map_err(|_| PeerRequestError::Codec)?;
      self
         .request(
            target_id,
            Frame {
               message_type: MessageType::MigrateChunk,
               flags: 0,
               request_id: 0,
               source_id: stable_id(local_id),
               target_id: stable_id(target_id),
               epoch: self.inner.state.epoch(),
               payload,
            },
            timeout,
         )
         .map(|_| ())
   }

   /// Sends `topology` to every peer, without waiting for any.
   pub fn send_topology(&self, topology: &crate::cluster::Topology) {
      let Ok(payload) = super::encode_topology(topology) else {
         return;
      };
      for peer_id in self.peer_ids() {
         let _ = self.try_send(
            &peer_id,
            Frame {
               message_type: MessageType::Topology,
               flags: 0,
               request_id: 0,
               source_id: stable_id(&self.inner.local_id),
               target_id: stable_id(&peer_id),
               epoch: topology.epoch,
               payload: payload.clone(),
            },
         );
      }
   }
}

pub fn start_peer_manager(config: &ClusterConfig, state: ClusterState) -> PeerManager {
   start_peer_manager_with_connect_timeout(config, state, CONNECT_TIMEOUT)
}

pub(crate) fn start_peer_manager_with_connect_timeout(
   config: &ClusterConfig,
   state: ClusterState,
   connect_timeout: Duration,
) -> PeerManager {
   let inner = Arc::new(PeerManagerInner {
      peers: ArcSwap::from_pointee(HashMap::new()),
      next_request_id: AtomicU64::new(1),
      workers: Mutex::new(HashMap::new()),
      sync_lock: Mutex::new(()),
      local_id: config.local_id.clone(),
      nodes_config_file: config.nodes_config_file.clone(),
      peer_queue_capacity: config.peer_queue_capacity,
      heartbeat_interval: config.heartbeat_interval,
      suspect_timeout: config.suspect_timeout,
      min_replicas_max_lag: (config.min_replicas != 0).then_some(config.min_replicas_max_lag),
      connect_timeout,
      auth_token: config.auth_token.clone(),
      state,
      queue_full_count: AtomicU64::new(0),
      reconnect_count: Arc::new(AtomicU64::new(0)),
      live_workers: Arc::new(AtomicUsize::new(0)),
   });
   let mut peers = HashMap::new();
   let mut workers = HashMap::new();
   let (_, pending_meets) = inner.state.topology_and_pending_deadlines();
   for node in config
      .topology
      .nodes
      .iter()
      .filter(|node| node.id != config.local_id)
   {
      let initial_meet = pending_meets.get(&node.id).copied();
      if let Some((handle, slot)) = inner.spawn_worker(node, initial_meet) {
         let key = stable_id(&node.id);
         peers.insert(key, handle);
         workers.insert(key, slot);
      }
   }
   inner.peers.store(Arc::new(peers));
   *inner.workers.lock() = workers;
   PeerManager { inner }
}

/// Keeps replication in step with the live topology: this node feeds exactly the
/// replicas that follow it now, and gives up its own data before it follows.
pub fn start_replication(
   local_id: String,
   timeout: Duration,
   manager: Arc<PeerManager>,
   store: Arc<crate::storage::store::Store>,
) {
   let _ = thread::Builder::new()
      .name("fyrodb-replication".into())
      .stack_size(256 * 1024)
      .spawn(move || {
         let mut streams = HashMap::<String, thread::JoinHandle<()>>::new();
         let mut leading = None;
         let mut seen = 0;
         loop {
            // Blocked clients whose slots moved have to be told.
            let version = store.cluster_state_ref().topology_version();
            if std::mem::replace(&mut seen, version) != version {
               store.blocking.wake_all();
            }
            streams.retain(|_, stream| !stream.is_finished());
            let topology = store.cluster_topology_arc();
            let primary = topology
               .nodes
               .iter()
               .find(|node| node.id == local_id)
               .is_none_or(|node| node.role == crate::cluster::NodeRole::Primary);
            // The streams of the role before end by themselves.
            if leading != Some(primary) && streams.is_empty() {
               if primary {
                  store.start_leading();
               } else if let Err(error) = store.start_following() {
                  eprintln!(
                     "[cluster] not following the primary yet, cannot save this node's own data: {error}"
                  );
                  thread::sleep(Duration::from_secs(5));
                  continue;
               }
               leading = Some(primary);
            }
            if primary && leading == Some(true) {
               for replica in topology.nodes.iter().filter(|node| follows(node, &local_id)) {
                  if streams.contains_key(&replica.id) {
                     continue;
                  }
                  let stream = start_replication_stream(
                     replica.id.clone(),
                     local_id.clone(),
                     timeout,
                     Arc::clone(&manager),
                     Arc::clone(&store),
                     store.replication_log(),
                  );
                  if let Ok(stream) = stream {
                     streams.insert(replica.id.clone(), stream);
                  }
               }
            }
            thread::sleep(Duration::from_millis(100));
         }
      });
}

fn follows(node: &NodeInfo, primary_id: &str) -> bool {
   node.role == crate::cluster::NodeRole::Replica && node.replica_of.as_deref() == Some(primary_id)
}

/// One bounded ACK-driven stream to a replica, until it follows another node;
/// one mutation outside the retained log, so memory is independent of lag.
fn start_replication_stream(
   replica_id: String,
   local_id: String,
   timeout: Duration,
   manager: Arc<PeerManager>,
   store: Arc<crate::storage::store::Store>,
   log: ReplicationCoordinator,
) -> std::io::Result<thread::JoinHandle<()>> {
   thread::Builder::new()
            .name(format!("fyrodb-repl-{replica_id}"))
            .stack_size(64 * 1024)
            .spawn(move || {
                // Without a journal nothing outlives this stream, so no replica
                // may take a later log for this one.
                let identity = log.identity().unwrap_or_else(|| store.replication_identity());
                // A window of in-flight entries keeps the socket busy instead
                // of paying a full request/reply round trip per mutation.
                let mut next_to_send = 0u64;
                let mut next_to_ack = 0u64;
                let mut pending: VecDeque<(u64, u64)> = VecDeque::new();
                // An end of the log, and a time by which all before it was written.
                let mut mark: Option<(u64, u64)> = None;
                // The connection that the replica was last asked on.
                let mut connection = None;
                // Whether this replica accepts batched entries; learned from
                // its reply to every ReplicationBegin.
                let mut replica_batches = false;
                let mut last_reply = Instant::now();
                let mut topology_version = 0;
                // The offset at which the replica had everything, if it did.
                let mut up_to_date_at = None;
                let mut told_up_to_date = false;
                let mut peer: Option<PeerHandle> = None;
                // The offset that a replica does not get past, although it answers.
                let mut stuck = Stuck::default();
                let mut snapshot_pause = SNAPSHOT_PAUSE;
                loop {
                    if let Some((version, topology, _)) =
                        store.cluster_state_ref().topology_if_newer(topology_version)
                    {
                        topology_version = version;
                        let still_fed = topology.nodes.iter().any(|node| {
                            node.id == replica_id && follows(node, &local_id)
                        }) && topology.nodes.iter().any(|node| {
                            node.id == local_id && node.role == crate::cluster::NodeRole::Primary
                        });
                        if !still_fed {
                            for (request_id, ..) in pending.drain(..) {
                                manager.cancel_request(&replica_id, request_id);
                            }
                            manager.set_replication_lag(&replica_id, 0);
                            if let Some(peer) = manager.peer(&replica_id) {
                                peer.starts_over();
                            }
                            return;
                        }
                    }
                    // Frames carry the live epoch; a startup epoch made peers
                    // drop every frame after the first topology change.
                    let epoch = store.cluster_state_ref().epoch();
                    let now_on = peer.as_ref().and_then(|peer| manager.connection(peer));
                    if next_to_send != 0 && now_on != connection {
                        // It may have restarted: ask it where it is.
                        for (request_id, ..) in pending.drain(..) {
                            manager.cancel_request(&replica_id, request_id);
                        }
                        next_to_send = 0;
                    }
                    if next_to_send == 0 {
                        peer = manager.peer(&replica_id);
                        if let Some(peer) = &peer {
                            *peer.replication.stream.lock() = Some(thread::current());
                            peer.is_behind();
                        }
                        connection = peer.as_ref().and_then(|peer| manager.connection(peer));
                        mark = None;
                    }
                    if next_to_send == 0 {
                        pending.clear();
                        let mut begin = Vec::with_capacity(33);
                        begin.push(1);
                        begin.extend_from_slice(&epoch.to_be_bytes());
                        let up_to_date_at = up_to_date_at.take();
                        told_up_to_date = up_to_date_at.is_some();
                        let flags = crate::cluster::FLAG_TELLS_UP_TO_DATE
                            | if up_to_date_at.is_some() { crate::cluster::FLAG_UP_TO_DATE } else { 0 };
                        begin.extend_from_slice(&up_to_date_at.unwrap_or(0u64).to_be_bytes());
                        begin.extend_from_slice(&identity);
                        let Ok(reply) = manager.request(&replica_id, Frame { message_type: MessageType::ReplicationBegin, flags, request_id: 0, source_id: stable_id(&local_id), target_id: stable_id(&replica_id), epoch, payload: begin }, timeout) else {
                            // Not reachable: no use in preparing a snapshot for it.
                            thread::sleep(Duration::from_millis(100));
                            continue;
                        };
                        last_reply = Instant::now();
                        if reply.flags & crate::cluster::FLAG_REPLICA_NOT_READY != 0 {
                            thread::sleep(Duration::from_millis(100));
                            continue;
                        }
                        replica_batches = reply.flags & crate::cluster::FLAG_REPLICATION_BATCHES != 0;
                        let started_over;
                        let applied = (reply.payload.len() == 24 && reply.payload[..16] == identity)
                            .then(|| u64::from_be_bytes(reply.payload[16..24].try_into().unwrap()));
                        if let Some(offset) = applied.filter(|&offset| can_resume(&log, offset) && !stuck.for_good(offset)) {
                            next_to_send = offset.saturating_add(1);
                            next_to_ack = next_to_send;
                            confirmed(&store, peer.as_ref(), connection, offset);
                        } else if let Some(snapshot_offset) = {
                            if let Some(offset) = applied.filter(|&offset| stuck.for_good(offset)) {
                                log_async(format!("[cluster] replica {replica_id} cannot apply record {}; it gets a snapshot", offset + 1));
                            }
                            started_over = lease::mono_ms();
                            if let Some(peer) = &peer {
                                peer.starts_over();
                            }
                            send_snapshot(&manager, &replica_id, &local_id, epoch, timeout, &store, &log)
                        } {
                            if let Some(peer) = &peer {
                                peer.had_everything(started_over);
                            }
                            next_to_send = snapshot_offset.saturating_add(1);
                            next_to_ack = next_to_send;
                            confirmed(&store, peer.as_ref(), connection, snapshot_offset);
                            stuck = Stuck::default();
                            snapshot_pause = SNAPSHOT_PAUSE;
                        } else {
                            // Each try costs both sides a full copy. A broken
                            // connection says nothing against the next one.
                            if peer.as_ref().and_then(|peer| manager.connection(peer)) != connection {
                                snapshot_pause = SNAPSHOT_PAUSE;
                            }
                            thread::sleep(snapshot_pause);
                            snapshot_pause = (snapshot_pause * 2).min(MOST_SNAPSHOT_PAUSE);
                        }
                        continue;
                    }

                    let mut fell_behind = false;
                    while pending.len() < REPLICATION_WINDOW {
                        // Ship the log up to a batch bound: lone writes leave immediately, bursts leave as one frame with one ack.
                        let max_records = if replica_batches { REPLICATION_BATCH_RECORDS } else { 1 };
                        let taken_at = lease::mono_ms();
                        let end = log.next_offset();
                        let (mut batch, behind) =
                            take_replication_batch(&log, next_to_send, max_records, REPLICATION_BATCH_BYTES);
                        fell_behind = behind;
                        let Some(last) = batch.last().map(|record| record.offset) else {
                            break;
                        };
                        // A single record (older replica or too large to batch) uses the single-entry frame all replicas understand.
                        let message = if batch.len() == 1 {
                            ReplicationMessage::Entry(batch.pop().expect("one record"))
                        } else {
                            ReplicationMessage::Entries(batch)
                        };
                        let Ok(payload) = encode_replication_message(&message) else {
                            break;
                        };
                        match manager.send_request(
                            &replica_id,
                            Frame {
                                message_type: MessageType::ReplicationEntry,
                                flags: if last + 1 >= end { crate::cluster::FLAG_UP_TO_DATE } else { 0 },
                                request_id: 0,
                                source_id: stable_id(&local_id),
                                target_id: stable_id(&replica_id),
                                epoch,
                                payload,
                            },
                        ) {
                            Ok(request_id) => {
                                mark.get_or_insert((end, taken_at));
                                if let Some(peer) = &peer {
                                    peer.is_behind();
                                }
                                pending.push_back((request_id, last));
                                next_to_send = last.saturating_add(1);
                            }
                            Err(PeerRequestError::QueueFull) => break,
                            Err(_) => break,
                        }
                    }

                    if fell_behind {
                        for (request_id, ..) in pending.drain(..) {
                            manager.cancel_request(&replica_id, request_id);
                        }
                        eprintln!(
                            "[cluster] replica {replica_id} requires snapshot catch-up (requested {}, retained from {})",
                            next_to_send,
                            log.first_retained_offset()
                        );
                        let started_over = lease::mono_ms();
                        if let Some(peer) = &peer {
                            peer.starts_over();
                        }
                        mark = None;
                        if let Some(snapshot_offset) = send_snapshot(
                            &manager,
                            &replica_id,
                            &local_id,
                            epoch,
                            timeout,
                            &store,
                            &log,
                        ) {
                            if let Some(peer) = &peer {
                                peer.had_everything(started_over);
                            }
                            next_to_send = snapshot_offset.saturating_add(1);
                            next_to_ack = next_to_send;
                            confirmed(&store, peer.as_ref(), connection, snapshot_offset);
                        }
                        thread::sleep(Duration::from_millis(100));
                        continue;
                    }

                    let Some(&(request_id, record_offset)) = pending.front() else {
                        let caught_up = next_to_ack == log.next_offset();
                        if let Some(peer) = &peer {
                            peer.replication.complete.store(caught_up, Ordering::Release);
                        }
                        if last_reply.elapsed() >= IDLE_REPLICA_CHECK || (caught_up && !told_up_to_date) {
                            // It may have restarted with less data since.
                            up_to_date_at = caught_up.then(|| next_to_ack.saturating_sub(1));
                            next_to_send = 0;
                            continue;
                        }
                        thread::park_timeout(Duration::from_millis(10));
                        continue;
                    };
                    match manager.wait_request(&replica_id, request_id, timeout) {
                        Ok(response) => {
                            last_reply = Instant::now();
                            pending.pop_front();
                            if let Ok(ReplicationMessage::Ack { applied_offset }) =
                                decode_replication_message(&response.payload)
                                && applied_offset >= record_offset
                            {
                                manager.set_replication_lag(
                                    &replica_id,
                                    log.next_offset()
                                        .saturating_sub(applied_offset.saturating_add(1)),
                                );
                                next_to_ack = applied_offset.saturating_add(1);
                                if let Some((_, at)) = mark.take_if(|(end, _)| next_to_ack >= *end)
                                    && let Some(peer) = &peer
                                {
                                    peer.had_everything(at);
                                }
                                confirmed(&store, peer.as_ref(), connection, applied_offset);
                            } else {
                                // Replica acked where it is: resend from there, but back off if it made no progress since the last ack.
                                for (request_id, ..) in pending.drain(..) {
                                    manager.cancel_request(&replica_id, request_id);
                                }
                                if let Ok(ReplicationMessage::Ack { applied_offset }) =
                                    decode_replication_message(&response.payload)
                                {
                                    if let Some(pause) = short_ack_backoff(next_to_ack, applied_offset) {
                                        stuck.again(applied_offset);
                                        thread::sleep(pause);
                                    }
                                    let went_back = applied_offset.saturating_add(1) < next_to_ack;
                                    confirmed(&store, peer.as_ref(), connection, applied_offset);
                                    next_to_ack = applied_offset.saturating_add(1);
                                    // It restarted with less data: 0 begins the stream anew.
                                    next_to_send = if went_back || stuck.for_good(applied_offset) { 0 } else { next_to_ack };
                                } else {
                                    next_to_send = 0;
                                }
                            }
                        }
                        Err(_) => {
                            // The replica may have restarted: ask it where it is.
                            for (request_id, ..) in pending.drain(..) {
                                manager.cancel_request(&replica_id, request_id);
                            }
                            if peer.as_ref().and_then(|peer| manager.connection(peer)) == connection {
                                // It does not answer to a lone record that it rejects.
                                stuck.again(next_to_ack.saturating_sub(1));
                            }
                            next_to_send = 0;
                            thread::sleep(Duration::from_millis(100));
                        }
                    }
                }
            })
}

/// Notes that a replica has everything up to `offset`, for `WAIT`.
fn confirmed(
   store: &crate::storage::store::Store,
   replica: Option<&PeerHandle>,
   connection: Option<u64>,
   offset: u64,
) {
   if let (Some(replica), Some(connection)) = (replica, connection) {
      let state = &replica.replication;
      // Read the other way round: the connection never goes with an older offset.
      state.offset.store(offset, Ordering::Release);
      state.connection.store(connection, Ordering::Release);
      store.blocking.signal(crate::handler::conn::park::WAIT_KEY);
   }
}

/// Returns consecutive records starting at `from` within `max_records` and
/// `max_bytes`; flags snapshot if evicted or oversized for a frame.
pub(crate) fn take_replication_batch(
   log: &ReplicationCoordinator,
   from: u64,
   max_records: usize,
   max_bytes: usize,
) -> (Vec<Arc<crate::cluster::MutationRecord>>, bool) {
   // Entries payload: tag (1) + count (4), then a length prefix per record.
   let mut payload = 5usize;
   let mut batch = Vec::new();
   while batch.len() < max_records {
      match log.record_at(from.saturating_add(batch.len() as u64)) {
         Ok(Some(record)) => {
            if crate::cluster::replication::is_oversized(&record) {
               let behind = batch.is_empty();
               return (batch, behind);
            }
            let size = 4 + crate::cluster::mutation_wire_len(&record);
            if !batch.is_empty() && payload + size > max_bytes {
               break;
            }
            payload += size;
            batch.push(record);
         }
         Ok(None) => break,
         // Evicted from the log: only a snapshot can bridge the gap, once
         // whatever was gathered is out.
         Err(_) => {
            let behind = batch.is_empty();
            return (batch, behind);
         }
      }
   }
   (batch, false)
}

/// Resends immediately (`None`) when replica advanced (lost frame/gap); backs
/// off when stuck on the same offset (persistently failing record).
pub(crate) fn short_ack_backoff(next_to_ack: u64, applied_offset: u64) -> Option<Duration> {
   (applied_offset.saturating_add(1) <= next_to_ack).then_some(Duration::from_millis(100))
}

/// Pause after a failed snapshot, doubled each time.
const SNAPSHOT_PAUSE: Duration = Duration::from_millis(100);
const MOST_SNAPSHOT_PAUSE: Duration = Duration::from_secs(10);

/// Counts how often in a row a replica stayed at one offset.
#[derive(Default)]
struct Stuck {
   offset: u64,
   times: u32,
}

impl Stuck {
   fn again(&mut self, offset: u64) {
      if self.offset != offset {
         *self = Self { offset, times: 0 };
      }
      self.times += 1;
   }

   /// Whether sending the next record once more would be in vain. A replica
   /// that is merely slow gets a few tries.
   fn for_good(&self, offset: u64) -> bool {
      self.offset == offset && self.times >= 5
   }
}

/// How often a replica with nothing to receive is asked for its offset.
const IDLE_REPLICA_CHECK: Duration = Duration::from_secs(1);

/// Whether the log alone brings a replica at `applied` up to date. Not from 0, as the log
/// does not tell what came before it, nor from ahead of it: that was another log.
fn can_resume(log: &ReplicationCoordinator, applied: u64) -> bool {
   applied != 0 && applied < log.next_offset() && log.record_at(applied + 1).is_ok()
}

fn send_snapshot(
   manager: &PeerManager,
   replica_id: &str,
   local_id: &str,
   epoch: u64,
   timeout: Duration,
   store: &crate::storage::store::Store,
   log: &ReplicationCoordinator,
) -> Option<u64> {
   store.record_snapshot_attempt();
   if log.next_offset() == 1 {
      // Offset 0 is a replica without data, so a snapshot needs a later one.
      log.skip_offset();
   }
   let path = store.snapshot_transfer_path("to", replica_id);
   let boundary = store.command_guard(usize::MAX);
   // Read first: replaying an entry that is also in the snapshot is harmless, skipping one
   // loses it. A record follows its write, so all up to this one are in the snapshot.
   let snapshot_offset = log.next_offset().saturating_sub(1);
   if crate::storage::rdb::save_copy(store, path.to_str().unwrap_or(""), boundary).is_err() {
      return None;
   }
   let Ok(mut file) = std::fs::File::open(&path) else {
      return None;
   };
   let Ok(file_len) = file.metadata().map(|meta| meta.len()) else {
      return None;
   };
   let mut chunk = vec![0u8; SNAPSHOT_CHUNK];
   let mut pending: VecDeque<u64> = VecDeque::new();
   let mut first = true;
   let mut sent = 0u64;
   let mut ended = false;
   // Keep several chunks in flight; a 1 MB bootstrap used to pay one round
   // trip per chunk.
   let mut stream = || -> Option<()> {
      loop {
         while !ended && pending.len() < SNAPSHOT_WINDOW {
            let read = std::io::Read::read(&mut file, &mut chunk).ok()?;
            if read == 0 {
               break;
            }
            sent = sent.saturating_add(read as u64);
            let end = sent == file_len;
            let payload =
               crate::cluster::encode_snapshot(epoch, snapshot_offset, &chunk[..read]).ok()?;
            let request_id = manager
               .send_request(
                  replica_id,
                  Frame {
                     message_type: MessageType::ReplicationSnapshot,
                     flags: (if first { SNAPSHOT_START } else { 0 })
                        | (if end { SNAPSHOT_END } else { 0 }),
                     request_id: 0,
                     source_id: stable_id(local_id),
                     target_id: stable_id(replica_id),
                     epoch,
                     payload,
                  },
               )
               .ok()?;
            pending.push_back(request_id);
            first = false;
            if end {
               ended = true;
            }
         }
         let Some(request_id) = pending.pop_front() else {
            break;
         };
         let response = manager.wait_request(replica_id, request_id, timeout).ok()?;
         let ReplicationMessage::Ack { applied_offset } =
            decode_replication_message(&response.payload).ok()?
         else {
            return None;
         };
         if ended && pending.is_empty() && applied_offset != snapshot_offset {
            return None;
         }
      }
      ended.then_some(())
   };
   if stream().is_none() {
      // Un-waited requests would otherwise sit in the registry until the peer
      // times them out, starving later snapshot and replication requests.
      for request_id in pending.drain(..) {
         manager.cancel_request(replica_id, request_id);
      }
      let _ = std::fs::remove_file(&path);
      return None;
   }
   let _ = std::fs::remove_file(path);
   Some(snapshot_offset)
}

pub fn start_health_monitor(
   config: ClusterConfig,
   manager: Arc<PeerManager>,
   store: Arc<crate::storage::store::Store>,
   state: ClusterState,
) {
   let _ = thread::Builder::new()
      .name("fyrodb-cluster-health".into())
      .stack_size(64 * 1024)
      .spawn(move || {
         let mut reported = HashMap::<String, Instant>::new();
         let mut synced_version = state.topology_version();
         loop {
            if state.expire_pending_meets() {
               store.persist_cluster_topology();
               manager.sync_peers();
            }
            let current_version = state.topology_version();
            if current_version != synced_version {
               manager.sync_peers();
               synced_version = current_version;
            }
            let total = manager.peer_count();
            let mut healthy = 0usize;
            let mut suspect = 0usize;
            // Use the live topology epoch, not startup config, or promote_replica never fires after a topology change.
            let topology = state.topology_arc();
            let epoch = topology.epoch;
            for node in topology
               .nodes
               .iter()
               .filter(|node| node.id != config.local_id)
            {
               let Some(health) = manager.checked_health(&node.id, config.suspect_timeout) else {
                  continue;
               };
               if health.unavailable_for(Instant::now(), config.suspect_timeout) {
                  suspect += 1;
                  let due = reported
                     .get(&node.id)
                     .is_none_or(|last| last.elapsed() >= config.suspect_timeout);
                  if due {
                     let report = crate::cluster::FailureReport {
                        target_id: node.id.clone(),
                        reporter_id: config.local_id.clone(),
                        epoch,
                     };
                     // Count own observation first, or quorum can never be reached.
                     state.record_failure(report.clone());
                     let payload =
                        crate::cluster::encode_failure_report(&report).unwrap_or_default();
                     // Voters need the reports; the failed target cannot help form quorum.
                     for voter_id in manager
                        .peer_ids()
                        .into_iter()
                        .filter(|voter_id| voter_id != &node.id)
                     {
                        let _ = manager.try_send(
                           &voter_id,
                           Frame {
                              message_type: MessageType::FailureReport,
                              flags: 0,
                              request_id: 0,
                              source_id: stable_id(&config.local_id),
                              target_id: stable_id(&voter_id),
                              epoch,
                              payload: payload.clone(),
                           },
                        );
                     }
                     reported.insert(node.id.clone(), Instant::now());
                  }
                  // Tried again every time: a replica may be fit only later.
                  if let Some(topology) = state.take_over(&config.local_id, &node.id, epoch, |id| {
                     store.can_be_promoted(id)
                  }) {
                     store.persist_cluster_topology();
                     manager.send_topology(&topology);
                  }
               } else {
                  if health.state == super::health::PeerState::Healthy {
                     healthy += 1;
                  }
                  reported.remove(&node.id);
               }
            }
            store.update_cluster_health(total, healthy, suspect);
            let (queue_full, reconnects) = manager.transport_counters();
            store.update_cluster_transport_metrics(queue_full, reconnects);
            let (lag_total, lag_max) = manager.replication_lag_totals();
            store.update_cluster_replication_lag(lag_total, lag_max);
            thread::sleep(config.heartbeat_interval);
         }
      });
}

struct WorkerLiveGuard(Arc<AtomicUsize>);

impl Drop for WorkerLiveGuard {
   fn drop(&mut self) {
      self.0.fetch_sub(1, Ordering::AcqRel);
   }
}

/// Local-node identity, live cluster state (for frame epochs and topology
/// pushes), heartbeat interval, and auth credentials for the outbound worker.
struct PeerWorkerContext<'a> {
   local_id: &'a str,
   nodes_config_file: &'a str,
   state: ClusterState,
   heartbeat_interval: Duration,
   suspect_timeout: Duration,
   connect_timeout: Duration,
   auth_token: Option<&'a str>,
}

fn sleep_until_shutdown(shutdown: &AtomicBool, duration: Duration) -> bool {
   let mut remaining = duration;
   let step = Duration::from_millis(25);
   while !remaining.is_zero() {
      if shutdown.load(Ordering::Acquire) {
         return true;
      }
      let nap = remaining.min(step);
      thread::sleep(nap);
      remaining = remaining.saturating_sub(nap);
   }
   shutdown.load(Ordering::Acquire)
}

fn persist_nodes_conf(ctx: &PeerWorkerContext<'_>) {
   let _ = ctx
      .state
      .persist_nodes_conf(ctx.nodes_config_file, ctx.local_id);
}

fn remaining_pin_time(active_meet: Option<(u64, Option<Instant>)>) -> Option<Duration> {
   active_meet.and_then(|(_, pin)| pin.map(|d| d.saturating_duration_since(Instant::now())))
}

fn expire_meet_pin_if_due(
   active_meet: &mut Option<(u64, Option<Instant>)>,
   ctx: &PeerWorkerContext<'_>,
) {
   let Some((_, pin_deadline)) = active_meet.as_mut() else {
      return;
   };
   let Some(deadline) = *pin_deadline else {
      return;
   };
   if Instant::now() < deadline {
      return;
   }
   *pin_deadline = None;
   if ctx.state.expire_pending_meets() {
      persist_nodes_conf(ctx);
   }
}

fn sleep_meet_backoff(
   shutdown: &AtomicBool,
   backoff: Duration,
   active_meet: &mut Option<(u64, Option<Instant>)>,
   ctx: &PeerWorkerContext<'_>,
) -> bool {
   let wait = match remaining_pin_time(*active_meet) {
      Some(remaining) => backoff.min(remaining),
      None => backoff,
   };
   let stopped = sleep_until_shutdown(shutdown, wait);
   expire_meet_pin_if_due(active_meet, ctx);
   stopped
}

#[allow(clippy::too_many_arguments)]
fn run_peer_worker(
   receiver: mpsc::Receiver<Frame>,
   requests: RequestRegistry,
   health: PeerHealth,
   ctx: &PeerWorkerContext<'_>,
   node: &NodeInfo,
   initial_meet: Option<(u64, Option<Instant>)>,
   reconnect_count: Arc<AtomicU64>,
   shutdown: Arc<AtomicBool>,
   inner: Weak<PeerManagerInner>,
) {
   let mut peer: Option<PeerConnection> = None;
   let mut backoff = MIN_BACKOFF;
   // Apart from the ids of requests, which others number from 1.
   let mut request_id = 1u64 << 63;
   let mut connected_once = false;
   let mut batch: Vec<Frame> = Vec::with_capacity(64);
   let mut scratch: Vec<[u8; 48]> = Vec::new();
   let mut pushed_version = 0u64;
   let mut target_id = node.id.clone();
   let mut active_meet = initial_meet;
   let mut next_ping = Instant::now();

   loop {
      if shutdown.load(Ordering::Acquire) {
         break;
      }
      expire_meet_pin_if_due(&mut active_meet, ctx);
      batch.clear();
      let wait_timeout = match remaining_pin_time(active_meet) {
         Some(remaining) => ctx.heartbeat_interval.min(remaining),
         None => ctx.heartbeat_interval,
      };
      let until_ping = next_ping.saturating_duration_since(Instant::now());
      match receiver.recv_timeout(wait_timeout.min(until_ping)) {
         Ok(frame) => batch.push(frame),
         Err(mpsc::RecvTimeoutError::Timeout) => {
            if shutdown.load(Ordering::Acquire) {
               break;
            }
            expire_meet_pin_if_due(&mut active_meet, ctx);
         }
         Err(mpsc::RecvTimeoutError::Disconnected) => break,
      }
      // Drain everything already queued so a replication burst leaves in
      // one writev instead of one syscall per frame.
      while batch.len() < 256 {
         match receiver.try_recv() {
            Ok(frame) => batch.push(frame),
            Err(_) => break,
         }
      }
      // By the clock, not when idle: a peer that is always sent something
      // would never be asked for a sign of life.
      if batch.is_empty() || Instant::now() >= next_ping {
         health.ping_sent(request_id);
         batch.push(Frame {
            message_type: MessageType::Ping,
            flags: 0,
            request_id,
            source_id: stable_id(ctx.local_id),
            target_id: stable_id(&target_id),
            epoch: ctx.state.epoch(),
            payload: Vec::new(),
         });
         request_id = request_id.wrapping_add(1).max(1 << 63);
         next_ping = Instant::now()
            .checked_add(ctx.heartbeat_interval)
            .unwrap_or_else(|| Instant::now() + Duration::from_secs(365 * 86_400));
      }
      let mut id_replaced = false;
      loop {
         if shutdown.load(Ordering::Acquire) {
            break;
         }
         expire_meet_pin_if_due(&mut active_meet, ctx);
         if peer.is_none() {
            health.connecting();
            let attempt_deadline = Instant::now()
               .checked_add(ctx.connect_timeout)
               .unwrap_or_else(|| Instant::now() + Duration::from_secs(365 * 86_400));
            // Per-attempt resolution: hostnames can change IP on node restart.
            let candidates = resolve_peer_address_cancellable(
               &node.cluster_address,
               &node.id,
               attempt_deadline,
               &shutdown,
            );
            if shutdown.load(Ordering::Acquire) {
               break;
            }
            if candidates.is_empty() {
               expire_meet_pin_if_due(&mut active_meet, ctx);
               health.disconnected(None);
               if sleep_meet_backoff(&shutdown, backoff, &mut active_meet, ctx) {
                  break;
               }
               backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
               continue;
            }
            let accept_any_id = active_meet.is_some();
            let mut hit_self = false;
            // Try every candidate: dual-stack names often yield IPv6 first.
            let attempt = candidates.iter().find_map(|&address| {
               if shutdown.load(Ordering::Acquire) || Instant::now() >= attempt_deadline {
                  return None;
               }
               match connect_and_handshake(
                  address,
                  attempt_deadline,
                  ctx.connect_timeout,
                  &shutdown,
                  ctx.local_id,
                  node,
                  ctx.state.epoch(),
                  ctx.auth_token,
                  accept_any_id,
               ) {
                  Ok(ok) => Some(ok),
                  Err(super::ProtocolError::SelfConnection) => {
                     hit_self = true;
                     None
                  }
                  Err(_) => None,
               }
            });
            match attempt {
               Some((connection, remote_id, peer_topology)) => {
                  if shutdown.load(Ordering::Acquire) {
                     connection.shutdown();
                     break;
                  }
                  if connected_once {
                     reconnect_count.fetch_add(1, Ordering::Relaxed);
                  }
                  connected_once = true;
                  if let Some((expected_gen, _)) = active_meet {
                     let seq_before = ctx.state.persist_seq();
                     let outcome = ctx.state.apply_meet_handshake(
                        ctx.local_id,
                        &node.id,
                        expected_gen,
                        &remote_id,
                        peer_topology,
                     );
                     let state_mutated = ctx.state.persist_seq() != seq_before;
                     match outcome {
                        MeetHandshakeOutcome::Aborted => {
                           connection.shutdown();
                           if state_mutated {
                              persist_nodes_conf(ctx);
                           }
                           if shutdown.load(Ordering::Acquire)
                              || ctx.state.pending_meet_generation(&node.id) != Some(expected_gen)
                           {
                              if let Some(m) = inner.upgrade() {
                                 m.sync_peers();
                              }
                              return;
                           }
                           expire_meet_pin_if_due(&mut active_meet, ctx);
                           health.disconnected(None);
                           if sleep_meet_backoff(&shutdown, backoff, &mut active_meet, ctx) {
                              return;
                           }
                           backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
                           continue;
                        }
                        MeetHandshakeOutcome::Unchanged => {
                           active_meet = None;
                           persist_nodes_conf(ctx);
                           id_replaced = false;
                        }
                        MeetHandshakeOutcome::Applied {
                           id_replaced: replaced,
                        } => {
                           active_meet = None;
                           persist_nodes_conf(ctx);
                           id_replaced = replaced;
                           if replaced {
                              target_id = remote_id.clone();
                              let new_target = stable_id(&target_id);
                              for frame in &mut batch {
                                 frame.target_id = new_target;
                              }
                           }
                        }
                     }
                  }
                  if shutdown.load(Ordering::Acquire) {
                     connection.shutdown();
                     break;
                  }
                  // An unplugged machine never answers and never closes.
                  let _ = connection.set_unanswered_limit(ctx.suspect_timeout * 2);
                  let generation = health.connected();
                  // What was written to the last connection as it broke went
                  // nowhere, and no answer to it will come.
                  batch.extend(receiver.try_iter());
                  requests.fail_sent(&batch);
                  if !id_replaced && let Ok(reader) = connection.try_clone() {
                     let pending = requests.clone();
                     let peer_health = health.clone();
                     let state = ctx.state.clone();
                     let lasts = lease::answer_lasts(ctx.suspect_timeout);
                     thread::Builder::new()
                        .name(format!("fyrodb-cluster-in-{}", node.id))
                        .stack_size(64 * 1024)
                        .spawn(move || {
                           read_replies(reader, pending, peer_health, generation, &state, lasts)
                        })
                        .ok();
                  }
                  peer = Some(connection);
                  // A fresh connection has seen none of our topology yet.
                  pushed_version = 0;
                  backoff = MIN_BACKOFF;
               }
               None => {
                  if shutdown.load(Ordering::Acquire) {
                     break;
                  }
                  if hit_self && let Some((expected_gen, _)) = active_meet {
                     if ctx.state.forget_pending_meet(&node.id, expected_gen) {
                        persist_nodes_conf(ctx);
                     }
                     if let Some(m) = inner.upgrade() {
                        m.sync_peers();
                     }
                     return;
                  }
                  expire_meet_pin_if_due(&mut active_meet, ctx);
                  health.disconnected(None);
                  if sleep_meet_backoff(&shutdown, backoff, &mut active_meet, ctx) {
                     break;
                  }
                  backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
                  continue;
               }
            }
         }
         if shutdown.load(Ordering::Acquire) {
            break;
         }
         if peer.as_mut().is_some_and(|connection| {
            push_topology(connection, ctx, &target_id, &mut pushed_version).is_ok()
               && connection.send_batch(&batch, &mut scratch).is_ok()
         }) {
            break;
         }
         if let Some(connection) = peer.take() {
            connection.shutdown();
         }
         health.disconnected(None);
         if backoff < MAX_BACKOFF && sleep_until_shutdown(&shutdown, backoff) {
            break;
         }
         if backoff < MAX_BACKOFF {
            backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
         }
      }
      if id_replaced {
         if let Some(m) = inner.upgrade() {
            m.sync_peers();
         }
         break;
      }
   }
   if let Some(connection) = peer.take() {
      connection.shutdown();
   }
}

/// Pushes unseen topology on every new connection or version change so
/// partitioned/restarted nodes cannot keep stale primary ownership beliefs.
fn push_topology(
   connection: &mut PeerConnection,
   ctx: &PeerWorkerContext<'_>,
   peer_id: &str,
   pushed_version: &mut u64,
) -> Result<(), super::ProtocolError> {
   let Some((version, topology, _)) = ctx.state.topology_if_newer(*pushed_version) else {
      return Ok(());
   };
   if let Ok(payload) = super::encode_topology(&topology) {
      connection.send(&Frame {
         message_type: MessageType::Topology,
         flags: 0,
         request_id: 0,
         source_id: stable_id(ctx.local_id),
         target_id: stable_id(peer_id),
         epoch: topology.epoch,
         payload,
      })?;
   }
   *pushed_version = version;
   Ok(())
}

fn read_replies(
   mut peer: PeerConnection,
   requests: RequestRegistry,
   health: PeerHealth,
   generation: u64,
   state: &ClusterState,
   answer_lasts: u64,
) {
   while let Ok(frame) = peer.receive() {
      if frame.message_type == MessageType::Pong {
         // A peer that is ahead may know of a new primary in this one's place.
         if frame.epoch <= state.epoch() {
            health.ping_answered(frame.request_id, answer_lasts);
         }
         health.pong(
            generation,
            frame.flags & crate::cluster::FLAG_CANNOT_TAKE_OVER == 0,
         );
      }
      if matches!(
         frame.message_type,
         MessageType::CommandReply | MessageType::Pong | MessageType::ReplicationAck
      ) {
         let _ = requests.complete(frame);
      }
   }
   health.disconnected(Some(generation));
   requests.fail_pending();
}

/// Accepts hostnames, not just ip:port; returns all candidates because
/// resolution order is not connectability order, bounded by `deadline` and `shutdown`.
fn resolve_peer_address_cancellable(
   address: &str,
   node_id: &str,
   deadline: Instant,
   shutdown: &AtomicBool,
) -> Vec<SocketAddr> {
   resolve_with_deadline(address, node_id, deadline, shutdown, |addr| {
      addr.to_socket_addrs().map(|iter| iter.collect())
   })
}

#[cfg(test)]
fn resolve_peer_address(address: &str, node_id: &str) -> Vec<SocketAddr> {
   let never = AtomicBool::new(false);
   resolve_peer_address_cancellable(address, node_id, Instant::now() + CONNECT_TIMEOUT, &never)
}

/// Bounds concurrent OS DNS lookups on disposable threads so hung resolvers
/// cannot stall workers; new lookups fail fast past the cap.
struct DnsPool {
   /// Unique per pool so tests can count only the threads this pool spawned.
   thread_name: String,
   shutdown: Arc<AtomicBool>,
   /// Held by the resolver thread until OS return so caller deadlines or new
   /// pools cannot add threads past the process-wide cap while blocked.
   permits: Arc<AtomicUsize>,
   /// Resolver handles are registered by a separate collector thread, so a
   /// lookup never takes this lock; only `Drop` and the collector touch it.
   threads: Arc<Mutex<Vec<thread::JoinHandle<()>>>>,
   handle_tx: Option<mpsc::Sender<thread::JoinHandle<()>>>,
   collector: Option<thread::JoinHandle<()>>,
}

struct DnsPermit {
   permits: Arc<AtomicUsize>,
}

impl Drop for DnsPermit {
   fn drop(&mut self) {
      self.permits.fetch_add(1, Ordering::Release);
   }
}

/// Process-wide resolver admission counter shared by every `DnsPool`.
fn shared_dns_permits() -> Arc<AtomicUsize> {
   static PERMITS: std::sync::OnceLock<Arc<AtomicUsize>> = std::sync::OnceLock::new();
   Arc::clone(PERMITS.get_or_init(|| Arc::new(AtomicUsize::new(DNS_MAX_CONCURRENT))))
}

#[cfg(test)]
static LOG_SINK_BLOCKED: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static LOG_SINK_ENTERED: AtomicBool = AtomicBool::new(false);

/// Writes resolver diagnostics off the lookup path so a blocked stderr sink
/// can neither stall admission nor violate the pool-drop wall-clock bound.
fn log_async(message: String) {
   static SENDER: std::sync::OnceLock<Option<SyncSender<String>>> = std::sync::OnceLock::new();
   let sender = SENDER.get_or_init(|| {
      let (sender, receiver) = mpsc::sync_channel::<String>(128);
      let spawned = thread::Builder::new()
         .name("fyrodb-log".to_owned())
         .spawn(move || {
            while let Ok(message) = receiver.recv() {
               #[cfg(test)]
               if LOG_SINK_BLOCKED.load(Ordering::Acquire) {
                  LOG_SINK_ENTERED.store(true, Ordering::Release);
                  loop {
                     thread::sleep(Duration::from_secs(3600));
                  }
               }
               eprintln!("{message}");
            }
         });
      spawned.ok().map(|_| sender)
   });
   if let Some(sender) = sender {
      let _ = sender.try_send(message);
   }
}

impl DnsPool {
   fn new() -> Arc<DnsPool> {
      static NEXT_POOL_ID: AtomicU64 = AtomicU64::new(1);
      let id = NEXT_POOL_ID.fetch_add(1, Ordering::Relaxed);
      let threads: Arc<Mutex<Vec<thread::JoinHandle<()>>>> = Arc::new(Mutex::new(Vec::new()));
      let (handle_tx, handle_rx) = mpsc::channel::<thread::JoinHandle<()>>();
      let collector_threads = Arc::clone(&threads);
      // The name must not share the resolver prefix, or tests that count
      // `fyrodb-dn*` threads would count the collector too.
      let collector = thread::Builder::new()
         .name("fyrodb-pool".to_owned())
         .spawn(move || {
            for handle in handle_rx {
               let mut threads = collector_threads.lock();
               threads.retain(|thread| !thread.is_finished());
               threads.push(handle);
            }
         })
         .ok();
      Arc::new(DnsPool {
         // Keep the id inside the 15-byte `/proc/self/task/*/comm` limit.
         thread_name: format!("fyrodb-dn{id:X}"),
         shutdown: Arc::new(AtomicBool::new(false)),
         permits: shared_dns_permits(),
         threads,
         handle_tx: collector.is_some().then_some(handle_tx),
         collector,
      })
   }

   fn global() -> &'static Arc<DnsPool> {
      static POOL: std::sync::OnceLock<Arc<DnsPool>> = std::sync::OnceLock::new();
      POOL.get_or_init(DnsPool::new)
   }

   /// Non-blocking CAS admission; `None` fails fast instead of queueing behind
   /// a hung lookup.
   fn try_acquire(&self) -> Option<DnsPermit> {
      let mut current = self.permits.load(Ordering::Acquire);
      loop {
         if current == 0 {
            return None;
         }
         match self.permits.compare_exchange_weak(
            current,
            current - 1,
            Ordering::AcqRel,
            Ordering::Acquire,
         ) {
            Ok(_) => {
               return Some(DnsPermit {
                  permits: Arc::clone(&self.permits),
               });
            }
            Err(actual) => current = actual,
         }
      }
   }

   fn spawn<F>(
      &self,
      resolver: F,
      reply: SyncSender<std::io::Result<Vec<SocketAddr>>>,
      permit: DnsPermit,
   ) -> bool
   where
      F: FnOnce() -> std::io::Result<Vec<SocketAddr>> + Send + 'static,
   {
      let shutdown = Arc::clone(&self.shutdown);
      let handle = thread::Builder::new()
         .name(self.thread_name.clone())
         .stack_size(64 * 1024)
         .spawn(move || {
            // Hold the admission slot for as long as the resolver actually
            // runs, even after the waiting caller has given up.
            let _permit = permit;
            if shutdown.load(Ordering::Acquire) {
               return;
            }
            let result = resolver();
            let _ = reply.send(result);
         });
      match handle {
         Ok(handle) => {
            // Send handle to collector (avoiding mutex on lookup path); detach
            // if collector is absent/stopped.
            if let Some(sender) = &self.handle_tx {
               let _ = sender.send(handle);
            }
            true
         }
         Err(_) => false,
      }
   }
}

impl Drop for DnsPool {
   fn drop(&mut self) {
      self.shutdown.store(true, Ordering::Release);
      // One bound covers the collector and the resolvers together, so shutdown
      // never waits longer than DNS_SHUTDOWN_GRACE for either.
      let deadline = Instant::now() + DNS_SHUTDOWN_GRACE;
      // Stop the collector first so every handle it received is in the vector
      // before we snapshot it. Dropping the sender ends its receive loop.
      self.handle_tx.take();
      if let Some(collector) = self.collector.take() {
         while !collector.is_finished() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(2));
         }
         if collector.is_finished() {
            let _ = collector.join();
         } else {
            // Dropping the handle detaches the collector. The handles it has
            // not stored yet are detached when it finally drops them.
            log_async(format!(
               "fyrodb: cluster DNS handle collector did not finish within {DNS_SHUTDOWN_GRACE:?}; detaching it"
            ));
         }
      }
      let threads = match self.threads.try_lock_until(deadline) {
         Some(mut guard) => std::mem::take(&mut *guard),
         None => {
            log_async(format!(
               "fyrodb: cluster DNS handle list still locked after {DNS_SHUTDOWN_GRACE:?}; detaching its resolver threads"
            ));
            Vec::new()
         }
      };
      // A blocked OS resolver cannot be cancelled or interrupted, so wait only
      // a short bound for workers to observe shutdown, then detach the rest.
      while Instant::now() < deadline && !threads.iter().all(thread::JoinHandle::is_finished) {
         thread::sleep(Duration::from_millis(2));
      }
      let mut detached = 0usize;
      for handle in threads {
         if handle.is_finished() {
            let _ = handle.join();
         } else {
            // Dropping the handle detaches the thread instead of hanging here.
            detached += 1;
         }
      }
      if detached > 0 {
         log_async(format!(
            "fyrodb: detaching {detached} cluster DNS resolver thread(s) still blocked after {DNS_SHUTDOWN_GRACE:?}; they will exit when the OS resolver returns"
         ));
      }
   }
}

fn resolve_with_deadline<F>(
   address: &str,
   node_id: &str,
   deadline: Instant,
   shutdown: &AtomicBool,
   resolver: F,
) -> Vec<SocketAddr>
where
   F: FnOnce(String) -> std::io::Result<Vec<SocketAddr>> + Send + 'static,
{
   resolve_with_pool(
      DnsPool::global(),
      address,
      node_id,
      deadline,
      shutdown,
      resolver,
   )
}

fn resolve_with_pool<F>(
   pool: &DnsPool,
   address: &str,
   node_id: &str,
   deadline: Instant,
   shutdown: &AtomicBool,
   resolver: F,
) -> Vec<SocketAddr>
where
   F: FnOnce(String) -> std::io::Result<Vec<SocketAddr>> + Send + 'static,
{
   if let Ok(parsed) = address.parse::<SocketAddr>() {
      return vec![parsed];
   }
   if shutdown.load(Ordering::Acquire)
      || pool.shutdown.load(Ordering::Acquire)
      || Instant::now() >= deadline
   {
      return Vec::new();
   }
   let Some(permit) = pool.try_acquire() else {
      log_async(format!(
         "fyrodb: cluster DNS resolver saturated ({DNS_MAX_CONCURRENT} lookups in flight); refusing lookup of {address} for node {node_id}"
      ));
      return Vec::new();
   };
   let (tx, rx) = mpsc::sync_channel(1);
   let addr_owned = address.to_owned();
   if !pool.spawn(move || resolver(addr_owned), tx, permit) {
      log_async(format!(
         "fyrodb: cannot start cluster DNS resolver thread for {address} (node {node_id})"
      ));
      return Vec::new();
   }
   let mut resolved = Vec::new();
   while !shutdown.load(Ordering::Acquire) && !pool.shutdown.load(Ordering::Acquire) {
      let remaining = deadline.saturating_duration_since(Instant::now());
      if remaining.is_zero() {
         break;
      }
      match rx.recv_timeout(remaining.min(Duration::from_millis(10))) {
         Ok(Ok(candidates)) => {
            if candidates.is_empty() {
               log_async(format!(
                  "fyrodb: cluster address {address} for node {node_id} resolved to nothing"
               ));
            }
            resolved = candidates;
            break;
         }
         Ok(Err(error)) => {
            log_async(format!(
               "fyrodb: cannot resolve cluster address {address} for node {node_id}: {error}"
            ));
            break;
         }
         Err(mpsc::RecvTimeoutError::Timeout) => continue,
         Err(mpsc::RecvTimeoutError::Disconnected) => break,
      }
   }
   // Resolver owns the permit until return, keeping the running-thread cap
   // intact after caller deadline.
   resolved
}

/// Tells `replica` that this primary lost writes and does not serve, with a takeover vote
/// if `votes`. Sends no ping, a sign of life. Returns the replica's topology.
pub(crate) fn ask_to_take_over(
   config: &ClusterConfig,
   replica: &NodeInfo,
   votes: bool,
) -> Option<crate::cluster::Topology> {
   let timeout = config.heartbeat_interval.min(CONNECT_TIMEOUT);
   let deadline = Instant::now() + timeout;
   let running = AtomicBool::new(false);
   let address =
      *resolve_peer_address_cancellable(&replica.cluster_address, &replica.id, deadline, &running)
         .first()?;
   let (mut peer, _, topology) = connect_and_handshake(
      address,
      deadline,
      timeout,
      &running,
      &config.local_id,
      replica,
      config.topology.epoch,
      config.auth_token.as_deref(),
      false,
   )
   .ok()?;
   if votes {
      let report = crate::cluster::FailureReport {
         target_id: config.local_id.clone(),
         reporter_id: config.local_id.clone(),
         epoch: topology.epoch,
      };
      let _ = peer.send(&Frame {
         message_type: MessageType::FailureReport,
         flags: 0,
         request_id: 0,
         source_id: stable_id(&config.local_id),
         target_id: stable_id(&replica.id),
         epoch: topology.epoch,
         payload: crate::cluster::encode_failure_report(&report)?,
      });
   }
   Some(topology)
}

#[allow(clippy::too_many_arguments)]
fn connect_and_handshake(
   address: SocketAddr,
   deadline: Instant,
   write_timeout: Duration,
   shutdown: &AtomicBool,
   local_id: &str,
   node: &NodeInfo,
   epoch: u64,
   auth_token: Option<&str>,
   accept_any_id: bool,
) -> Result<(PeerConnection, String, crate::cluster::Topology), super::ProtocolError> {
   let mut peer =
      PeerConnection::connect_cancellable(address, deadline, FrameCodec::default(), shutdown)?;
   peer.send_until(
      &Frame {
         message_type: MessageType::Hello,
         flags: 0,
         request_id: 0,
         source_id: stable_id(local_id),
         target_id: stable_id(&node.id),
         epoch,
         payload: match auth_token {
            Some(token) => format!("{token}\0{local_id}").into_bytes(),
            None => local_id.as_bytes().to_vec(),
         },
      },
      deadline,
      shutdown,
   )?;
   let response = peer.receive_until(deadline, shutdown)?;
   if response.message_type != MessageType::Hello {
      return Err(super::ProtocolError::InvalidHandshake);
   }
   let remote_id = std::str::from_utf8(&response.payload)
      .map_err(|_| super::ProtocolError::InvalidHandshake)?
      .to_owned();
   if remote_id.is_empty() {
      return Err(super::ProtocolError::InvalidHandshake);
   }
   if remote_id == local_id {
      return Err(super::ProtocolError::SelfConnection);
   }
   if !accept_any_id && remote_id != node.id {
      return Err(super::ProtocolError::InvalidHandshake);
   }
   // An older-topology peer is still valid; the post-handshake push catches it up. Rejecting it disconnected nodes.
   let topology = peer.receive_until(deadline, shutdown)?;
   if topology.message_type != MessageType::Topology {
      return Err(super::ProtocolError::InvalidHandshake);
   }
   let peer_topology =
      decode_topology(&topology.payload).map_err(|_| super::ProtocolError::InvalidHandshake)?;
   peer.finish_handshake(Some(write_timeout))?;
   Ok((peer, remote_id, peer_topology))
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn a_large_record_after_small_ones_starts_its_own_frame() {
      use crate::cluster::{MutationRecord, ReplicationCoordinator, Slot};
      let log = ReplicationCoordinator::new(1_000);
      for i in 0..300u32 {
         log.append(MutationRecord::replace(
            Slot(1),
            i.to_be_bytes().to_vec(),
            vec![7; 800],
            None,
         ))
         .unwrap();
      }
      let big = 16 * 1024 * 1024 - 100 * 1024;
      log.append(MutationRecord::replace(
         Slot(1),
         b"big".to_vec(),
         vec![1; big],
         None,
      ))
      .unwrap();

      // The small records fill a frame up to the budget, never the large one.
      let mut from = 1;
      let mut frames = Vec::new();
      loop {
         let (batch, behind) = take_replication_batch(
            &log,
            from,
            REPLICATION_BATCH_RECORDS,
            REPLICATION_BATCH_BYTES,
         );
         assert!(!behind);
         let Some(last) = batch.last().map(|r| r.offset) else {
            break;
         };
         let payload = encode_replication_message(&if batch.len() == 1 {
            ReplicationMessage::Entry(Arc::clone(&batch[0]))
         } else {
            ReplicationMessage::Entries(batch.clone())
         })
         .unwrap();
         assert!(
            payload.len() <= super::super::codec::DEFAULT_MAX_PAYLOAD,
            "frame of {} bytes exceeds the transport limit",
            payload.len()
         );
         if batch.len() > 1 {
            assert!(payload.len() <= REPLICATION_BATCH_BYTES);
         }
         frames.push(batch.len());
         from = last + 1;
      }
      assert_eq!(
         frames.iter().sum::<usize>(),
         301,
         "every record is shipped once"
      );
      assert_eq!(*frames.last().unwrap(), 1, "the large record travels alone");
   }

   #[test]
   fn a_record_no_frame_can_carry_asks_for_a_snapshot_instead_of_stalling() {
      use crate::cluster::{MutationRecord, ReplicationCoordinator, Slot};
      let path =
         std::env::temp_dir().join(format!("fyro-oversized-{}.journal", std::process::id()));
      let _ = std::fs::remove_file(&path);
      let path_str = path.to_str().unwrap();
      let record =
         |key: &[u8], len| MutationRecord::replace(Slot(1), key.to_vec(), vec![1; len], None);
      let log = ReplicationCoordinator::new(1_000);
      log.open_journal(path_str, [7; 16]).unwrap();
      log.append(record(b"a", 10)).unwrap();
      log.append(record(b"huge", 16 * 1024 * 1024)).unwrap();
      log.append(record(b"b", 10)).unwrap();

      let take = |log: &ReplicationCoordinator, from| {
         take_replication_batch(
            log,
            from,
            REPLICATION_BATCH_RECORDS,
            REPLICATION_BATCH_BYTES,
         )
      };
      let (batch, behind) = take(&log, 1);
      assert!(!behind && batch.len() == 1 && batch[0].key == b"a");
      assert!(matches!(take(&log, 2), (b, true) if b.is_empty()));
      assert_eq!(take(&log, 3).0[0].key, b"b");

      // Offsets survive a restart, and the lost record still needs a snapshot.
      log.flush_journal();
      let restored = ReplicationCoordinator::new(1_000);
      restored.open_journal(path_str, [7; 16]).unwrap();
      assert_eq!(restored.next_offset(), 4);
      assert!(restored.record_at(2).is_err());
      assert_eq!(restored.record_at(3).unwrap().unwrap().key, b"b");
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn only_a_replica_the_log_covers_resumes_without_a_snapshot() {
      use crate::cluster::{MutationRecord, ReplicationCoordinator, Slot};
      let log = ReplicationCoordinator::new(2);
      assert!(!can_resume(&log, 0), "this node may hold data from a file");
      for _ in 0..4 {
         let record = MutationRecord::replace(Slot(1), b"k".to_vec(), Vec::new(), None);
         log.append(record).unwrap();
      }
      let resumes: Vec<u64> = (0..8).filter(|&at| can_resume(&log, at)).collect();
      assert_eq!(resumes, [2, 3, 4], "retained from 3, next is 5");
   }

   #[test]
   fn a_replica_stuck_on_one_offset_is_retried_with_a_pause() {
      // Advanced since the last ack (lost frame / gap): resend at once.
      assert_eq!(short_ack_backoff(10, 14), None);
      // Same offset again (the next record keeps failing): back off.
      assert!(short_ack_backoff(15, 14).is_some());
      assert!(short_ack_backoff(15, 3).is_some());
   }
   use crate::cluster::{NodeRole, Slot, SlotRange, Topology};

   fn config() -> ClusterConfig {
      let node = |id: &str, port| NodeInfo {
         id: id.into(),
         address: format!("127.0.0.1:{port}"),
         cluster_address: format!("127.0.0.1:{}", port + 10_000),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![SlotRange::new(Slot(0), Slot(1)).unwrap()],
      };
      ClusterConfig {
         enabled: true,
         local_id: "a".into(),
         listen_address: "127.0.0.1:18000".into(),
         peer_queue_capacity: 16,
         heartbeat_interval: Duration::from_secs(2),
         suspect_timeout: Duration::from_secs(6),
         min_replicas: 0,
         min_replicas_max_lag: Duration::from_secs(1),
         pending_meet_timeout: crate::cluster::DEFAULT_PENDING_MEET_TIMEOUT,
         tombstone_window_limit: crate::cluster::DEFAULT_TOMBSTONE_WINDOW_LIMIT,
         tombstone_window: crate::cluster::DEFAULT_TOMBSTONE_WINDOW,
         failure_quorum: 2,
         max_inbound_peers: 16,
         auth_token: None,
         replication_log_capacity: 16,
         is_replica: false,
         nodes_config_file: String::new(),
         topology: Topology::new(1, vec![node("a", 8000), node("b", 8001)]),
      }
   }

   #[test]
   fn creates_only_remote_peer_queues() {
      let manager = start_peer_manager(&config(), ClusterState::new(2, Duration::from_secs(30)));
      assert_eq!(manager.peer_count(), 1);
      let frame = Frame {
         message_type: MessageType::Ping,
         flags: 0,
         request_id: 1,
         source_id: 1,
         target_id: 2,
         epoch: 1,
         payload: Vec::new(),
      };
      assert_eq!(
         manager.try_send("missing", frame),
         Err(PeerSendError::UnknownPeer)
      );
   }

   /// Regression: hostname cluster-bus addresses must resolve to socket
   /// addresses; bare `parse::<SocketAddr>()` rejects them.
   #[test]
   fn hostname_cluster_addresses_resolve() {
      let _guard = dns_test_guard();
      let candidates = super::resolve_peer_address("localhost:19301", "node-1");
      assert!(
         !candidates.is_empty(),
         "a hostname must resolve to at least one candidate"
      );
      assert!(candidates.iter().all(|addr| addr.port() == 19301));
      assert!(
         "localhost:19301".parse::<std::net::SocketAddr>().is_err(),
         "this is the parse that used to silently disable the bus"
      );
   }

   /// Dual-stack names yield IPv6 first; the node may bind IPv4 only.
   #[test]
   fn every_resolved_candidate_is_returned() {
      let _guard = dns_test_guard();
      let candidates = super::resolve_peer_address("localhost:19301", "node-1");
      let has_v4 = candidates.iter().any(|addr| addr.is_ipv4());
      let has_v6 = candidates.iter().any(|addr| addr.is_ipv6());
      assert!(
         has_v4 || has_v6,
         "expected at least one address family for localhost"
      );
      if candidates.len() > 1 {
         assert!(
            has_v4 && has_v6,
            "a multi-candidate localhost should expose both families"
         );
      }
   }

   #[test]
   fn numeric_addresses_skip_resolution() {
      assert_eq!(
         super::resolve_peer_address("10.0.0.7:18000", "node-1"),
         vec!["10.0.0.7:18000".parse::<std::net::SocketAddr>().unwrap()]
      );
   }

   #[test]
   fn lookup_does_not_wait_for_the_resolver_handle_lock() {
      use std::sync::{Arc, mpsc as std_mpsc};
      let _guard = dns_test_guard();
      let pool = super::DnsPool::new();
      let holder_pool = Arc::clone(&pool);
      let (acquired_tx, acquired_rx) = std_mpsc::channel();
      // Another thread holds the handle bookkeeping lock for a bounded time.
      let holder = thread::spawn(move || {
         let _held = holder_pool.threads.lock();
         acquired_tx.send(()).unwrap();
         thread::sleep(Duration::from_millis(700));
      });
      acquired_rx
         .recv_timeout(Duration::from_secs(2))
         .expect("the lock holder must acquire the handle lock");
      let never = AtomicBool::new(false);
      let expected: SocketAddr = "127.0.0.1:1234".parse().unwrap();
      let started = Instant::now();
      let resolved = super::resolve_with_pool(
         &pool,
         "lock-held.invalid:18000",
         "lock-held",
         Instant::now() + Duration::from_millis(300),
         &never,
         move |_| Ok(vec![expected]),
      );
      let elapsed = started.elapsed();
      holder.join().unwrap();
      assert_eq!(
         resolved,
         vec![expected],
         "a lookup must not block on the resolver handle lock"
      );
      assert!(
         elapsed < Duration::from_millis(250),
         "the lookup waited {elapsed:?} on the resolver handle lock"
      );
   }

   #[test]
   fn lookup_without_a_collector_does_not_wait_for_the_resolver_handle_lock() {
      use std::sync::{Arc, mpsc as std_mpsc};
      let _guard = dns_test_guard();
      // No collector thread: the lookup takes the fallback path for handles.
      let pool = Arc::new(super::DnsPool {
         thread_name: "fyrodb-dn-fallback".to_owned(),
         shutdown: Arc::new(AtomicBool::new(false)),
         permits: super::shared_dns_permits(),
         threads: Arc::new(parking_lot::Mutex::new(Vec::new())),
         handle_tx: None,
         collector: None,
      });
      let holder_pool = Arc::clone(&pool);
      let (acquired_tx, acquired_rx) = std_mpsc::channel();
      let holder = thread::spawn(move || {
         let _held = holder_pool.threads.lock();
         acquired_tx.send(()).unwrap();
         thread::sleep(Duration::from_millis(700));
      });
      acquired_rx
         .recv_timeout(Duration::from_secs(2))
         .expect("the lock holder must acquire the handle lock");
      let never = AtomicBool::new(false);
      let expected: SocketAddr = "127.0.0.1:1235".parse().unwrap();
      let started = Instant::now();
      let resolved = super::resolve_with_pool(
         &pool,
         "fallback-lock-held.invalid:18000",
         "fallback-lock-held",
         Instant::now() + Duration::from_millis(300),
         &never,
         move |_| Ok(vec![expected]),
      );
      let elapsed = started.elapsed();
      holder.join().unwrap();
      assert_eq!(
         resolved,
         vec![expected],
         "a lookup without a collector must not block on the resolver handle lock"
      );
      assert!(
         elapsed < Duration::from_millis(250),
         "the fallback lookup waited {elapsed:?} on the resolver handle lock"
      );
   }

   #[test]
   fn pool_drop_is_bounded_when_the_collector_never_finishes() {
      use std::sync::mpsc as std_mpsc;
      let _guard = dns_test_guard();
      let stuck = thread::Builder::new()
         .name("fyrodb-pool-stuck".to_owned())
         .spawn(|| {
            loop {
               thread::sleep(Duration::from_secs(3600));
            }
         })
         .unwrap();
      let pool = super::DnsPool {
         thread_name: "fyrodb-dn-stuck".to_owned(),
         shutdown: Arc::new(AtomicBool::new(false)),
         permits: super::shared_dns_permits(),
         threads: Arc::new(parking_lot::Mutex::new(Vec::new())),
         handle_tx: None,
         collector: Some(stuck),
      };
      let (done_tx, done_rx) = std_mpsc::channel();
      let started = Instant::now();
      // Drop runs on its own thread so a regression that blocks fails the test
      // with a message instead of hanging it.
      thread::spawn(move || {
         drop(pool);
         let _ = done_tx.send(());
      });
      done_rx
         .recv_timeout(Duration::from_secs(5))
         .expect("dropping the pool must not wait forever for a collector that never finishes");
      let elapsed = started.elapsed();
      assert!(
         elapsed < Duration::from_secs(2),
         "dropping the pool waited {elapsed:?} for a stuck collector"
      );
   }

   #[test]
   fn unresolvable_addresses_yield_no_candidates() {
      let _guard = dns_test_guard();
      assert!(super::resolve_peer_address("no-such-host.invalid:18000", "node-1").is_empty());
      assert!(super::resolve_peer_address("garbage", "node-1").is_empty());
   }

   #[test]
   fn sync_peers_adds_and_removes_dynamic_peers() {
      let mut cfg = config();
      cfg.topology = Topology::new(1, vec![cfg.topology.nodes[0].clone()]);
      let state = ClusterState::with_topology(2, Duration::from_secs(30), cfg.topology.clone());
      let manager = start_peer_manager(&cfg, state.clone());
      assert_eq!(manager.peer_count(), 0);

      let peer_b = NodeInfo {
         id: "b".into(),
         address: "127.0.0.1:8001".into(),
         cluster_address: "127.0.0.1:18001".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      assert!(state.meet_node(peer_b).is_some());
      manager.sync_peers();
      assert_eq!(manager.peer_count(), 1);
      assert_eq!(manager.peer_ids(), vec!["b".to_owned()]);
      assert_eq!(manager.pending_meet_count(), 1);

      assert!(state.forget_node("b").is_some());
      manager.sync_peers();
      assert_eq!(manager.peer_count(), 0);
      assert_eq!(manager.pending_meet_count(), 0);
      assert_eq!(
         manager.try_send(
            "b",
            Frame {
               message_type: MessageType::Ping,
               flags: 0,
               request_id: 1,
               source_id: 1,
               target_id: 2,
               epoch: 1,
               payload: Vec::new(),
            }
         ),
         Err(PeerSendError::UnknownPeer)
      );
   }

   #[test]
   fn inflight_meet_handshake_does_not_resurrect_forgotten_peer() {
      use crate::cluster::server::stable_id;
      use std::net::TcpListener;
      use std::sync::mpsc;

      let listener = TcpListener::bind("127.0.0.1:0").unwrap();
      let seed_bus_addr = listener.local_addr().unwrap();
      let (hello_seen_tx, hello_seen_rx) = mpsc::channel();
      let (release_tx, release_rx) = mpsc::channel();

      let server = thread::spawn(move || {
         let (stream, _) = listener.accept().unwrap();
         let mut peer = PeerConnection::from_stream(stream, FrameCodec::default()).unwrap();
         let hello = peer.receive().unwrap();
         hello_seen_tx.send(()).unwrap();
         release_rx.recv().unwrap();

         peer
            .send(&Frame {
               message_type: MessageType::Hello,
               flags: 0,
               request_id: hello.request_id,
               source_id: stable_id("seed-custom"),
               target_id: hello.source_id,
               epoch: 3,
               payload: b"seed-custom".to_vec(),
            })
            .unwrap();
         let seed_topo = Topology::new(
            3,
            vec![NodeInfo {
               id: "seed-custom".into(),
               address: format!("127.0.0.1:{}", seed_bus_addr.port().saturating_sub(10000)),
               cluster_address: seed_bus_addr.to_string(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 3,
               slots: vec![SlotRange::new(Slot(0), Slot(8191)).unwrap()],
            }],
         );
         let payload = super::super::encode_topology(&seed_topo).unwrap();
         let _ = peer.send(&Frame {
            message_type: MessageType::Topology,
            flags: 0,
            request_id: hello.request_id,
            source_id: stable_id("seed-custom"),
            target_id: hello.source_id,
            epoch: 3,
            payload,
         });
         thread::sleep(Duration::from_millis(100));
      });

      let mut cfg = config();
      cfg.topology = Topology::new(1, vec![cfg.topology.nodes[0].clone()]);
      cfg.heartbeat_interval = Duration::from_millis(50);
      let state = ClusterState::with_topology(2, Duration::from_secs(30), cfg.topology.clone());
      let manager = start_peer_manager(&cfg, state.clone());

      let provisional_id = "127.0.0.1:9001";
      assert!(
         state
            .meet_node(NodeInfo {
               id: provisional_id.into(),
               address: provisional_id.into(),
               cluster_address: seed_bus_addr.to_string(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            })
            .is_some()
      );
      manager.sync_peers();

      hello_seen_rx
         .recv_timeout(Duration::from_secs(3))
         .expect("worker must reach handshake");

      assert!(state.forget_node(provisional_id).is_some());
      manager.sync_peers();
      release_tx.send(()).unwrap();
      server.join().unwrap();
      thread::sleep(Duration::from_millis(100));

      let topo = state.topology();
      assert_eq!(
         topo.nodes.len(),
         1,
         "forgotten node was resurrected: {topo:?}"
      );
      assert_eq!(topo.nodes[0].id, "a");
      assert_eq!(manager.peer_count(), 0);
      assert_eq!(manager.pending_meet_count(), 0);
   }

   #[test]
   fn repeated_meet_and_forget_of_unreachable_peers_clears_pending_state() {
      let mut cfg = config();
      cfg.topology = Topology::new(1, vec![cfg.topology.nodes[0].clone()]);
      let state = ClusterState::with_topology(2, Duration::from_secs(30), cfg.topology.clone());
      let manager = start_peer_manager(&cfg, state.clone());

      for i in 0..20u16 {
         let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
         let dead_port = listener.local_addr().unwrap().port();
         drop(listener);
         let id = format!("127.0.0.1:{}", 19000 + i);
         assert!(
            state
               .meet_node(NodeInfo {
                  id: id.clone(),
                  address: id.clone(),
                  cluster_address: format!("127.0.0.1:{dead_port}"),
                  role: NodeRole::Primary,
                  replica_of: None,
                  epoch: 1,
                  slots: vec![],
               })
               .is_some()
         );
         manager.sync_peers();
         assert_eq!(manager.pending_meet_count(), 1);
         assert!(state.forget_node(&id).is_some());
         manager.sync_peers();
         assert_eq!(manager.pending_meet_count(), 0);
         assert_eq!(manager.peer_count(), 0);
      }
   }

   #[test]
   fn self_connection_during_meet_handshake_forgets_phantom_peer() {
      use crate::cluster::server::stable_id;
      use std::net::TcpListener;

      let listener = TcpListener::bind("127.0.0.1:0").unwrap();
      let self_bus_addr = listener.local_addr().unwrap();
      let server = thread::spawn(move || {
         let (stream, _) = listener.accept().unwrap();
         let mut peer = PeerConnection::from_stream(stream, FrameCodec::default()).unwrap();
         let hello = peer.receive().unwrap();
         let _ = peer.send(&Frame {
            message_type: MessageType::Hello,
            flags: 0,
            request_id: hello.request_id,
            source_id: stable_id("a"),
            target_id: hello.source_id,
            epoch: 1,
            payload: b"a".to_vec(),
         });
      });

      let mut cfg = config();
      cfg.topology = Topology::new(1, vec![cfg.topology.nodes[0].clone()]);
      cfg.heartbeat_interval = Duration::from_millis(50);
      let state = ClusterState::with_topology(2, Duration::from_secs(30), cfg.topology.clone());
      let manager = start_peer_manager(&cfg, state.clone());

      assert!(
         state
            .meet_node(NodeInfo {
               id: "alias-self:8000".into(),
               address: "alias-self:8000".into(),
               cluster_address: self_bus_addr.to_string(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            })
            .is_some()
      );
      manager.sync_peers();
      server.join().unwrap();

      let deadline = Instant::now() + Duration::from_secs(3);
      while Instant::now() < deadline
         && (manager.peer_count() != 0 || state.topology().nodes.len() != 1)
      {
         thread::sleep(Duration::from_millis(20));
      }
      assert_eq!(state.topology().nodes.len(), 1);
      assert_eq!(manager.peer_count(), 0);
      assert_eq!(manager.pending_meet_count(), 0);
   }

   #[test]
   fn inflight_meet_of_seed_b_does_not_reinstall_forgotten_node_a() {
      use crate::cluster::server::stable_id;
      use std::net::TcpListener;
      use std::sync::mpsc;

      let listener = TcpListener::bind("127.0.0.1:0").unwrap();
      let seed_b_bus = listener.local_addr().unwrap();
      let (hello_seen_tx, hello_seen_rx) = mpsc::channel();
      let (release_tx, release_rx) = mpsc::channel();

      let node_a = NodeInfo {
         id: "node-a".into(),
         address: "127.0.0.1:8001".into(),
         cluster_address: "127.0.0.1:18001".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 2,
         slots: vec![SlotRange::new(Slot(0), Slot(4095)).unwrap()],
      };
      let node_a_for_server = node_a.clone();

      let server = thread::spawn(move || {
         let (stream, _) = listener.accept().unwrap();
         let mut peer = PeerConnection::from_stream(stream, FrameCodec::default()).unwrap();
         let hello = peer.receive().unwrap();
         hello_seen_tx.send(()).unwrap();
         release_rx.recv().unwrap();

         peer
            .send(&Frame {
               message_type: MessageType::Hello,
               flags: 0,
               request_id: hello.request_id,
               source_id: stable_id("seed-b"),
               target_id: hello.source_id,
               epoch: 4,
               payload: b"seed-b".to_vec(),
            })
            .unwrap();
         let seed_b_topo = Topology::new(
            4,
            vec![
               NodeInfo {
                  id: "seed-b".into(),
                  address: format!("127.0.0.1:{}", seed_b_bus.port().saturating_sub(10000)),
                  cluster_address: seed_b_bus.to_string(),
                  role: NodeRole::Primary,
                  replica_of: None,
                  epoch: 4,
                  slots: vec![SlotRange::new(Slot(4096), Slot(8191)).unwrap()],
               },
               node_a_for_server,
            ],
         );
         let payload = super::super::encode_topology(&seed_b_topo).unwrap();
         let _ = peer.send(&Frame {
            message_type: MessageType::Topology,
            flags: 0,
            request_id: hello.request_id,
            source_id: stable_id("seed-b"),
            target_id: hello.source_id,
            epoch: 4,
            payload,
         });
         thread::sleep(Duration::from_millis(150));
      });

      let mut cfg = config();
      cfg.topology = Topology::new(2, vec![cfg.topology.nodes[0].clone(), node_a]);
      cfg.heartbeat_interval = Duration::from_millis(50);
      let state = ClusterState::with_topology(2, Duration::from_secs(30), cfg.topology.clone());
      let manager = start_peer_manager(&cfg, state.clone());

      let prov_b = "127.0.0.1:9002";
      assert!(
         state
            .meet_node(NodeInfo {
               id: prov_b.into(),
               address: prov_b.into(),
               cluster_address: seed_b_bus.to_string(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            })
            .is_some()
      );
      manager.sync_peers();

      hello_seen_rx
         .recv_timeout(Duration::from_secs(3))
         .expect("worker must reach seed B handshake");

      assert!(state.forget_node("node-a").is_some());
      manager.sync_peers();
      release_tx.send(()).unwrap();
      server.join().unwrap();

      let deadline = Instant::now() + Duration::from_secs(3);
      while Instant::now() < deadline && !state.topology().nodes.iter().any(|n| n.id == "seed-b") {
         thread::sleep(Duration::from_millis(20));
      }
      let topo = state.topology();
      assert!(
         topo.nodes.iter().any(|n| n.id == "seed-b"),
         "seed-b must complete handshake: {topo:?}"
      );
      assert!(
         !topo.nodes.iter().any(|n| n.id == "node-a"),
         "forgotten node-a was reinstalled by seed B handshake: {topo:?}"
      );
   }

   #[test]
   fn pending_meet_pin_expires_keeps_retrying_and_bounds_tombstones() {
      use std::sync::atomic::AtomicUsize;

      let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
      let dead_addr = listener.local_addr().unwrap();
      let attempts = Arc::new(AtomicUsize::new(0));
      let stop = Arc::new(AtomicBool::new(false));
      let server_attempts = Arc::clone(&attempts);
      let server_stop = Arc::clone(&stop);
      let _ = listener.set_nonblocking(true);
      let server = thread::spawn(move || {
         while !server_stop.load(Ordering::Relaxed) {
            match listener.accept() {
               Ok((stream, _)) => {
                  server_attempts.fetch_add(1, Ordering::Relaxed);
                  drop(stream);
               }
               Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                  thread::sleep(Duration::from_millis(5));
               }
               Err(_) => break,
            }
         }
      });

      let path = std::env::temp_dir().join(format!(
         "fyrodb-manager-expire-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let _ = std::fs::remove_file(&path);

      let mut cfg = config();
      cfg.topology = Topology::new(1, vec![cfg.topology.nodes[0].clone()]);
      cfg.heartbeat_interval = Duration::from_millis(40);
      cfg.pending_meet_timeout = Duration::from_millis(120);
      cfg.nodes_config_file = path_str.clone();
      let state = ClusterState::with_topology(2, Duration::from_secs(30), cfg.topology.clone())
         .with_meet_timeout(cfg.pending_meet_timeout);
      let manager = start_peer_manager(&cfg, state.clone());

      let dead_id = format!("127.0.0.1:{}", dead_addr.port());
      assert!(
         state
            .meet_node(NodeInfo {
               id: dead_id.clone(),
               address: dead_addr.to_string(),
               cluster_address: dead_addr.to_string(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            })
            .is_some()
      );
      manager.sync_peers();

      for i in 0..10_000usize {
         let id = format!("198.51.100.{}:{}", (i % 254) + 1, 25_000 + (i / 254));
         if state
            .try_meet_node(NodeInfo {
               id: id.clone(),
               address: id.clone(),
               cluster_address: format!("198.51.100.{}:{}", (i % 254) + 1, 35_000 + (i / 254)),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            })
            .is_ok_and(|opt| opt.is_some())
         {
            let _ = state.try_forget_node(&id);
         }
      }

      let deadline = Instant::now() + Duration::from_secs(5);
      while Instant::now() < deadline && state.pinned_meet_count() > 0 {
         if state.expire_pending_meets() {
            state.persist_nodes_conf(&path_str, "a").unwrap();
         }
         thread::sleep(Duration::from_millis(20));
      }
      assert_eq!(state.pinned_meet_count(), 0);
      assert_eq!(manager.pending_meet_count(), 1);
      assert_eq!(state.topology().nodes.len(), 2);
      // `try_forget_node` or the peer worker can clear the pin before this loop
      // persists, so flush the post-expiry state explicitly before checking disk.
      state.persist_nodes_conf(&path_str, "a").unwrap();

      let attempts_at_expiry = attempts.load(Ordering::Relaxed);
      let retry_deadline = Instant::now() + Duration::from_secs(10);
      while Instant::now() < retry_deadline
         && attempts.load(Ordering::Relaxed) <= attempts_at_expiry
      {
         thread::sleep(Duration::from_millis(20));
      }
      assert!(
         attempts.load(Ordering::Relaxed) > attempts_at_expiry,
         "pending MEET worker must keep retrying past pin expiry"
      );

      let loaded = crate::cluster::load_nodes_conf_state(&path_str, "a").unwrap();
      let file_bytes = std::fs::metadata(&path).unwrap().len();
      assert_eq!(loaded.pending_pin_remaining_ms.get(&dead_id), Some(&0));
      assert!(loaded.forgotten_tombstones.len() <= crate::cluster::DEFAULT_TOMBSTONE_MAX_ENTRIES);
      assert!(file_bytes <= 256 * 1024);

      drop(manager);
      stop.store(true, Ordering::Relaxed);
      server.join().unwrap();
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn late_pending_meet_handshake_after_deadline_joins_seed_without_reinstalling_forgotten_node() {
      let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
      let seed_b_bus = listener.local_addr().unwrap();

      let node_a = NodeInfo {
         id: "node-a".into(),
         address: "127.0.0.1:9001".into(),
         cluster_address: "127.0.0.1:19001".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 2,
         slots: vec![],
      };
      let seed_b = NodeInfo {
         id: "seed-b".into(),
         address: "127.0.0.1:9002".into(),
         cluster_address: seed_b_bus.to_string(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 3,
         slots: vec![],
      };
      let seed_b_topo = Topology::new(3, vec![seed_b, node_a.clone()]);
      let server = thread::spawn(move || {
         let (stream, _) = listener.accept().unwrap();
         let mut conn = PeerConnection::from_stream(stream, FrameCodec::default()).unwrap();
         let hello = conn.receive().unwrap();
         assert_eq!(hello.message_type, MessageType::Hello);
         thread::sleep(Duration::from_millis(220));
         let _ = conn.send(&Frame {
            message_type: MessageType::Hello,
            flags: 0,
            request_id: hello.request_id,
            source_id: stable_id("seed-b"),
            target_id: hello.source_id,
            epoch: 3,
            payload: b"seed-b".to_vec(),
         });
         let _ = conn.send(&Frame {
            message_type: MessageType::Topology,
            flags: 0,
            request_id: hello.request_id,
            source_id: stable_id("seed-b"),
            target_id: hello.source_id,
            epoch: 3,
            payload: super::super::encode_topology(&seed_b_topo).unwrap(),
         });
         while conn.receive().is_ok() {}
      });

      let path = std::env::temp_dir().join(format!(
         "fyrodb-late-handshake-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let _ = std::fs::remove_file(&path);

      let mut cfg = config();
      cfg.topology = Topology::new(2, vec![cfg.topology.nodes[0].clone(), node_a]);
      cfg.heartbeat_interval = Duration::from_millis(30);
      cfg.pending_meet_timeout = Duration::from_millis(80);
      cfg.nodes_config_file = path_str.clone();
      let state = ClusterState::with_topology(2, Duration::from_secs(30), cfg.topology.clone())
         .with_meet_timeout(cfg.pending_meet_timeout);
      let manager = start_peer_manager(&cfg, state.clone());

      assert!(
         state
            .meet_node(NodeInfo {
               id: "127.0.0.1:9002".into(),
               address: "127.0.0.1:9002".into(),
               cluster_address: seed_b_bus.to_string(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            })
            .is_some()
      );
      manager.sync_peers();
      assert!(state.forget_node("node-a").is_some());
      manager.sync_peers();

      let deadline = Instant::now() + Duration::from_secs(3);
      while Instant::now() < deadline
         && (!state.topology().nodes.iter().any(|n| n.id == "seed-b")
            || manager.pending_meet_count() > 0)
      {
         let _ = state.expire_pending_meets();
         thread::sleep(Duration::from_millis(15));
      }
      assert_eq!(manager.pending_meet_count(), 0);
      let topo = state.topology();
      assert!(!topo.nodes.iter().any(|n| n.id == "node-a"));
      assert!(topo.nodes.iter().any(|n| n.id == "seed-b"));

      let on_disk = std::fs::read_to_string(&path_str).unwrap();
      assert!(
         !on_disk.contains("# fyrodb-pending ") && !on_disk.contains(",handshake"),
         "stale handshake left in nodes.conf:\n{on_disk}"
      );

      drop(manager);
      let _ = server.join();
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn late_handshake_vs_expiry_and_forget_race_leaves_no_persisted_handshake_in_nodes_conf() {
      let path = std::env::temp_dir().join(format!(
         "fyrodb-race-nodes-{}-{}.conf",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let _ = std::fs::remove_file(&path);

      let local = config().topology.nodes[0].clone();
      let seed_b = NodeInfo {
         id: "seed-b".into(),
         address: "127.0.0.1:9002".into(),
         cluster_address: "127.0.0.1:19002".into(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 3,
         slots: vec![],
      };

      // Case 1: expire_pending_meets races with apply_meet_handshake right at deadline.
      for iter in 0..8 {
         let state = ClusterState::with_topology(
            2,
            Duration::from_secs(30),
            Topology::new(1, vec![local.clone()]),
         )
         .with_meet_timeout(Duration::from_millis(20));
         assert!(
            state
               .meet_node(NodeInfo {
                  id: "127.0.0.1:9002".into(),
                  address: "127.0.0.1:9002".into(),
                  cluster_address: "127.0.0.1:19002".into(),
                  role: NodeRole::Primary,
                  replica_of: None,
                  epoch: 1,
                  slots: vec![],
               })
               .is_some()
         );
         let gen_b = state.pending_meet_generation("127.0.0.1:9002").unwrap();
         state.persist_nodes_conf(&path_str, "a").unwrap();
         thread::sleep(Duration::from_millis(22));

         let s1 = state.clone();
         let p1 = path_str.clone();
         let s2 = state.clone();
         let p2 = path_str.clone();
         let seed_topo = Topology::new(3, vec![seed_b.clone()]);
         let barrier = Arc::new(std::sync::Barrier::new(2));
         let b1 = Arc::clone(&barrier);
         let b2 = Arc::clone(&barrier);

         let t_exp = thread::spawn(move || {
            b1.wait();
            if s1.expire_pending_meets() {
               s1.persist_nodes_conf(&p1, "a").unwrap();
            }
         });
         let t_apply = thread::spawn(move || {
            b2.wait();
            let seq_before = s2.persist_seq();
            let outcome =
               s2.apply_meet_handshake("a", "127.0.0.1:9002", gen_b, "seed-b", seed_topo);
            if outcome != MeetHandshakeOutcome::Aborted || s2.persist_seq() != seq_before {
               s2.persist_nodes_conf(&p2, "a").unwrap();
            }
            outcome
         });

         t_exp.join().unwrap();
         let outcome = t_apply.join().unwrap();
         assert_ne!(
            outcome,
            MeetHandshakeOutcome::Aborted,
            "iter {iter}: valid late reply should still join"
         );
         let on_disk = std::fs::read_to_string(&path_str).unwrap();
         assert!(
            !on_disk.contains("# fyrodb-pending ") && !on_disk.contains(",handshake"),
            "iter {iter}: persisted handshake left behind in nodes.conf:\n{on_disk}"
         );
         let loaded = crate::cluster::load_nodes_conf_state(&path_str, "a").unwrap();
         assert!(loaded.pending_meets.is_empty());
      }

      // Case 2: forget_node races with apply_meet_handshake; exactly one wins and nothing stays pending.
      for iter in 0..8 {
         let state = ClusterState::with_topology(
            2,
            Duration::from_secs(30),
            Topology::new(1, vec![local.clone()]),
         );
         assert!(
            state
               .meet_node(NodeInfo {
                  id: "127.0.0.1:9002".into(),
                  address: "127.0.0.1:9002".into(),
                  cluster_address: "127.0.0.1:19002".into(),
                  role: NodeRole::Primary,
                  replica_of: None,
                  epoch: 1,
                  slots: vec![],
               })
               .is_some()
         );
         let gen_b = state.pending_meet_generation("127.0.0.1:9002").unwrap();
         state.persist_nodes_conf(&path_str, "a").unwrap();

         let s1 = state.clone();
         let p1 = path_str.clone();
         let s2 = state.clone();
         let p2 = path_str.clone();
         let seed_topo = Topology::new(3, vec![seed_b.clone()]);
         let barrier = Arc::new(std::sync::Barrier::new(2));
         let b1 = Arc::clone(&barrier);
         let b2 = Arc::clone(&barrier);

         let t_forget = thread::spawn(move || {
            b1.wait();
            if s1.forget_node("127.0.0.1:9002").is_some() {
               s1.persist_nodes_conf(&p1, "a").unwrap();
            }
         });
         let t_apply = thread::spawn(move || {
            b2.wait();
            let seq_before = s2.persist_seq();
            let outcome =
               s2.apply_meet_handshake("a", "127.0.0.1:9002", gen_b, "seed-b", seed_topo);
            if outcome != MeetHandshakeOutcome::Aborted || s2.persist_seq() != seq_before {
               s2.persist_nodes_conf(&p2, "a").unwrap();
            }
         });
         t_forget.join().unwrap();
         t_apply.join().unwrap();
         let on_disk = std::fs::read_to_string(&path_str).unwrap();
         assert!(
            !on_disk.contains("# fyrodb-pending ") && !on_disk.contains(",handshake"),
            "forget race iter {iter}: persisted handshake left behind:\n{on_disk}"
         );
      }
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn seed_down_past_deadline_joins_when_it_comes_back() {
      let reserved = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
      let seed_b_bus = reserved.local_addr().unwrap();
      drop(reserved);

      let mut cfg = config();
      cfg.topology = Topology::new(1, vec![cfg.topology.nodes[0].clone()]);
      cfg.heartbeat_interval = Duration::from_millis(30);
      cfg.pending_meet_timeout = Duration::from_millis(80);
      let state = ClusterState::with_topology(2, Duration::from_secs(30), cfg.topology.clone())
         .with_meet_timeout(cfg.pending_meet_timeout);
      let manager = start_peer_manager(&cfg, state.clone());

      assert!(
         state
            .meet_node(NodeInfo {
               id: "127.0.0.1:9002".into(),
               address: "127.0.0.1:9002".into(),
               cluster_address: seed_b_bus.to_string(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            })
            .is_some()
      );
      manager.sync_peers();

      // Exercise an actual 60-second outage, beyond the default 30-second pin too.
      thread::sleep(Duration::from_secs(60));
      assert!(state.expire_pending_meets() || state.pinned_meet_count() == 0);
      assert_eq!(state.pinned_meet_count(), 0);
      assert_eq!(manager.pending_meet_count(), 1);

      let listener = std::net::TcpListener::bind(seed_b_bus).unwrap();
      let seed_b = NodeInfo {
         id: "seed-b".into(),
         address: "127.0.0.1:9002".into(),
         cluster_address: seed_b_bus.to_string(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 3,
         slots: vec![],
      };
      let seed_b_topo = Topology::new(3, vec![seed_b]);
      let server = thread::spawn(move || {
         let (stream, _) = listener.accept().unwrap();
         let mut conn = PeerConnection::from_stream(stream, FrameCodec::default()).unwrap();
         let hello = conn.receive().unwrap();
         assert_eq!(hello.message_type, MessageType::Hello);
         conn
            .send(&Frame {
               message_type: MessageType::Hello,
               flags: 0,
               request_id: hello.request_id,
               source_id: stable_id("seed-b"),
               target_id: hello.source_id,
               epoch: 3,
               payload: b"seed-b".to_vec(),
            })
            .unwrap();
         conn
            .send(&Frame {
               message_type: MessageType::Topology,
               flags: 0,
               request_id: hello.request_id,
               source_id: stable_id("seed-b"),
               target_id: hello.source_id,
               epoch: 3,
               payload: super::super::encode_topology(&seed_b_topo).unwrap(),
            })
            .unwrap();
         while conn.receive().is_ok() {}
      });

      let deadline = Instant::now() + Duration::from_secs(10);
      while Instant::now() < deadline
         && (!state.topology().nodes.iter().any(|n| n.id == "seed-b")
            || manager.pending_meet_count() > 0)
      {
         thread::sleep(Duration::from_millis(15));
      }
      assert_eq!(manager.pending_meet_count(), 0);
      assert!(
         state.topology().nodes.iter().any(|n| n.id == "seed-b"),
         "seed down past deadline must join once reachable"
      );

      drop(manager);
      let _ = server.join();
   }

   #[test]
   fn blackholed_worker_stops_promptly_on_forget_and_timeout() {
      // 1. Worker blocked waiting on a blackholed socket stops immediately when cancelled.
      let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
      let blackhole_addr = listener.local_addr().unwrap();
      let (accepted_tx, accepted_rx) = std::sync::mpsc::channel();
      let stop_server = Arc::new(AtomicBool::new(false));
      let stop_flag = Arc::clone(&stop_server);
      let _ = listener.set_nonblocking(true);
      let server = thread::spawn(move || {
         let mut held = Vec::new();
         while !stop_flag.load(Ordering::Relaxed) {
            match listener.accept() {
               Ok((stream, _)) => {
                  let _ = accepted_tx.send(());
                  held.push(stream);
               }
               Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                  thread::sleep(Duration::from_millis(5));
               }
               Err(_) => break,
            }
         }
      });

      let mut cfg = config();
      cfg.topology = Topology::new(1, vec![cfg.topology.nodes[0].clone()]);
      cfg.heartbeat_interval = Duration::from_millis(20);
      let state = ClusterState::with_topology(2, Duration::from_secs(30), cfg.topology.clone());
      let manager =
         start_peer_manager_with_connect_timeout(&cfg, state.clone(), Duration::from_secs(5));

      let prov_id = "127.0.0.1:9099";
      assert!(
         state
            .meet_node(NodeInfo {
               id: prov_id.into(),
               address: prov_id.into(),
               cluster_address: blackhole_addr.to_string(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            })
            .is_some()
      );
      manager.sync_peers();
      accepted_rx
         .recv_timeout(Duration::from_secs(2))
         .expect("worker must connect to blackhole listener");

      let cancel_start = Instant::now();
      assert!(state.forget_node(prov_id).is_some());
      manager.sync_peers();
      let deadline = Instant::now() + Duration::from_millis(300);
      while Instant::now() < deadline && manager.live_worker_count() > 0 {
         thread::sleep(Duration::from_millis(5));
      }
      assert_eq!(
         manager.live_worker_count(),
         0,
         "blocked worker did not stop promptly (elapsed {:?})",
         cancel_start.elapsed()
      );

      // 2. Trickling peer cannot extend connect_and_handshake past its absolute deadline.
      let trickle_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
      let trickle_addr = trickle_listener.local_addr().unwrap();
      let trickle_thread = thread::spawn(move || {
         use std::io::Write;
         if let Ok((mut stream, _)) = trickle_listener.accept() {
            for _ in 0..30 {
               if stream.write_all(b"F").is_err() {
                  break;
               }
               thread::sleep(Duration::from_millis(15));
            }
         }
      });
      let dummy_node = NodeInfo {
         id: "trickle".into(),
         address: trickle_addr.to_string(),
         cluster_address: trickle_addr.to_string(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 1,
         slots: vec![],
      };
      let never = AtomicBool::new(false);
      let t0 = Instant::now();
      let res = super::connect_and_handshake(
         trickle_addr,
         Instant::now() + Duration::from_millis(80),
         Duration::from_millis(80),
         &never,
         "a",
         &dummy_node,
         1,
         None,
         true,
      );
      assert!(res.is_err());
      assert!(
         t0.elapsed() < Duration::from_millis(250),
         "trickling handshake exceeded deadline: {:?}",
         t0.elapsed()
      );
      let _ = trickle_thread.join();

      // 3. Hung DNS lookup respects both deadline and shutdown cancellation.
      let t_dns = Instant::now();
      let resolved = super::resolve_with_deadline(
         "slow-dns.invalid:18000",
         "slow-dns",
         Instant::now() + Duration::from_millis(80),
         &never,
         |_| {
            thread::sleep(Duration::from_secs(2));
            Ok(vec![])
         },
      );
      assert!(resolved.is_empty());
      assert!(
         t_dns.elapsed() < Duration::from_millis(250),
         "DNS resolution exceeded deadline: {:?}",
         t_dns.elapsed()
      );

      let shutdown = Arc::new(AtomicBool::new(false));
      let shutdown_trigger = Arc::clone(&shutdown);
      let killer = thread::spawn(move || {
         thread::sleep(Duration::from_millis(25));
         shutdown_trigger.store(true, Ordering::Release);
      });
      let t_dns_cancel = Instant::now();
      let resolved = super::resolve_with_deadline(
         "slow-dns.invalid:18000",
         "slow-dns",
         Instant::now() + Duration::from_secs(5),
         &shutdown,
         |_| {
            thread::sleep(Duration::from_secs(2));
            Ok(vec![])
         },
      );
      assert!(resolved.is_empty());
      assert!(t_dns_cancel.elapsed() < Duration::from_millis(250));
      let _ = killer.join();

      stop_server.store(true, Ordering::Relaxed);
      let _ = server.join();
   }

   #[test]
   fn live_seed_pending_meet_completes_before_deadline() {
      let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
      let seed_b_bus = listener.local_addr().unwrap();
      let seed_b = NodeInfo {
         id: "seed-b".into(),
         address: "127.0.0.1:9002".into(),
         cluster_address: seed_b_bus.to_string(),
         role: NodeRole::Primary,
         replica_of: None,
         epoch: 3,
         slots: vec![],
      };
      let seed_b_topo = Topology::new(3, vec![seed_b]);
      let server = thread::spawn(move || {
         let (stream, _) = listener.accept().unwrap();
         let mut conn = PeerConnection::from_stream(stream, FrameCodec::default()).unwrap();
         let hello = conn.receive().unwrap();
         assert_eq!(hello.message_type, MessageType::Hello);
         conn
            .send(&Frame {
               message_type: MessageType::Hello,
               flags: 0,
               request_id: hello.request_id,
               source_id: stable_id("seed-b"),
               target_id: hello.source_id,
               epoch: 3,
               payload: b"seed-b".to_vec(),
            })
            .unwrap();
         conn
            .send(&Frame {
               message_type: MessageType::Topology,
               flags: 0,
               request_id: hello.request_id,
               source_id: stable_id("seed-b"),
               target_id: hello.source_id,
               epoch: 3,
               payload: super::super::encode_topology(&seed_b_topo).unwrap(),
            })
            .unwrap();
         while conn.receive().is_ok() {}
      });

      let mut cfg = config();
      cfg.topology = Topology::new(1, vec![cfg.topology.nodes[0].clone()]);
      cfg.heartbeat_interval = Duration::from_millis(30);
      cfg.pending_meet_timeout = Duration::from_millis(200);
      let state = ClusterState::with_topology(2, Duration::from_secs(30), cfg.topology.clone())
         .with_meet_timeout(cfg.pending_meet_timeout);
      let manager = start_peer_manager(&cfg, state.clone());

      assert!(
         state
            .meet_node(NodeInfo {
               id: "127.0.0.1:9002".into(),
               address: "127.0.0.1:9002".into(),
               cluster_address: seed_b_bus.to_string(),
               role: NodeRole::Primary,
               replica_of: None,
               epoch: 1,
               slots: vec![],
            })
            .is_some()
      );
      manager.sync_peers();

      let deadline = Instant::now() + Duration::from_secs(2);
      while Instant::now() < deadline
         && (!state.topology().nodes.iter().any(|n| n.id == "seed-b")
            || manager.pending_meet_count() > 0)
      {
         thread::sleep(Duration::from_millis(10));
      }
      assert_eq!(manager.pending_meet_count(), 0);
      assert!(state.topology().nodes.iter().any(|n| n.id == "seed-b"));

      thread::sleep(Duration::from_millis(250));
      assert!(!state.expire_pending_meets());
      assert!(state.topology().nodes.iter().any(|n| n.id == "seed-b"));
      drop(manager);
      let _ = server.join();
   }
   #[cfg(target_os = "linux")]
   fn dns_resolver_thread_count(thread_name: &str) -> usize {
      let tasks = std::fs::read_dir("/proc/self/task").expect("read /proc/self/task");
      tasks
         .flatten()
         .filter(
            |task| match std::fs::read_to_string(task.path().join("comm")) {
               // Exact match, not a prefix: another pool's id may extend this one.
               Ok(comm) => comm.trim_end() == thread_name,
               // A task can exit between read_dir and reading its comm; the
               // kernel then reports ESRCH for that task.
               Err(_) => false,
            },
         )
         .count()
   }

   #[cfg(target_os = "linux")]
   fn dns_resolver_threads_with_prefix(prefix: &str) -> usize {
      let tasks = std::fs::read_dir("/proc/self/task").expect("read /proc/self/task");
      tasks
         .flatten()
         .filter(
            |task| match std::fs::read_to_string(task.path().join("comm")) {
               Ok(comm) => comm.trim_end().starts_with(prefix),
               Err(_) => false,
            },
         )
         .count()
   }

   #[cfg(target_os = "linux")]
   fn wait_until(timeout: Duration, mut condition: impl FnMut() -> bool) -> bool {
      let deadline = Instant::now() + timeout;
      loop {
         if condition() {
            return true;
         }
         if Instant::now() >= deadline {
            return false;
         }
         thread::sleep(Duration::from_millis(5));
      }
   }

   fn dns_test_guard() -> std::sync::MutexGuard<'static, ()> {
      static LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());
      LOCK.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
   }

   #[cfg(target_os = "linux")]
   fn block_on_gate(
      gate: &std::sync::Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>,
   ) -> std::io::Result<Vec<SocketAddr>> {
      let (lock, condvar) = &**gate;
      let mut released = lock.lock().unwrap();
      while !*released {
         released = condvar.wait(released).unwrap();
      }
      Ok(Vec::new())
   }

   #[cfg(target_os = "linux")]
   #[test]
   fn blackholed_dns_lookups_stay_within_fixed_resolver_pool() {
      use std::sync::atomic::AtomicUsize;
      use std::sync::{Arc, Condvar, Mutex};
      let _guard = dns_test_guard();
      let pool = super::DnsPool::new();
      let thread_name = pool.thread_name.clone();
      let gate = Arc::new((Mutex::new(false), Condvar::new()));
      let entered = Arc::new(AtomicUsize::new(0));
      let mut peak = 0usize;
      let mut lookups = 0usize;
      // 50 waves of 4 probes; shared permits cap blocked resolvers to 4 total.
      for wave in 0..50usize {
         let shutdown = Arc::new(AtomicBool::new(false));
         let mut callers = Vec::new();
         for i in 0..4usize {
            let gate = Arc::clone(&gate);
            let entered = Arc::clone(&entered);
            let pool = Arc::clone(&pool);
            let shutdown = Arc::clone(&shutdown);
            lookups += 1;
            callers.push(thread::spawn(move || {
               super::resolve_with_pool(
                  &pool,
                  &format!("blackhole-{wave}-{i}.invalid:18000"),
                  "blackhole",
                  Instant::now() + Duration::from_secs(5),
                  &shutdown,
                  move |_address: String| {
                     entered.fetch_add(1, Ordering::SeqCst);
                     block_on_gate(&gate)
                  },
               )
            }));
         }
         if wave == 0 {
            assert!(
               wait_until(Duration::from_secs(2), || entered.load(Ordering::SeqCst)
                  >= 4),
               "the first wave's resolvers must block before the wave is torn down"
            );
         }
         shutdown.store(true, Ordering::Release);
         for caller in callers {
            let _ = caller.join();
         }
         peak = peak.max(dns_resolver_thread_count(&thread_name));
      }

      assert_eq!(lookups, 200, "test must exercise 200 lookups");
      assert!(
         entered.load(Ordering::SeqCst) >= 1,
         "at least one resolver must actually have started, or this proves nothing"
      );

      {
         let (lock, condvar) = &*gate;
         *lock.lock().unwrap() = true;
         condvar.notify_all();
      }
      assert!(
         wait_until(Duration::from_secs(3), || {
            dns_resolver_thread_count(&thread_name) == 0
         }),
         "released resolvers must exit once the gate opens"
      );

      assert!(
         peak <= super::DNS_MAX_CONCURRENT,
         "DNS resolver threads exceeded the hard cap after caller deadlines: peak {peak}"
      );

      let never = AtomicBool::new(false);
      let good = super::resolve_with_pool(
         &pool,
         "good.invalid:18000",
         "good",
         Instant::now() + Duration::from_secs(2),
         &never,
         |_| Ok(vec!["127.0.0.1:1234".parse().unwrap()]),
      );
      assert_eq!(
         good,
         vec!["127.0.0.1:1234".parse().unwrap()],
         "a good lookup must succeed once slots are free"
      );
   }

   #[cfg(target_os = "linux")]
   #[test]
   fn saturated_dns_pool_fails_fast_and_recovers_when_a_slot_frees() {
      use std::sync::atomic::AtomicUsize;
      use std::sync::{Arc, Condvar, Mutex};
      let _guard = dns_test_guard();
      let pool = super::DnsPool::new();
      let thread_name = pool.thread_name.clone();
      let gate = Arc::new((Mutex::new(false), Condvar::new()));
      let entered = Arc::new(AtomicUsize::new(0));
      let shutdown = Arc::new(AtomicBool::new(false));
      let mut callers = Vec::new();
      for i in 0..super::DNS_MAX_CONCURRENT {
         let gate = Arc::clone(&gate);
         let entered = Arc::clone(&entered);
         let pool = Arc::clone(&pool);
         let shutdown = Arc::clone(&shutdown);
         callers.push(thread::spawn(move || {
            super::resolve_with_pool(
               &pool,
               &format!("blackhole-{i}.invalid:18000"),
               "blackhole",
               Instant::now() + Duration::from_secs(5),
               &shutdown,
               move |_address: String| {
                  entered.fetch_add(1, Ordering::SeqCst);
                  block_on_gate(&gate)
               },
            )
         }));
      }
      // Wait until every slot is held by a resolver that has actually entered
      // its gate, rather than relying on a fixed startup grace period.
      assert!(
         wait_until(Duration::from_secs(2), || {
            entered.load(Ordering::SeqCst) >= super::DNS_MAX_CONCURRENT
               && dns_resolver_thread_count(&thread_name) >= super::DNS_MAX_CONCURRENT
         }),
         "all slots must be held by running resolvers"
      );

      let never = AtomicBool::new(false);
      let started = Instant::now();
      let saturated = super::resolve_with_pool(
         &pool,
         "good.invalid:18000",
         "good",
         Instant::now() + Duration::from_secs(2),
         &never,
         |_| Ok(vec!["127.0.0.1:1234".parse().unwrap()]),
      );
      let elapsed = started.elapsed();
      assert!(
         saturated.is_empty(),
         "a lookup with every slot held by a blocked resolver must fail fast, not spawn another thread"
      );
      assert!(
         elapsed < Duration::from_millis(500),
         "saturated admission must fail fast, took {elapsed:?}"
      );

      shutdown.store(true, Ordering::Release);
      for caller in callers {
         let _ = caller.join();
      }
      {
         let (lock, condvar) = &*gate;
         *lock.lock().unwrap() = true;
         condvar.notify_all();
      }
      assert!(
         wait_until(Duration::from_secs(3), || {
            dns_resolver_thread_count(&thread_name) == 0
         }),
         "released resolvers must exit once the gate opens"
      );

      let never = AtomicBool::new(false);
      let good = super::resolve_with_pool(
         &pool,
         "good.invalid:18000",
         "good",
         Instant::now() + Duration::from_secs(2),
         &never,
         |_| Ok(vec!["127.0.0.1:1234".parse().unwrap()]),
      );
      assert_eq!(
         good,
         vec!["127.0.0.1:1234".parse().unwrap()],
         "a good lookup must succeed once a slot is free again"
      );
   }

   #[cfg(target_os = "linux")]
   #[test]
   fn dropping_dns_pool_with_a_blocked_lookup_returns_within_bound() {
      use std::sync::atomic::AtomicUsize;
      use std::sync::mpsc;
      use std::sync::{Arc, Condvar, Mutex};
      let _guard = dns_test_guard();
      let gate = Arc::new((Mutex::new(false), Condvar::new()));
      let entered = Arc::new(AtomicUsize::new(0));
      let pool = super::DnsPool::new();
      let thread_name = pool.thread_name.clone();
      let (tx, rx) = mpsc::channel();
      let lookup_gate = Arc::clone(&gate);
      let lookup_entered = Arc::clone(&entered);
      let cancel = Arc::new(AtomicBool::new(false));
      let lookup_cancel = Arc::clone(&cancel);
      // The lookup thread owns the last pool reference, so its explicit drop
      // is the one that runs `DnsPool::drop`, which we time.
      let lookup = thread::spawn(move || {
         let _ = super::resolve_with_pool(
            &pool,
            "blocked.invalid:18000",
            "blocked",
            Instant::now() + Duration::from_secs(5),
            &lookup_cancel,
            move |_address: String| {
               lookup_entered.fetch_add(1, Ordering::SeqCst);
               block_on_gate(&lookup_gate)
            },
         );
         let started = Instant::now();
         drop(pool);
         let _ = tx.send(started.elapsed());
      });

      assert!(
         wait_until(Duration::from_secs(2), || {
            entered.load(Ordering::SeqCst) >= 1
         }),
         "the resolver must be blocked before the pool is dropped"
      );
      cancel.store(true, Ordering::Release);

      let elapsed = match rx.recv_timeout(Duration::from_secs(3)) {
         Ok(elapsed) => elapsed,
         Err(_) => {
            // Release the baseline pool's unbounded join before failing so the
            // test process does not leave the stuck worker behind.
            let (lock, condvar) = &*gate;
            *lock.lock().unwrap() = true;
            condvar.notify_all();
            let _ = lookup.join();
            panic!("dropping the pool with a blocked lookup did not return in time");
         }
      };

      {
         let (lock, condvar) = &*gate;
         *lock.lock().unwrap() = true;
         condvar.notify_all();
      }
      let _ = lookup.join();
      assert!(
         elapsed < Duration::from_secs(1),
         "pool drop must return within its short bound even with a blocked resolver, took {elapsed:?}"
      );
      assert!(
         wait_until(Duration::from_secs(3), || {
            dns_resolver_thread_count(&thread_name) == 0
         }),
         "the detached resolver must exit after the gate opens"
      );
   }

   #[cfg(target_os = "linux")]
   #[test]
   fn dropping_and_recreating_pools_keeps_total_resolver_threads_capped() {
      use std::sync::atomic::AtomicUsize;
      use std::sync::{Arc, Condvar, Mutex};
      let _guard = dns_test_guard();
      let gate = Arc::new((Mutex::new(false), Condvar::new()));
      let entered = Arc::new(AtomicUsize::new(0));
      for i in 0..20usize {
         let pool = super::DnsPool::new();
         let shutdown = Arc::new(AtomicBool::new(false));
         let (done_tx, done_rx) = mpsc::channel();
         let lookup_gate = Arc::clone(&gate);
         let lookup_entered = Arc::clone(&entered);
         let lookup_shutdown = Arc::clone(&shutdown);
         let lookup = thread::spawn(move || {
            let _ = super::resolve_with_pool(
               &pool,
               &format!("recreated-pool-{i}.invalid:18000"),
               "recreated",
               Instant::now() + Duration::from_secs(5),
               &lookup_shutdown,
               move |_address: String| {
                  lookup_entered.fetch_add(1, Ordering::SeqCst);
                  block_on_gate(&lookup_gate)
               },
            );
            let _ = done_tx.send(());
            drop(pool);
         });
         assert!(
            wait_until(Duration::from_secs(2), || {
               entered.load(Ordering::SeqCst) > i || done_rx.try_recv().is_ok()
            }),
            "pool {i} lookup neither blocked nor failed fast"
         );
         if entered.load(Ordering::SeqCst) > i {
            shutdown.store(true, Ordering::Release);
         }
         let _ = lookup.join();
      }

      let total = dns_resolver_threads_with_prefix("fyrodb-dn");
      assert!(
         total <= super::DNS_MAX_CONCURRENT,
         "recreating pools with blocked lookups accumulated {total} resolver threads, above the cap {}",
         super::DNS_MAX_CONCURRENT
      );

      {
         let (lock, condvar) = &*gate;
         *lock.lock().unwrap() = true;
         condvar.notify_all();
      }
      assert!(
         wait_until(Duration::from_secs(5), || {
            dns_resolver_threads_with_prefix("fyrodb-dn") == 0
         }),
         "released resolvers from dropped pools must exit once the gate opens"
      );
   }

   #[cfg(target_os = "linux")]
   #[test]
   fn blocked_stderr_does_not_stall_saturated_dns_lookup() {
      use std::sync::atomic::AtomicUsize;
      use std::sync::{Arc, Condvar, Mutex};
      let _guard = dns_test_guard();
      super::LOG_SINK_BLOCKED.store(true, Ordering::SeqCst);
      super::log_async("test: blocking the log sink".to_owned());
      assert!(
         wait_until(Duration::from_secs(2), || {
            super::LOG_SINK_ENTERED.load(Ordering::Acquire)
         }),
         "the asynchronous logger must reach its blocked sink"
      );

      let pool = super::DnsPool::new();
      let thread_name = pool.thread_name.clone();
      let gate = Arc::new((Mutex::new(false), Condvar::new()));
      let entered = Arc::new(AtomicUsize::new(0));
      let shutdown = Arc::new(AtomicBool::new(false));
      let mut callers = Vec::new();
      for i in 0..super::DNS_MAX_CONCURRENT {
         let gate = Arc::clone(&gate);
         let entered = Arc::clone(&entered);
         let pool = Arc::clone(&pool);
         let shutdown = Arc::clone(&shutdown);
         callers.push(thread::spawn(move || {
            super::resolve_with_pool(
               &pool,
               &format!("blocked-stderr-{i}.invalid:18000"),
               "blocked-stderr",
               Instant::now() + Duration::from_secs(5),
               &shutdown,
               move |_address: String| {
                  entered.fetch_add(1, Ordering::SeqCst);
                  block_on_gate(&gate)
               },
            )
         }));
      }
      assert!(
         wait_until(Duration::from_secs(2), || {
            entered.load(Ordering::SeqCst) >= super::DNS_MAX_CONCURRENT
         }),
         "all slots must be held before exercising the blocked stderr sink"
      );

      let never = AtomicBool::new(false);
      let started = Instant::now();
      let result = super::resolve_with_pool(
         &pool,
         "blocked-stderr-saturated.invalid:18000",
         "blocked-stderr",
         Instant::now() + Duration::from_secs(2),
         &never,
         |_| panic!("a saturated lookup must not spawn a resolver"),
      );
      let elapsed = started.elapsed();
      assert!(result.is_empty(), "a saturated lookup must fail closed");
      assert!(
         elapsed < Duration::from_millis(500),
         "a blocked stderr sink stalled the lookup for {elapsed:?}"
      );

      shutdown.store(true, Ordering::Release);
      for caller in callers {
         let _ = caller.join();
      }
      {
         let (lock, condvar) = &*gate;
         *lock.lock().unwrap() = true;
         condvar.notify_all();
      }
      assert!(
         wait_until(Duration::from_secs(3), || {
            dns_resolver_thread_count(&thread_name) == 0
         }),
         "released resolvers must exit once the gate opens"
      );
   }
}
