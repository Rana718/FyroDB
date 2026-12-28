use foldhash::HashSet;
use std::io::{self, Write};
use std::sync::Arc;

use crate::handler::net::Stream;

use crate::pubsub::{PubSub, SubSlot, WorkerNotifier};
use crate::storage::store::Store;
use crate::utils::parser::{ParseResult, RespParser};

use super::dispatch::dispatch;
use super::subscription::do_full_unsubscribe;

#[cfg(feature = "bench-tools")]
use std::sync::atomic::{AtomicBool, Ordering};

#[cfg(feature = "bench-tools")]
static NULL_STORE: AtomicBool = AtomicBool::new(false);
#[cfg(feature = "bench-tools")]
static RAW_ARRIVAL_ONLY: AtomicBool = AtomicBool::new(false);
#[cfg(feature = "bench-tools")]
static RAW_ARRIVAL_BYTES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

#[inline(always)]
pub fn is_null_store() -> bool {
   #[cfg(feature = "bench-tools")]
   return NULL_STORE.load(Ordering::Relaxed);
   #[cfg(not(feature = "bench-tools"))]
   false
}

#[cfg(feature = "bench-tools")]
pub fn set_null_store(val: bool) {
   NULL_STORE.store(val, Ordering::Relaxed);
}

#[cfg(feature = "bench-tools")]
#[inline(always)]
pub fn is_raw_arrival_only() -> bool {
   RAW_ARRIVAL_ONLY.load(Ordering::Relaxed)
}

#[cfg(feature = "bench-tools")]
pub fn set_raw_arrival_only(val: bool) {
   RAW_ARRIVAL_ONLY.store(val, Ordering::Relaxed);
}

#[cfg(feature = "bench-tools")]
#[inline(always)]
pub fn get_raw_arrival_bytes() -> u64 {
   RAW_ARRIVAL_BYTES.load(Ordering::Relaxed)
}

#[cfg(feature = "bench-tools")]
pub fn reset_raw_arrival_bytes() {
   RAW_ARRIVAL_BYTES.store(0, Ordering::Relaxed);
}

#[cfg(feature = "bench-tools")]
#[inline(always)]
pub fn record_raw_arrival(bytes: usize) {
   RAW_ARRIVAL_BYTES.fetch_add(bytes as u64, Ordering::Relaxed);
}

static OUTPUT_LIMIT: std::sync::atomic::AtomicUsize =
   std::sync::atomic::AtomicUsize::new(usize::MAX);

/// Unsent reply bytes at which a client is disconnected; `0` for no limit.
/// Applies to connections made from now on.
pub fn set_output_limit(bytes: usize) {
   let limit = if bytes == 0 { usize::MAX } else { bytes };
   OUTPUT_LIMIT.store(limit, std::sync::atomic::Ordering::Relaxed);
}

pub(crate) const SUB_WRITE_BATCH_BYTES: usize = 256 * 1024;
const RETAINED_WRITE_BUFFER: usize = 18 * 1024;

mod bulk;
mod coalesce;
mod collection_run;
pub(crate) mod fast_path;
mod migrate;
pub mod park;
mod prefetch;
mod read_run;
mod sock;
mod string_ops;
mod transaction;

use coalesce::*;
use collection_run::*;
use fast_path::*;
use read_run::dispatch_read_run;
use string_ops::*;

pub enum ConnMode {
   Normal,
   Transaction(Box<transaction::Transaction>),
   Subscribed {
      slot: Arc<SubSlot>,
      channels: Box<Channels>,
   },
}

#[derive(Default)]
pub struct Channels {
   pub(crate) keys: HashSet<Arc<str>>,
   pub(crate) patterns: HashSet<Arc<str>>,
   pub(crate) transaction: Option<Box<transaction::Transaction>>,
}

impl std::ops::Deref for Channels {
   type Target = HashSet<Arc<str>>;
   fn deref(&self) -> &Self::Target {
      &self.keys
   }
}

impl std::ops::DerefMut for Channels {
   fn deref_mut(&mut self) -> &mut Self::Target {
      &mut self.keys
   }
}

pub struct Conn<'a> {
   pub stream: Stream,
   pub parser: RespParser,
   pub store: &'a Arc<Store>,
   pub pubsub: &'a PubSub,
   pub write_offset: usize,
   pub mode: ConnMode,
   pub token: usize,
   pub notifier: &'a Arc<WorkerNotifier>,
   pub auth_required: Option<&'a str>,
   pub authenticated: bool,
   pub asking: bool,
   /// `READONLY`: a replica may answer reads for its primary.
   pub readonly: bool,
   pub writable_registered: bool,
   /// The client sent `HELLO 3`.
   pub resp3: bool,
   /// Where replies begin that are still RESP2, and what they become. `usize::MAX`
   /// outside of command processing and for RESP2 clients.
   reply_from: usize,
   reply_shape: crate::utils::resp3::Shape,
   /// The client will send nothing more; its replies may still be due.
   pub peer_closed: bool,
   /// The last read stopped at its budget, so the socket may hold more.
   pub read_again: bool,
   /// Counts it for its worker.
   pub(crate) place: Option<crate::handler::net::Place>,
   /// What `read_early` got from the socket, until the connection has its turn.
   early: Option<io::Result<(usize, usize)>>,
   /// Bytes of the last read that got any.
   last_read: usize,
   output_limit: usize,
   /// Passed the output limit once: replies may be missing, so it must close.
   over_limit: bool,
   pub worker: usize,
   /// Process-unique id (tokens are recycled; this is not).
   pub uid: u64,
   /// Set while the current command waits off-worker or on a key.
   pub park: Option<park::Parked>,
   pub(crate) prefetch: Option<Box<prefetch::PrefetchState>>,
   local_primary: bool,
   local_index: usize,
   /// The place of the node whose data this one has: its own or its primary's.
   source_index: usize,
   topology_cache: Option<(
      u64,
      Arc<crate::cluster::Topology>,
      Arc<crate::cluster::RoutingTable>,
   )>,
}

impl<'a> Conn<'a> {
   pub fn new(
      stream: Stream,
      store: &'a Arc<Store>,
      pubsub: &'a PubSub,
      token: usize,
      notifier: &'a Arc<WorkerNotifier>,
      auth: Option<&'a str>,
      worker: usize,
   ) -> Self {
      store.client_connected();
      let authenticated = auth.is_none();
      let parser = RespParser::new();
      Self {
         stream,
         parser,
         store,
         pubsub,
         write_offset: 0,
         mode: ConnMode::Normal,
         token,
         notifier,
         auth_required: auth,
         authenticated,
         asking: false,
         readonly: false,
         writable_registered: false,
         resp3: false,
         reply_from: usize::MAX,
         reply_shape: crate::utils::resp3::Shape::Plain,
         peer_closed: false,
         read_again: false,
         place: None,
         early: None,
         last_read: 0,
         output_limit: OUTPUT_LIMIT.load(std::sync::atomic::Ordering::Relaxed),
         over_limit: false,
         worker,
         uid: park::next_uid(),
         park: None,
         prefetch: None,
         local_primary: false,
         local_index: usize::MAX,
         source_index: usize::MAX,
         topology_cache: None,
      }
   }

   /// Bring the cached topology up to date. One `Acquire` load in the steady
   /// state; only a version change pays for the lock and `Arc` clones.
   #[inline]
   fn refresh_topology(&mut self) {
      let state = self.store.cluster_state_ref();
      let cached = self
         .topology_cache
         .as_ref()
         .map_or(0, |(version, ..)| *version);
      if let Some(fresh) = state.topology_if_newer(cached) {
         let local_id = &self.store.cluster.local_id;
         let local = fresh.1.nodes.iter().position(|node| node.id == *local_id);
         self.local_index = local.unwrap_or(usize::MAX);
         self.local_primary =
            local.is_some_and(|at| fresh.1.nodes[at].role == crate::cluster::NodeRole::Primary);
         self.source_index = local
            .and_then(|at| fresh.1.nodes[at].replica_of.as_ref())
            .and_then(|primary| fresh.1.nodes.iter().position(|node| node.id == *primary))
            .unwrap_or(self.local_index);
         self.topology_cache = Some(fresh);
      }
   }

   /// Whether the cached topology lets this node answer for `key` right away.
   #[inline]
   fn serves(&self, key: &[u8]) -> bool {
      let slot = crate::cluster::hash_slot(key);
      let (_, routing) = self.cached_topology();
      let index = if self.readonly {
         self.source_index
      } else {
         self.local_index
      };
      routing.owner_index(slot) == Some(index) && !self.store.cluster_state_ref().is_migrating(slot)
   }

   #[inline]
   fn cached_topology(&self) -> (&crate::cluster::Topology, &crate::cluster::RoutingTable) {
      let (_, topology, routing) = self
         .topology_cache
         .as_ref()
         .expect("refresh_topology must run first");
      (topology.as_ref(), routing.as_ref())
   }
}

impl Drop for Conn<'_> {
   fn drop(&mut self) {
      self.unblock();
      do_full_unsubscribe(self);
      self.store.client_disconnected();
   }
}

#[inline(always)]
pub(super) unsafe fn part_bytes<'a>(part: (*const u8, usize)) -> &'a [u8] {
   unsafe { std::slice::from_raw_parts(part.0, part.1) }
}

/// A key, which may be any bytes; see [`crate::storage::key_str`].
#[inline(always)]
pub(super) fn part_key<'a>(part: (*const u8, usize)) -> &'a str {
   crate::storage::key_str(unsafe { part_bytes(part) })
}

#[inline(always)]
pub(super) fn part_str<'a>(out: &mut Vec<u8>, part: (*const u8, usize)) -> Option<&'a str> {
   let bytes: &'a [u8] = unsafe { part_bytes(part) };
   match std::str::from_utf8(bytes) {
      Ok(s) => Some(s),
      Err(_) => {
         crate::utils::resp::write_err(out, "invalid UTF-8 in request");
         None
      }
   }
}
