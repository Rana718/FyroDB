use arc_swap::ArcSwapOption;
use crossbeam_queue::SegQueue;
use foldhash::fast::RandomState;
use hashbrown::HashMap;
use mio::Waker;
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

#[path = "signal.rs"]
mod signal;

pub(crate) const PATTERN_FLAG: u64 = 1 << 63;
const FANOUT_LIMIT: usize = 64 * 1024 * 1024;
const SUBSCRIBER_LIMIT: usize = 32 * 1024 * 1024;
const OVERFLOW: usize = 1 << (usize::BITS - 1);

pub struct FanEntry {
   pub channel: Arc<str>,
   pub frame: Arc<[u8]>,
   epoch: u64,
}

impl FanEntry {
   pub fn new(channel: Arc<str>, frame: Arc<[u8]>, generation: u64, pattern: bool) -> Self {
      assert_eq!(generation & PATTERN_FLAG, 0);
      Self {
         channel,
         frame,
         epoch: generation | if pattern { PATTERN_FLAG } else { 0 },
      }
   }
   pub(crate) fn generation(&self) -> u64 {
      self.epoch & !PATTERN_FLAG
   }
   pub(crate) fn is_pattern(&self) -> bool {
      self.epoch & PATTERN_FLAG != 0
   }
   pub(crate) fn same_subscription(&self, other: &Self) -> bool {
      self.epoch == other.epoch && self.channel == other.channel
   }
   fn charge(&self) -> usize {
      self
         .frame
         .len()
         .saturating_add(std::mem::size_of::<Self>() + std::mem::size_of::<usize>())
   }
}

pub enum Completion {
   Reply {
      token: usize,
      uid: u64,
      bytes: Vec<u8>,
   },
   Retry {
      token: usize,
      uid: u64,
   },
}

#[derive(Clone, Copy)]
pub(crate) struct Subscriber {
   pub token: usize,
   pub generation: u64,
}

type Members = SmallVec<[Subscriber; 1]>;
/// Channel names are client-chosen. A hasher seeded with a constant from the
/// source lets anyone compute colliding names offline and degrade lookups to
/// linear probing (hash flooding); `RandomState` seeds from the process's
/// random seed instead.
type SubMap = HashMap<Arc<str>, Members, RandomState>;
const SUB_SHARDS: usize = 64;
const SUB_PROMOTION_THRESHOLD: usize = 64;

#[derive(Clone)]
pub(crate) struct Subscriptions {
   hasher: RandomState,
   shards: [Arc<SubMap>; SUB_SHARDS],
   len: usize,
}
impl Subscriptions {
   fn new() -> Self {
      let hasher = RandomState::default();
      let empty = Arc::new(HashMap::with_hasher(hasher.clone()));
      Self {
         shards: std::array::from_fn(|_| Arc::clone(&empty)),
         hasher,
         len: 0,
      }
   }

   fn hash_name(&self, name: &str) -> u64 {
      std::hash::BuildHasher::hash_one(&self.hasher, name)
   }

   fn shard_of(&self, name: &str) -> usize {
      self.hash_name(name) as usize % SUB_SHARDS
   }

   pub(crate) fn get(&self, name: &str) -> Option<&Members> {
      self.shards[self.shard_of(name)].get(name)
   }

   fn get_mut(&mut self, name: &str) -> Option<&mut Members> {
      let hash = self.hash_name(name);
      let shard = hash as usize % SUB_SHARDS;
      let matches_name = |key: &Arc<str>| key.as_ref() == name;

      if Arc::strong_count(&self.shards[shard]) == 1 && Arc::weak_count(&self.shards[shard]) == 0 {
         let map = Arc::get_mut(&mut self.shards[shard]).unwrap();
         return match map.raw_entry_mut().from_hash(hash, matches_name) {
            hashbrown::hash_map::RawEntryMut::Occupied(entry) => Some(entry.into_mut()),
            hashbrown::hash_map::RawEntryMut::Vacant(_) => None,
         };
      }

      if self.shards[shard]
         .raw_entry()
         .from_hash(hash, matches_name)
         .is_none()
      {
         return None;
      }

      match Arc::make_mut(&mut self.shards[shard])
         .raw_entry_mut()
         .from_hash(hash, |key| key.as_ref() == name)
      {
         hashbrown::hash_map::RawEntryMut::Occupied(entry) => Some(entry.into_mut()),
         hashbrown::hash_map::RawEntryMut::Vacant(_) => None,
      }
   }

   fn entry_or_default(&mut self, name: Arc<str>) -> &mut Members {
      let index = self.shard_of(name.as_ref());
      let shards = &mut self.shards;
      let len = &mut self.len;
      match Arc::make_mut(&mut shards[index]).entry(name) {
         hashbrown::hash_map::Entry::Occupied(entry) => entry.into_mut(),
         hashbrown::hash_map::Entry::Vacant(entry) => {
            *len += 1;
            entry.insert(Members::new())
         }
      }
   }

   fn remove(&mut self, name: &str) {
      let index = self.shard_of(name);
      if self.shards[index].contains_key(name) {
         Arc::make_mut(&mut self.shards[index]).remove(name);
         self.len -= 1;
      }
   }

   fn remove_member(&mut self, name: &str, token: usize) {
      let index = self.shard_of(name);
      if !self.shards[index]
         .get(name)
         .is_some_and(|members| members.iter().any(|member| member.token == token))
      {
         return;
      }
      let remove = {
         let map = Arc::make_mut(&mut self.shards[index]);
         map.get_mut(name).is_some_and(|members| {
            members.retain(|member| member.token != token);
            members.is_empty()
         })
      };
      if remove {
         self.remove(name);
      }
   }

   fn is_empty(&self) -> bool {
      self.len == 0
   }

   #[cfg(test)]
   fn len(&self) -> usize {
      self.len
   }
}

#[derive(Clone)]
pub(crate) enum LocalSubscriptionMap {
   Empty,
   One(Arc<str>, Members),
   Small(Arc<SubMap>),
   Sharded(Box<Subscriptions>),
}
impl LocalSubscriptionMap {
   fn new() -> Self {
      Self::Empty
   }

   pub(crate) fn get(&self, name: &str) -> Option<&Members> {
      match self {
         Self::Empty => None,
         Self::One(key, members) => (key.as_ref() == name).then_some(members),
         Self::Small(map) => map.get(name),
         Self::Sharded(map) => map.get(name),
      }
   }

   fn get_mut(&mut self, name: &str) -> Option<&mut Members> {
      match self {
         Self::Empty => None,
         Self::One(key, members) => (key.as_ref() == name).then_some(members),
         Self::Small(map) => {
            if !map.contains_key(name) {
               return None;
            }
            Arc::make_mut(map).get_mut(name)
         }
         Self::Sharded(map) => map.get_mut(name),
      }
   }

   fn entry(&mut self, name: Arc<str>) -> &mut Members {
      if matches!(self, Self::Empty) {
         *self = Self::One(name, Members::new());
         let Self::One(_, members) = self else {
            unreachable!()
         };
         return members;
      }
      if matches!(self, Self::One(key, _) if key.as_ref() != name.as_ref()) {
         let Self::One(key, members) = std::mem::replace(self, Self::Empty) else {
            unreachable!()
         };
         let mut map = HashMap::with_hasher(RandomState::default());
         map.insert(key, members);
         *self = Self::Small(Arc::new(map));
      }
      let promote = match self {
         Self::Small(map) if map.len() >= SUB_PROMOTION_THRESHOLD => {
            !map.contains_key(name.as_ref())
         }
         _ => false,
      };
      if promote {
         self.promote();
      }
      match self {
         Self::Empty => unreachable!(),
         Self::One(_, members) => members,
         Self::Small(map) => Arc::make_mut(map).entry(name).or_default(),
         Self::Sharded(map) => map.entry_or_default(name),
      }
   }

   fn remove_member(&mut self, name: &str, token: usize) {
      match self {
         Self::Empty => {}
         Self::One(key, members) => {
            if key.as_ref() == name {
               members.retain(|member| member.token != token);
               if members.is_empty() {
                  *self = Self::Empty;
               }
            }
         }
         Self::Small(map) => {
            if !map
               .get(name)
               .is_some_and(|members| members.iter().any(|member| member.token == token))
            {
               return;
            }
            let map = Arc::make_mut(map);
            let remove = map.get_mut(name).is_some_and(|members| {
               members.retain(|member| member.token != token);
               members.is_empty()
            });
            if remove {
               map.remove(name);
            }
         }
         Self::Sharded(map) => map.remove_member(name, token),
      }
   }

   fn is_empty(&self) -> bool {
      match self {
         Self::Empty => true,
         Self::One(_, _) => false,
         Self::Small(map) => map.is_empty(),
         Self::Sharded(map) => map.is_empty(),
      }
   }

   #[cfg(test)]
   fn len(&self) -> usize {
      match self {
         Self::Empty => 0,
         Self::One(_, _) => 1,
         Self::Small(map) => map.len(),
         Self::Sharded(map) => map.len(),
      }
   }

   fn promote(&mut self) {
      let Self::Small(map) = self else {
         return;
      };
      let mut sharded = Subscriptions::new();
      for (name, members) in Arc::make_mut(map).drain() {
         *sharded.entry_or_default(name) = members;
      }
      *self = Self::Sharded(Box::new(sharded));
   }
}

#[derive(Clone)]
pub(crate) struct LocalSubscriptions {
   pub channels: LocalSubscriptionMap,
   pub patterns: LocalSubscriptionMap,
}
impl LocalSubscriptions {
   fn new() -> Self {
      Self {
         channels: LocalSubscriptionMap::new(),
         patterns: LocalSubscriptionMap::new(),
      }
   }
}

pub struct WorkerNotifier {
   pub pending: SegQueue<usize>,
   pub(crate) fanout: SegQueue<FanEntry>,
   pub completions: SegQueue<Completion>,
   completion_pending: AtomicBool,
   local_subs: ArcSwapOption<LocalSubscriptions>,
   sub_mu: Mutex<()>,
   pub waker: Arc<Waker>,
   worker_index: usize,
   wake_pending: AtomicBool,
   fanout_pending: AtomicBool,
   fanout_bytes: AtomicUsize,
   fanout_overflow: AtomicBool,
}

impl WorkerNotifier {
   pub fn new(waker: Arc<Waker>, worker_index: usize) -> Arc<Self> {
      Arc::new(Self {
         pending: SegQueue::new(),
         fanout: SegQueue::new(),
         completions: SegQueue::new(),
         completion_pending: AtomicBool::new(false),
         local_subs: ArcSwapOption::const_empty(),
         sub_mu: Mutex::new(()),
         waker,
         worker_index,
         wake_pending: AtomicBool::new(false),
         fanout_pending: AtomicBool::new(false),
         fanout_bytes: AtomicUsize::new(0),
         fanout_overflow: AtomicBool::new(false),
      })
   }

   #[inline(always)]
   pub fn worker_index(&self) -> usize {
      self.worker_index
   }

   #[allow(clippy::collapsible_if)]
   #[inline]
   pub fn notify(&self, token: usize) {
      self.pending.push(token);
      if !signal::arm(&self.wake_pending) {
         let _ = self.waker.wake();
      }
   }

   #[allow(clippy::collapsible_if)]
   #[inline]
   pub fn complete(&self, completion: Completion) {
      self.completions.push(completion);
      if !signal::arm(&self.completion_pending) {
         let _ = self.waker.wake();
      }
   }

   pub fn drain_completions(&self, out: &mut Vec<Completion>) {
      loop {
         while let Some(completion) = self.completions.pop() {
            out.push(completion);
         }
         signal::disarm(&self.completion_pending);
         if self.completions.is_empty() || signal::arm(&self.completion_pending) {
            return;
         }
      }
   }

   #[allow(clippy::collapsible_if)]
   #[inline]
   pub fn notify_fanout(&self, entry: FanEntry) {
      let charge = entry.charge();
      if self
         .fanout_bytes
         .try_update(Ordering::AcqRel, Ordering::Relaxed, |bytes| {
            bytes.checked_add(charge).filter(|n| *n <= FANOUT_LIMIT)
         })
         .is_err()
      {
         if !self.fanout_overflow.swap(true, Ordering::AcqRel) {
            let _ = self.waker.wake();
         }
         return;
      }
      self.fanout.push(entry);
      if !signal::arm(&self.fanout_pending) {
         let _ = self.waker.wake();
      }
   }

   pub fn drain_fanout(&self, f: impl FnMut(FanEntry)) -> usize {
      self.drain_fanout_limit(usize::MAX, usize::MAX, f)
   }

   pub(crate) fn drain_fanout_limit(
      &self,
      max_entries: usize,
      max_bytes: usize,
      mut f: impl FnMut(FanEntry),
   ) -> usize {
      let mut seen = 0usize;
      let mut bytes = 0usize;
      // Fold freed byte charges into one atomic release per drain.
      let mut freed = 0usize;
      macro_rules! settle_return {
         () => {
            if freed != 0 {
               self.fanout_bytes.fetch_sub(freed, Ordering::Release);
            }
            return seen;
         };
      }
      loop {
         while seen < max_entries && bytes < max_bytes {
            let Some(entry) = self.fanout.pop() else {
               break;
            };
            let charge = entry.charge();
            freed += charge;
            seen += 1;
            bytes = bytes.saturating_add(charge);
            f(entry);
         }
         signal::disarm(&self.fanout_pending);
         if self.fanout.is_empty() {
            settle_return!();
         }
         if seen >= max_entries || bytes >= max_bytes {
            if !signal::arm(&self.fanout_pending) {
               let _ = self.waker.wake();
            }
            settle_return!();
         }
         if signal::arm(&self.fanout_pending) {
            settle_return!();
         }
      }
   }

   pub(crate) fn take_fanout_overflow(&self) -> bool {
      self.fanout_overflow.swap(false, Ordering::AcqRel)
   }

   pub fn local_subscribers(&self, channel: &str) -> Option<Vec<usize>> {
      let guard = self.local_subs.load();
      guard
         .as_ref()
         .and_then(|subs| subs.channels.get(channel))
         .map(|members| members.iter().map(|member| member.token).collect())
   }

   pub(crate) fn with_local_subs<R>(&self, f: impl FnOnce(Option<&LocalSubscriptions>) -> R) -> R {
      let guard = self.local_subs.load();
      f(guard.as_deref())
   }

   pub fn register_local(&self, channel: &str, token: usize) {
      let _lock = self.sub_mu.lock();
      let mut subs = self
         .local_subs
         .load()
         .as_ref()
         .map(|s| (**s).clone())
         .unwrap_or_else(LocalSubscriptions::new);
      if let Some(members) = subs.channels.get_mut(channel) {
         if !members.iter().any(|m| m.token == token) {
            members.push(Subscriber {
               token,
               generation: 0,
            });
         }
      } else {
         subs.channels.entry(Arc::from(channel)).push(Subscriber {
            token,
            generation: 0,
         });
      }
      self.local_subs.store(Some(Arc::new(subs)));
   }

   pub(crate) fn register_subscription(
      &self,
      name: Arc<str>,
      token: usize,
      generation: u64,
      pattern: bool,
   ) {
      let _lock = self.sub_mu.lock();
      let mut subs = self
         .local_subs
         .load()
         .as_ref()
         .map(|s| (**s).clone())
         .unwrap_or_else(LocalSubscriptions::new);
      let map = if pattern {
         &mut subs.patterns
      } else {
         &mut subs.channels
      };
      let members = map.entry(name);
      if let Some(member) = members.iter_mut().find(|member| member.token == token) {
         member.generation = generation;
      } else {
         members.push(Subscriber { token, generation });
      }
      self.local_subs.store(Some(Arc::new(subs)));
   }

   pub fn unregister_local(&self, channel: &str, token: usize) {
      self.unregister_subscription(channel, token, false);
   }

   pub(crate) fn unregister_subscription(&self, name: &str, token: usize, pattern: bool) {
      let _lock = self.sub_mu.lock();
      let Some(guard) = self.local_subs.load_full() else {
         return;
      };
      let mut subs = (*guard).clone();
      let map = if pattern {
         &mut subs.patterns
      } else {
         &mut subs.channels
      };
      map.remove_member(name, token);
      if subs.channels.is_empty() && subs.patterns.is_empty() {
         self.local_subs.store(None);
      } else {
         self.local_subs.store(Some(Arc::new(subs)));
      }
   }

   #[inline]
   pub fn drain_pending_into(&self, out: &mut Vec<usize>) {
      loop {
         while let Some(token) = self.pending.pop() {
            out.push(token);
         }
         signal::disarm(&self.wake_pending);
         if self.pending.is_empty() || signal::arm(&self.wake_pending) {
            return;
         }
      }
   }
}

pub struct SubSlot {
   pub token: usize,
   queue: SegQueue<Arc<[u8]>>,
   notify_pending: AtomicBool,
   notifier: Arc<WorkerNotifier>,
   queued_bytes: AtomicUsize,
}

impl SubSlot {
   pub fn new(token: usize, notifier: Arc<WorkerNotifier>) -> Self {
      Self {
         token,
         queue: SegQueue::new(),
         notify_pending: AtomicBool::new(false),
         notifier,
         queued_bytes: AtomicUsize::new(0),
      }
   }
   #[inline(always)]
   pub fn notifier(&self) -> &Arc<WorkerNotifier> {
      &self.notifier
   }

   #[inline]
   pub fn push(&self, msg: Arc<[u8]>) {
      self.push_inner(msg, true);
   }
   pub(crate) fn push_local(&self, msg: Arc<[u8]>) {
      self.push_inner(msg, false);
   }
   fn push_inner(&self, msg: Arc<[u8]>, notify: bool) {
      let charge = msg
         .len()
         .saturating_add(std::mem::size_of::<Arc<[u8]>>() + std::mem::size_of::<usize>());
      if self
         .queued_bytes
         .try_update(Ordering::AcqRel, Ordering::Relaxed, |bytes| {
            if bytes & OVERFLOW != 0 {
               None
            } else {
               bytes.checked_add(charge).filter(|n| *n <= SUBSCRIBER_LIMIT)
            }
         })
         .is_err()
      {
         if self.queued_bytes.fetch_or(OVERFLOW, Ordering::AcqRel) & OVERFLOW == 0 && notify {
            self.notifier.notify(self.token);
         }
         return;
      }
      self.queue.push(msg);
      if notify && !signal::arm(&self.notify_pending) {
         self.notifier.notify(self.token);
      }
   }

   #[inline]
   pub fn drain_into(&self, out: &mut Vec<u8>) {
      self.drain_into_limit(out, usize::MAX);
   }

   pub fn drain_into_limit(&self, out: &mut Vec<u8>, max_bytes: usize) {
      signal::disarm(&self.notify_pending);
      while let Some(msg) = self.queue.pop() {
         let charge = msg
            .len()
            .saturating_add(std::mem::size_of::<Arc<[u8]>>() + std::mem::size_of::<usize>());
         self.queued_bytes.fetch_sub(charge, Ordering::Release);
         out.extend_from_slice(&msg);
         if out.len() >= max_bytes {
            break;
         }
      }
      if !self.queue.is_empty() && !signal::arm(&self.notify_pending) {
         self.notifier.notify(self.token);
      }
   }
   #[inline]
   pub fn has_pending(&self) -> bool {
      !self.queue.is_empty()
   }
   #[inline]
   pub fn queue_len(&self) -> usize {
      self.queue.len()
   }
   pub(crate) fn limit_exceeded(&self, buffered: usize) -> bool {
      let (bytes, overflow) = self.backlog_state();
      overflow
         || bytes
            .checked_add(buffered)
            .is_none_or(|total| total > SUBSCRIBER_LIMIT)
   }
   pub(crate) fn backlog_state(&self) -> (usize, bool) {
      let state = self.queued_bytes.load(Ordering::Acquire);
      (state & !OVERFLOW, state & OVERFLOW != 0)
   }
}

impl crate::storage::blocking::Wake for WorkerNotifier {
   fn wake_retry(&self, token: usize, uid: u64) {
      self.complete(Completion::Retry { token, uid });
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   fn notifier() -> Arc<WorkerNotifier> {
      let poll = mio::Poll::new().unwrap();
      WorkerNotifier::new(
         Arc::new(Waker::new(poll.registry(), mio::Token(1)).unwrap()),
         0,
      )
   }

   fn same_shard_names(subscriptions: &Subscriptions) -> (Arc<str>, Arc<str>) {
      let mut names_by_shard: [Option<Arc<str>>; SUB_SHARDS] = std::array::from_fn(|_| None);
      for index in 0..=SUB_SHARDS {
         let name: Arc<str> = Arc::from(format!("shard-collision:{index}"));
         let shard = subscriptions.shard_of(&name);
         if let Some(existing) = names_by_shard[shard].as_ref() {
            return (Arc::clone(existing), name);
         }
         names_by_shard[shard] = Some(name);
      }
      unreachable!()
   }

   #[test]
   fn subscriber_backlogs_are_bounded_in_bytes_and_release_references() {
      let slot = SubSlot::new(1, notifier());
      let payload: Arc<[u8]> = vec![255; 10 * 1024].into();
      for _ in 0..4096 {
         slot.push(Arc::clone(&payload));
      }
      let (bytes, overflow) = slot.backlog_state();
      assert!(overflow);
      assert!(bytes <= SUBSCRIBER_LIMIT);
      assert!(slot.limit_exceeded(0));
      let mut out = Vec::new();
      while slot.has_pending() {
         out.clear();
         slot.drain_into_limit(&mut out, payload.len());
         assert_eq!(out, payload.as_ref());
      }
      assert_eq!(slot.backlog_state(), (0, true));
      assert_eq!(Arc::strong_count(&payload), 1);
   }

   #[test]
   fn fanout_budget_and_drain_limits_keep_queue_accounting_consistent() {
      let notifier = notifier();
      let payload: Arc<[u8]> = vec![0; 64 * 1024].into();
      for _ in 0..2048 {
         notifier.notify_fanout(FanEntry::new(
            Arc::from("channel"),
            Arc::clone(&payload),
            1,
            false,
         ));
      }
      assert!(notifier.fanout_bytes.load(Ordering::Acquire) <= FANOUT_LIMIT);
      assert!(notifier.take_fanout_overflow());
      assert!(!notifier.take_fanout_overflow());
      let mut seen = 0;
      let drained = notifier.drain_fanout_limit(8, 256 * 1024, |_| seen += 1);
      assert_eq!(seen, drained);
      assert!(drained <= 8);
      assert!(!notifier.fanout.is_empty());
      notifier.drain_fanout(|_| {});
      assert_eq!(notifier.fanout_bytes.load(Ordering::Acquire), 0);
      assert_eq!(Arc::strong_count(&payload), 1);
   }

   #[test]
   fn inline_map_promotes_without_changing_old_snapshot() {
      let mut subscriptions = LocalSubscriptionMap::new();
      subscriptions.entry(Arc::from("first")).push(Subscriber {
         token: 1,
         generation: 1,
      });
      assert!(matches!(&subscriptions, LocalSubscriptionMap::One(_, _)));
      let old_snapshot = subscriptions.clone();
      subscriptions.remove_member("first", 2);
      assert_eq!(subscriptions.len(), 1);
      subscriptions.entry(Arc::from("second")).push(Subscriber {
         token: 2,
         generation: 2,
      });
      assert!(matches!(&subscriptions, LocalSubscriptionMap::Small(_)));
      assert_eq!(subscriptions.len(), 2);
      assert!(old_snapshot.get("second").is_none());
      subscriptions.remove_member("first", 1);
      assert_eq!(old_snapshot.get("first").unwrap()[0].generation, 1);
      assert!(subscriptions.get("first").is_none());
      assert_eq!(subscriptions.get("second").unwrap()[0].generation, 2);
   }

   #[test]
   fn local_subscription_maps_promote_and_track_distinct_names() {
      let mut subscriptions = LocalSubscriptionMap::new();
      for token in 0..SUB_PROMOTION_THRESHOLD {
         subscriptions
            .entry(Arc::from(format!("channel:{token}")))
            .push(Subscriber {
               token,
               generation: 1,
            });
      }
      assert!(matches!(&subscriptions, LocalSubscriptionMap::Small(_)));
      assert_eq!(subscriptions.len(), SUB_PROMOTION_THRESHOLD);

      let old_snapshot = subscriptions.clone();
      subscriptions
         .entry(Arc::from("channel:0"))
         .push(Subscriber {
            token: 0,
            generation: 2,
         });
      assert_eq!(subscriptions.len(), SUB_PROMOTION_THRESHOLD);
      subscriptions
         .entry(Arc::from("channel:64"))
         .push(Subscriber {
            token: 64,
            generation: 1,
         });
      assert!(matches!(&subscriptions, LocalSubscriptionMap::Sharded(_)));
      assert_eq!(subscriptions.len(), SUB_PROMOTION_THRESHOLD + 1);
      assert!(old_snapshot.get("channel:64").is_none());
      assert_eq!(old_snapshot.len(), SUB_PROMOTION_THRESHOLD);

      subscriptions.remove_member("channel:0", 0);
      assert_eq!(subscriptions.len(), SUB_PROMOTION_THRESHOLD);
      subscriptions.remove_member("channel:0", 0);
      assert_eq!(subscriptions.len(), SUB_PROMOTION_THRESHOLD);
      for token in 1..SUB_PROMOTION_THRESHOLD {
         subscriptions.remove_member(&format!("channel:{token}"), token);
      }
      subscriptions.remove_member("channel:64", 64);
      assert!(subscriptions.is_empty());
      assert_eq!(subscriptions.len(), 0);
      assert_eq!(old_snapshot.get("channel:0").unwrap()[0].generation, 1);
   }

   #[test]
   fn sharded_get_mut_handles_unique_and_shared_hits_and_misses() {
      let mut unique = Subscriptions::new();
      let (existing, missing) = same_shard_names(&unique);
      unique
         .entry_or_default(Arc::clone(&existing))
         .push(Subscriber {
            token: 1,
            generation: 1,
         });
      let shard = unique.shard_of(&existing);
      assert_eq!(Arc::strong_count(&unique.shards[shard]), 1);

      assert!(unique.get_mut(&missing).is_none());
      assert_eq!(Arc::strong_count(&unique.shards[shard]), 1);
      unique.get_mut(&existing).unwrap().push(Subscriber {
         token: 2,
         generation: 2,
      });
      assert_eq!(unique.get(&existing).unwrap().len(), 2);

      let mut shared = Subscriptions::new();
      shared
         .entry_or_default(Arc::clone(&existing))
         .push(Subscriber {
            token: 3,
            generation: 3,
         });
      let snapshot = shared.clone();
      let shard = shared.shard_of(&existing);
      let shared_shard = Arc::as_ptr(&shared.shards[shard]);

      assert!(shared.get_mut(&missing).is_none());
      assert_eq!(Arc::as_ptr(&shared.shards[shard]), shared_shard);
      shared.get_mut(&existing).unwrap().push(Subscriber {
         token: 4,
         generation: 4,
      });
      assert!(!Arc::ptr_eq(&shared.shards[shard], &snapshot.shards[shard]));
      assert_eq!(snapshot.get(&existing).unwrap().len(), 1);
      assert_eq!(shared.get(&existing).unwrap().len(), 2);
   }

   #[test]
   fn sharded_get_mut_handles_keys_sharing_a_shard() {
      let mut subscriptions = Subscriptions::new();
      let (first, second) = same_shard_names(&subscriptions);
      assert_eq!(
         subscriptions.shard_of(&first),
         subscriptions.shard_of(&second)
      );

      subscriptions
         .entry_or_default(Arc::clone(&first))
         .push(Subscriber {
            token: 1,
            generation: 1,
         });
      subscriptions
         .entry_or_default(Arc::clone(&second))
         .push(Subscriber {
            token: 2,
            generation: 2,
         });

      subscriptions.get_mut(&first).unwrap().push(Subscriber {
         token: 3,
         generation: 3,
      });
      subscriptions.get_mut(&second).unwrap().push(Subscriber {
         token: 4,
         generation: 4,
      });

      assert_eq!(subscriptions.get(&first).unwrap()[1].token, 3);
      assert_eq!(subscriptions.get(&second).unwrap()[1].token, 4);
   }

   #[test]
   fn missing_keys_and_members_do_not_clone_shared_subscription_maps() {
      let mut small = LocalSubscriptionMap::new();
      small.entry(Arc::from("small:existing")).push(Subscriber {
         token: 1,
         generation: 1,
      });
      small.entry(Arc::from("small:other")).push(Subscriber {
         token: 2,
         generation: 1,
      });
      let small_snapshot = small.clone();
      let LocalSubscriptionMap::Small(small_map) = &small else {
         panic!("expected a small map");
      };
      let shared_small_map = Arc::clone(small_map);

      assert!(small.get_mut("small:missing").is_none());
      small.remove_member("small:missing", 1);
      small.remove_member("small:existing", 2);
      let LocalSubscriptionMap::Small(small_map) = &small else {
         panic!("expected a small map");
      };
      assert!(Arc::ptr_eq(&shared_small_map, small_map));
      assert!(small_snapshot.get("small:existing").is_some());

      let mut sharded = LocalSubscriptionMap::new();
      for token in 0..=SUB_PROMOTION_THRESHOLD {
         sharded
            .entry(Arc::from(format!("sharded:{token}")))
            .push(Subscriber {
               token,
               generation: 1,
            });
      }
      let sharded_snapshot = sharded.clone();
      let LocalSubscriptionMap::Sharded(sharded_map) = &sharded else {
         panic!("expected a sharded map");
      };
      let missing_index = sharded_map.shard_of("sharded:missing");
      let existing_index = sharded_map.shard_of("sharded:0");
      let shared_shard = Arc::clone(&sharded_map.shards[missing_index]);
      let shared_existing_shard = Arc::clone(&sharded_map.shards[existing_index]);

      assert!(sharded.get_mut("sharded:missing").is_none());
      sharded.remove_member("sharded:missing", 1);
      sharded.remove_member("sharded:0", usize::MAX);
      let LocalSubscriptionMap::Sharded(sharded_map) = &sharded else {
         panic!("expected a sharded map");
      };
      assert!(Arc::ptr_eq(
         &shared_shard,
         &sharded_map.shards[missing_index]
      ));
      assert!(Arc::ptr_eq(
         &shared_existing_shard,
         &sharded_map.shards[existing_index]
      ));
      assert!(sharded_snapshot.get("sharded:0").is_some());
   }

   #[test]
   fn sharded_map_snapshots_are_isolated_across_insert_and_remove() {
      let mut subscriptions = LocalSubscriptionMap::new();
      for token in 0..=SUB_PROMOTION_THRESHOLD {
         subscriptions
            .entry(Arc::from(format!("channel:{token}")))
            .push(Subscriber {
               token,
               generation: 1,
            });
      }
      assert!(matches!(&subscriptions, LocalSubscriptionMap::Sharded(_)));

      let before_insert = subscriptions.clone();
      subscriptions
         .entry(Arc::from("channel:new"))
         .push(Subscriber {
            token: 100,
            generation: 1,
         });
      assert!(before_insert.get("channel:new").is_none());
      assert_eq!(before_insert.len(), SUB_PROMOTION_THRESHOLD + 1);
      assert_eq!(subscriptions.len(), SUB_PROMOTION_THRESHOLD + 2);

      let before_remove = subscriptions.clone();
      subscriptions.remove_member("channel:0", 0);
      assert!(subscriptions.get("channel:0").is_none());
      assert_eq!(before_remove.get("channel:0").unwrap()[0].token, 0);
      assert!(before_insert.get("channel:0").is_some());
      assert_eq!(before_remove.len(), SUB_PROMOTION_THRESHOLD + 2);
      assert_eq!(subscriptions.len(), SUB_PROMOTION_THRESHOLD + 1);
   }

   #[test]
   fn channel_and_pattern_registrations_preserve_generations_in_old_snapshots() {
      let notifier = notifier();
      for (name, pattern) in [("channel", false), ("pattern", true)] {
         notifier.register_subscription(Arc::from(name), 7, 10, pattern);
         let old_snapshot = notifier.with_local_subs(|subs| subs.unwrap().clone());

         notifier.register_subscription(Arc::from(name), 7, 11, pattern);
         notifier.register_subscription(Arc::from(name), 7, 12, pattern);
         notifier.with_local_subs(|subs| {
            let map = if pattern {
               &subs.unwrap().patterns
            } else {
               &subs.unwrap().channels
            };
            let members = map.get(name).unwrap();
            assert_eq!(members.len(), 1);
            assert_eq!(members[0].generation, 12);
         });

         notifier.register_subscription(Arc::from(name), 8, 13, pattern);
         notifier.unregister_subscription(name, 7, pattern);
         notifier.with_local_subs(|subs| {
            let map = if pattern {
               &subs.unwrap().patterns
            } else {
               &subs.unwrap().channels
            };
            let members = map.get(name).unwrap();
            assert_eq!(members.len(), 1);
            assert_eq!(members[0].token, 8);
            assert_eq!(members[0].generation, 13);
         });
         notifier.unregister_subscription(name, 8, pattern);
         assert!(notifier.with_local_subs(|subs| subs.is_none()));

         let old_map = if pattern {
            &old_snapshot.patterns
         } else {
            &old_snapshot.channels
         };
         let old_members = old_map.get(name).unwrap();
         assert_eq!(old_members.len(), 1);
         assert_eq!(old_members[0].token, 7);
         assert_eq!(old_members[0].generation, 10);
      }
   }
}
