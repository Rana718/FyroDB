use crate::cluster::lease::mono_ms;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PeerState {
   Connecting,
   Connected,
   Healthy,
   Disconnected,
}

#[derive(Debug, Clone)]
pub struct PeerHealthSnapshot {
   pub state: PeerState,
   pub connected_at: Option<Instant>,
   pub last_pong_at: Option<Instant>,
   pub consecutive_failures: u64,
   pub generation: u64,
   /// Start of the current uninterrupted outage, including initial connection attempts.
   pub unavailable_since: Option<Instant>,
   /// Whether it is a replica that said it may take over from its primary.
   pub can_take_over: bool,
}

impl PeerHealthSnapshot {
   pub(super) fn unavailable_for(&self, now: Instant, timeout: Duration) -> bool {
      self
         .unavailable_since
         .is_some_and(|since| now.saturating_duration_since(since) >= timeout)
   }
}

/// Proof that a peer was in touch with this node, for the write lease.
#[derive(Default)]
struct Answers {
   /// Pings on their way: id, and when each was sent.
   pings: VecDeque<(u64, u64)>,
   /// When the last ping that was answered had been sent.
   last: Option<u64>,
   /// Answered without a gap since.
   steady_since: u64,
}

#[derive(Clone)]
pub(crate) struct PeerHealth(Arc<Mutex<PeerHealthSnapshot>>, Arc<Mutex<Answers>>);

impl PeerHealth {
   pub fn new() -> Self {
      Self(
         Arc::new(Mutex::new(PeerHealthSnapshot {
            state: PeerState::Disconnected,
            connected_at: None,
            last_pong_at: None,
            consecutive_failures: 0,
            generation: 0,
            unavailable_since: Some(Instant::now()),
            can_take_over: false,
         })),
         Arc::default(),
      )
   }

   pub fn ping_sent(&self, request_id: u64) {
      const MOST_IN_FLIGHT: usize = 16;
      let mut answers = self.1.lock();
      if answers.pings.len() == MOST_IN_FLIGHT {
         answers.pings.pop_front();
      }
      answers.pings.push_back((request_id, mono_ms()));
   }

   /// The peer answered ping `request_id`. That counts from when it was sent: a
   /// node that was frozen finds old answers waiting, and they prove nothing.
   pub fn ping_answered(&self, request_id: u64, lasts: u64) {
      let mut answers = self.1.lock();
      let Some(at) = answers.pings.iter().position(|(id, _)| *id == request_id) else {
         return;
      };
      let (_, sent) = answers.pings[at];
      answers.pings.drain(..=at);
      if answers.last.is_none_or(|last| sent >= last + lasts) {
         answers.steady_since = mono_ms();
      }
      answers.last = Some(sent);
   }

   /// When the last answered ping was sent, and since when there was no gap.
   pub fn in_touch(&self) -> Option<(u64, u64)> {
      let answers = self.1.lock();
      answers.last.map(|last| (last, answers.steady_since))
   }

   /// Which connection there is now, if any. After a new one the peer may be a
   /// process that has lost what it had.
   pub fn connection(&self) -> Option<u64> {
      let health = self.0.lock();
      matches!(health.state, PeerState::Connected | PeerState::Healthy).then_some(health.generation)
   }

   /// Counts a connected peer that has not answered for `timeout` as lost. An
   /// unplugged or frozen machine does not close its connections.
   pub fn note_silence(&self, timeout: Duration) {
      let mut health = self.0.lock();
      let last = health.last_pong_at.or(health.connected_at);
      if health.unavailable_since.is_none() && last.is_some_and(|at| at.elapsed() >= timeout) {
         health.unavailable_since = last;
      }
   }

   pub fn connecting(&self) {
      self.0.lock().state = PeerState::Connecting;
   }
   pub fn connected(&self) -> u64 {
      let mut health = self.0.lock();
      health.generation = health.generation.wrapping_add(1);
      health.state = PeerState::Connected;
      health.connected_at = Some(Instant::now());
      health.last_pong_at = None;
      health.unavailable_since = None;
      health.can_take_over = false;
      health.generation
   }
   pub fn pong(&self, generation: u64, can_take_over: bool) {
      let mut health = self.0.lock();
      if health.generation != generation
         || !matches!(health.state, PeerState::Connected | PeerState::Healthy)
      {
         return;
      }
      health.state = PeerState::Healthy;
      health.last_pong_at = Some(Instant::now());
      health.unavailable_since = None;
      health.can_take_over = can_take_over;
      health.consecutive_failures = 0;
   }
   pub fn disconnected(&self, generation: Option<u64>) {
      let mut health = self.0.lock();
      if generation.is_some_and(|value| value != health.generation) {
         return;
      }
      health.unavailable_since.get_or_insert_with(Instant::now);
      health.state = PeerState::Disconnected;
      health.consecutive_failures = health.consecutive_failures.saturating_add(1);
   }
   pub fn snapshot(&self) -> PeerHealthSnapshot {
      self.0.lock().clone()
   }

   pub fn is_suspect(&self, timeout: Duration) -> bool {
      let health = self.0.lock();
      match health.state {
         PeerState::Disconnected | PeerState::Connecting => {
            health.unavailable_for(Instant::now(), timeout)
         }
         PeerState::Connected | PeerState::Healthy => health
            .last_pong_at
            .or(health.connected_at)
            .is_none_or(|last| last.elapsed() > timeout),
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn tracks_connection_and_failure_transitions() {
      let health = PeerHealth::new();
      health.connecting();
      assert_eq!(health.snapshot().state, PeerState::Connecting);
      let generation = health.connected();
      health.pong(generation, true);
      assert_eq!(health.snapshot().state, PeerState::Healthy);
      health.disconnected(Some(generation));
      assert_eq!(health.snapshot().consecutive_failures, 1);
   }

   #[test]
   fn startup_retries_share_one_suspicion_deadline() {
      let peer = PeerHealth::new();
      let start = peer.snapshot().unavailable_since.unwrap();
      let timeout = Duration::from_secs(6);
      assert!(!peer.is_suspect(timeout));
      peer.connecting();
      peer.disconnected(None);
      peer.connecting();
      let health = peer.snapshot();
      assert_eq!(health.unavailable_since, Some(start));
      assert!(!health.unavailable_for(start + timeout - Duration::from_nanos(1), timeout));
      assert!(health.unavailable_for(start + timeout, timeout));
   }

   #[test]
   fn a_connected_peer_that_stops_answering_is_lost_until_it_answers() {
      let timeout = Duration::from_millis(30);
      let peer = PeerHealth::new();
      let generation = peer.connected();
      peer.pong(generation, true);
      peer.note_silence(timeout);
      assert_eq!(peer.snapshot().unavailable_since, None);
      std::thread::sleep(timeout);
      peer.note_silence(timeout);
      let health = peer.snapshot();
      assert_eq!(health.unavailable_since, health.last_pong_at);
      assert!(health.unavailable_for(Instant::now(), timeout));
      // Closing the connection at last does not start the outage anew.
      peer.disconnected(Some(generation));
      assert_eq!(peer.snapshot().unavailable_since, health.last_pong_at);
      let generation = peer.connected();
      peer.pong(generation, true);
      assert_eq!(peer.snapshot().unavailable_since, None);
   }

   #[test]
   fn an_answer_counts_from_when_its_ping_was_sent() {
      let peer = PeerHealth::new();
      assert_eq!(peer.in_touch(), None);
      let before = mono_ms();
      peer.ping_sent(1);
      std::thread::sleep(Duration::from_millis(60));
      peer.ping_answered(9, 1000);
      assert_eq!(peer.in_touch(), None, "not a ping of ours");
      peer.ping_answered(1, 1000);
      let (sent, steady) = peer.in_touch().unwrap();
      assert!(sent < before + 30 && steady >= before + 30);
      peer.ping_answered(1, 1000);
      peer.ping_sent(2);
      peer.ping_answered(2, 1000);
      assert_eq!(peer.in_touch().unwrap().1, steady, "no gap");
      std::thread::sleep(Duration::from_millis(20));
      peer.ping_sent(3);
      peer.ping_answered(3, 0);
      assert!(peer.in_touch().unwrap().1 > steady, "a gap starts it anew");
   }

   #[test]
   fn reconnect_clears_old_evidence_and_the_next_outage_gets_a_new_deadline() {
      let peer = PeerHealth::new();
      let first = peer.connected();
      peer.pong(first, true);
      peer.disconnected(Some(first));
      peer.pong(first, true);
      assert_eq!(peer.snapshot().state, PeerState::Disconnected);
      let second = peer.connected();
      peer.disconnected(Some(first));
      assert_eq!(peer.snapshot().unavailable_since, None);
      assert_eq!(peer.snapshot().last_pong_at, None);
      let before_loss = Instant::now();
      peer.disconnected(Some(second));
      let lost = peer.snapshot().unavailable_since.unwrap();
      assert!(lost >= before_loss);
      peer.disconnected(None);
      assert_eq!(peer.snapshot().unavailable_since, Some(lost));
      assert!(
         !peer
            .snapshot()
            .unavailable_for(lost, Duration::from_secs(1))
      );
   }
}
