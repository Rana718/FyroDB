//! How long a primary may go on accepting writes without hearing from the others.
//!
//! The other nodes replace a primary once most of them have not heard from it
//! for the suspect timeout, and only with a replica that has not either. So a
//! primary stops by itself earlier than that when it has lost both. Every node
//! has to run with the same timeouts.

use std::time::Duration;

/// Milliseconds on a clock that never goes back, a few of them coarse.
#[inline]
pub(crate) fn mono_ms() -> u64 {
   #[cfg(target_os = "linux")]
   {
      let mut now = libc::timespec {
         tv_sec: 0,
         tv_nsec: 0,
      };
      // SAFETY: `now` is writable, and Linux always has this clock.
      unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC_COARSE, &mut now) };
      now.tv_sec as u64 * 1000 + now.tv_nsec as u64 / 1_000_000
   }
   #[cfg(not(target_os = "linux"))]
   {
      static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
      1 + START
         .get_or_init(std::time::Instant::now)
         .elapsed()
         .as_millis() as u64
   }
}

/// How long the answer to a ping counts, from when the ping was sent.
pub(crate) fn answer_lasts(suspect: Duration) -> u64 {
   (suspect.as_millis() as u64 / 2).max(1)
}

/// Often enough that a lost ping or two does not cost the lease.
pub(crate) fn ping_interval(heartbeat: Duration, suspect: Duration) -> Duration {
   heartbeat.min(suspect / 6).max(Duration::from_millis(1))
}

/// How long a failure report counts. Peers repeat theirs every suspect timeout.
pub(crate) fn report_lasts(heartbeat: Duration, suspect: Duration) -> Duration {
   suspect + heartbeat * 2
}

/// Another node, as this primary sees it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Contact {
   /// Until when its last answer counts; 0 without one.
   pub until: u64,
   /// It was out of reach lately, so others may still hold its failure report.
   pub shaky: bool,
   /// It is a replica of this node.
   pub follows_us: bool,
}

/// Until when a primary with these `others` may accept writes, if `votes` nodes
/// are needed to replace it. `free` is the answer when nobody can.
pub(crate) fn lease_until(others: &[Contact], votes: usize, free: u64) -> u64 {
   let Some(replicas) = others
      .iter()
      .filter(|node| node.follows_us)
      .map(|node| node.until)
      .min()
   else {
      return free;
   };
   if others.len() < votes || votes == 0 {
      return free;
   }
   // The moment at which so many are lost that they could agree without us.
   let mut voters: Vec<u64> = others
      .iter()
      .map(|node| if node.shaky { 0 } else { node.until })
      .collect();
   voters.sort_unstable();
   voters[votes - 1].max(replicas).min(free)
}

#[cfg(test)]
mod tests {
   use super::*;

   fn node(until: u64, follows_us: bool) -> Contact {
      Contact {
         until,
         shaky: false,
         follows_us,
      }
   }

   #[test]
   fn a_primary_stops_only_when_a_majority_and_a_replica_are_lost() {
      const FREE: u64 = 1000;
      let (lost, seen) = (0, 900);
      let lease = |replica, voters: [u64; 4]| {
         let mut others = vec![node(replica, true)];
         others.extend(voters.map(|until| node(until, false)));
         lease_until(&others, 4, FREE)
      };
      assert_eq!(lease(seen, [seen; 4]), seen);
      assert_eq!(lease(lost, [seen; 4]), seen, "a lost replica alone");
      assert_eq!(lease(lost, [lost, lost, seen, seen]), seen, "half are left");
      assert_eq!(lease(lost, [lost, lost, lost, seen]), lost, "cut off");
      assert_eq!(lease(seen, [lost; 4]), seen, "the replica hears us");
      // It ends when the last one that kept it does.
      assert_eq!(lease(300, [500, 100, 200, 700]), 500);
      assert_eq!(lease(600, [500, 100, 200, 700]), 600);
   }

   #[test]
   fn a_primary_that_cannot_be_replaced_is_not_limited() {
      assert_eq!(lease_until(&[], 1, 7), 7);
      assert_eq!(lease_until(&[node(0, false); 5], 4, 7), 7, "no replica");
      assert_eq!(
         lease_until(&[node(0, true)], 2, 7),
         7,
         "a pair has no majority"
      );
   }

   #[test]
   fn a_node_that_just_came_back_does_not_count_yet() {
      let back = Contact {
         until: 900,
         shaky: true,
         follows_us: false,
      };
      assert_eq!(lease_until(&[node(0, true), back], 2, 1000), 0);
      assert_eq!(lease_until(&[node(900, true), back], 2, 1000), 900);
   }

   /// Whatever the moment of the cut: the primary stops before a takeover.
   #[test]
   fn the_lease_ends_before_the_earliest_takeover() {
      for (heartbeat, suspect) in [(2000, 6000), (300, 1500), (1000, 1001), (50, 5000)] {
         let (heartbeat, suspect) = (
            Duration::from_millis(heartbeat),
            Duration::from_millis(suspect),
         );
         let ping = ping_interval(heartbeat, suspect).as_millis() as u64;
         let lasts = answer_lasts(suspect);
         // A ping of ours left just before the cut. One of theirs did as much as
         // an interval earlier, and they count from its answer.
         let takeover = suspect.as_millis() as u64 - ping;
         assert!(lasts + ping <= takeover, "{suspect:?}");
         assert!(lasts >= ping * 3 - 3, "{suspect:?}");
      }
   }
}
