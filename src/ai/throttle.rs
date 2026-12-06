//! Dual token-bucket rate limiter (`AI.THROTTLE`) per tenant refilled at `RPM/60s`
//! and `TPM/60s`; requests pass only when both buckets can cover the cost.

use crossbeam_utils::CachePadded;
use foldhash::HashMap;
use parking_lot::Mutex;
use std::hash::BuildHasher;
use std::time::{Duration, Instant};

const SHARDS: usize = 32;
/// Shard size at which refilled (forgettable) buckets are first swept.
const SWEEP_FROM: usize = 4096;
const MAX_BUCKETS_PER_SHARD: usize = 65_536;
const NS_PER_MINUTE: i128 = 60_000_000_000;
const NS_PER_MS: u128 = 1_000_000;

#[derive(Clone, Copy, Debug)]
struct Bucket {
   rpm: Option<u64>,
   tpm: Option<u64>,
   // Fixed-point token balances scaled by NS_PER_MINUTE to eliminate float drift.
   req_units: i128,
   tok_units: i128,
   refilled: Instant,
}

impl Bucket {
   fn new(rpm: Option<u64>, tpm: Option<u64>, now: Instant) -> Self {
      Self {
         rpm,
         tpm,
         req_units: rpm.map_or(0, |n| (n as i128).saturating_mul(NS_PER_MINUTE)),
         tok_units: tpm.map_or(0, |n| (n as i128).saturating_mul(NS_PER_MINUTE)),
         refilled: now,
      }
   }

   fn refill(&mut self, now: Instant) {
      let dt_ns = now
         .saturating_duration_since(self.refilled)
         .as_nanos()
         .min(i128::MAX as u128) as i128;
      self.refilled = now;
      if let Some(rpm) = self.rpm {
         let cap = (rpm as i128).saturating_mul(NS_PER_MINUTE);
         self.req_units = self
            .req_units
            .saturating_add(dt_ns.saturating_mul(rpm as i128))
            .min(cap);
      }
      if let Some(tpm) = self.tpm {
         let cap = (tpm as i128).saturating_mul(NS_PER_MINUTE);
         self.tok_units = self
            .tok_units
            .saturating_add(dt_ns.saturating_mul(tpm as i128))
            .min(cap);
      }
   }

   /// Applies new limits, clamping balances into the new capacity.
   fn retune(&mut self, rpm: Option<u64>, tpm: Option<u64>) {
      if rpm != self.rpm {
         self.req_units = match (self.rpm, rpm) {
            (_, None) => 0,
            (None, Some(n)) => (n as i128).saturating_mul(NS_PER_MINUTE),
            (Some(_), Some(n)) => self
               .req_units
               .min((n as i128).saturating_mul(NS_PER_MINUTE)),
         };
         self.rpm = rpm;
      }
      if tpm != self.tpm {
         self.tok_units = match (self.tpm, tpm) {
            (_, None) => 0,
            (None, Some(n)) => (n as i128).saturating_mul(NS_PER_MINUTE),
            (Some(_), Some(n)) => self
               .tok_units
               .min((n as i128).saturating_mul(NS_PER_MINUTE)),
         };
         self.tpm = tpm;
      }
   }

   /// Milliseconds until `need` units accrue at `per_minute`, or -1 never.
   fn wait_ms(have_units: i128, need: u64, per_minute: u64) -> i64 {
      let need_units = (need as i128).saturating_mul(NS_PER_MINUTE);
      if have_units >= need_units {
         return 0;
      }
      if per_minute == 0 || need > per_minute {
         return -1;
      }
      let deficit = (need_units - have_units) as u128;
      deficit
         .div_ceil((per_minute as u128) * NS_PER_MS)
         .min(i64::MAX as u128) as i64
   }

   fn is_full_at(&self, now: Instant) -> bool {
      let mut probe = *self;
      probe.refill(now);
      probe
         .rpm
         .is_none_or(|n| probe.req_units >= (n as i128).saturating_mul(NS_PER_MINUTE))
         && probe
            .tpm
            .is_none_or(|n| probe.tok_units >= (n as i128).saturating_mul(NS_PER_MINUTE))
   }

   fn decision(&self, allowed: bool, retry_after_ms: i64) -> Decision {
      let to_i64 = |u: i128| {
         u.div_euclid(NS_PER_MINUTE)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64
      };
      Decision {
         allowed,
         remaining_requests: self.rpm.map_or(-1, |_| to_i64(self.req_units)),
         remaining_tokens: self.tpm.map_or(-1, |_| to_i64(self.tok_units)),
         retry_after_ms,
      }
   }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Decision {
   pub allowed: bool,
   /// -1 when the request dimension is unlimited.
   pub remaining_requests: i64,
   /// -1 when the token dimension is unlimited.
   pub remaining_tokens: i64,
   /// 0 when allowed; -1 when the request can never fit (tokens > TPM).
   pub retry_after_ms: i64,
}

struct Buckets {
   map: HashMap<Box<str>, Bucket>,
   sweep_at: usize,
}

impl Default for Buckets {
   fn default() -> Self {
      Self {
         map: HashMap::default(),
         sweep_at: SWEEP_FROM,
      }
   }
}

impl Buckets {
   /// Forgets refilled buckets when the shard has doubled; a throttled tenant is
   /// never dropped, since that would hand it a fresh allowance.
   fn make_room(&mut self, now: Instant) -> bool {
      if self.map.len() >= self.sweep_at {
         self.map.retain(|_, b| !b.is_full_at(now));
         self.sweep_at = (self.map.len() * 2).max(SWEEP_FROM);
      }
      self.map.len() < MAX_BUCKETS_PER_SHARD
   }
}

pub struct ThrottleRegistry {
   shards: Box<[CachePadded<Mutex<Buckets>>]>,
   // Seeded per process so clients can't aim tenants at one shard.
   hasher: foldhash::fast::RandomState,
}

impl Default for ThrottleRegistry {
   fn default() -> Self {
      Self {
         shards: (0..SHARDS).map(|_| CachePadded::default()).collect(),
         hasher: Default::default(),
      }
   }
}

fn evaluate_bucket(
   b: &mut Bucket,
   rpm: Option<u64>,
   tpm: Option<u64>,
   tokens: u64,
   now: Instant,
   consume: bool,
) -> Decision {
   b.retune(rpm, tpm);
   b.refill(now);
   let req_wait = rpm.map_or(0, |n| Bucket::wait_ms(b.req_units, 1, n));
   let tok_wait = tpm.map_or(0, |n| Bucket::wait_ms(b.tok_units, tokens, n));
   let retry = if req_wait < 0 || tok_wait < 0 {
      -1
   } else {
      req_wait.max(tok_wait)
   };
   if retry != 0 {
      return b.decision(false, retry);
   }
   if consume {
      if rpm.is_some() {
         b.req_units = b.req_units.saturating_sub(NS_PER_MINUTE);
      }
      if tpm.is_some() {
         b.tok_units = b
            .tok_units
            .saturating_sub((tokens as i128).saturating_mul(NS_PER_MINUTE));
      }
   }
   b.decision(true, 0)
}

impl ThrottleRegistry {
   fn shard(&self, tenant: &str) -> &Mutex<Buckets> {
      &self.shards[self.hasher.hash_one(tenant) as usize % SHARDS]
   }

   /// Admits (and charges) one request of `tokens` tokens, unless `dry_run`.
   pub fn check(
      &self,
      tenant: &str,
      rpm: Option<u64>,
      tpm: Option<u64>,
      tokens: u64,
      dry_run: bool,
   ) -> Result<Decision, &'static str> {
      if rpm.is_none() && tpm.is_none() {
         return Err("ERR AI.THROTTLE needs RPM and/or TPM");
      }
      let now = Instant::now();
      let mut shard = self.shard(tenant).lock();
      if let Some(bucket) = shard.map.get_mut(tenant) {
         if dry_run {
            let mut probe = *bucket;
            return Ok(evaluate_bucket(&mut probe, rpm, tpm, tokens, now, false));
         }
         return Ok(evaluate_bucket(bucket, rpm, tpm, tokens, now, true));
      }
      let mut fresh = Bucket::new(rpm, tpm, now);
      let decision = evaluate_bucket(&mut fresh, rpm, tpm, tokens, now, !dry_run);
      // Skip storing stateless dry-runs or requests that exceed capacity.
      if !dry_run && decision.retry_after_ms >= 0 {
         if !shard.make_room(now) {
            return Err("ERR too many throttled tenants");
         }
         shard.map.insert(Box::from(tenant), fresh);
      }
      Ok(decision)
   }

   /// Reconciles actual usage after response; negative `delta` refunds, positive can push negative.
   pub fn adjust(&self, tenant: &str, delta: i64) -> Option<Decision> {
      let now = Instant::now();
      let mut shard = self.shard(tenant).lock();
      let bucket = shard.map.get_mut(tenant)?;
      bucket.refill(now);
      if let Some(tpm) = bucket.tpm {
         let cap = (tpm as i128).saturating_mul(NS_PER_MINUTE);
         let adj = (delta as i128).saturating_mul(NS_PER_MINUTE);
         bucket.tok_units = bucket.tok_units.saturating_sub(adj).min(cap);
      }
      Some(bucket.decision(true, 0))
   }

   pub fn info(&self, tenant: &str) -> Option<(Option<u64>, Option<u64>, Decision)> {
      let now = Instant::now();
      let shard = self.shard(tenant).lock();
      let mut probe = *shard.map.get(tenant)?;
      probe.refill(now);
      Some((probe.rpm, probe.tpm, probe.decision(true, 0)))
   }

   pub fn reset(&self, tenant: &str) -> bool {
      self.shard(tenant).lock().map.remove(tenant).is_some()
   }

   /// Forgets buckets that refilled completely and sat idle; a fresh bucket
   /// would start full anyway, so this is invisible to callers.
   pub fn sweep_idle(&self, idle: Duration) -> usize {
      let now = Instant::now();
      let mut removed = 0;
      for shard in self.shards.iter() {
         let map = &mut shard.lock().map;
         let before = map.len();
         map.retain(|_, b| {
            !(b.is_full_at(now) && now.saturating_duration_since(b.refilled) >= idle)
         });
         removed += before - map.len();
      }
      removed
   }

   pub fn clear(&self) {
      for shard in self.shards.iter() {
         *shard.lock() = Buckets::default();
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn enforces_rpm_and_tpm_with_retry_hints() {
      let t = ThrottleRegistry::default();
      let d = t.check("a", Some(2), Some(1000), 400, false).unwrap();
      assert!(d.allowed);
      assert_eq!((d.remaining_requests, d.remaining_tokens), (1, 600));
      assert!(
         t.check("a", Some(2), Some(1000), 400, false)
            .unwrap()
            .allowed
      );
      let blocked = t.check("a", Some(2), Some(1000), 400, false).unwrap();
      assert!(!blocked.allowed);
      assert!(blocked.retry_after_ms > 0);
      let never = t.check("b", None, Some(100), 101, false).unwrap();
      assert_eq!(never.retry_after_ms, -1);
      assert!(t.check("c", None, None, 1, false).is_err());
      let dry = t.check("d", Some(1), None, 0, true).unwrap();
      assert!(dry.allowed);
      assert!(t.check("d", Some(1), None, 0, false).unwrap().allowed);
      t.adjust("a", -800);
      assert!(t.info("a").unwrap().2.remaining_tokens >= 1000 - 1);
      assert!(t.reset("a"));
   }

   #[test]
   fn flooding_with_new_tenants_never_resets_a_throttled_one() {
      let t = ThrottleRegistry::default();
      assert!(t.check("victim", Some(1), None, 0, false).unwrap().allowed);
      assert!(!t.check("victim", Some(1), None, 0, false).unwrap().allowed);
      for i in 0..SWEEP_FROM * SHARDS * 2 {
         let _ = t.check(&format!("flood-{i}"), Some(1), None, 0, false);
      }
      assert!(!t.check("victim", Some(1), None, 0, false).unwrap().allowed);
   }
}
