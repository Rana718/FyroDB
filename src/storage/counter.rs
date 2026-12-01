//! `INCREX`: a bounded, self-expiring counter in one atomic step — the
//! fixed/sliding-window rate-limiter primitive that otherwise needs a Lua
//! script (`INCRBY` + bound check + `EXPIRE NX`).

use crate::storage::store::Store;
use crate::storage::value::{FyroDB, SmallStr, StoreValue, now_ms};

#[derive(Clone, Copy, Debug, Default)]
pub struct IncrExOpts {
   pub min: Option<i64>,
   pub max: Option<i64>,
   /// Absolute deadline to apply.
   pub expire_at: Option<u64>,
   /// Reapply the deadline on every applied increment (sliding window).
   /// Without it the deadline is set only when the counter has none, so
   /// the window starts with the first hit (fixed window).
   pub renew: bool,
   /// Clamp to the bound and apply instead of rejecting.
   pub saturate: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IncrExResult {
   /// Value after the call (unchanged when rejected).
   pub value: i64,
   pub applied: bool,
   /// Remaining ms, or -1 when the counter never expires.
   pub pttl: i64,
}

fn parse_counter(v: &StoreValue) -> Result<i64, &'static str> {
   match &v.value {
      FyroDB::String(s) => std::str::from_utf8(s.as_bytes())
         .ok()
         .and_then(|s| s.parse::<i64>().ok())
         .ok_or("ERR value is not an integer or out of range"),
      _ => Err("WRONGTYPE"),
   }
}

/// Pure decision: the value to store (if any) for `current + delta`.
fn decide(current: i64, delta: i64, o: &IncrExOpts) -> Result<Option<i64>, &'static str> {
   let Some(next) = current.checked_add(delta) else {
      return Err("ERR increment or decrement would overflow");
   };
   let below = o.min.is_some_and(|m| next < m);
   let above = o.max.is_some_and(|m| next > m);
   if !(below || above) {
      return Ok(Some(next));
   }
   if !o.saturate {
      return Ok(None);
   }
   let clamped = match (below, o.min, o.max) {
      (true, Some(m), _) => m,
      (_, _, Some(m)) => m,
      _ => next,
   };
   Ok((clamped != current).then_some(clamped))
}

fn pttl_of(expires_ms: u64, now: u64) -> i64 {
   if expires_ms == 0 {
      -1
   } else {
      expires_ms.saturating_sub(now) as i64
   }
}

impl Store {
   pub fn increx(
      &self,
      key: &str,
      delta: i64,
      opts: IncrExOpts,
   ) -> Result<IncrExResult, &'static str> {
      if let (Some(lo), Some(hi)) = (opts.min, opts.max)
         && lo > hi
      {
         return Err("ERR MIN must not be greater than MAX");
      }
      loop {
         let now = now_ms();
         let outcome = self.data.update_with(key, |val| {
            let expired = val.is_expired();
            let current = if expired { 0 } else { parse_counter(val)? };
            let Some(next) = decide(current, delta, &opts)? else {
               let pttl = if expired {
                  -2
               } else {
                  pttl_of(val.expires_ms, now)
               };
               return Ok((
                  IncrExResult {
                     value: current,
                     applied: false,
                     pttl,
                  },
                  0,
               ));
            };
            let had_ttl = !expired && val.expires_ms != 0;
            let old_expires = val.expires_ms;
            val.value = FyroDB::String(SmallStr::from_int(next));
            if expired {
               val.expires_ms = 0;
            }
            if let Some(at) = opts.expire_at
               && (opts.renew || !had_ttl)
            {
               val.expires_ms = at;
            }
            let ttl_delta: i8 = match (old_expires != 0, val.expires_ms != 0) {
               (false, true) => 1,
               (true, false) => -1,
               _ => 0,
            };
            Ok((
               IncrExResult {
                  value: next,
                  applied: true,
                  pttl: pttl_of(val.expires_ms, now),
               },
               ttl_delta,
            ))
         });
         match outcome {
            Some(Ok((result, ttl_delta))) => {
               match ttl_delta {
                  1 => self.add_ttl(),
                  -1 => self.sub_ttl(),
                  _ => {}
               }
               return Ok(result);
            }
            Some(Err(e)) => return Err(e),
            None => {}
         }
         // Absent key: start from zero.
         let Some(next) = decide(0, delta, &opts)? else {
            return Ok(IncrExResult {
               value: 0,
               applied: false,
               pttl: -2,
            });
         };
         let expires_ms = opts.expire_at.unwrap_or(0);
         let fresh = StoreValue {
            value: FyroDB::String(SmallStr::from_int(next)),
            expires_ms,
         };
         if self.data.insert_if_absent_str(key, fresh) {
            if expires_ms != 0 {
               self.add_ttl();
            }
            return Ok(IncrExResult {
               value: next,
               applied: true,
               pttl: pttl_of(expires_ms, now),
            });
         }
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn bounded_counter_rejects_or_saturates() {
      let store = Store::new();
      let o = IncrExOpts {
         max: Some(2),
         expire_at: Some(now_ms() + 10_000),
         ..Default::default()
      };
      assert!(store.increx("rl", 1, o).unwrap().applied);
      let second = store.increx("rl", 1, o).unwrap();
      assert_eq!((second.value, second.applied), (2, true));
      assert!(second.pttl > 0);
      let third = store.increx("rl", 1, o).unwrap();
      assert_eq!((third.value, third.applied), (2, false));
      let sat = IncrExOpts {
         min: Some(0),
         saturate: true,
         ..Default::default()
      };
      assert_eq!(store.increx("rl", -10, sat).unwrap().value, 0);
      let rejected_new = store.increx(
         "fresh",
         5,
         IncrExOpts {
            max: Some(1),
            ..Default::default()
         },
      );
      assert!(!rejected_new.unwrap().applied);
      assert!(!store.exists("fresh"));
   }
}
