//! Tool-call idempotency guard (`AI.IDEMPOTENT*`) backed by persistent TTL strings.
//! First caller acquires the key; retries receive the stored marker or completion result.

use crate::storage::store::Store;
use crate::storage::value::{FyroDB, SmallStr, StoreValue};

#[derive(Debug, PartialEq, Eq)]
pub enum Acquire {
   /// This caller owns the key now and should run the tool.
   Acquired,
   /// Someone already did; here is what they stored.
   Exists(String),
}

impl Store {
   /// Sets `key = value` with an absolute deadline only if absent.
   pub fn idempotent_acquire(&self, key: &str, value: &str, expires_ms: u64) -> Result<Acquire, &'static str> {
      loop {
         let existing = self.data.update_with(key, |val| {
            if val.is_expired() {
               let old_ttl = val.expires_ms != 0;
               val.value = FyroDB::String(SmallStr::new(value));
               val.expires_ms = expires_ms;
               let ttl_delta: i8 = match (old_ttl, expires_ms != 0) {
                  (false, true) => 1,
                  (true, false) => -1,
                  _ => 0,
               };
               return Ok((None, ttl_delta));
            }
            match &val.value {
               FyroDB::String(s) => Ok((Some(String::from_utf8_lossy(s.as_bytes()).into_owned()), 0)),
               _ => Err("WRONGTYPE"),
            }
         });
         match existing {
            Some(Ok((Some(v), _))) => return Ok(Acquire::Exists(v)),
            Some(Ok((None, ttl_delta))) => {
               match ttl_delta {
                  1 => self.add_ttl(),
                  -1 => self.sub_ttl(),
                  _ => {}
               }
               self.record_current_value(key);
               return Ok(Acquire::Acquired);
            }
            Some(Err(e)) => return Err(e),
            None => {}
         }
         let fresh = StoreValue {
            value: FyroDB::String(SmallStr::new(value)),
            expires_ms,
         };
         if self.data.insert_if_absent_str(key, fresh) {
            if expires_ms != 0 {
               self.add_ttl();
            }
            self.record_current_value(key);
            return Ok(Acquire::Acquired);
         }
      }
   }

   /// Replaces the marker with the final result (only if the key is still
   /// held); `expires_ms` of 0 keeps the current deadline.
   pub fn idempotent_complete(&self, key: &str, result: &str, expires_ms: u64) -> Result<bool, &'static str> {
      let r = self.data.update_with(key, |val| {
         if val.is_expired() {
            return Ok((false, false));
         }
         let was_persistent = val.expires_ms == 0;
         match &mut val.value {
            FyroDB::String(s) => {
               *s = SmallStr::new(result);
               if expires_ms != 0 {
                  val.expires_ms = expires_ms;
               }
               Ok((true, was_persistent && expires_ms != 0))
            }
            _ => Err("WRONGTYPE"),
         }
      });
      let (done, ttl_added) = r.unwrap_or(Ok((false, false)))?;
      if ttl_added {
         self.add_ttl();
      }
      if done {
         self.record_current_value(key);
      }
      Ok(done)
   }

   /// Releases the key so a failed tool call can be retried; with `expect`,
   /// only when the stored value still equals it (owner-only release).
   pub fn idempotent_release(&self, key: &str, expect: Option<&str>) -> bool {
      let mut had_ttl = false;
      let removed = self.data.remove_if(key, |val| {
         if val.is_expired() {
            return false;
         }
         let matched = match (&val.value, expect) {
            (FyroDB::String(_), None) => true,
            (FyroDB::String(s), Some(e)) => s.as_bytes() == e.as_bytes(),
            _ => false,
         };
         if matched {
            had_ttl = val.expires_ms != 0;
         }
         matched
      });
      if removed {
         if had_ttl {
            self.sub_ttl();
         }
         self.record_current_value(key);
      }
      removed
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::storage::value::now_ms;

   #[test]
   fn first_caller_wins_and_can_complete_or_release() {
      let store = Store::new();
      let ttl = now_ms() + 60_000;
      assert_eq!(store.idempotent_acquire("k", "PENDING", ttl).unwrap(), Acquire::Acquired);
      assert_eq!(
         store.idempotent_acquire("k", "PENDING", ttl).unwrap(),
         Acquire::Exists("PENDING".into())
      );
      assert!(store.idempotent_complete("k", "{\"ok\":true}", 0).unwrap());
      assert_eq!(
         store.idempotent_acquire("k", "x", ttl).unwrap(),
         Acquire::Exists("{\"ok\":true}".into())
      );
      assert!(!store.idempotent_release("k", Some("PENDING")));
      assert!(store.idempotent_release("k", None));
      assert_eq!(store.idempotent_acquire("k", "again", ttl).unwrap(), Acquire::Acquired);
   }
}
