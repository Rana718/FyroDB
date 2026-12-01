//! Per-field hash expiration and atomic read/TTL mutations (`HEXPIRE`, `HTTL`, `HGETEX`, `HSETEX`).
//! Runs under the key's write lock so values and field deadlines update atomically.

mod index;

pub use index::FieldExpiryIndex;

use crate::storage::store::Store;
use crate::storage::value::{FieldTtl, FyroDB, HashInner, SmallStr, StoreValue, now_ms};

/// `NX | XX | GT | LT` for the `HEXPIRE` family.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExpireCond {
   Always,
   /// Only fields without a deadline.
   Nx,
   /// Only fields that already have a deadline.
   Xx,
   /// Only when the new deadline is later (no deadline counts as infinite).
   Gt,
   /// Only when the new deadline is earlier (no deadline counts as infinite).
   Lt,
}

/// Per-field reply codes shared by the `HEXPIRE` family and `HPERSIST`.
pub mod reply {
   pub const NO_FIELD: i64 = -2;
   pub const NO_TTL: i64 = -1;
   pub const NOT_MET: i64 = 0;
   pub const UPDATED: i64 = 1;
   pub const DELETED: i64 = 2;
}

/// What `HGETEX` does to the fields it returns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GetExAction {
   Keep,
   ExpireAt(u64),
   Persist,
}

/// `FNX | FXX` for `HSETEX`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldCond {
   Any,
   /// Only when none of the fields exist.
   Fnx,
   /// Only when all of the fields exist.
   Fxx,
}

/// TTL treatment for `HSETEX`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetExTtl {
   /// Plain set: any previous field TTL is discarded.
   Clear,
   KeepTtl,
   At(u64),
}

impl Store {
   /// Runs `f` on the live hash at `key`, updating the expiry index inside the entry lock.
   fn hash_mutate<R>(
      &self,
      key: &str,
      f: impl FnOnce(&mut HashInner) -> R,
   ) -> Result<Option<R>, &'static str> {
      let mut f = Some(f);
      let now = now_ms();
      let outcome = self.data.update_with(key, |val| {
         if val.is_expired() {
            self.hash_field_index().track(key, None);
            return Ok(None);
         }
         let Some(h) = val.value.as_hash_mut() else {
            return Err("WRONGTYPE");
         };
         h.purge_expired(now);
         let result = (f.take().expect("hash_mutate runs once"))(h);
         let empty = h.is_empty();
         self
            .hash_field_index()
            .track(key, if empty { None } else { h.next_field_deadline() });
         Ok(Some((result, empty)))
      });
      let Some((result, empty)) = outcome.transpose()?.flatten() else {
         return Ok(None);
      };
      if empty {
         self
            .data
            .remove_if(key, |v| v.value.as_hash().is_some_and(|h| h.is_empty()));
      }
      Ok(Some(result))
   }

   /// `HEXPIRE` / `HPEXPIRE` / `HEXPIREAT` / `HPEXPIREAT`, normalized to an
   /// absolute unix-ms deadline. A deadline at or before now deletes.
   pub fn hexpire_at(
      &self,
      key: &str,
      at_ms: u64,
      cond: ExpireCond,
      fields: &[&str],
   ) -> Result<Vec<i64>, &'static str> {
      let now = now_ms();
      let codes = self.hash_mutate(key, |h| {
         fields
            .iter()
            .map(|field| {
               let current = h.field_ttl(field);
               if current == FieldTtl::Missing {
                  return reply::NO_FIELD;
               }
               let allowed = match (cond, current) {
                  (ExpireCond::Always, _) => true,
                  (ExpireCond::Nx, FieldTtl::Persistent) => true,
                  (ExpireCond::Nx, _) => false,
                  (ExpireCond::Xx, FieldTtl::At(_)) => true,
                  (ExpireCond::Xx, _) => false,
                  (ExpireCond::Gt, FieldTtl::At(old)) => at_ms > old,
                  (ExpireCond::Gt, _) => false,
                  (ExpireCond::Lt, FieldTtl::At(old)) => at_ms < old,
                  (ExpireCond::Lt, _) => true,
               };
               if !allowed {
                  return reply::NOT_MET;
               }
               if at_ms <= now {
                  h.remove_small(field);
                  return reply::DELETED;
               }
               h.set_field_expiry(field, at_ms);
               reply::UPDATED
            })
            .collect()
      })?;
      Ok(codes.unwrap_or_else(|| vec![reply::NO_FIELD; fields.len()]))
   }

   /// Field deadlines for the `HTTL` family; missing keys report every
   /// field as missing.
   pub fn hfield_ttls(&self, key: &str, fields: &[&str]) -> Result<Vec<FieldTtl>, &'static str> {
      self.with_hash_ref(key, vec![FieldTtl::Missing; fields.len()], |h| {
         fields.iter().map(|f| h.field_ttl(f)).collect()
      })
   }

   pub fn hpersist(&self, key: &str, fields: &[&str]) -> Result<Vec<i64>, &'static str> {
      let codes = self.hash_mutate(key, |h| {
         fields
            .iter()
            .map(|field| match h.field_ttl(field) {
               FieldTtl::Missing => reply::NO_FIELD,
               FieldTtl::Persistent => reply::NO_TTL,
               FieldTtl::At(_) => {
                  h.persist_field(field);
                  reply::UPDATED
               }
            })
            .collect()
      })?;
      Ok(codes.unwrap_or_else(|| vec![reply::NO_FIELD; fields.len()]))
   }

   /// Returns each field's value and deletes it in the same locked step;
   /// the key goes away with its last field.
   pub fn hgetdel(
      &self,
      key: &str,
      fields: &[&str],
   ) -> Result<Vec<Option<SmallStr>>, &'static str> {
      let values = self.hash_mutate(key, |h| fields.iter().map(|f| h.remove_small(f)).collect())?;
      Ok(values.unwrap_or_else(|| vec![None; fields.len()]))
   }

   pub fn hgetex(
      &self,
      key: &str,
      fields: &[&str],
      action: GetExAction,
   ) -> Result<Vec<Option<SmallStr>>, &'static str> {
      if action == GetExAction::Keep {
         return self.with_hash_ref(key, vec![None; fields.len()], |h| {
            fields.iter().map(|f| h.get(f).cloned()).collect()
         });
      }
      let now = now_ms();
      let values = self.hash_mutate(key, |h| {
         fields
            .iter()
            .map(|f| {
               let value = h.get(f).cloned()?;
               match action {
                  GetExAction::ExpireAt(at) if at <= now => {
                     h.remove_small(f);
                  }
                  GetExAction::ExpireAt(at) => {
                     h.set_field_expiry(f, at);
                  }
                  GetExAction::Persist => {
                     h.persist_field(f);
                  }
                  GetExAction::Keep => {}
               }
               Some(value)
            })
            .collect()
      })?;
      Ok(values.unwrap_or_else(|| vec![None; fields.len()]))
   }

   /// Sets every pair (honoring `FNX`/`FXX`) and applies `ttl` in one
   /// step. Returns false when the field condition blocked the write.
   pub fn hsetex(
      &self,
      key: &str,
      cond: FieldCond,
      ttl: SetExTtl,
      pairs: &[(&str, &str)],
   ) -> Result<bool, &'static str> {
      let now = now_ms();
      let apply = |h: &mut HashInner| -> bool {
         let allowed = match cond {
            FieldCond::Any => true,
            FieldCond::Fnx => pairs.iter().all(|(f, _)| h.get(f).is_none()),
            FieldCond::Fxx => pairs.iter().all(|(f, _)| h.get(f).is_some()),
         };
         if !allowed {
            return false;
         }
         for &(field, value) in pairs {
            let kept = match ttl {
               SetExTtl::KeepTtl => match h.field_ttl(field) {
                  FieldTtl::At(at) => Some(at),
                  _ => None,
               },
               _ => None,
            };
            h.insert_ref(field, value);
            match (ttl, kept) {
               (SetExTtl::At(at), _) if at <= now => {
                  h.remove_small(field);
               }
               (SetExTtl::At(at), _) => {
                  h.set_field_expiry(field, at);
               }
               (SetExTtl::KeepTtl, Some(at)) => {
                  h.set_field_expiry(field, at);
               }
               _ => {}
            }
         }
         true
      };
      loop {
         if let Some(done) = self.hash_mutate(key, apply)? {
            return Ok(done);
         }
         if cond == FieldCond::Fxx {
            return Ok(false);
         }
         let mut h = HashInner::with_capacity(pairs.len());
         apply(&mut h);
         if h.is_empty() {
            // Every field was born already expired: nothing to create.
            let cleared = self
               .data
               .update_with(key, |val| {
                  if val.is_expired() && val.expires_ms != 0 {
                     self.sub_ttl();
                  }
               })
               .is_some();
            if cleared && self.data.remove_if(key, |v| v.is_expired()) {
               self.hash_field_index().track(key, None);
            }
            return Ok(true);
         }
         let next_deadline = h.next_field_deadline();
         let fresh = StoreValue {
            value: FyroDB::Hash(Box::new(h)),
            expires_ms: 0,
         };
         let replaced = self
            .data
            .update_with(key, |val| {
               if val.is_expired() {
                  if val.expires_ms != 0 {
                     self.sub_ttl();
                  }
                  *val = fresh.clone();
                  self.hash_field_index().track(key, next_deadline);
                  true
               } else {
                  false
               }
            })
            .unwrap_or(false);
         if replaced {
            return Ok(true);
         }
         if self.data.insert_if_absent_str(key, fresh) {
            self.hash_field_index().track(key, next_deadline);
            return Ok(true);
         }
      }
   }

   /// Physically purges `key`'s expired fields; called by the sweep.
   pub fn purge_hash_fields(&self, key: &str) {
      let tracked = self.hash_mutate(key, |_| ());
      if !matches!(tracked, Ok(Some(()))) {
         self.hash_field_index().track(key, None);
      }
   }

   /// One bounded pass of active field expiry.
   pub fn sweep_hash_field_ttls(&self, budget: usize) -> usize {
      let index = self.hash_field_index();
      if index.is_empty() {
         return 0;
      }
      let due = index.due(now_ms(), budget);
      for key in &due {
         self.purge_hash_fields(key);
         self.record_current_value(key);
      }
      due.len()
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   fn store_with_hash() -> Store {
      let store = Store::new();
      store
         .hset("h", &[("a", "1"), ("b", "2"), ("c", "3")])
         .unwrap();
      store
   }

   #[test]
   fn hexpire_conditions_follow_redis_rules() {
      let store = store_with_hash();
      let later = now_ms() + 60_000;
      assert_eq!(
         store
            .hexpire_at("h", later, ExpireCond::Nx, &["a", "zz"])
            .unwrap(),
         vec![reply::UPDATED, reply::NO_FIELD]
      );
      assert_eq!(
         store
            .hexpire_at("h", later, ExpireCond::Nx, &["a"])
            .unwrap(),
         vec![reply::NOT_MET]
      );
      assert_eq!(
         store
            .hexpire_at("h", later + 1, ExpireCond::Gt, &["a", "b"])
            .unwrap(),
         vec![reply::UPDATED, reply::NOT_MET]
      );
      assert_eq!(
         store
            .hexpire_at("h", later, ExpireCond::Lt, &["b"])
            .unwrap(),
         vec![reply::UPDATED]
      );
      assert_eq!(
         store
            .hexpire_at("h", 1, ExpireCond::Always, &["c"])
            .unwrap(),
         vec![reply::DELETED]
      );
      assert_eq!(store.hlen("h").unwrap(), 2);
      assert_eq!(
         store.hpersist("h", &["a", "c"]).unwrap(),
         vec![reply::UPDATED, reply::NO_FIELD]
      );
   }

   #[test]
   fn hgetdel_removes_fields_and_finally_the_key() {
      let store = store_with_hash();
      let got = store.hgetdel("h", &["a", "nope"]).unwrap();
      assert_eq!(
         got[0].as_ref().map(|v| v.as_str().to_string()),
         Some("1".into())
      );
      assert!(got[1].is_none());
      store.hgetdel("h", &["b", "c"]).unwrap();
      assert!(!store.exists("h"));
   }

   #[test]
   fn hsetex_respects_fnx_fxx_and_sets_ttl() {
      let store = Store::new();
      let at = now_ms() + 30_000;
      assert!(
         store
            .hsetex("s", FieldCond::Fnx, SetExTtl::At(at), &[("f", "v")])
            .unwrap()
      );
      assert!(
         !store
            .hsetex("s", FieldCond::Fnx, SetExTtl::Clear, &[("f", "x")])
            .unwrap()
      );
      assert!(matches!(store.hfield_ttls("s", &["f"]).unwrap()[0], FieldTtl::At(t) if t == at));
      assert!(
         store
            .hsetex("s", FieldCond::Fxx, SetExTtl::KeepTtl, &[("f", "y")])
            .unwrap()
      );
      assert!(matches!(store.hfield_ttls("s", &["f"]).unwrap()[0], FieldTtl::At(t) if t == at));
      assert!(
         !store
            .hsetex("missing", FieldCond::Fxx, SetExTtl::Clear, &[("f", "y")])
            .unwrap()
      );
   }

   #[test]
   fn hgetex_sets_and_clears_deadlines() {
      let store = store_with_hash();
      let at = now_ms() + 5_000;
      store
         .hgetex("h", &["a"], GetExAction::ExpireAt(at))
         .unwrap();
      assert!(matches!(
         store.hfield_ttls("h", &["a"]).unwrap()[0],
         FieldTtl::At(_)
      ));
      store.hgetex("h", &["a"], GetExAction::Persist).unwrap();
      assert_eq!(
         store.hfield_ttls("h", &["a"]).unwrap()[0],
         FieldTtl::Persistent
      );
   }
}
