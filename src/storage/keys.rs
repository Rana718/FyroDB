use crate::storage::store::Store;
use crate::storage::value::{FyroDB, StoreValue, now_ms};
use crate::utils::util::glob_match;
use customhash::Peeked;
use std::time::Duration;

/// The `NX | XX | GT | LT` options of the `EXPIRE` family.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct ExpireCond {
   pub nx: bool,
   pub xx: bool,
   pub gt: bool,
   pub lt: bool,
}

impl ExpireCond {
   pub fn is_none(&self) -> bool {
      !(self.nx || self.xx || self.gt || self.lt)
   }

   /// `current` is the key's deadline in ms, 0 for none, which counts as an
   /// infinite TTL for `GT` (never greater) and `LT` (always less).
   pub fn allows(&self, current: u64, new: u64) -> bool {
      (!self.nx || current == 0)
         && (!self.xx || current != 0)
         && (!self.gt || (current != 0 && new > current))
         && (!self.lt || current == 0 || new < current)
   }

   /// Parses the options after `key value`. The errors are Valkey's text.
   pub fn parse(opts: &[&str]) -> Result<Self, String> {
      let mut c = Self::default();
      for opt in opts {
         if opt.eq_ignore_ascii_case("NX") {
            c.nx = true;
         } else if opt.eq_ignore_ascii_case("XX") {
            c.xx = true;
         } else if opt.eq_ignore_ascii_case("GT") {
            c.gt = true;
         } else if opt.eq_ignore_ascii_case("LT") {
            c.lt = true;
         } else {
            return Err(format!("Unsupported option {opt}"));
         }
      }
      if c.nx && (c.xx || c.gt || c.lt) {
         return Err("NX and XX, GT or LT options at the same time are not compatible".into());
      }
      if c.gt && c.lt {
         return Err("GT and LT options at the same time are not compatible".into());
      }
      Ok(c)
   }
}

impl Store {
   pub fn del(&self, key: &str) -> bool {
      self.del_bytes(key.as_bytes())
   }

   /// Bytes-key twin of `del` (audit S-2). Non-UTF-8 keys skip the
   /// PG-proxy invalidation (that cache's key domain is UTF-8).
   pub fn del_bytes(&self, key: &[u8]) -> bool {
      let hash = self.data.locate_bytes(key).0;
      self.del_hashed(key, hash, &customhash::pin()).0
   }

   /// `del_bytes` of a key whose hash is known: whether it was there, and whether its
   /// value was a collection, which can take long to free.
   #[inline]
   pub(crate) fn del_hashed(&self, key: &[u8], hash: u64, pin: &customhash::Guard) -> (bool, bool) {
      let (mut live, mut collection) = (false, false);
      let take = |v: &StoreValue| {
         live = !v.is_expired_precise() && !v.value.is_drained_collection();
         collection = v.value.as_string().is_none();
         true
      };
      if self.data.remove_hashed_if(key, hash, take, pin) {
         self.record_removal(key);
      }
      (live, collection)
   }

   #[inline]
   pub(crate) fn record_removal(&self, key: &[u8]) {
      if self.has_replication()
         || !self.hash_field_index().is_empty()
         || self.dbcache_manager().is_some()
      {
         self.log_removal(key);
      }
   }

   /// Logs the state after a removal: a delete, unless another writer made the key again.
   #[inline(never)]
   fn log_removal(&self, key: &[u8]) {
      self.record_current_value_bytes(key);
      let key = crate::storage::key_str(key);
      if !self.hash_field_index().is_empty() {
         self.hash_field_index().track(key, None);
      }
      if let Some(mgr) = self.dbcache_manager() {
         mgr.invalidate_key(key);
      }
   }

   /// Runs `f` on the value of `key`, and deletes the key if that emptied it.
   #[inline]
   pub(crate) fn update_collection<R>(
      &self,
      key: &str,
      mut f: impl FnMut(&mut StoreValue) -> R,
   ) -> Option<R> {
      let mut emptied = false;
      let result = self.data.update_with(key, |val| {
         let result = f(val);
         emptied = val.value.is_drained_collection();
         result
      });
      if emptied {
         self.drop_if_empty(key);
      }
      result
   }

   /// A competing first writer can win the insert. Only publish the winning attempt's reply.
   #[inline]
   pub(crate) fn upsert_collection<R>(
      &self,
      key: &str,
      empty: impl Fn() -> FyroDB,
      apply: impl Fn(&mut FyroDB) -> Result<R, &'static str>,
   ) -> Result<R, &'static str> {
      loop {
         if let Some(result) = self.update_collection(key, |val| {
            if val.is_expired() {
               self.sub_ttl();
               if matches!(val.value, FyroDB::Hash(_)) {
                  self.hash_field_index().track(key, None);
               }
               val.value = empty();
               val.expires_ms = 0;
            }
            apply(&mut val.value)
         }) {
            return result;
         }
         let mut value = empty();
         let reply = apply(&mut value)?;
         if value.is_drained_collection()
            || self.data.insert_if_absent_str(
               key,
               StoreValue {
                  value,
                  expires_ms: 0,
               },
            )
         {
            return Ok(reply);
         }
      }
   }

   pub(crate) fn drop_if_empty(&self, key: &str) {
      let (mut had_ttl, mut is_hash) = (false, false);
      let dropped = self.data.remove_if(key, |v| {
         had_ttl = v.expires_ms != 0;
         is_hash = matches!(v.value, FyroDB::Hash(_));
         v.value.is_drained_collection()
      });
      if dropped && had_ttl {
         self.sub_ttl();
      }
      if dropped && is_hash && !self.hash_field_index().is_empty() {
         self.hash_field_index().track(key, None);
      }
   }

   /// Replaces `key` by a computed collection; an empty one deletes it.
   pub(crate) fn store_collection(&self, key: &str, value: StoreValue) {
      if value.value.is_drained_collection() {
         self.del(key);
      } else {
         self.data.insert_str(key, value);
      }
   }

   pub fn exists(&self, key: &str) -> bool {
      match unsafe { self.data.peek_with(key, StoreValue::peek_exists) } {
         Peeked::Missing => return false,
         Peeked::Answer(live) => return live,
         Peeked::Unknown => {}
      }
      matches!(self.data.get_ref(key), Some(e) if !e.is_expired_precise() && !e.value.is_drained_collection())
   }

   pub fn expire(&self, key: &str, duration: Duration) -> bool {
      let result = self.data.update_with(key, |val| {
         if val.is_expired() || val.value.is_drained_collection() {
            return None;
         }
         let was_persistent = val.expires_ms == 0;
         val.expires_ms = now_ms() + duration.as_millis() as u64;
         Some(was_persistent)
      });
      let Some(was_persistent) = result.flatten() else {
         return false;
      };
      if was_persistent {
         self.add_ttl();
      }
      // The logged value carries the new deadline.
      self.record_current_value(key);
      true
   }

   pub fn expire_ms(&self, key: &str, abs_ms: u64) -> bool {
      self.expire_ms_bytes(key.as_bytes(), abs_ms)
   }

   /// `EXPIRE` with a condition on the current deadline, checked under the lock that
   /// applies the new one. A deadline in the past deletes the key.
   pub fn expire_ms_bytes_if(&self, key: &[u8], abs_ms: u64, cond: ExpireCond) -> bool {
      let now = now_ms();
      let admits = |val: &StoreValue| {
         !val.is_expired_at(now)
            && !val.value.is_drained_collection()
            && cond.allows(val.expires_ms, abs_ms)
      };
      if abs_ms <= now {
         let removed = self.data.remove_if_bytes(key, admits);
         if removed {
            self.record_removal(key);
         }
         return removed;
      }
      let hash = self.data.locate_bytes(key).0;
      let was_persistent = self
         .data
         .update_if_at(key, hash, std::ptr::null(), admits, |val| {
            std::mem::replace(&mut val.expires_ms, abs_ms) == 0
         });
      if was_persistent == Some(true) {
         self.add_ttl();
      }
      if was_persistent.is_some() {
         self.record_current_value_bytes(key);
      }
      was_persistent.is_some()
   }

   /// Bytes-key twin of `expire_ms` (audit S-2).
   pub fn expire_ms_bytes(&self, key: &[u8], abs_ms: u64) -> bool {
      if abs_ms <= now_ms() {
         return self.del_bytes(key);
      }
      let found = self.expire_at(key, self.data.locate_bytes(key).0, std::ptr::null(), abs_ms);
      if found {
         // The logged value carries the new deadline.
         self.record_current_value_bytes(key);
      }
      found
   }

   /// Sets a deadline that has not passed and logs nothing: whether the key exists.
   /// See `getset_to_buf` for `hash` and `entry`.
   #[inline]
   pub(crate) fn expire_at(&self, key: &[u8], hash: u64, entry: *const (), abs_ms: u64) -> bool {
      let found = self.data.update_at(key, hash, entry, |val| {
         (!val.is_expired()).then(|| std::mem::replace(&mut val.expires_ms, abs_ms))
      });
      let old = found.flatten();
      if old == Some(0) {
         self.add_ttl();
      }
      old.is_some()
   }

   pub fn persist(&self, key: &str) -> bool {
      let ok = self
         .data
         .update_with(key, |val| {
            if val.is_expired() || val.expires_ms == 0 {
               return false;
            }
            val.expires_ms = 0;
            true
         })
         .unwrap_or(false);
      if ok {
         self.sub_ttl();
      }
      ok
   }

   pub fn ttl(&self, key: &str) -> Option<Duration> {
      let data = self.data.get_ref(key)?;
      if data.is_expired() {
         return None;
      }
      data.ttl_ms().map(Duration::from_millis)
   }

   pub fn pttl(&self, key: &str) -> Option<Duration> {
      self.ttl(key)
   }

   pub fn ttl_value_ms(&self, key: &str) -> i64 {
      match unsafe { self.data.peek_with(key, |e| Some(e.ttl_value_ms())) } {
         Peeked::Missing => -2,
         Peeked::Answer(ms) => ms,
         Peeked::Unknown => self.data.get_ref(key).map_or(-2, |e| e.ttl_value_ms()),
      }
   }

   pub fn rename(&self, old_key: &str, new_key: &str) -> bool {
      if old_key == new_key {
         return self.exists(old_key);
      }
      match self.data.remove(old_key) {
         Some(entry) if !entry.is_expired() => {
            let dl = entry.value.as_hash().and_then(|h| h.next_field_deadline());
            self.data.insert_str(new_key, entry);
            if !self.hash_field_index().is_empty() || dl.is_some() {
               self.hash_field_index().track(old_key, None);
               self.hash_field_index().track(new_key, dl);
            }
            true
         }
         _ => {
            if !self.hash_field_index().is_empty() {
               self.hash_field_index().track(old_key, None);
            }
            false
         }
      }
   }

   pub fn renamenx(&self, old_key: &str, new_key: &str) -> bool {
      if old_key == new_key {
         return false;
      }
      match self.data.remove(old_key) {
         Some(entry) if !entry.is_expired() => {
            let dl = entry.value.as_hash().and_then(|h| h.next_field_deadline());
            self.data.remove_if(new_key, |v| v.is_expired_precise());
            if self.data.insert_if_absent_str(new_key, entry.clone()) {
               if !self.hash_field_index().is_empty() || dl.is_some() {
                  self.hash_field_index().track(old_key, None);
                  self.hash_field_index().track(new_key, dl);
               }
               true
            } else {
               self.data.insert_str(old_key, entry);
               false
            }
         }
         _ => false,
      }
   }

   pub fn copy(&self, src: &str, dst: &str, replace: bool) -> bool {
      if !replace && self.exists(dst) {
         return false;
      }
      let vref = match self.data.get_ref(src) {
         Some(e) if !e.is_expired() => e,
         _ => return false,
      };
      let entry: crate::storage::value::StoreValue = (*vref).clone();
      drop(vref);
      let dl = entry.value.as_hash().and_then(|h| h.next_field_deadline());
      let has_ttl = entry.expires_ms != 0;
      let copied = if replace {
         self.data.insert_str(dst, entry);
         true
      } else {
         self.data.remove_if(dst, |v| v.is_expired_precise());
         self.data.insert_if_absent_str(dst, entry)
      };
      if copied && has_ttl {
         self.add_ttl();
      }
      if copied && (!self.hash_field_index().is_empty() || dl.is_some()) {
         self.hash_field_index().track(dst, dl);
      }
      copied
   }

   pub fn randomkey(&self) -> Option<String> {
      let shard_count = self.data.shard_count();
      if shard_count == 0 || self.data.is_empty() {
         return None;
      }

      let now = now_ms();
      let stack_entropy = &now as *const u64 as u64;
      let mut seed = now ^ 0x517cc1b727220a95 ^ stack_entropy;
      seed ^= seed << 13;
      seed ^= seed >> 7;
      seed ^= seed << 17;

      let shard_start = (seed as usize) % shard_count;
      let slot_seed = {
         seed ^= seed << 13;
         seed ^= seed >> 7;
         seed ^= seed << 17;
         seed
      };

      for i in 0..shard_count {
         let shard_idx = (shard_start + i) % shard_count;
         let slot_count = self.data.shard_slot_count(shard_idx);
         if slot_count == 0 {
            continue;
         }
         let start = (slot_seed as usize) % slot_count;
         for offset in 0..slot_count {
            let slot_idx = (start + offset) % slot_count;
            if let Some(Some(key)) = self.data.peek_slot_with(shard_idx, slot_idx, |k, v| {
               (!v.is_expired()).then(|| k.to_string())
            }) {
               return Some(key);
            }
         }
      }
      None
   }

   pub fn keys_matching(&self, pattern: &str) -> Vec<String> {
      let mut keys = Vec::new();
      self.data.for_each(|key, val| {
         if !val.is_expired() && glob_match(pattern, key) {
            keys.push(key.to_string());
         }
      });
      keys
   }

   pub fn keys_matching_to_buf(&self, pattern: &str, out: &mut Vec<u8>) {
      let mut keys = Vec::new();
      self.data.for_each(|key, val| {
         if !val.is_expired() && glob_match(pattern, key) {
            keys.push(crate::storage::value::SmallStr::new(key));
         }
      });
      crate::utils::resp::write_array_header(out, keys.len());
      for k in &keys {
         k.write_resp(out);
      }
   }
}
