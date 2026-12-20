use crate::storage::store::Store;
use crate::storage::value::{FyroDB, HashInner, SmallStr, StoreValue};

impl Store {
   /// Single-field HSET run under one lock, per-command added flags;
   /// hset cannot recover per-command flags from a total.
   pub fn hset_added_flags(
      &self,
      key: &str,
      fields: &[(&str, &str)],
   ) -> Result<Vec<bool>, &'static str> {
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            let mut h = HashInner::new();
            let flags: Vec<bool> = fields.iter().map(|(f, v)| h.insert_ref(f, v)).collect();
            val.value = FyroDB::Hash(Box::new(h));
            val.expires_ms = 0;
            return Ok(flags);
         }
         match val.value.as_hash_mut() {
            Some(h) => Ok(fields.iter().map(|(f, v)| h.insert_ref(f, v)).collect()),
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => r,
         None => {
            let mut h = HashInner::new();
            let flags: Vec<bool> = fields.iter().map(|(f, v)| h.insert_ref(f, v)).collect();
            self.data.insert_str(
               key,
               StoreValue {
                  value: FyroDB::Hash(Box::new(h)),
                  expires_ms: 0,
               },
            );
            Ok(flags)
         }
      }
   }

   pub fn hset_bytes_raw(
      &self,
      key: &str,
      fields: &[(&[u8], &[u8])],
   ) -> Result<usize, &'static str> {
      for &(f, _) in fields {
         if std::str::from_utf8(f).is_err() {
            return Err("invalid field name encoding");
         }
      }

      let insert_and_count = |h: &mut HashInner| {
         let mut added = 0;
         for &(f, v) in fields {
            // SAFETY: validated above
            let name = unsafe { std::str::from_utf8_unchecked(f) };
            if h.insert_bytes(name, v) {
               added += 1;
            }
         }
         added
      };

      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            let mut h = HashInner::with_capacity(fields.len());
            let added = insert_and_count(&mut h);
            val.value = FyroDB::Hash(Box::new(h));
            val.expires_ms = 0;
            return Ok(added);
         }
         match val.value.as_hash_mut() {
            Some(h) => {
               let had_ttls = h.has_field_ttls();
               let added = insert_and_count(h);
               if had_ttls {
                  h.normalize();
                  self.hash_field_index().track(key, h.next_field_deadline());
               }
               Ok(added)
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => r,
         None => {
            let mut h = HashInner::with_capacity(fields.len());
            let added = insert_and_count(&mut h);
            self.data.insert_str(
               key,
               StoreValue {
                  value: FyroDB::Hash(Box::new(h)),
                  expires_ms: 0,
               },
            );
            Ok(added)
         }
      }
   }

   pub fn hset_bytes(&self, key: &str, fields: &[(&str, &[u8])]) -> Result<usize, &'static str> {
      let insert_and_count = |h: &mut HashInner| {
         let mut added = 0;
         for &(f, v) in fields {
            if h.insert_bytes(f, v) {
               added += 1;
            }
         }
         added
      };
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            let mut h = HashInner::with_capacity(fields.len());
            let added = insert_and_count(&mut h);
            val.value = FyroDB::Hash(Box::new(h));
            val.expires_ms = 0;
            return Ok(added);
         }
         match val.value.as_hash_mut() {
            Some(h) => {
               let had_ttls = h.has_field_ttls();
               let added = insert_and_count(h);
               if had_ttls {
                  h.normalize();
                  self.hash_field_index().track(key, h.next_field_deadline());
               }
               Ok(added)
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => r,
         None => {
            let mut h = HashInner::with_capacity(fields.len());
            let added = insert_and_count(&mut h);
            self.data.insert_str(
               key,
               StoreValue {
                  value: FyroDB::Hash(Box::new(h)),
                  expires_ms: 0,
               },
            );
            Ok(added)
         }
      }
   }

   pub fn hset_bytes_added_flags(
      &self,
      key: &str,
      fields: &[(&str, &[u8])],
   ) -> Result<smallvec::SmallVec<[bool; 32]>, &'static str> {
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            if val.expires_ms != 0 {
               self.sub_ttl();
            }
            let mut h = HashInner::new();
            let flags: smallvec::SmallVec<[bool; 32]> =
               fields.iter().map(|(f, v)| h.insert_bytes(f, v)).collect();
            val.value = FyroDB::Hash(Box::new(h));
            val.expires_ms = 0;
            self.hash_field_index().track(key, None);
            return Ok(flags);
         }
         match val.value.as_hash_mut() {
            Some(h) => {
               let had_ttls = h.has_field_ttls();
               let flags: smallvec::SmallVec<[bool; 32]> =
                  fields.iter().map(|(f, v)| h.insert_bytes(f, v)).collect();
               if had_ttls {
                  h.normalize();
                  self.hash_field_index().track(key, h.next_field_deadline());
               }
               Ok(flags)
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => r,
         None => {
            let mut h = HashInner::new();
            let flags: smallvec::SmallVec<[bool; 32]> =
               fields.iter().map(|(f, v)| h.insert_bytes(f, v)).collect();
            self.data.insert_str(
               key,
               StoreValue {
                  value: FyroDB::Hash(Box::new(h)),
                  expires_ms: 0,
               },
            );
            Ok(flags)
         }
      }
   }
   pub fn hset_flat(&self, key: &str, pairs: &[&str]) -> Result<usize, &'static str> {
      let (chunks, _) = pairs.as_chunks::<2>();
      let insert_and_count = |h: &mut HashInner| {
         let mut added = 0;
         for &[f, v] in chunks {
            if h.insert_ref(f, v) {
               added += 1;
            }
         }
         added
      };

      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            let mut h = HashInner::with_capacity(chunks.len());
            let added = insert_and_count(&mut h);
            val.value = FyroDB::Hash(Box::new(h));
            val.expires_ms = 0;
            return Ok(added);
         }
         match val.value.as_hash_mut() {
            Some(h) => {
               let had_ttls = h.has_field_ttls();
               let added = insert_and_count(h);
               if had_ttls {
                  h.normalize();
                  self.hash_field_index().track(key, h.next_field_deadline());
               }
               Ok(added)
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => r,
         None => {
            let mut h = HashInner::with_capacity(chunks.len());
            let added = insert_and_count(&mut h);
            self.data.insert_str(
               key,
               StoreValue {
                  value: FyroDB::Hash(Box::new(h)),
                  expires_ms: 0,
               },
            );
            Ok(added)
         }
      }
   }

   pub fn hset(&self, key: &str, fields: &[(&str, &str)]) -> Result<usize, &'static str> {
      let insert_and_count = |h: &mut HashInner| {
         let mut added = 0;
         for &(f, v) in fields {
            if h.insert_ref(f, v) {
               added += 1;
            }
         }
         added
      };
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            let mut h = HashInner::with_capacity(fields.len());
            let added = insert_and_count(&mut h);
            val.value = FyroDB::Hash(Box::new(h));
            val.expires_ms = 0;
            return Ok(added);
         }
         match val.value.as_hash_mut() {
            Some(h) => {
               let had_ttls = h.has_field_ttls();
               let added = insert_and_count(h);
               if had_ttls {
                  h.normalize();
                  self.hash_field_index().track(key, h.next_field_deadline());
               }
               Ok(added)
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => r,
         None => {
            let mut h = HashInner::with_capacity(fields.len());
            let added = insert_and_count(&mut h);
            self.data.insert_str(
               key,
               StoreValue {
                  value: FyroDB::Hash(Box::new(h)),
                  expires_ms: 0,
               },
            );
            Ok(added)
         }
      }
   }

   pub fn hsetnx(&self, key: &str, field: &str, value: &str) -> Result<bool, &'static str> {
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            if val.expires_ms != 0 {
               self.sub_ttl();
            }
            let mut h = HashInner::with_capacity(1);
            h.insert_ref(field, value);
            val.value = FyroDB::Hash(Box::new(h));
            val.expires_ms = 0;
            self.hash_field_index().track(key, None);
            return Ok(true);
         }
         match val.value.as_hash_mut() {
            Some(h) => {
               if h.get(field).is_some() {
                  Ok(false)
               } else {
                  let had_ttls = h.has_field_ttls();
                  h.insert_ref(field, value);
                  if had_ttls {
                     h.normalize();
                     self.hash_field_index().track(key, h.next_field_deadline());
                  }
                  Ok(true)
               }
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => r,
         None => {
            let mut h = HashInner::with_capacity(1);
            h.insert_ref(field, value);
            self.data.insert_str(
               key,
               StoreValue {
                  value: FyroDB::Hash(Box::new(h)),
                  expires_ms: 0,
               },
            );
            Ok(true)
         }
      }
   }

   #[inline]
   pub(crate) fn with_hash_ref<R, F>(&self, key: &str, default: R, f: F) -> Result<R, &'static str>
   where
      F: FnOnce(&HashInner) -> R,
   {
      match self.data.get_ref(key) {
         None => Ok(default),
         Some(e) if e.is_expired() => Ok(default),
         Some(e) => match e.value.as_hash() {
            Some(h) => Ok(f(h)),
            None => Err("WRONGTYPE"),
         },
      }
   }

   pub fn hget(&self, key: &str, field: &str) -> Result<Option<String>, &'static str> {
      self.with_hash_ref(key, None, |h| h.get(field).map(|v| v.to_string()))
   }

   pub fn hstrlen(&self, key: &str, field: &str) -> Result<usize, &'static str> {
      self.with_hash_ref(key, 0, |h| h.get(field).map_or(0, |v| v.as_bytes().len()))
   }

   /// Zero-alloc HGET: writes the bulk reply straight into `out`.
   pub fn hget_to_buf(
      &self,
      key: &str,
      field: &str,
      out: &mut Vec<u8>,
   ) -> Result<bool, &'static str> {
      self.with_hash_ref(key, false, |h| match h.get(field) {
         Some(v) => {
            v.write_resp(out);
            true
         }
         None => false,
      })
   }

   pub fn hmget(&self, key: &str, fields: &[&str]) -> Result<Vec<Option<String>>, &'static str> {
      self.with_hash_ref(key, vec![None; fields.len()], |h| {
         fields
            .iter()
            .map(|f| h.get(f).map(|v| v.to_string()))
            .collect()
      })
   }

   /// Nil for missing fields; truncation keeps seqlock retries idempotent.
   pub fn hmget_to_buf(
      &self,
      key: &str,
      fields: &[&str],
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      let start_len = out.len();
      let result = self.data.read_consistent(key, |val| {
         out.truncate(start_len);
         if val.is_expired() {
            crate::utils::resp::write_array_header(out, fields.len());
            for _ in fields {
               crate::utils::resp::write_nil(out);
            }
            return Ok(());
         }
         match val.value.as_hash() {
            Some(h) => {
               out.reserve(fields.len() * 32);
               crate::utils::resp::write_array_header(out, fields.len());
               for f in fields {
                  match h.get(f) {
                     Some(v) => v.write_resp(out),
                     None => crate::utils::resp::write_nil(out),
                  }
               }
               Ok(())
            }
            None => Err("WRONGTYPE"),
         }
      });
      match result {
         Some(r) => r,
         None => {
            crate::utils::resp::write_array_header(out, fields.len());
            for _ in fields {
               crate::utils::resp::write_nil(out);
            }
            Ok(())
         }
      }
   }

   pub fn hgetall(&self, key: &str) -> Result<Vec<(String, String)>, &'static str> {
      let result = self.data.read_consistent(key, |val| {
         if val.is_expired() {
            return Ok(vec![]);
         }
         match val.value.as_hash() {
            Some(h) => Ok(h
               .iter()
               .map(|(k, v)| (k.to_string(), v.to_string()))
               .collect()),
            None => Err("WRONGTYPE"),
         }
      });
      result.unwrap_or_else(|| Ok(vec![]))
   }

   /// Bulk elements stream into `out`; truncation keeps retries idempotent.
   pub fn hgetall_to_buf(&self, key: &str, out: &mut Vec<u8>) -> Result<usize, &'static str> {
      let start_len = out.len();
      let result = self.data.read_consistent(key, |val| {
         out.truncate(start_len);
         if val.is_expired() {
            crate::utils::resp::write_array_header(out, 0);
            return Ok(0);
         }
         match val.value.as_hash() {
            Some(h) => {
               let now = crate::storage::value::approx_now_ms();
               let n = h.len_at(now);
               out.reserve(n * 32);
               crate::utils::resp::write_array_header(out, n * 2);
               for (k, v) in h.iter_at(now) {
                  k.write_resp(out);
                  v.write_resp(out);
               }
               Ok(n)
            }
            None => Err("WRONGTYPE"),
         }
      });
      match result {
         Some(r) => r,
         None => {
            out.truncate(start_len);
            crate::utils::resp::write_array_header(out, 0);
            Ok(0)
         }
      }
   }

   pub fn hdel(&self, key: &str, fields: &[&str]) -> Result<usize, &'static str> {
      let mut empty = false;
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            return Ok(0);
         }
         match val.value.as_hash_mut() {
            Some(h) => {
               let had_ttls = h.has_field_ttls();
               if had_ttls {
                  h.purge_expired(crate::storage::value::now_ms());
               }
               let count = fields
                  .iter()
                  .filter(|f| h.remove_small(f).is_some())
                  .count();
               if had_ttls {
                  h.normalize();
                  empty = h.is_empty();
                  self
                     .hash_field_index()
                     .track(key, if empty { None } else { h.next_field_deadline() });
               }
               Ok(count)
            }
            None => Err("WRONGTYPE"),
         }
      });
      if empty {
         self
            .data
            .remove_if(key, |v| v.value.as_hash().is_some_and(|h| h.is_empty()));
      }
      result.unwrap_or(Ok(0))
   }

   pub fn hexists(&self, key: &str, field: &str) -> Result<bool, &'static str> {
      self.with_hash_ref(key, false, |h| h.contains_key(field))
   }

   pub fn hlen(&self, key: &str) -> Result<usize, &'static str> {
      self.with_hash_ref(key, 0, |h| h.len())
   }

   pub fn hkeys(&self, key: &str) -> Result<Vec<String>, &'static str> {
      let result = self.data.read_consistent(key, |val| {
         if val.is_expired() {
            return Ok(vec![]);
         }
         match val.value.as_hash() {
            Some(h) => Ok(h.keys().into_iter().map(|v| v.to_string()).collect()),
            None => Err("WRONGTYPE"),
         }
      });
      result.unwrap_or_else(|| Ok(vec![]))
   }

   pub fn hkeys_to_buf(&self, key: &str, out: &mut Vec<u8>) -> Result<usize, &'static str> {
      let start_len = out.len();
      let result = self.data.read_consistent(key, |val| {
         out.truncate(start_len);
         if val.is_expired() {
            crate::utils::resp::write_array_header(out, 0);
            return Ok(0);
         }
         match val.value.as_hash() {
            Some(h) => {
               let now = crate::storage::value::approx_now_ms();
               let n = h.len_at(now);
               out.reserve(n * 20);
               crate::utils::resp::write_array_header(out, n);
               for (k, _) in h.iter_at(now) {
                  k.write_resp(out);
               }
               Ok(n)
            }
            None => Err("WRONGTYPE"),
         }
      });
      match result {
         Some(r) => r,
         None => {
            out.truncate(start_len);
            crate::utils::resp::write_array_header(out, 0);
            Ok(0)
         }
      }
   }

   pub fn hvals(&self, key: &str) -> Result<Vec<String>, &'static str> {
      let result = self.data.read_consistent(key, |val| {
         if val.is_expired() {
            return Ok(vec![]);
         }
         match val.value.as_hash() {
            Some(h) => Ok(h.values().into_iter().map(|v| v.to_string()).collect()),
            None => Err("WRONGTYPE"),
         }
      });
      match result {
         Some(r) => r,
         None => Ok(vec![]),
      }
   }

   pub fn hvals_to_buf(&self, key: &str, out: &mut Vec<u8>) -> Result<usize, &'static str> {
      let start_len = out.len();
      let result = self.data.read_consistent(key, |val| {
         out.truncate(start_len);
         if val.is_expired() {
            crate::utils::resp::write_array_header(out, 0);
            return Ok(0);
         }
         match val.value.as_hash() {
            Some(h) => {
               let now = crate::storage::value::approx_now_ms();
               let n = h.len_at(now);
               out.reserve(n * 20);
               crate::utils::resp::write_array_header(out, n);
               for (_, v) in h.iter_at(now) {
                  v.write_resp(out);
               }
               Ok(n)
            }
            None => Err("WRONGTYPE"),
         }
      });
      result.unwrap_or_else(|| {
         out.truncate(start_len);
         crate::utils::resp::write_array_header(out, 0);
         Ok(0)
      })
   }

   pub fn hincrby(&self, key: &str, field: &str, by: i64) -> Result<i64, &'static str> {
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            let v = vec![SmallStr::new(field), SmallStr::from_int(by)];
            val.value = FyroDB::Hash(Box::new(HashInner::Compact(v)));
            val.expires_ms = 0;
            return Ok(by);
         }
         match val.value.as_hash_mut() {
            Some(h) => {
               if let Some(v) = h.get_mut(field) {
                  let n = match v
                     .try_as_str()
                     .ok()
                     .and_then(|s| s.parse::<i64>().ok())
                     .ok_or(())
                  {
                     Ok(n) => n,
                     Err(_) => return Err("value is not an integer or out of range"),
                  };

                  let (new, overflow) = n.overflowing_add(by);
                  if overflow {
                     return Err("increment or decrement would overflow");
                  }
                  *v = SmallStr::from_int(new);
                  Ok(new)
               } else {
                  h.insert_field(field, SmallStr::from_int(by));
                  Ok(by)
               }
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => r,
         None => {
            let v = vec![SmallStr::new(field), SmallStr::from_int(by)];
            if self.data.insert_if_absent_str(
               key,
               StoreValue {
                  value: FyroDB::Hash(Box::new(HashInner::Compact(v))),
                  expires_ms: 0,
               },
            ) {
               Ok(by)
            } else {
               self.hincrby(key, field, by)
            }
         }
      }
   }

   pub fn hincrbyfloat(&self, key: &str, field: &str, by: f64) -> Result<f64, &'static str> {
      if !by.is_finite() {
         return Err("increment would produce NaN or Infinity");
      }
      let clean_by = if by == 0.0 { 0.0 } else { by };
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            let v = vec![SmallStr::new(field), SmallStr::from_float(clean_by)];
            val.value = FyroDB::Hash(Box::new(HashInner::Compact(v)));
            val.expires_ms = 0;
            return Ok(clean_by);
         }
         match val.value.as_hash_mut() {
            Some(h) => {
               if let Some(v) = h.get_mut(field) {
                  let n = match v.try_as_str().ok().and_then(|s| s.parse::<f64>().ok()) {
                     Some(n) if n.is_finite() => n,
                     _ => return Err("value is not a valid float"),
                  };
                  let raw = n + by;
                  if !raw.is_finite() {
                     return Err("increment would produce NaN or Infinity");
                  }
                  let new = if raw == 0.0 { 0.0 } else { raw };
                  *v = SmallStr::from_float(new);
                  Ok(new)
               } else {
                  h.insert_field(field, SmallStr::from_float(clean_by));
                  Ok(clean_by)
               }
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => r,
         None => {
            let v = vec![SmallStr::new(field), SmallStr::from_float(clean_by)];
            if self.data.insert_if_absent_str(
               key,
               StoreValue {
                  value: FyroDB::Hash(Box::new(HashInner::Compact(v))),
                  expires_ms: 0,
               },
            ) {
               Ok(clean_by)
            } else {
               self.hincrbyfloat(key, field, by)
            }
         }
      }
   }
}

#[cfg(test)]
mod missing_key_tests {
   use super::*;

   #[test]
   fn empty_replies_on_missing_and_expired_keys() {
      let store = Store::new();
      let mut out = Vec::new();
      store.hgetall_to_buf("missing", &mut out).unwrap();
      assert_eq!(out, b"*0\r\n");

      let mut out = Vec::new();
      store.smembers_to_buf("missing", &mut out).unwrap();
      assert_eq!(out, b"*0\r\n");

      let mut out = Vec::new();
      store.lrange_to_buf("missing", 0, -1, &mut out).unwrap();
      assert_eq!(out, b"*0\r\n");

      let mut h = HashInner::new();
      h.insert_ref("f", "v");
      self::Store::with_config(1, 100).data.insert_str(
         "exp:h",
         crate::storage::value::StoreValue {
            value: crate::storage::value::FyroDB::Hash(Box::new(h)),
            expires_ms: 1,
         },
      );
      std::thread::sleep(std::time::Duration::from_millis(20));
      let mut out = Vec::new();
      store.hgetall_to_buf("exp:h", &mut out).unwrap();
      assert_eq!(out, b"*0\r\n");
   }
}
