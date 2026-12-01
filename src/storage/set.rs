use crate::storage::store::Store;
use crate::storage::value::{FyroDB, SetInner, SetMemberRef, SmallStr, StoreValue};
use foldhash::{HashSet, HashSetExt};

/// `SRANDMEMBER`: distinct members, or repeats allowed when negative.
fn random_members(set: &SetInner, count: i64) -> Vec<SetMemberRef<'_>> {
   match count {
      0.. => set.sample(count as usize),
      _ => (0..count.unsigned_abs())
         .map_while(|_| set.random())
         .collect(),
   }
}

impl Store {
   /// Single-member SADD run under one lock, writes per-command `:1\r\n` / `:0\r\n` directly to `out`.
   pub fn sadd_added_flags_into(
      &self,
      key: &str,
      members: &[&str],
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      out.reserve(members.len() * 4);
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            let mut set = SetInner::with_capacity(members.len());
            for m in members {
               let added = set.insert_str(m);
               out.extend_from_slice(if added { b":1\r\n" } else { b":0\r\n" });
            }
            val.value = FyroDB::Set(Box::new(set));
            val.expires_ms = 0;
            return Ok(());
         }
         match val.value.as_set_mut() {
            Some(s) => {
               s.reserve(members.len());
               for m in members {
                  let added = s.insert_str(m);
                  out.extend_from_slice(if added { b":1\r\n" } else { b":0\r\n" });
               }
               Ok(())
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => r,
         None => {
            let mut set = SetInner::with_capacity(members.len());
            for m in members {
               let added = set.insert_str(m);
               out.extend_from_slice(if added { b":1\r\n" } else { b":0\r\n" });
            }
            self.data.insert_str(
               key,
               StoreValue {
                  value: FyroDB::Set(Box::new(set)),
                  expires_ms: 0,
               },
            );
            Ok(())
         }
      }
   }

   /// Single-member SADD run under one lock, per-command added flags;
   /// sadd cannot recover per-command flags from a total.
   pub fn sadd_added_flags(&self, key: &str, members: &[&str]) -> Result<Vec<bool>, &'static str> {
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            let mut set = SetInner::new();
            let flags: Vec<bool> = members.iter().map(|m| set.insert_str(m)).collect();
            val.value = FyroDB::Set(Box::new(set));
            val.expires_ms = 0;
            return Ok(flags);
         }
         match val.value.as_set_mut() {
            Some(s) => Ok(members.iter().map(|m| s.insert_str(m)).collect()),
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => r,
         None => {
            let mut set = SetInner::new();
            let flags: Vec<bool> = members.iter().map(|m| set.insert_str(m)).collect();
            self.data.insert_str(
               key,
               StoreValue {
                  value: FyroDB::Set(Box::new(set)),
                  expires_ms: 0,
               },
            );
            Ok(flags)
         }
      }
   }

   pub fn sadd(&self, key: &str, members: &[&str]) -> Result<usize, &'static str> {
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            let mut set = SetInner::new();
            let added = members.iter().filter(|m| set.insert_str(m)).count();
            val.value = FyroDB::Set(Box::new(set));
            val.expires_ms = 0;
            return Ok(added);
         }
         match val.value.as_set_mut() {
            Some(s) => {
               let mut added = 0;
               for m in members {
                  if s.insert_str(m) {
                     added += 1;
                  }
               }
               Ok(added)
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => r,
         None => {
            let mut set = SetInner::new();
            let added = members.iter().filter(|m| set.insert_str(m)).count();
            self.data.insert_str(
               key,
               StoreValue {
                  value: FyroDB::Set(Box::new(set)),
                  expires_ms: 0,
               },
            );
            Ok(added)
         }
      }
   }

   pub fn srem(&self, key: &str, members: &[&str]) -> Result<usize, &'static str> {
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            return Ok(0);
         }
         match val.value.as_set_mut() {
            Some(s) => {
               let removed = members.iter().filter(|m| s.remove(m)).count();
               Ok(removed)
            }
            None => Err("WRONGTYPE"),
         }
      });

      result.unwrap_or(Ok(0))
   }

   #[inline]
   pub(crate) fn with_set_ref<R, F>(&self, key: &str, default: R, f: F) -> Result<R, &'static str>
   where
      F: FnOnce(&SetInner) -> R,
   {
      match self.data.get_ref(key) {
         None => Ok(default),
         Some(e) if e.is_expired() => Ok(default),
         Some(e) => match e.value.as_set() {
            Some(s) => Ok(f(s)),
            None => Err("WRONGTYPE"),
         },
      }
   }

   pub fn sismember(&self, key: &str, member: &str) -> Result<bool, &'static str> {
      self.with_set_ref(key, false, |s| s.contains(member))
   }

   pub fn smismember(&self, key: &str, members: &[&str]) -> Result<Vec<bool>, &'static str> {
      self.with_set_ref(key, vec![false; members.len()], |s| {
         members.iter().map(|m| s.contains(m)).collect()
      })
   }

   /// One integer per member; truncation keeps retries idempotent.
   pub fn smismember_to_buf(
      &self,
      key: &str,
      members: &[&str],
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      let start_len = out.len();
      let result = self.data.read_consistent(key, |val| {
         out.truncate(start_len);
         if val.is_expired() {
            crate::utils::resp::write_array_header(out, members.len());
            for _ in members {
               crate::utils::resp::write_integer(out, 0);
            }
            return Ok(());
         }
         match val.value.as_set() {
            Some(s) => {
               crate::utils::resp::write_array_header(out, members.len());
               for m in members {
                  crate::utils::resp::write_integer(out, s.contains(m) as i64);
               }
               Ok(())
            }
            None => Err("WRONGTYPE"),
         }
      });
      match result {
         Some(r) => r,
         None => {
            crate::utils::resp::write_array_header(out, members.len());
            for _ in members {
               crate::utils::resp::write_integer(out, 0);
            }
            Ok(())
         }
      }
   }

   pub fn smembers(&self, key: &str) -> Result<Vec<String>, &'static str> {
      let result = self.data.read_consistent(key, |val| {
         if val.is_expired() {
            return Ok(vec![]);
         }
         match val.value.as_set() {
            Some(s) => Ok(s.iter().map(|m| m.to_string()).collect()),
            None => Err("WRONGTYPE"),
         }
      });
      result.unwrap_or_else(|| Ok(vec![]))
   }

   /// Bulk elements stream into `out`; truncation keeps retries idempotent.
   pub fn smembers_to_buf(&self, key: &str, out: &mut Vec<u8>) -> Result<usize, &'static str> {
      let start_len = out.len();
      let result = self.data.read_consistent(key, |val| {
         out.truncate(start_len);
         if val.is_expired() {
            crate::utils::resp::write_array_header(out, 0);
            return Ok(0);
         }
         match val.value.as_set() {
            Some(s) => {
               let n = s.len();
               out.reserve(n * 20);
               crate::utils::resp::write_array_header(out, n);
               for m in s.iter() {
                  m.write_bulk_to(out);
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

   pub fn scard(&self, key: &str) -> Result<usize, &'static str> {
      self.with_set_ref(key, 0, |s| s.len())
   }

   pub fn spop(&self, key: &str, count: usize) -> Result<Vec<String>, &'static str> {
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            return Ok(vec![]);
         }
         match val.value.as_set_mut() {
            Some(s) => {
               let n = count.min(s.len());
               let mut out = Vec::with_capacity(n);
               for _ in 0..n {
                  if let Some(m) = s.pop_small() {
                     out.push(m.into_string());
                  }
               }
               Ok(out)
            }
            None => Err("WRONGTYPE"),
         }
      });

      result.unwrap_or_else(|| Ok(vec![]))
   }

   /// Writes up to `count` removed members as bulk strings.
   pub fn spop_to_buf(
      &self,
      key: &str,
      count: usize,
      out: &mut Vec<u8>,
   ) -> Result<usize, &'static str> {
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            return Ok(0);
         }
         let set = val.value.as_set_mut().ok_or("WRONGTYPE")?;
         let mut popped = 0;
         while popped < count {
            let Some(member) = set.pop_small() else {
               break;
            };
            member.write_resp(out);
            popped += 1;
         }
         Ok(popped)
      });
      result.unwrap_or(Ok(0))
   }

   pub fn spop_one_to_buf(&self, key: &str, out: &mut Vec<u8>) -> Result<bool, &'static str> {
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            return Ok(false);
         }
         match val.value.as_set_mut() {
            Some(s) => match s.pop_small() {
               Some(m) => {
                  m.write_resp(out);
                  Ok(true)
               }
               None => Ok(false),
            },
            None => Err("WRONGTYPE"),
         }
      });

      result.unwrap_or(Ok(false))
   }

   pub fn srandmember(&self, key: &str, count: i64) -> Result<Vec<String>, &'static str> {
      self.with_set_ref(key, Vec::new(), |s| {
         let picked = random_members(s, count);
         picked.into_iter().map(|m| m.to_string()).collect()
      })
   }

   pub fn srandmember_to_buf(
      &self,
      key: &str,
      count: i64,
      single: bool,
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      let found = self.with_set_ref(key, false, |s| {
         if single {
            return s.random().is_some_and(|m| {
               m.write_bulk_to(out);
               true
            });
         }
         let picked = random_members(s, count);
         crate::utils::resp::write_array_header(out, picked.len());
         picked.into_iter().for_each(|m| m.write_bulk_to(out));
         true
      })?;
      match (found, single) {
         (true, _) => {}
         (false, true) => crate::utils::resp::write_nil(out),
         (false, false) => crate::utils::resp::write_array_header(out, 0),
      }
      Ok(())
   }

   pub fn smove(&self, src: &str, dst: &str, member: &str) -> Result<bool, &'static str> {
      if !self.exists(src) {
         return Ok(false);
      }
      // Checked first, so a member is never taken without a place to go.
      self.with_set_ref(dst, (), |_| ())?;
      if src == dst {
         return self.sismember(src, member);
      }
      let removed = self.update_collection(src, |val| {
         if val.is_expired() {
            return Ok(false);
         }
         match val.value.as_set_mut() {
            Some(s) => Ok(s.remove(member)),
            None => Err("WRONGTYPE"),
         }
      });

      match removed {
         Some(Ok(true)) => {}
         Some(Ok(false)) => return Ok(false),
         Some(Err(e)) => return Err(e),
         None => return Ok(false),
      }

      let add_result = self.update_collection(dst, |val| {
         if val.is_expired() {
            let mut set = SetInner::new();
            set.insert_str(member);
            val.value = FyroDB::Set(Box::new(set));
            val.expires_ms = 0;
            return Ok(());
         }
         match val.value.as_set_mut() {
            Some(s) => {
               s.insert_str(member);
               Ok(())
            }
            None => Err("WRONGTYPE"),
         }
      });

      match add_result {
         Some(Ok(())) => Ok(true),
         Some(Err(e)) => Err(e),
         None => {
            let mut set = SetInner::new();
            set.insert_str(member);
            self.data.insert_str(
               dst,
               StoreValue {
                  value: FyroDB::Set(Box::new(set)),
                  expires_ms: 0,
               },
            );
            Ok(true)
         }
      }
   }

   pub fn sunion_inner(&self, keys: &[&str]) -> Result<HashSet<SmallStr>, &'static str> {
      let mut result = HashSet::new();
      for &k in keys {
         match self.data.get_ref(k) {
            None => {}
            Some(e) if e.is_expired() => {}
            Some(e) => match e.value.as_set() {
               Some(s) => {
                  for m in s.iter() {
                     result.insert(m.to_small_str());
                  }
               }
               None => return Err("WRONGTYPE"),
            },
         }
      }
      Ok(result)
   }

   pub fn sunion(&self, keys: &[&str]) -> Result<Vec<String>, &'static str> {
      let set = self.sunion_inner(keys)?;
      Ok(set.into_iter().map(|m| m.into_string()).collect())
   }

   pub fn sunion_to_buf(&self, keys: &[&str], out: &mut Vec<u8>) -> Result<(), &'static str> {
      if keys.len() == 1 {
         self.smembers_to_buf(keys[0], out)?;
         return Ok(());
      }
      let set = self.sunion_inner(keys)?;
      crate::utils::resp::write_array_header(out, set.len());
      for m in &set {
         m.write_resp(out);
      }
      Ok(())
   }

   /// Passes each member of the intersection to `emit` until it returns false.
   fn intersect(
      &self,
      keys: &[&str],
      mut emit: impl FnMut(SetMemberRef<'_>) -> bool,
   ) -> Result<(), &'static str> {
      let refs = self.set_refs(keys)?;
      let mut sets: Vec<&SetInner> = refs
         .iter()
         .flatten()
         .filter_map(|r| r.value.as_set())
         .collect();
      if sets.len() < keys.len() {
         return Ok(());
      }
      sets.sort_by_key(|set| set.len());
      let Some((smallest, others)) = sets.split_first() else {
         return Ok(());
      };
      for m in smallest.iter() {
         if others.iter().all(|set| set.contains_member(m)) && !emit(m) {
            break;
         }
      }
      Ok(())
   }

   /// Passes each member of the first set that no other set holds to `emit`.
   fn subtract(
      &self,
      keys: &[&str],
      mut emit: impl FnMut(SetMemberRef<'_>),
   ) -> Result<(), &'static str> {
      let refs = self.set_refs(keys)?;
      let mut sets = refs
         .iter()
         .map(|r| r.as_ref().and_then(|r| r.value.as_set()));
      let Some(Some(first)) = sets.next() else {
         return Ok(());
      };
      let others: Vec<&SetInner> = sets.flatten().collect();
      for m in first.iter() {
         if !others.iter().any(|set| set.contains_member(m)) {
            emit(m);
         }
      }
      Ok(())
   }

   pub fn sinter(&self, keys: &[&str]) -> Result<Vec<String>, &'static str> {
      let mut members = Vec::new();
      self.intersect(keys, |m| {
         members.push(m.to_string());
         true
      })?;
      Ok(members)
   }

   pub fn sinter_to_buf(&self, keys: &[&str], out: &mut Vec<u8>) -> Result<(), &'static str> {
      if keys.len() == 1 {
         self.smembers_to_buf(keys[0], out)?;
         return Ok(());
      }
      let (at, mut count) = (out.len(), 0);
      self.intersect(keys, |m| {
         m.write_bulk_to(out);
         count += 1;
         true
      })?;
      crate::utils::resp::insert_array_header(out, at, count);
      Ok(())
   }

   pub fn sdiff(&self, keys: &[&str]) -> Result<Vec<String>, &'static str> {
      let mut members = Vec::new();
      self.subtract(keys, |m| members.push(m.to_string()))?;
      Ok(members)
   }

   pub fn sdiff_to_buf(&self, keys: &[&str], out: &mut Vec<u8>) -> Result<(), &'static str> {
      if keys.len() == 1 {
         self.smembers_to_buf(keys[0], out)?;
         return Ok(());
      }
      let (at, mut count) = (out.len(), 0);
      self.subtract(keys, |m| {
         m.write_bulk_to(out);
         count += 1;
      })?;
      crate::utils::resp::insert_array_header(out, at, count);
      Ok(())
   }

   pub fn sunionstore(&self, dst: &str, keys: &[&str]) -> Result<usize, &'static str> {
      let set = self.sunion_inner(keys)?;
      let count = set.len();
      let mut inner = SetInner::with_capacity(count);
      for m in set {
         inner.insert_small(m);
      }
      self.store_collection(dst, StoreValue::set_inner(inner));
      Ok(count)
   }

   pub fn sinterstore(&self, dst: &str, keys: &[&str]) -> Result<usize, &'static str> {
      let mut result = SetInner::new();
      self.intersect(keys, |m| result.insert_small(m.to_small_str()))?;
      Ok(self.store_set(dst, result))
   }

   pub fn sdiffstore(&self, dst: &str, keys: &[&str]) -> Result<usize, &'static str> {
      let mut result = SetInner::new();
      self.subtract(keys, |m| {
         result.insert_small(m.to_small_str());
      })?;
      Ok(self.store_set(dst, result))
   }

   fn store_set(&self, dst: &str, set: SetInner) -> usize {
      let count = set.len();
      self.store_collection(dst, StoreValue::set_inner(set));
      count
   }

   pub fn sintercard(&self, keys: &[&str], limit: usize) -> Result<usize, &'static str> {
      let mut count = 0;
      self.intersect(keys, |_| {
         count += 1;
         limit == 0 || count < limit
      })?;
      Ok(count)
   }
}
