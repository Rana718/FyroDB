use crate::storage::store::Store;
use crate::storage::value::{FyroDB, SmallStr, StoreValue, ZSetData};

/// ZADD modifiers, bundled so the flag set has one name at every call site.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ZAddOptions {
   /// Only add new members.
   pub nx: bool,
   /// Only update existing members.
   pub xx: bool,
   /// Only update existing members when the new score is greater.
   pub gt: bool,
   /// Only update existing members when the new score is lower.
   pub lt: bool,
   /// Count changed members (updated + added) in the reply instead of adds only.
   pub ch: bool,
}

type ZSetRef<'a> = customhash::ValueRef<'a, StoreValue>;

impl Store {
   /// Executes ZADD writing per-command `:1\r\n` / `:0\r\n` directly into `out`.
   pub fn zadd_added_flags_into(
      &self,
      key: &str,
      members: &[(f64, &str)],
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      let r = self.zadd_added_flags_into_impl(key, members, out);
      if r.is_ok() {
         self.blocking.signal(key);
      }
      r
   }

   fn zadd_added_flags_into_impl(
      &self,
      key: &str,
      members: &[(f64, &str)],
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      // Collect flags under lock and serialize after to shorten critical section.
      let mut flags = smallvec::SmallVec::<[bool; 32]>::new();
      flags.reserve(members.len());
      out.reserve(members.len() * 4);
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            let mut z = ZSetData::with_capacity(members.len());
            for (s, m) in members {
               let added = z.insert(*s, m);
               flags.push(added);
            }
            val.value = FyroDB::ZSet(Box::new(z));
            val.expires_ms = 0;
            return Ok(());
         }
         match val.value.as_zset_mut() {
            Some(z) => {
               z.reserve(members.len());
               for (s, m) in members {
                  let added = z.insert(*s, m);
                  flags.push(added);
               }
               Ok(())
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => {
            if r.is_ok() {
               for added in flags.iter() {
                  out.extend_from_slice(if *added { b":1\r\n" } else { b":0\r\n" });
               }
            }
            r
         }
         None => {
            let mut z = ZSetData::with_capacity(members.len());
            for (s, m) in members {
               let added = z.insert(*s, m);
               flags.push(added);
            }
            self.data.insert_str(
               key,
               StoreValue {
                  value: FyroDB::ZSet(Box::new(z)),
                  expires_ms: 0,
               },
            );
            for added in flags.iter() {
               out.extend_from_slice(if *added { b":1\r\n" } else { b":0\r\n" });
            }
            Ok(())
         }
      }
   }

   /// Executes ZADD returning per-command added flags, waking any blocked connections.
   pub fn zadd_added_flags(
      &self,
      key: &str,
      members: &[(f64, &str)],
   ) -> Result<Vec<bool>, &'static str> {
      let r = self.zadd_added_flags_impl(key, members);
      if r.is_ok() {
         self.blocking.signal(key);
      }
      r
   }

   fn zadd_added_flags_impl(
      &self,
      key: &str,
      members: &[(f64, &str)],
   ) -> Result<Vec<bool>, &'static str> {
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            let mut z = ZSetData::with_capacity(members.len());
            let mut flags = Vec::with_capacity(members.len());
            for (s, m) in members {
               flags.push(z.insert(*s, m));
            }
            val.value = FyroDB::ZSet(Box::new(z));
            val.expires_ms = 0;
            return Ok(flags);
         }
         match val.value.as_zset_mut() {
            Some(z) => {
               z.reserve(members.len());
               let mut flags = Vec::with_capacity(members.len());
               for (s, m) in members {
                  flags.push(z.insert(*s, m));
               }
               Ok(flags)
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => r,
         None => {
            let mut z = ZSetData::with_capacity(members.len());
            let mut flags = Vec::with_capacity(members.len());
            for (s, m) in members {
               flags.push(z.insert(*s, m));
            }
            self.data.insert_str(
               key,
               StoreValue {
                  value: FyroDB::ZSet(Box::new(z)),
                  expires_ms: 0,
               },
            );
            Ok(flags)
         }
      }
   }

   /// Wakes connections blocked on `key` after a successful write.
   pub fn zadd(
      &self,
      key: &str,
      members: &[(f64, &str)],
      opts: ZAddOptions,
   ) -> Result<usize, &'static str> {
      let r = self.zadd_impl(key, members, opts);
      if r.is_ok() {
         self.blocking.signal(key);
      }
      r
   }

   fn zadd_impl(
      &self,
      key: &str,
      members: &[(f64, &str)],
      opts: ZAddOptions,
   ) -> Result<usize, &'static str> {
      let ZAddOptions { nx, xx, gt, lt, ch } = opts;
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            let mut z = ZSetData::with_capacity(members.len());
            let mut added = 0;
            for (score, member) in members {
               added += (!xx && z.insert(*score, member)) as usize;
            }
            val.value = FyroDB::ZSet(Box::new(z));
            val.expires_ms = 0;
            return Ok(added);
         }
         match val.value.as_zset_mut() {
            Some(z) => {
               z.reserve(members.len());
               let mut added = 0usize;
               let mut changed = 0usize;
               for (score, member) in members {
                  if nx || xx || gt || lt {
                     let existing = z.get_score(member);
                     match existing {
                        Some(old) => {
                           if nx {
                              continue;
                           }
                           let should_update = if gt && lt {
                              *score != old
                           } else if gt {
                              *score > old
                           } else if lt {
                              *score < old
                           } else {
                              true
                           };
                           if should_update {
                              z.insert(*score, member);
                              changed += (*score != old) as usize;
                           }
                        }
                        None => {
                           if xx {
                              continue;
                           }
                           z.insert(*score, member);
                           added += 1;
                        }
                     }
                  } else {
                     let old = if ch { z.get_score(member) } else { None };
                     if z.insert(*score, member) {
                        added += 1;
                     } else if old != Some(*score) {
                        changed += 1;
                     }
                  }
               }
               Ok(if ch { added + changed } else { added })
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(Ok(v)) => Ok(v),
         Some(Err(e)) => Err(e),
         None => {
            if xx {
               return Ok(0);
            }
            let mut z = ZSetData::new();
            let mut added = 0;
            for (score, member) in members {
               added += z.insert(*score, member) as usize;
            }
            self.data.insert_str(key, StoreValue::zset(z));
            Ok(added)
         }
      }
   }

   pub fn zrem(&self, key: &str, members: &[&str]) -> Result<usize, &'static str> {
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            return Ok(0);
         }
         match val.value.as_zset_mut() {
            Some(z) => Ok(members.iter().filter(|m| z.remove(m).is_some()).count()),
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(Ok(v)) => Ok(v),
         Some(Err(e)) => Err(e),
         None => Ok(0),
      }
   }

   pub fn zremrangebyrank(&self, key: &str, start: i64, stop: i64) -> Result<usize, &'static str> {
      self
         .update_collection(key, |val| {
            if val.is_expired() {
               return Ok(0);
            }
            let zset = val.value.as_zset_mut().ok_or("WRONGTYPE")?;
            Ok(
               zset_range_bounds(start, stop, zset.len()).map_or(0, |(first, last)| {
                  zset.remove_range_by_rank(first, last + 1)
               }),
            )
         })
         .unwrap_or(Ok(0))
   }

   #[inline]
   pub(crate) fn with_zset_ref<R, F>(&self, key: &str, default: R, f: F) -> Result<R, &'static str>
   where
      F: FnOnce(&ZSetData) -> R,
   {
      match self.data.get_ref(key) {
         None => Ok(default),
         Some(e) if e.is_expired() => Ok(default),
         Some(e) => match e.value.as_zset() {
            Some(z) => Ok(f(z)),
            None => Err("WRONGTYPE"),
         },
      }
   }

   pub fn zscore(&self, key: &str, member: &str) -> Result<Option<f64>, &'static str> {
      self.with_zset_ref(key, None, |z| z.get_score(member))
   }

   pub fn zmscore(&self, key: &str, members: &[&str]) -> Result<Vec<Option<f64>>, &'static str> {
      self.with_zset_ref(key, vec![None; members.len()], |z| {
         members.iter().map(|m| z.get_score(m)).collect()
      })
   }

   /// Nil for missing members; truncation keeps seqlock retries idempotent.
   pub fn zmscore_to_buf(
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
               crate::utils::resp::write_nil(out);
            }
            return Ok(());
         }
         match val.value.as_zset() {
            Some(z) => {
               crate::utils::resp::write_array_header(out, members.len());
               for m in members {
                  match z.get_score(m) {
                     Some(score) => crate::utils::resp::write_float(out, score),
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
            crate::utils::resp::write_array_header(out, members.len());
            for _ in members {
               crate::utils::resp::write_nil(out);
            }
            Ok(())
         }
      }
   }

   pub fn zrank(&self, key: &str, member: &str) -> Result<Option<usize>, &'static str> {
      self.with_zset_ref(key, None, |z| z.rank(member))
   }

   pub fn zrevrank(&self, key: &str, member: &str) -> Result<Option<usize>, &'static str> {
      self.with_zset_ref(key, None, |z| z.rev_rank(member))
   }

   pub fn zcard(&self, key: &str) -> Result<usize, &'static str> {
      self.with_zset_ref(key, 0, |z| z.len())
   }

   pub fn zcount(&self, key: &str, min: f64, max: f64) -> Result<usize, &'static str> {
      self.with_zset_ref(key, 0, |z| z.count_in_score_range(min, max))
   }

   /// Wakes connections blocked on `key` after a successful write.
   pub fn zincrby(&self, key: &str, increment: f64, member: &str) -> Result<f64, &'static str> {
      let r = self.zincrby_impl(key, increment, member);
      if r.is_ok() {
         self.blocking.signal(key);
      }
      r
   }

   fn zincrby_impl(&self, key: &str, increment: f64, member: &str) -> Result<f64, &'static str> {
      if increment.is_nan() {
         return Err("resulting score is not a number (NaN)");
      }
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            let mut z = ZSetData::new();
            z.insert(increment, member);
            val.value = FyroDB::ZSet(Box::new(z));
            val.expires_ms = 0;
            return Ok(increment);
         }
         match val.value.as_zset_mut() {
            Some(z) => {
               if let Some(old) = z.get_score(member)
                  && (old + increment).is_nan()
               {
                  return Err("resulting score is not a number (NaN)");
               }
               Ok(z.incr(member, increment))
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(Ok(v)) => Ok(v),
         Some(Err(e)) => Err(e),
         None => {
            let mut z = ZSetData::new();
            z.insert(increment, member);
            self.data.insert_str(key, StoreValue::zset(z));
            Ok(increment)
         }
      }
   }

   fn with_zset_or_empty(
      &self,
      key: &str,
      out: &mut Vec<u8>,
      f: impl FnOnce(&ZSetData, &mut Vec<u8>) -> usize,
   ) -> Result<usize, &'static str> {
      match self.data.get_ref(key) {
         None => {
            crate::utils::resp::write_array_header(out, 0);
            Ok(0)
         }
         Some(e) if e.is_expired() => {
            crate::utils::resp::write_array_header(out, 0);
            Ok(0)
         }
         Some(e) => match e.value.as_zset() {
            Some(z) => Ok(f(z, out)),
            None => Err("WRONGTYPE"),
         },
      }
   }

   pub fn zrange(
      &self,
      key: &str,
      start: i64,
      stop: i64,
      _withscores: bool,
   ) -> Result<Vec<(String, f64)>, &'static str> {
      self.with_zset_ref(key, vec![], |z| {
         let Some((s, e_idx)) = zset_range_bounds(start, stop, z.len()) else {
            return vec![];
         };
         z.range_by_rank(s, e_idx + 1)
            .map(|entry| (entry.member.to_string(), entry.score))
            .collect()
      })
   }

   /// Zero-alloc ZRANGE: bulk elements stream straight into `out`.
   pub fn zrange_to_buf(
      &self,
      key: &str,
      start: i64,
      stop: i64,
      withscores: bool,
      out: &mut Vec<u8>,
   ) -> Result<usize, &'static str> {
      self.with_zset_or_empty(key, out, |z, out| {
         let Some((s, e_idx)) = zset_range_bounds(start, stop, z.len()) else {
            crate::utils::resp::write_array_header(out, 0);
            return 0;
         };
         let n = e_idx - s + 1;
         out.reserve(n * if withscores { 32 } else { 20 });
         crate::utils::resp::write_array_header(out, if withscores { n * 2 } else { n });
         for entry in z.range_by_rank(s, e_idx + 1) {
            entry.member.write_resp(out);
            if withscores {
               crate::utils::resp::write_float(out, entry.score);
            }
         }
         n
      })
   }

   pub fn zrevrange_to_buf(
      &self,
      key: &str,
      start: i64,
      stop: i64,
      withscores: bool,
      out: &mut Vec<u8>,
   ) -> Result<usize, &'static str> {
      self.with_zset_or_empty(key, out, |z, out| {
         let Some((s, e_idx)) = zset_range_bounds(start, stop, z.len()) else {
            crate::utils::resp::write_array_header(out, 0);
            return 0;
         };
         let n = e_idx - s + 1;
         out.reserve(n * if withscores { 32 } else { 20 });
         crate::utils::resp::write_array_header(out, if withscores { n * 2 } else { n });
         for entry in z.iter_rev().skip(s).take(n) {
            entry.member.write_resp(out);
            if withscores {
               crate::utils::resp::write_float(out, entry.score);
            }
         }
         n
      })
   }

   pub fn zrevrange(
      &self,
      key: &str,
      start: i64,
      stop: i64,
   ) -> Result<Vec<(String, f64)>, &'static str> {
      self.with_zset_ref(key, vec![], |z| {
         let Some((s, e_idx)) = zset_range_bounds(start, stop, z.len()) else {
            return vec![];
         };
         z.iter_rev()
            .skip(s)
            .take(e_idx - s + 1)
            .map(|entry| (entry.member.to_string(), entry.score))
            .collect()
      })
   }

   pub fn zrangebyscore(
      &self,
      key: &str,
      min: f64,
      max: f64,
      offset: usize,
      count: usize,
   ) -> Result<Vec<(String, f64)>, &'static str> {
      self.with_zset_ref(key, vec![], |z| {
         z.range_by_score(min, max)
            .skip(offset)
            .take(if count == 0 { usize::MAX } else { count })
            .map(|entry| (entry.member.to_string(), entry.score))
            .collect()
      })
   }

   #[allow(clippy::too_many_arguments)]
   pub fn zrangebyscore_to_buf(
      &self,
      key: &str,
      min: f64,
      max: f64,
      offset: usize,
      count: usize,
      withscores: bool,
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      self.with_zset_or_empty(key, out, |z, out| {
         let (start, end) = z.score_ranks(min, max);
         let total = end - start;
         let n = if offset >= total {
            0
         } else {
            let rem = total - offset;
            if count == 0 { rem } else { rem.min(count) }
         };
         out.reserve(n * if withscores { 32 } else { 20 });
         crate::utils::resp::write_array_header(out, if withscores { n * 2 } else { n });
         if n > 0 {
            for entry in z.range_by_rank(start + offset, start + offset + n) {
               entry.member.write_resp(out);
               if withscores {
                  crate::utils::resp::write_float(out, entry.score);
               }
            }
         }
         n
      })?;
      Ok(())
   }

   pub fn zrevrangebyscore(
      &self,
      key: &str,
      max: f64,
      min: f64,
      offset: usize,
      count: usize,
   ) -> Result<Vec<(String, f64)>, &'static str> {
      self.with_zset_ref(key, vec![], |z| {
         z.rev_range_by_score(min, max)
            .into_iter()
            .skip(offset)
            .take(if count == 0 { usize::MAX } else { count })
            .map(|entry| (entry.member.to_string(), entry.score))
            .collect()
      })
   }

   #[allow(clippy::too_many_arguments)]
   pub fn zrevrangebyscore_to_buf(
      &self,
      key: &str,
      max: f64,
      min: f64,
      offset: usize,
      count: usize,
      withscores: bool,
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      self.with_zset_or_empty(key, out, |z, out| {
         let (start, end) = z.score_ranks(min, max);
         let total = end - start;
         let n = if offset >= total {
            0
         } else {
            let rem = total - offset;
            if count == 0 { rem } else { rem.min(count) }
         };
         out.reserve(n * if withscores { 32 } else { 20 });
         crate::utils::resp::write_array_header(out, if withscores { n * 2 } else { n });
         if n > 0 {
            for entry in z.range_by_rank(end - offset - n, end - offset).rev() {
               entry.member.write_resp(out);
               if withscores {
                  crate::utils::resp::write_float(out, entry.score);
               }
            }
         }
         n
      })?;
      Ok(())
   }

   fn zpop_extreme(
      &self,
      key: &str,
      count: usize,
      mut pop_fn: impl FnMut(&mut ZSetData) -> Option<crate::storage::value::ZEntry>,
   ) -> Result<Vec<(String, f64)>, &'static str> {
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            return Ok(vec![]);
         }
         match val.value.as_zset_mut() {
            Some(z) => {
               let n = count.min(z.len());
               let mut out = Vec::with_capacity(n);
               for _ in 0..n {
                  if let Some(entry) = pop_fn(z) {
                     out.push((entry.member, entry.score));
                  }
               }
               Ok(out)
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(Ok(v)) => Ok(v.into_iter().map(|(m, s)| (m.to_string(), s)).collect()),
         Some(Err(e)) => Err(e),
         None => Ok(vec![]),
      }
   }

   pub fn zpopmin(&self, key: &str, count: usize) -> Result<Vec<(String, f64)>, &'static str> {
      self.zpop_extreme(key, count, |z| z.pop_min())
   }

   pub fn zpopmax(&self, key: &str, count: usize) -> Result<Vec<(String, f64)>, &'static str> {
      self.zpop_extreme(key, count, |z| z.pop_max())
   }

   pub fn zpop_extreme_to_buf(
      &self,
      key: &str,
      count: usize,
      mut pop_fn: impl FnMut(&mut ZSetData) -> Option<crate::storage::value::ZEntry>,
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            crate::utils::resp::write_array_header(out, 0);
            return Ok(());
         }
         match val.value.as_zset_mut() {
            Some(z) => {
               let n = count.min(z.len());
               crate::utils::resp::write_array_header(out, n * 2);
               for _ in 0..n {
                  if let Some(entry) = pop_fn(z) {
                     entry.member.write_resp(out);
                     crate::utils::resp::write_float(out, entry.score);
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
            crate::utils::resp::write_array_header(out, 0);
            Ok(())
         }
      }
   }

   pub fn zpopmin_to_buf(
      &self,
      key: &str,
      count: usize,
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      self.zpop_extreme_to_buf(key, count, |z| z.pop_min(), out)
   }

   pub fn zpopmax_to_buf(
      &self,
      key: &str,
      count: usize,
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      self.zpop_extreme_to_buf(key, count, |z| z.pop_max(), out)
   }

   /// Read guards for every key; `None` for a missing one.
   fn zset_refs(&self, keys: &[&str]) -> Result<Vec<Option<ZSetRef<'_>>>, &'static str> {
      let open = |key: &&str| match self.data.get_ref(key) {
         Some(e) if e.is_expired() => Ok(None),
         Some(e) if e.value.as_zset().is_none() => Err("WRONGTYPE"),
         found => Ok(found),
      };
      keys.iter().map(open).collect()
   }

   /// Every member of any set with its combined score, in no order.
   fn unite_zsets(
      &self,
      keys: &[&str],
      weights: &[f64],
      aggregate: ZAggregate,
   ) -> Result<Vec<(f64, SmallStr)>, &'static str> {
      let refs = self.zset_refs(keys)?;
      let zsets = || {
         let sets = refs.iter().enumerate();
         sets.filter_map(|(i, r)| Some((i, r.as_ref()?.value.as_zset()?)))
      };
      let largest = zsets().map(|(_, z)| z.len()).max().unwrap_or(0);
      let mut scores: foldhash::HashMap<&[u8], (f64, &SmallStr)> =
         foldhash::HashMap::with_capacity_and_hasher(largest, Default::default());
      for (i, zset) in zsets() {
         let weight = weights.get(i).copied().unwrap_or(1.0);
         for entry in zset.iter() {
            let score = weighted(entry.score, weight);
            scores
               .entry(entry.member.as_bytes())
               .and_modify(|(existing, _)| *existing = aggregate.apply(*existing, score))
               .or_insert((score, &entry.member));
         }
      }
      let members = scores.into_values();
      Ok(members.map(|(score, m)| (score, m.clone())).collect())
   }

   pub fn zunionstore(
      &self,
      dst: &str,
      keys: &[&str],
      weights: &[f64],
      aggregate: ZAggregate,
   ) -> Result<usize, &'static str> {
      let hits = self.unite_zsets(keys, weights, aggregate)?;
      Ok(self.store_zset(dst, hits))
   }

   fn store_zset(&self, dst: &str, entries: Vec<(f64, SmallStr)>) -> usize {
      let result = ZSetData::from_sorted_entries(entries);
      let count = result.len();
      self.store_collection(dst, StoreValue::zset(result));
      count
   }

   /// Members found in every set, with their combined scores, in no order.
   fn intersect_zsets(
      &self,
      keys: &[&str],
      weights: &[f64],
      aggregate: ZAggregate,
   ) -> Result<Vec<(f64, SmallStr)>, &'static str> {
      if keys.is_empty() {
         return Ok(Vec::new());
      }
      let refs = self.zset_refs(keys)?;
      let zsets: Vec<&ZSetData> = refs
         .iter()
         .flatten()
         .filter_map(|e| e.value.as_zset())
         .collect();
      if zsets.len() < keys.len() || zsets.iter().any(|z| z.is_empty()) {
         return Ok(Vec::new());
      }

      let min_pos = zsets
         .iter()
         .enumerate()
         .min_by_key(|(_, z)| z.len())
         .map(|(i, _)| i)
         .unwrap_or(0);
      // Probe smaller sets first so absent members short-circuit early.
      let mut probe_order: Vec<usize> = (0..zsets.len()).filter(|&i| i != min_pos).collect();
      probe_order.sort_unstable_by_key(|&i| zsets[i].len());

      let mut hits: Vec<(f64, SmallStr)> = Vec::with_capacity(zsets[min_pos].len());
      let mut scores = vec![0.0f64; zsets.len()];
      for entry in zsets[min_pos].iter() {
         let m = entry.member.as_str();
         scores[min_pos] = weighted(entry.score, weights.get(min_pos).copied().unwrap_or(1.0));
         let mut ok = true;
         for &i in &probe_order {
            let Some(s) = zsets[i].get_score(m) else {
               ok = false;
               break;
            };
            scores[i] = weighted(s, weights.get(i).copied().unwrap_or(1.0));
         }
         if ok {
            let mut acc = scores[0];
            for &s in &scores[1..] {
               acc = aggregate.apply(acc, s);
            }
            hits.push((acc, entry.member.clone()));
         }
      }

      Ok(hits)
   }

   pub fn zinterstore(
      &self,
      dst: &str,
      keys: &[&str],
      weights: &[f64],
      aggregate: ZAggregate,
   ) -> Result<usize, &'static str> {
      let hits = self.intersect_zsets(keys, weights, aggregate)?;
      Ok(self.store_zset(dst, hits))
   }

   pub fn zrandmember(&self, key: &str, count: i64) -> Result<Vec<(String, f64)>, &'static str> {
      match self.data.get_ref(key) {
         None => Ok(vec![]),
         Some(e) if e.is_expired() => Ok(vec![]),
         Some(e) => match e.value.as_zset() {
            Some(z) => {
               if z.is_empty() {
                  return Ok(vec![]);
               }
               if count >= 0 {
                  let entries = z.random_members(count as usize, false);
                  Ok(entries
                     .iter()
                     .map(|e| (e.member.to_string(), e.score))
                     .collect())
               } else {
                  let entries = z.random_members((-count) as usize, true);
                  Ok(entries
                     .iter()
                     .map(|e| (e.member.to_string(), e.score))
                     .collect())
               }
            }
            None => Err("WRONGTYPE"),
         },
      }
   }

   pub fn zrandmember_to_buf(
      &self,
      key: &str,
      count: i64,
      withscores: bool,
      single: bool,
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      match self.data.get_ref(key) {
         None => {
            if single {
               crate::utils::resp::write_nil(out);
            } else {
               crate::utils::resp::write_array_header(out, 0);
            }
            Ok(())
         }
         Some(e) if e.is_expired() => {
            if single {
               crate::utils::resp::write_nil(out);
            } else {
               crate::utils::resp::write_array_header(out, 0);
            }
            Ok(())
         }
         Some(e) => match e.value.as_zset() {
            Some(z) => {
               if z.is_empty() {
                  if single {
                     crate::utils::resp::write_nil(out);
                  } else {
                     crate::utils::resp::write_array_header(out, 0);
                  }
                  return Ok(());
               }
               if single {
                  let entries = z.random_members(1, false);
                  if let Some(entry) = entries.first() {
                     entry.member.write_resp(out);
                  } else {
                     crate::utils::resp::write_nil(out);
                  }
               } else if count >= 0 {
                  let entries = z.random_members(count as usize, false);
                  crate::utils::resp::write_array_header(
                     out,
                     if withscores {
                        entries.len() * 2
                     } else {
                        entries.len()
                     },
                  );
                  for e in &entries {
                     e.member.write_resp(out);
                     if withscores {
                        crate::utils::resp::write_float(out, e.score);
                     }
                  }
               } else {
                  let entries = z.random_members((-count) as usize, true);
                  crate::utils::resp::write_array_header(
                     out,
                     if withscores {
                        entries.len() * 2
                     } else {
                        entries.len()
                     },
                  );
                  for e in &entries {
                     e.member.write_resp(out);
                     if withscores {
                        crate::utils::resp::write_float(out, e.score);
                     }
                  }
               }
               Ok(())
            }
            None => Err("WRONGTYPE"),
         },
      }
   }
}

/// `inf * 0` and `inf + -inf` count as zero, as in Redis; a NaN score would
/// break the member order.
#[inline]
fn not_nan(score: f64) -> f64 {
   if score.is_nan() { 0.0 } else { score }
}

#[inline]
fn weighted(score: f64, weight: f64) -> f64 {
   not_nan(score * weight)
}

#[derive(Clone, Copy)]
pub enum ZAggregate {
   Sum,
   Min,
   Max,
}

impl ZAggregate {
   #[inline]
   pub fn apply(self, a: f64, b: f64) -> f64 {
      match self {
         Self::Sum => not_nan(a + b),
         Self::Min => a.min(b),
         Self::Max => a.max(b),
      }
   }

   pub fn parse_str(s: &str) -> Option<Self> {
      if s.eq_ignore_ascii_case("SUM") {
         Some(Self::Sum)
      } else if s.eq_ignore_ascii_case("MIN") {
         Some(Self::Min)
      } else if s.eq_ignore_ascii_case("MAX") {
         Some(Self::Max)
      } else {
         None
      }
   }
}

impl Store {
   pub fn zlexcount(&self, key: &str, min: &str, max: &str) -> Result<usize, &'static str> {
      match self.data.get_ref(key) {
         None => Ok(0),
         Some(e) if e.is_expired() => Ok(0),
         Some(e) => match e.value.as_zset() {
            Some(z) => {
               let (min_val, min_exc) = parse_lex_bound_min(min);
               let (max_val, max_exc) = parse_lex_bound_max(max);
               Ok(z.count_lex_range(min_val, max_val, min_exc, max_exc))
            }
            None => Err("WRONGTYPE"),
         },
      }
   }

   pub fn zrangebylex(
      &self,
      key: &str,
      min: &str,
      max: &str,
      offset: usize,
      count: usize,
   ) -> Result<Vec<String>, &'static str> {
      match self.data.get_ref(key) {
         None => Ok(vec![]),
         Some(e) if e.is_expired() => Ok(vec![]),
         Some(e) => match e.value.as_zset() {
            Some(z) => {
               let (min_val, min_exc) = parse_lex_bound_min(min);
               let (max_val, max_exc) = parse_lex_bound_max(max);
               let members: Vec<String> = z
                  .lex_range(min_val, max_val, min_exc, max_exc, offset, unlimited(count))
                  .into_iter()
                  .map(|entry| entry.member.to_string())
                  .collect();
               Ok(members)
            }
            None => Err("WRONGTYPE"),
         },
      }
   }

   pub fn zrangebylex_to_buf(
      &self,
      key: &str,
      min: &str,
      max: &str,
      offset: usize,
      count: usize,
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      match self.data.get_ref(key) {
         None => {
            crate::utils::resp::write_array_header(out, 0);
            Ok(())
         }
         Some(e) if e.is_expired() => {
            crate::utils::resp::write_array_header(out, 0);
            Ok(())
         }
         Some(e) => match e.value.as_zset() {
            Some(z) => {
               let (min_val, min_exc) = parse_lex_bound_min(min);
               let (max_val, max_exc) = parse_lex_bound_max(max);
               let slice =
                  z.lex_range(min_val, max_val, min_exc, max_exc, offset, unlimited(count));
               crate::utils::resp::write_array_header(out, slice.len());
               for entry in slice {
                  entry.member.write_resp(out);
               }
               Ok(())
            }
            None => Err("WRONGTYPE"),
         },
      }
   }

   /// Members of the first set that no other set holds, in order.
   fn subtract_zsets(&self, keys: &[&str]) -> Result<Vec<(f64, SmallStr)>, &'static str> {
      let refs = self.zset_refs(keys)?;
      let mut zsets = refs
         .iter()
         .map(|r| r.as_ref().and_then(|r| r.value.as_zset()));
      let Some(Some(first)) = zsets.next() else {
         return Ok(Vec::new());
      };
      let others: Vec<&ZSetData> = zsets.flatten().collect();
      let kept =
         |e: &&crate::storage::value::ZEntry| !others.iter().any(|z| z.contains(e.member.as_str()));
      let hits = first.iter().filter(kept);
      Ok(hits.map(|e| (e.score, e.member.clone())).collect())
   }

   pub fn zdiff(&self, keys: &[&str]) -> Result<Vec<(String, f64)>, &'static str> {
      self.subtract_zsets(keys).map(ordered_members)
   }

   pub fn zdiffstore(&self, dst: &str, keys: &[&str]) -> Result<usize, &'static str> {
      let hits = self.subtract_zsets(keys)?;
      Ok(self.store_zset(dst, hits))
   }

   pub fn zunion(
      &self,
      keys: &[&str],
      weights: &[f64],
      aggregate: ZAggregate,
   ) -> Result<Vec<(String, f64)>, &'static str> {
      self
         .unite_zsets(keys, weights, aggregate)
         .map(ordered_members)
   }

   pub fn zinter(
      &self,
      keys: &[&str],
      weights: &[f64],
      aggregate: ZAggregate,
   ) -> Result<Vec<(String, f64)>, &'static str> {
      self
         .intersect_zsets(keys, weights, aggregate)
         .map(ordered_members)
   }
}

fn ordered_members(mut entries: Vec<(f64, SmallStr)>) -> Vec<(String, f64)> {
   entries.sort_unstable_by(|a, b| {
      let by_score = a.0.partial_cmp(&b.0).unwrap_or(std::cmp::Ordering::Equal);
      by_score.then_with(|| a.1.as_bytes().cmp(b.1.as_bytes()))
   });
   let members = entries.into_iter();
   members.map(|(score, m)| (m.into_string(), score)).collect()
}

/// A `LIMIT` count of zero means no limit.
fn unlimited(count: usize) -> usize {
   if count == 0 { usize::MAX } else { count }
}

fn parse_lex_bound_min(s: &str) -> (&str, bool) {
   if s == "-" {
      ("", false)
   } else if let Some(m) = s.strip_prefix('(') {
      (m, true)
   } else if let Some(m) = s.strip_prefix('[') {
      (m, false)
   } else {
      (s, false)
   }
}

fn parse_lex_bound_max(s: &str) -> (&str, bool) {
   if s == "+" {
      ("+", false)
   } else if let Some(m) = s.strip_prefix('(') {
      (m, true)
   } else if let Some(m) = s.strip_prefix('[') {
      (m, false)
   } else {
      (s, false)
   }
}

#[inline]
fn zset_range_bounds(start: i64, stop: i64, len: usize) -> Option<(usize, usize)> {
   if len == 0 {
      return None;
   }
   let len_i = len as i128;
   let s = if start < 0 {
      (len_i + start as i128).max(0)
   } else {
      start as i128
   };
   let e = if stop < 0 {
      len_i + stop as i128
   } else {
      (stop as i128).min(len_i - 1)
   };
   if s > e || s >= len_i || e < 0 {
      return None;
   }
   Some((s as usize, e as usize))
}
