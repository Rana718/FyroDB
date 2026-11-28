//! `SUNIONCARD` / `SDIFFCARD`: cardinality of a set union or difference
//! without materializing the result. Union counts each member the first
//! time it appears (a member of set *i* counts only when absent from sets
//! 0..i), so no temporary set is ever built; `LIMIT` stops early.

use crate::storage::store::Store;
use crate::storage::value::{SetInner, SetMemberRef, StoreValue};
use crate::utils::int_format::write_i64_to;

type SetRef<'a> = customhash::ValueRef<'a, StoreValue>;

#[inline]
fn contains(set: &SetInner, member: SetMemberRef<'_>) -> bool {
   match member {
      SetMemberRef::String(s) => set.contains(s.as_str()),
      SetMemberRef::Integer(n) => {
         let mut buf = [0u8; 20];
         set.contains(write_i64_to(&mut buf, n))
      }
   }
}

impl Store {
   /// Read guards for every key; absent or expired keys are empty sets.
   /// Type errors are reported before any counting, as Redis does.
   fn set_refs(&self, keys: &[&str]) -> Result<Vec<Option<SetRef<'_>>>, &'static str> {
      keys
         .iter()
         .map(|k| match self.data.get_ref(k) {
            None => Ok(None),
            Some(e) if e.is_expired() => Ok(None),
            Some(e) if e.value.as_set().is_some() => Ok(Some(e)),
            Some(_) => Err("WRONGTYPE"),
         })
         .collect()
   }

   pub fn sunioncard(&self, keys: &[&str], limit: usize) -> Result<usize, &'static str> {
      let refs = self.set_refs(keys)?;
      let mut sets: Vec<&SetInner> = refs.iter().flatten().filter_map(|r| r.value.as_set()).collect();
      // Largest set runs first with zero earlier-set probes.
      sets.sort_unstable_by_key(|a| std::cmp::Reverse(a.len()));
      let cap = if limit == 0 { usize::MAX } else { limit };
      let mut count = 0usize;
      for (i, set) in sets.iter().enumerate() {
         for m in set.iter() {
            if !sets[..i].iter().any(|earlier| contains(earlier, m)) {
               count += 1;
               if count >= cap {
                  return Ok(cap);
               }
            }
         }
      }
      Ok(count)
   }

   pub fn sdiffcard(&self, keys: &[&str], limit: usize) -> Result<usize, &'static str> {
      let refs = self.set_refs(keys)?;
      let Some(Some(first)) = refs.first() else {
         return Ok(0);
      };
      let Some(base) = first.value.as_set() else {
         return Ok(0);
      };
      let others: Vec<&SetInner> = refs[1..]
         .iter()
         .flatten()
         .filter_map(|r| r.value.as_set())
         .collect();
      let cap = if limit == 0 { usize::MAX } else { limit };
      let mut count = 0usize;
      for m in base.iter() {
         if !others.iter().any(|o| contains(o, m)) {
            count += 1;
            if count >= cap {
               return Ok(cap);
            }
         }
      }
      Ok(count)
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn counts_match_materialized_results() {
      let store = Store::new();
      store.sadd("a", &["1", "2", "x"]).unwrap();
      store.sadd("b", &["2", "3", "y", "x"]).unwrap();
      store.sadd("c", &["4"]).unwrap();
      assert_eq!(store.sunioncard(&["a", "b", "c", "missing"], 0).unwrap(), 6);
      assert_eq!(store.sunioncard(&["a", "b"], 2).unwrap(), 2);
      assert_eq!(store.sdiffcard(&["a", "b"], 0).unwrap(), 1);
      assert_eq!(store.sdiffcard(&["missing", "a"], 0).unwrap(), 0);
      store.set_string("str", "v", 0);
      assert!(store.sunioncard(&["a", "str"], 0).is_err());
   }
}
