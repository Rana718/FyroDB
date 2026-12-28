//! `SUNIONCARD`/`SDIFFCARD` without allocating a temporary set: union counts
//! each member on its first set (absent from `0..i`), stopping at `LIMIT`.

use crate::storage::store::Store;
use crate::storage::value::{SetInner, StoreValue};

type SetRef<'a> = customhash::ValueRef<'a, StoreValue>;

impl Store {
   /// Read guards for every key; absent or expired keys are empty sets.
   /// Type errors are reported before any counting, as Redis does.
   pub(super) fn set_refs(&self, keys: &[&str]) -> Result<Vec<Option<SetRef<'_>>>, &'static str> {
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
      let mut sets: Vec<&SetInner> = refs
         .iter()
         .flatten()
         .filter_map(|r| r.value.as_set())
         .collect();
      // Largest set runs first with zero earlier-set probes.
      sets.sort_unstable_by_key(|a| std::cmp::Reverse(a.len()));
      let cap = if limit == 0 { usize::MAX } else { limit };
      let mut count = sets.first().map_or(0, |set| set.len());
      if count >= cap {
         return Ok(cap);
      }
      for (i, set) in sets.iter().enumerate().skip(1) {
         for m in set.iter() {
            if !sets[..i].iter().any(|earlier| earlier.contains_member(m)) {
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
      if others.is_empty() {
         return Ok(base.len().min(cap));
      }
      let mut count = 0usize;
      for m in base.iter() {
         if !others.iter().any(|o| o.contains_member(m)) {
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
      assert_eq!(store.sunioncard(&["a", "missing"], 2).unwrap(), 2);
      assert_eq!(store.sdiffcard(&["a", "missing"], 2).unwrap(), 2);
      assert_eq!(store.sintercard(&["a"], 2).unwrap(), 2);
      store.set_string("str", "v", 0);
      assert!(store.sunioncard(&["a", "str"], 0).is_err());
      assert!(store.sunioncard(&["a", "str"], 1).is_err());
   }
}
