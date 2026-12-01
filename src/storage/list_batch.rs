//! `LMOVEM`: move up to `count` elements between lists in one step.
//! Elements keep their relative order as seen from the source end they
//! were popped from, exactly as `count` repeated `LMOVE` calls would
//! produce — but under one pop and one push.

use crate::storage::store::Store;
use crate::storage::value::{FyroDB, ListInner, StoreValue};

impl Store {
   fn list_pop_n(
      &self,
      key: &str,
      left: bool,
      count: usize,
   ) -> Result<(Vec<String>, bool), &'static str> {
      let mut taken = Vec::new();
      let mut empty = false;
      let result = self.update_collection(key, |val| {
         if val.is_expired() {
            return Ok(());
         }
         match val.value.as_list_mut() {
            Some(l) => {
               while taken.len() < count {
                  let v = if left { l.pop_front() } else { l.pop_back() };
                  match v {
                     Some(v) => taken.push(v),
                     None => break,
                  }
               }
               empty = l.is_empty();
               Ok(())
            }
            None => Err("WRONGTYPE"),
         }
      });
      result.unwrap_or(Ok(()))?;
      if empty {
         self
            .data
            .remove_if(key, |v| v.value.as_list().is_some_and(|l| l.is_empty()));
      }
      Ok((taken, empty))
   }

   /// Pushes in call order, one element at a time on the chosen end.
   fn list_push_seq(&self, key: &str, values: &[String], left: bool) -> Result<(), &'static str> {
      let push = |l: &mut ListInner| {
         for v in values {
            if left {
               l.push_front(v);
            } else {
               l.push_back(v);
            }
         }
      };
      loop {
         let r = self.update_collection(key, |val| {
            if val.is_expired() {
               let mut l = ListInner::new();
               push(&mut l);
               val.value = FyroDB::List(Box::new(l));
               val.expires_ms = 0;
               return Ok(());
            }
            match val.value.as_list_mut() {
               Some(l) => {
                  push(l);
                  Ok(())
               }
               None => Err("WRONGTYPE"),
            }
         });
         if let Some(r) = r {
            return r;
         }
         let mut l = ListInner::new();
         push(&mut l);
         if self.data.insert_if_absent_str(
            key,
            StoreValue {
               value: FyroDB::List(Box::new(l)),
               expires_ms: 0,
            },
         ) {
            return Ok(());
         }
      }
   }

   /// Moves up to `count` elements; returns them in move order.
   pub fn lmovem(
      &self,
      src: &str,
      dst: &str,
      left_src: bool,
      left_dst: bool,
      count: usize,
   ) -> Result<Vec<String>, &'static str> {
      if count == 0 {
         return Ok(Vec::new());
      }
      let dst_bad = self
         .data
         .get_ref(dst)
         .is_some_and(|e| !e.is_expired() && e.value.as_list().is_none());
      if dst_bad {
         return if self.llen(src)? > 0 {
            Err("WRONGTYPE")
         } else {
            Ok(Vec::new())
         };
      }
      let (moved, _empty) = self.list_pop_n(src, left_src, count)?;
      if moved.is_empty() {
         return Ok(moved);
      }
      if let Err(e) = self.list_push_seq(dst, &moved, left_dst) {
         // Put them back where they came from, original order restored.
         let mut back = moved.clone();
         back.reverse();
         let _ = self.list_push_seq(src, &back, left_src);
         return Err(e);
      }
      self.blocking.signal_many(dst, moved.len());
      Ok(moved)
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn matches_repeated_lmove_semantics() {
      let a = Store::new();
      let b = Store::new();
      for s in [&a, &b] {
         s.rpush("src", &["1", "2", "3", "4"]).unwrap();
         s.rpush("dst", &["x"]).unwrap();
      }
      let moved = a.lmovem("src", "dst", true, false, 3).unwrap();
      assert_eq!(moved, vec!["1", "2", "3"]);
      for _ in 0..3 {
         b.lmove("src", "dst", true, false).unwrap();
      }
      assert_eq!(
         a.lrange("dst", 0, -1).unwrap(),
         b.lrange("dst", 0, -1).unwrap()
      );
      assert_eq!(a.lrange("src", 0, -1).unwrap(), vec!["4"]);
      assert_eq!(a.lmovem("nope", "dst", true, true, 2).unwrap().len(), 0);
   }
}
