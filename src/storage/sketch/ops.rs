//! Keyspace access for sketches. Typed command logic lives in the command
//! layer; these helpers give it a locked view of the value.

use super::Sketch;
use crate::storage::store::Store;
use crate::storage::value::{FyroDB, StoreValue};

pub const ERR_EXISTS: &str = "ERR item exists";
pub const ERR_NOT_FOUND: &str = "ERR not found";

impl Store {
   /// Read-only view; `Ok(None)` when the key is absent.
   pub fn sketch_read<R>(
      &self,
      key: &str,
      f: impl FnOnce(&Sketch) -> Result<R, &'static str>,
   ) -> Result<Option<R>, &'static str> {
      match self.data.get_ref(key) {
         None => Ok(None),
         Some(e) if e.is_expired() => Ok(None),
         Some(e) => match &e.value {
            FyroDB::Sketch(s) => f(s.as_ref()).map(Some),
            _ => Err("WRONGTYPE"),
         },
      }
   }

   /// Mutates an existing sketch; `Ok(None)` when the key is absent.
   pub fn sketch_write<R>(
      &self,
      key: &str,
      f: impl FnOnce(&mut Sketch) -> Result<R, &'static str>,
   ) -> Result<Option<R>, &'static str> {
      let mut f = Some(f);
      let r = self.data.update_with(key, |val| {
         if val.is_expired() {
            return Ok(None);
         }
         match &mut val.value {
            FyroDB::Sketch(s) => (f.take().expect("sketch_write runs once"))(s.as_mut()).map(Some),
            _ => Err("WRONGTYPE"),
         }
      });
      r.unwrap_or(Ok(None))
   }

   /// Mutates the sketch at `key`, creating it with `create` first when
   /// absent (the auto-create path of `BF.ADD`, `CF.ADD`, ...).
   pub fn sketch_upsert<R>(
      &self,
      key: &str,
      create: impl Fn() -> Result<Sketch, &'static str>,
      mut f: impl FnMut(&mut Sketch) -> Result<R, &'static str>,
   ) -> Result<R, &'static str> {
      loop {
         let r = self.data.update_with(key, |val| {
            if val.is_expired() {
               let old_ttl = val.expires_ms != 0;
               let mut s = create()?;
               let out = f(&mut s)?;
               val.value = FyroDB::Sketch(Box::new(s));
               val.expires_ms = 0;
               return Ok((out, old_ttl));
            }
            match &mut val.value {
               FyroDB::Sketch(s) => f(s.as_mut()).map(|out| (out, false)),
               _ => Err("WRONGTYPE"),
            }
         });
         if let Some(res) = r {
            let (out, drop_ttl) = res?;
            if drop_ttl {
               self.sub_ttl();
            }
            return Ok(out);
         }
         let mut s = create()?;
         let out = f(&mut s)?;
         if self.data.insert_if_absent_str(
            key,
            StoreValue {
               value: FyroDB::Sketch(Box::new(s)),
               expires_ms: 0,
            },
         ) {
            return Ok(out);
         }
      }
   }

   /// Creates a new sketch; fails with `ERR item exists` when the key is
   /// already live (the `BF.RESERVE` / `CMS.INITBY*` contract).
   pub fn sketch_create(&self, key: &str, sketch: Sketch) -> Result<(), &'static str> {
      let mut sketch = Some(sketch);
      let replaced_expired = self.data.update_with(key, |val| {
         if val.is_expired() {
            val.value = FyroDB::Sketch(Box::new(sketch.take().expect("created once")));
            val.expires_ms = 0;
            true
         } else {
            false
         }
      });
      match replaced_expired {
         Some(true) => Ok(()),
         Some(false) => Err(ERR_EXISTS),
         None => {
            let value = StoreValue {
               value: FyroDB::Sketch(Box::new(sketch.take().expect("created once"))),
               expires_ms: 0,
            };
            if self.data.insert_if_absent_str(key, value) {
               Ok(())
            } else {
               Err(ERR_EXISTS)
            }
         }
      }
   }

   /// Replaces (or creates) the sketch at `key` unconditionally, refusing
   /// to clobber a different value type (`CMS.MERGE` destination).
   pub fn sketch_store(&self, key: &str, sketch: Sketch) -> Result<(), &'static str> {
      let mut sketch = Some(sketch);
      let res = self.data.update_with(key, |val| {
         if !val.is_expired() && !matches!(val.value, FyroDB::Sketch(_)) {
            return Err("WRONGTYPE");
         }
         let drop_ttl = val.expires_ms != 0;
         val.value = FyroDB::Sketch(Box::new(sketch.take().expect("sketch stored once")));
         val.expires_ms = 0;
         Ok(drop_ttl)
      });
      if let Some(r) = res {
         if r? {
            self.sub_ttl();
         }
         return Ok(());
      }
      self.set(
         key,
         StoreValue {
            value: FyroDB::Sketch(Box::new(sketch.take().expect("sketch stored once"))),
            expires_ms: 0,
         },
      );
      Ok(())
   }
}

#[cfg(test)]
mod tests {
   use super::super::{ScalableBloom, Sketch};
   use super::*;

   #[test]
   fn create_upsert_and_type_checks() {
      let store = Store::new();
      let make = || ScalableBloom::new(0.01, 10, 2).map(Sketch::Bloom);
      store.sketch_create("b", make().unwrap()).unwrap();
      assert_eq!(store.sketch_create("b", make().unwrap()), Err(ERR_EXISTS));
      let added = store
         .sketch_upsert("b", make, |s| s.bloom_mut()?.add(b"x"))
         .unwrap();
      assert!(added);
      let seen = store
         .sketch_read("b", |s| Ok(s.bloom()?.contains(b"x")))
         .unwrap();
      assert_eq!(seen, Some(true));
      store.set_string("str", "v", 0);
      assert_eq!(
         store.sketch_read("str", |s| Ok(s.type_name())).err(),
         Some("WRONGTYPE")
      );
   }
}
