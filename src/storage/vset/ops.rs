//! Keyspace operations on vector sets.

use super::{Filter, QueryShape, VectorSet, VsetParams};
use crate::storage::store::Store;
use crate::storage::value::{FyroDB, StoreValue};
use serde_json::Value;

pub struct VsetInfo {
   pub dims: usize,
   pub len: usize,
   pub metric: &'static str,
   pub quant: &'static str,
   pub m: usize,
   pub ef_construction: usize,
   pub memory_bytes: usize,
}

/// Where a similarity query takes its vector from.
pub enum QuerySource<'a> {
   Vector(&'a [f32]),
   /// Use the stored vector of this element (`VSIM key ELE name`).
   Element(&'a str),
}

impl Store {
   fn vset_read<R>(
      &self,
      key: &str,
      f: impl FnOnce(&VectorSet) -> R,
   ) -> Result<Option<R>, &'static str> {
      match self.data.get_ref(key) {
         None => Ok(None),
         Some(e) if e.is_expired() => Ok(None),
         Some(e) => match &e.value {
            FyroDB::VectorSet(v) => Ok(Some(f(v.as_ref()))),
            _ => Err("WRONGTYPE"),
         },
      }
   }

   /// Mutates an existing set; the key is deleted once its last element goes.
   fn vset_write<R>(
      &self,
      key: &str,
      f: impl FnOnce(&mut VectorSet) -> R,
   ) -> Result<Option<R>, &'static str> {
      let mut f = Some(f);
      let r = self.data.update_with(key, |val| {
         if val.is_expired() {
            return Ok(None);
         }
         match &mut val.value {
            FyroDB::VectorSet(v) => {
               let out = (f.take().expect("vset_write runs once"))(v.as_mut());
               Ok(Some((out, v.is_empty())))
            }
            _ => Err("WRONGTYPE"),
         }
      });
      match r.transpose()?.flatten() {
         Some((out, empty)) => {
            if empty {
               self.data.remove_if(
                  key,
                  |v| matches!(&v.value, FyroDB::VectorSet(s) if s.is_empty()),
               );
            }
            Ok(Some(out))
         }
         None => Ok(None),
      }
   }

   /// Adds or replaces an element; `params` only apply when this call
   /// creates the set. Returns true when the element is new.
   pub fn vadd(
      &self,
      key: &str,
      name: &str,
      vector: &[f32],
      attrs: Option<Option<Value>>,
      params: VsetParams,
   ) -> Result<bool, &'static str> {
      if vector.is_empty() {
         return Err("ERR vector must have at least one dimension");
      }
      loop {
         let mut attrs_once = Some(attrs.clone());
         let existing = self.data.update_with(key, |val| {
            if val.is_expired() {
               let mut set = VectorSet::new(vector.len(), params);
               let r = set
                  .core_mut()
                  .add(name, vector, attrs_once.take().unwrap_or(None));
               val.value = FyroDB::VectorSet(Box::new(set));
               val.expires_ms = 0;
               return r;
            }
            match &mut val.value {
               FyroDB::VectorSet(set) => {
                  set.core_mut()
                     .add(name, vector, attrs_once.take().unwrap_or(None))
               }
               _ => Err("WRONGTYPE"),
            }
         });
         if let Some(r) = existing {
            return r;
         }
         let mut set = VectorSet::new(vector.len(), params);
         set.core_mut().add(name, vector, attrs.clone())?;
         let fresh = StoreValue {
            value: FyroDB::VectorSet(Box::new(set)),
            expires_ms: 0,
         };
         if self.data.insert_if_absent_str(key, fresh) {
            return Ok(true);
         }
      }
   }

   pub fn vrem(&self, key: &str, names: &[&str]) -> Result<usize, &'static str> {
      Ok(self
         .vset_write(key, |set| {
            let core = set.core_mut();
            names.iter().filter(|n| core.remove(n)).count()
         })?
         .unwrap_or(0))
   }

   /// Runs a query; `map` turns each hit's `(name, attributes, distance,
   /// similarity)` into a result, or drops it.
   pub fn vquery<T>(
      &self,
      key: &str,
      source: QuerySource<'_>,
      shape: &QueryShape,
      ef: usize,
      filter: Option<&Filter>,
      mut map: impl FnMut(&str, Option<&Value>, f32, f64) -> Option<T>,
   ) -> Result<Vec<T>, &'static str> {
      let result = self.vset_read(key, |set| {
         let core = set.core();
         let owned;
         let q: &[f32] = match source {
            QuerySource::Vector(v) => v,
            QuerySource::Element(name) => {
               owned = core
                  .vector(name)
                  .ok_or("ERR element not found in vector set")?;
               &owned
            }
         };
         let hits = core.query(q, shape, ef, filter)?;
         Ok(hits
            .into_iter()
            .filter_map(|(distance, id)| {
               let (name, attrs) = core.element(id)?;
               map(name, attrs, distance, core.similarity(distance))
            })
            .collect())
      })?;
      result.unwrap_or(Ok(Vec::new()))
   }

   /// `(elements, dimensions)` of a live vector set.
   pub fn vset_shape(&self, key: &str) -> Option<(usize, usize)> {
      self.vset_read(key, |s| (s.len(), s.core().dims())).ok()?
   }

   pub fn vcard(&self, key: &str) -> Result<usize, &'static str> {
      Ok(self.vset_read(key, |s| s.len())?.unwrap_or(0))
   }

   pub fn vdim(&self, key: &str) -> Result<Option<usize>, &'static str> {
      self.vset_read(key, |s| s.core().dims())
   }

   pub fn vemb(&self, key: &str, name: &str) -> Result<Option<Vec<f32>>, &'static str> {
      Ok(self.vset_read(key, |s| s.core().vector(name))?.flatten())
   }

   pub fn vismember(&self, key: &str, name: &str) -> Result<bool, &'static str> {
      Ok(self
         .vset_read(key, |s| s.core().contains(name))?
         .unwrap_or(false))
   }

   pub fn vgetattr(&self, key: &str, name: &str) -> Result<Option<String>, &'static str> {
      Ok(self
         .vset_read(key, |s| s.core().attrs(name).map(|a| a.to_string()))?
         .flatten())
   }

   pub fn vsetattr(
      &self,
      key: &str,
      name: &str,
      attrs: Option<Value>,
   ) -> Result<bool, &'static str> {
      Ok(self
         .vset_write(key, |s| s.core_mut().set_attrs(name, attrs))?
         .unwrap_or(false))
   }

   /// Up to `count` distinct element names (pseudo-random order).
   pub fn vrandmember(&self, key: &str, count: usize) -> Result<Vec<String>, &'static str> {
      Ok(self
         .vset_read(key, |s| s.core().random_names(count))?
         .unwrap_or_default())
   }

   pub fn vinfo(&self, key: &str) -> Result<Option<VsetInfo>, &'static str> {
      self.vset_read(key, |s| {
         let core = s.core();
         let p = core.params();
         VsetInfo {
            dims: core.dims(),
            len: core.len(),
            metric: p.metric.as_str(),
            quant: core.quant_name(),
            m: p.m,
            ef_construction: p.ef_construction,
            memory_bytes: core.memory_bytes(),
         }
      })
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn vadd_vquery_vrem_lifecycle() {
      let store = Store::new();
      let p = VsetParams::default();
      assert!(store.vadd("v", "a", &[1.0, 0.0], None, p).unwrap());
      assert!(store.vadd("v", "b", &[0.0, 1.0], None, p).unwrap());
      assert!(!store.vadd("v", "a", &[1.0, 0.1], None, p).unwrap());
      assert!(store.vadd("v", "c", &[1.0], None, p).is_err());
      assert_eq!(store.vcard("v").unwrap(), 2);
      let hits = store
         .vquery(
            "v",
            QuerySource::Element("b"),
            &QueryShape::Knn { k: 1 },
            10,
            None,
            |name, _, _, _| Some(name.to_string()),
         )
         .unwrap();
      assert_eq!(hits, ["b"]);
      assert_eq!(store.vrem("v", &["a", "b"]).unwrap(), 2);
      assert!(!store.exists("v"));
   }
}
