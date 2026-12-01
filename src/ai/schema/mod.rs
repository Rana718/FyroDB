//! Named JSON Schemas stored in the keyspace to reject invalid tool outputs.

pub mod validate;

use crate::storage::store::Store;
use crate::storage::value::{FyroDB, StoreValue};
use foldhash::{HashMap, HashSet};
use parking_lot::RwLock;
use serde_json::Value;
use std::sync::Arc;

const PREFIX: &str = "__fyro:schema:";
const MAX_CACHED_SCHEMAS: usize = 4096;

/// `__fyro:schema:{name}` keeps cluster slot aligned with the command's `name`.
pub fn schema_key(name: &str) -> String {
   format!("{PREFIX}{{{name}}}")
}

/// Outcome of validating a document.
pub enum Verdict {
   Valid,
   Invalid(Vec<String>),
}

#[derive(Default)]
struct SchemaState {
   warmed: bool,
   names: HashSet<Box<str>>,
   parsed: HashMap<Box<str>, (Arc<str>, Arc<validate::CompiledSchema>)>,
}

/// In-memory index and compiled-IR cache layered over keyspace schemas.
#[derive(Default)]
pub struct SchemaRegistry {
   state: RwLock<SchemaState>,
}

impl SchemaRegistry {
   pub fn clear(&self) {
      let mut s = self.state.write();
      s.warmed = false;
      s.names.clear();
      s.parsed.clear();
   }

   fn insert_parsed(&self, name: &str, raw: Arc<str>, schema: Arc<validate::CompiledSchema>) {
      let mut s = self.state.write();
      s.names.insert(Box::from(name));
      if s.parsed.len() >= MAX_CACHED_SCHEMAS && !s.parsed.contains_key(name) {
         s.parsed.clear();
      }
      s.parsed.insert(Box::from(name), (raw, schema));
   }

   fn remove(&self, name: &str) {
      let mut s = self.state.write();
      s.names.remove(name);
      s.parsed.remove(name);
   }
}

fn has_space_outside_strings(json: &str) -> bool {
   let mut in_string = false;
   let mut bytes = json.bytes();
   while let Some(b) = bytes.next() {
      match b {
         b'"' => in_string = !in_string,
         b'\\' if in_string => {
            bytes.next();
         }
         _ if !in_string && b.is_ascii_whitespace() => return true,
         _ => {}
      }
   }
   false
}

fn extract_schema_name(key: &str) -> Option<&str> {
   key.strip_prefix(PREFIX)
      .and_then(|rest| rest.strip_prefix('{'))
      .and_then(|rest| rest.strip_suffix('}'))
}

impl Store {
   fn put_json_value(&self, key: &str, value: StoreValue) {
      let new_ttl = value.expires_ms != 0;
      let mut pending = Some(value);
      let had_ttl = self.data.update_with(key, |val| {
         let had_ttl = val.expires_ms != 0;
         if let Some(next) = pending.take() {
            *val = next;
         }
         had_ttl
      });
      if let Some(fresh) = pending {
         // A key created meanwhile is overwritten: last writer wins either way.
         self.data.insert_str(key, fresh);
      }
      match (had_ttl.unwrap_or(false), new_ttl) {
         (false, true) => self.add_ttl(),
         (true, false) => self.sub_ttl(),
         _ => {}
      }
   }

   fn load_schema(&self, name: &str) -> Result<(Arc<str>, Arc<validate::CompiledSchema>), String> {
      let key = schema_key(name);
      let raw = self
         .data
         .read_consistent(&key, |e| {
            if e.is_expired() {
               return Err(format!("ERR no such schema '{name}'"));
            }
            match &e.value {
               FyroDB::Json(s) => {
                  // Compare raw bytes against cached Arc<str> without allocating.
                  let guard = self.ai.schemas.state.read();
                  if let Some((cached_raw, cached_val)) = guard.parsed.get(name)
                     && cached_raw.as_bytes() == s.as_bytes()
                  {
                     return Ok(Ok((Arc::clone(cached_raw), Arc::clone(cached_val))));
                  }
                  Ok(Err(s.as_ref().to_owned()))
               }
               _ => Err(format!("ERR schema '{name}' is corrupt")),
            }
         })
         .unwrap_or_else(|| Err(format!("ERR no such schema '{name}'")))?;
      let raw_str = match raw {
         Ok(cached) => return Ok(cached),
         Err(s) => s,
      };
      let value: Value = serde_json::from_str(&raw_str)
         .map_err(|e| format!("ERR schema '{name}' is corrupt: {e}"))?;
      let compiled = Arc::new(
         validate::compile(&value).map_err(|e| format!("ERR schema '{name}' is corrupt: {e}"))?,
      );
      let raw_arc: Arc<str> = Arc::from(raw_str);
      self
         .ai
         .schemas
         .insert_parsed(name, Arc::clone(&raw_arc), Arc::clone(&compiled));
      Ok((raw_arc, compiled))
   }

   /// Compiles and stores a schema; replaces any previous one.
   pub fn schema_set(&self, name: &str, raw: &str) -> Result<(), String> {
      let schema: Value =
         serde_json::from_str(raw).map_err(|e| format!("ERR schema is not valid JSON: {e}"))?;
      let compiled =
         Arc::new(validate::compile(&schema).map_err(|e| format!("ERR invalid schema: {e}"))?);
      let canonical: Arc<str> = Arc::from(schema.to_string());
      let key = schema_key(name);
      self.put_json_value(&key, StoreValue::json_raw(canonical.as_ref().to_owned()));
      self.record_current_value(&key);
      self.ai.schemas.insert_parsed(name, canonical, compiled);
      Ok(())
   }

   pub fn schema_get(&self, name: &str) -> Option<String> {
      self
         .load_schema(name)
         .ok()
         .map(|(raw, _)| raw.as_ref().to_owned())
   }

   pub fn schema_del(&self, name: &str) -> bool {
      let deleted = self.del(&schema_key(name));
      self.ai.schemas.remove(name);
      deleted
   }

   pub fn schema_names(&self) -> Vec<String> {
      let warmed = self.ai.schemas.state.read().warmed;
      if !warmed {
         let discovered: Vec<Box<str>> = self
            .keys_matching(&format!("{PREFIX}*"))
            .into_iter()
            .filter_map(|k| extract_schema_name(&k).map(Box::from))
            .collect();
         let mut s = self.ai.schemas.state.write();
         s.names.extend(discovered);
         s.warmed = true;
      }
      let mut candidates: Vec<String> = {
         let s = self.ai.schemas.state.read();
         s.names.iter().map(|n| n.to_string()).collect()
      };
      // Prune entries deleted directly via DEL while keeping list O(#schemas).
      candidates.retain(|name| self.exists(&schema_key(name)));
      candidates.sort();
      candidates
   }

   pub fn schema_validate(&self, name: &str, doc: &str) -> Result<Verdict, String> {
      let (_, compiled) = self.load_schema(name)?;
      let value: Value = match serde_json::from_str(doc) {
         Ok(v) => v,
         Err(e) => return Ok(Verdict::Invalid(vec![format!("/: not valid JSON: {e}")])),
      };
      Ok(match validate::validate_compiled(&compiled, &value) {
         Ok(()) => Verdict::Valid,
         Err(errors) => Verdict::Invalid(errors),
      })
   }

   /// Stores `doc` at `key` iff it conforms to `schema`; `expires_ms == 0` disables TTL.
   pub fn toolresult_set(
      &self,
      key: &str,
      schema: &str,
      doc: &str,
      expires_ms: u64,
   ) -> Result<Verdict, String> {
      let (_, compiled) = self.load_schema(schema)?;
      let value: Value = match serde_json::from_str(doc) {
         Ok(v) => v,
         Err(e) => return Ok(Verdict::Invalid(vec![format!("/: not valid JSON: {e}")])),
      };
      match validate::validate_compiled(&compiled, &value) {
         Ok(()) => {
            let compact = if has_space_outside_strings(doc) {
               value.to_string()
            } else {
               doc.to_owned()
            };
            let mut stored = StoreValue::json_raw(compact);
            stored.expires_ms = expires_ms;
            self.put_json_value(key, stored);
            self.record_current_value(key);
            Ok(Verdict::Valid)
         }
         Err(errors) => Ok(Verdict::Invalid(errors)),
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn guarded_store_rejects_nonconforming_outputs() {
      let store = Store::new();
      store
         .schema_set(
            "weather",
            r#"{"type":"object","required":["temp"],"properties":{"temp":{"type":"number"}}}"#,
         )
         .unwrap();
      assert!(
         store
            .schema_set("bad", r#"{"type":"string","pattern":"x"}"#)
            .is_err()
      );
      assert_eq!(store.schema_names(), vec!["weather".to_string()]);
      assert!(matches!(
         store
            .toolresult_set("out:1", "weather", r#"{"temp":3}"#, 0)
            .unwrap(),
         Verdict::Valid
      ));
      assert!(store.exists("out:1"));
      match store
         .toolresult_set("out:2", "weather", r#"{"temp":"hot"}"#, 0)
         .unwrap()
      {
         Verdict::Invalid(e) => assert!(e[0].contains("/temp")),
         Verdict::Valid => panic!("accepted invalid output"),
      }
      assert!(!store.exists("out:2"));
      assert!(store.schema_validate("nope", "{}").is_err());
   }

   #[test]
   fn racing_creators_never_store_an_empty_document() {
      for _ in 0..200 {
         let store = std::sync::Arc::new(Store::new());
         let barrier = std::sync::Arc::new(std::sync::Barrier::new(4));
         std::thread::scope(|scope| {
            for i in 0..4 {
               let (store, barrier) = (store.clone(), barrier.clone());
               scope.spawn(move || {
                  barrier.wait();
                  store.put_json_value("doc", StoreValue::json_raw(format!("{{\"w\":{i}}}")));
               });
            }
         });
         let doc = store.json_get("doc", &["$"]).unwrap().unwrap();
         assert!(doc.starts_with("{\"w\":"), "{doc}");
      }
   }
}
