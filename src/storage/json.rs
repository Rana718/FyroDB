use crate::storage::store::Store;
use crate::storage::value::{FyroDB, JsonValue, StoreValue, json_scan};

const ERR_INVALID: &str = "ERR invalid JSON";
const ERR_CORRUPT: &str = "ERR stored value is not valid JSON";
const ERR_NO_PATH: &str = "ERR path does not exist";
const ERR_NOT_FINITE: &str = "ERR result is not a finite number";
const ERR_NOT_ARRAY: &str = "ERR path value is not an array";
const ERR_NO_KEY: &str = "ERR no such key";

/// Parses only the part of `raw` at `path`; `Ok(None)` when the path is absent.
fn parse_at(
   raw: &str,
   path: &str,
) -> Result<Option<(std::ops::Range<usize>, JsonValue)>, &'static str> {
   match json_scan::locate(raw, path) {
      Some(range) => {
         let value = JsonValue::parse(&raw[range.clone()]).ok_or(ERR_CORRUPT)?;
         Ok(Some((range, value)))
      }
      None if json_scan::is_valid(raw) => Ok(None),
      None => Err(ERR_CORRUPT),
   }
}

/// Writes the value at `path` as `JSON.GET` does; false when there is none.
pub(crate) fn write_path(raw: &str, path: &str, out: &mut Vec<u8>) -> Result<bool, &'static str> {
   if json_scan::is_root(path) {
      crate::utils::resp::write_bulk(out, raw);
      return Ok(true);
   }
   let Some(range) = json_scan::locate(raw, path) else {
      return if json_scan::is_valid(raw) {
         Ok(false)
      } else {
         Err(ERR_CORRUPT)
      };
   };
   let text = &raw[range];
   // Only return bytes directly when parsing and re-encoding is identical.
   // In particular, -0, decimals and exponents need number normalization.
   let as_stored = match text.as_bytes() {
      b"0" | b"true" | b"false" | b"null" => true,
      [b'1'..=b'9', rest @ ..] | [b'-', b'1'..=b'9', rest @ ..] => {
         rest.len() < 15 && rest.iter().all(u8::is_ascii_digit)
      }
      [b'"', rest @ ..] => rest.iter().all(|&b| b >= b' ' && b != b'\\'),
      _ => false,
   };
   if as_stored {
      crate::utils::resp::write_bulk(out, text);
   } else {
      let value = JsonValue::parse(text).ok_or(ERR_CORRUPT)?;
      crate::utils::resp::write_bulk(out, &value.to_resp_string());
   }
   Ok(true)
}

fn splice(raw: &str, range: std::ops::Range<usize>, with: &str) -> FyroDB {
   let mut doc = String::with_capacity(raw.len() - range.len() + with.len());
   doc.push_str(&raw[..range.start]);
   doc.push_str(with);
   doc.push_str(&raw[range.end..]);
   FyroDB::Json(doc.into_boxed_str())
}

impl Store {
   /// Stores a whole document; false (and no change) when it isn't valid JSON.
   #[inline]
   pub fn set_json_auto(
      &self,
      key: &str,
      hash_hint: Option<u64>,
      _entry_hint: *const (),
      value: &str,
   ) -> bool {
      if !json_scan::is_valid(value) {
         return false;
      }
      let store_val = StoreValue::json_str(value);
      let (hash, idx) = match hash_hint {
         Some(h) => (h, self.data.shard_of(h)),
         None => self.data.locate_key(key),
      };
      self.data.insert_str_hashed(key, store_val, hash, idx);
      true
   }

   fn json_set_root(
      &self,
      key: &str,
      value: &str,
      nx: bool,
      xx: bool,
   ) -> Result<bool, &'static str> {
      if !json_scan::is_valid(value) {
         return Err(ERR_INVALID);
      }
      if !nx && !xx {
         self.data.insert_str(key, StoreValue::json_str(value));
         return Ok(true);
      }
      loop {
         let mut had_ttl = false;
         let existing = self.data.update_with(key, |val| {
            let live = !val.is_expired();
            if (live && nx) || (!live && xx) {
               return false;
            }
            had_ttl = val.expires_ms != 0;
            *val = StoreValue::json_str(value);
            true
         });
         if let Some(written) = existing {
            if written && had_ttl {
               self.sub_ttl();
            }
            return Ok(written);
         }
         if xx {
            return Ok(false);
         }
         if self
            .data
            .insert_if_absent_str(key, StoreValue::json_str(value))
         {
            return Ok(true);
         }
      }
   }

   pub fn json_set(
      &self,
      key: &str,
      path: &str,
      value: &str,
      nx: bool,
      xx: bool,
   ) -> Result<bool, &'static str> {
      if json_scan::is_root(path) {
         return self.json_set_root(key, value, nx, xx);
      }
      let text = JsonValue::parse(value).ok_or(ERR_INVALID)?.to_resp_string();
      let (parent, last) = json_scan::split_last(path).ok_or(ERR_NO_PATH)?;
      loop {
         let fresh = || {
            if json_scan::is_root(parent) && json_scan::index_part(last).is_none() {
               let mut doc = JsonValue::Object(Vec::new());
               doc.set_path(path, JsonValue::parse(&text)?);
               return Some(doc);
            }
            None
         };
         let result = self.data.update_with(key, |val| {
            if val.is_expired() {
               if xx {
                  return Ok(false);
               }
               val.value.set_json(fresh().ok_or(ERR_NO_PATH)?);
               val.expires_ms = 0;
               return Ok(true);
            }
            let raw = val.value.as_json_str().ok_or("WRONGTYPE")?;
            if let Some(range) = json_scan::locate(raw, path) {
               if nx {
                  return Ok(false);
               }
               val.value = splice(raw, range, &text);
               return Ok(true);
            }
            if xx {
               return if json_scan::is_valid(raw) {
                  Ok(false)
               } else {
                  Err(ERR_CORRUPT)
               };
            }
            let (range, mut target) = parse_at(raw, parent)?.ok_or(ERR_NO_PATH)?;
            if json_scan::index_part(last).is_some() || !matches!(target, JsonValue::Object(_)) {
               return Err(ERR_NO_PATH);
            }
            let member = JsonValue::parse(&text).ok_or(ERR_INVALID)?;
            target.insert_member(last, member);
            val.value = splice(raw, range, &target.to_resp_string());
            Ok(true)
         });
         if let Some(result) = result {
            return result;
         }
         if xx {
            return Ok(false);
         }
         let doc = StoreValue::json(fresh().ok_or(ERR_NO_PATH)?);
         if self.data.insert_if_absent_str(key, doc) {
            return Ok(true);
         }
      }
   }

   pub fn json_get(&self, key: &str, paths: &[&str]) -> Result<Option<String>, &'static str> {
      let mut buf = Vec::new();
      match self.json_get_to_buf(key, paths, &mut buf) {
         Ok(true) => {
            // Strip the bulk header and trailing CRLF to return the value.
            let s = String::from_utf8_lossy(&buf).into_owned();
            let start = s.find("\r\n").map(|i| i + 2).unwrap_or(0);
            let end = s.len().saturating_sub(2);
            Ok(Some(s[start..end].to_string()))
         }
         Ok(false) => Ok(None),
         Err(e) => Err(e),
      }
   }

   /// Root-path fast case writes the stored document straight to `out`.
   /// Ok(true) when a reply was written.
   pub fn json_get_to_buf(
      &self,
      key: &str,
      paths: &[&str],
      out: &mut Vec<u8>,
   ) -> Result<bool, &'static str> {
      let _guard = customhash::pin();
      let is_root = paths.is_empty()
         || (paths.len() == 1 && (paths[0] == "." || paths[0] == "$" || paths[0].is_empty()));
      if is_root {
         let (h, idx) = self.data.locate_key(key);
         let p = self.data.probe_slot_entry(h, idx);
         if !p.is_null() {
            let e = unsafe { &*p };
            let state = e.state.load(std::sync::atomic::Ordering::Acquire);
            let expected = ((h as u32 as u64) << 32) | customhash::STATE_OCCUPIED;
            if (state & customhash::STATE_MATCH_MASK) == expected && e.key.eq_str(key) {
               let Some(val) = e.read() else {
                  return Ok(false);
               };
               if val.expires_ms == 0 || !val.is_expired() {
                  let raw = match val.value.as_json_str() {
                     Some(s) => s,
                     None => return Err("WRONGTYPE"),
                  };
                  crate::utils::resp::write_bulk(out, raw);
                  return Ok(true);
               } else {
                  drop(val);
                  if !self.data.read_epoch_active() {
                     self.data.remove_if(key, |value| value.is_expired());
                  }
                  return Ok(false);
               }
            }
         }
      }

      match self.data.get_ref(key) {
         None => Ok(false),
         Some(e) if e.is_expired() => Ok(false),
         Some(e) => {
            let raw = match e.value.as_json_str() {
               Some(s) => s,
               None => return Err("WRONGTYPE"),
            };
            if paths.is_empty()
               || (paths.len() == 1 && (paths[0] == "." || paths[0] == "$" || paths[0].is_empty()))
            {
               crate::utils::resp::write_bulk(out, raw);
               return Ok(true);
            }
            if let [path] = paths {
               return write_path(raw, path, out);
            }
            let mut result = String::from("{");
            for (i, &p) in paths.iter().enumerate() {
               if i > 0 {
                  result.push(',');
               }
               crate::storage::value::write_json_string(&mut result, p);
               result.push(':');
               match parse_at(raw, p)? {
                  Some((_, v)) => result.push_str(&v.to_resp_string()),
                  None => result.push_str("null"),
               }
            }
            result.push('}');
            crate::utils::resp::write_bulk(out, &result);
            Ok(true)
         }
      }
   }

   pub fn json_del(&self, key: &str, path: &str) -> Result<usize, &'static str> {
      if path == "." || path == "$" || path.is_empty() {
         return if self.data.remove(key).is_some() {
            Ok(1)
         } else {
            Ok(0)
         };
      }

      let result = self.data.update_with(key, |val| {
         if val.is_expired() {
            return Ok(0);
         }
         if val.value.as_json_str().is_none() {
            return Err("WRONGTYPE");
         }
         let mut json = val.value.parse_json().ok_or(ERR_CORRUPT)?;
         if json.del_path(path) {
            val.value.set_json(json);
            Ok(1)
         } else {
            Ok(0)
         }
      });

      match result {
         Some(r) => r,
         None => Ok(0),
      }
   }

   #[inline]
   pub(crate) fn with_json_target<R, F>(
      &self,
      key: &str,
      path: &str,
      f: F,
   ) -> Result<Option<R>, &'static str>
   where
      F: FnOnce(&JsonValue) -> Result<R, &'static str>,
   {
      match self.data.get_ref(key) {
         None => Ok(None),
         Some(e) if e.is_expired() => Ok(None),
         Some(e) => {
            let raw = e.value.as_json_str().ok_or("WRONGTYPE")?;
            match parse_at(raw, path)? {
               Some((_, target)) => f(&target).map(Some),
               None => Ok(None),
            }
         }
      }
   }

   #[inline]
   pub(crate) fn mutate_json_target<R, F>(
      &self,
      key: &str,
      path: &str,
      mut f: F,
   ) -> Result<Option<R>, &'static str>
   where
      F: FnMut(&mut JsonValue) -> Result<R, &'static str>,
   {
      let result = self.data.update_with(key, |val| {
         if val.is_expired() {
            return Err(ERR_NO_KEY);
         }
         let raw = val.value.as_json_str().ok_or("WRONGTYPE")?;
         let (range, mut target) = parse_at(raw, path)?.ok_or(ERR_NO_PATH)?;
         let ret = f(&mut target)?;
         val.value = splice(raw, range, &target.to_resp_string());
         Ok(Some(ret))
      });

      match result {
         Some(r) => r,
         None => Err(ERR_NO_KEY),
      }
   }

   pub fn json_type(&self, key: &str, path: &str) -> Result<Option<&'static str>, &'static str> {
      self.with_json_target(key, path, |target| Ok(target.type_name()))
   }

   pub fn json_numincrby(
      &self,
      key: &str,
      path: &str,
      by: f64,
   ) -> Result<Option<f64>, &'static str> {
      self.mutate_json_target(key, path, |target| match target {
         JsonValue::Number(n) => {
            let next = *n + by;
            if !next.is_finite() {
               return Err(ERR_NOT_FINITE);
            }
            *n = next;
            Ok(next)
         }
         _ => Err("ERR path value is not a number"),
      })
   }

   pub fn json_strappend(
      &self,
      key: &str,
      path: &str,
      append: &str,
   ) -> Result<Option<usize>, &'static str> {
      self.mutate_json_target(key, path, |target| match target {
         JsonValue::String(s) => {
            s.push_str(append);
            Ok(s.len())
         }
         _ => Err("ERR path value is not a string"),
      })
   }

   pub fn json_strlen(&self, key: &str, path: &str) -> Result<Option<usize>, &'static str> {
      self.with_json_target(key, path, |target| match target {
         JsonValue::String(s) => Ok(s.len()),
         _ => Err("ERR path value is not a string"),
      })
   }

   /// Runs `f` on the text of the array at `path`; its result replaces it.
   fn edit_json_array<R>(
      &self,
      key: &str,
      path: &str,
      mut f: impl FnMut(&str) -> Result<(R, Option<String>), &'static str>,
   ) -> Result<R, &'static str> {
      let edited = self.data.update_with(key, |val| {
         if val.is_expired() {
            return Err(ERR_NO_KEY);
         }
         let raw = val.value.as_json_str().ok_or("WRONGTYPE")?;
         let range = match json_scan::locate(raw, path) {
            Some(range) => range,
            None if json_scan::is_valid(raw) => return Err(ERR_NO_PATH),
            None => return Err(ERR_CORRUPT),
         };
         let (result, text) = f(&raw[range.clone()])?;
         if let Some(text) = text {
            val.value = splice(raw, range, &text);
         }
         Ok(result)
      });
      edited.unwrap_or(Err(ERR_NO_KEY))
   }

   pub fn json_arrappend(
      &self,
      key: &str,
      path: &str,
      values: &[&str],
   ) -> Result<Option<usize>, &'static str> {
      let mut added = String::new();
      for value in values {
         added.push(',');
         added.push_str(&JsonValue::parse(value).ok_or(ERR_INVALID)?.to_resp_string());
      }
      let appended = self.edit_json_array(key, path, |array| {
         let len = json_scan::array_len(array).ok_or(ERR_NOT_ARRAY)?;
         let body = array.strip_suffix(']').ok_or(ERR_CORRUPT)?;
         let added = if len == 0 { &added[1..] } else { &added };
         let text = [body.trim_end(), added, "]"].concat();
         Ok((len + values.len(), Some(text)))
      });
      appended.map(Some)
   }

   pub fn json_arrlen(&self, key: &str, path: &str) -> Result<Option<usize>, &'static str> {
      let Some(e) = self.data.get_ref(key).filter(|e| !e.is_expired()) else {
         return Ok(None);
      };
      let raw = e.value.as_json_str().ok_or("WRONGTYPE")?;
      match json_scan::locate(raw, path) {
         Some(range) => {
            let len = json_scan::array_len(&raw[range]);
            len.map(Some).ok_or(ERR_NOT_ARRAY)
         }
         None if json_scan::is_valid(raw) => Ok(None),
         None => Err(ERR_CORRUPT),
      }
   }

   pub fn json_arrpop(
      &self,
      key: &str,
      path: &str,
      index: i64,
   ) -> Result<Option<String>, &'static str> {
      let popped = self.edit_json_array(key, path, |array| {
         let len = json_scan::array_len(array).ok_or(ERR_NOT_ARRAY)?;
         if len == 0 {
            return Ok((None, None));
         }
         let index = clamp_index(index, len).min(len - 1);
         let (element, cut) = json_scan::array_element(array, index).ok_or(ERR_CORRUPT)?;
         let value = JsonValue::parse(&array[element]).ok_or(ERR_CORRUPT)?;
         let mut text = array.to_owned();
         text.replace_range(cut, "");
         Ok((Some(value.to_resp_string()), Some(text)))
      });
      match popped {
         Err(ERR_NO_KEY) => Ok(None),
         other => other,
      }
   }

   pub fn json_objkeys(&self, key: &str, path: &str) -> Result<Option<Vec<String>>, &'static str> {
      self.with_json_target(key, path, |target| match target {
         JsonValue::Object(obj) => Ok(obj.iter().map(|(k, _)| k.to_string()).collect()),
         _ => Err("ERR path value is not an object"),
      })
   }

   pub fn json_objlen(&self, key: &str, path: &str) -> Result<Option<usize>, &'static str> {
      self.with_json_target(key, path, |target| match target {
         JsonValue::Object(obj) => Ok(obj.len()),
         _ => Err("ERR path value is not an object"),
      })
   }

   pub fn json_toggle(&self, key: &str, path: &str) -> Result<Option<bool>, &'static str> {
      self.mutate_json_target(key, path, |target| match target {
         JsonValue::Bool(b) => {
            *b = !*b;
            Ok(*b)
         }
         _ => Err("ERR path value is not a boolean"),
      })
   }

   pub fn json_clear(&self, key: &str, path: &str) -> Result<usize, &'static str> {
      let cleared = self.mutate_json_target(key, path, |target| {
         match target {
            JsonValue::Array(arr) => arr.clear(),
            JsonValue::Object(obj) => obj.clear(),
            JsonValue::Number(n) => *n = 0.0,
            _ => return Ok(0),
         }
         Ok(1)
      });
      match cleared {
         Err(ERR_NO_KEY | ERR_NO_PATH) => Ok(0),
         other => other.map(Option::unwrap_or_default),
      }
   }

   pub fn json_arrindex(
      &self,
      key: &str,
      path: &str,
      value: &str,
      start: i64,
      stop: i64,
   ) -> Result<i64, &'static str> {
      let search = JsonValue::parse(value).ok_or(ERR_INVALID)?;
      let found = self.with_json_target(key, path, |target| match target {
         JsonValue::Array(arr) => {
            let from = clamp_index(start, arr.len());
            let to = if stop == 0 {
               arr.len()
            } else {
               clamp_index(stop, arr.len())
            };
            let hit = arr
               .get(from..to)
               .and_then(|items| items.iter().position(|v| json_values_equal(v, &search)));
            Ok(hit.map_or(-1, |i| (from + i) as i64))
         }
         _ => Err("ERR path value is not an array"),
      })?;
      Ok(found.unwrap_or(-1))
   }

   pub fn json_arrinsert(
      &self,
      key: &str,
      path: &str,
      index: i64,
      values: &[&str],
   ) -> Result<Option<usize>, &'static str> {
      let parsed: Vec<JsonValue> = values
         .iter()
         .map(|v| JsonValue::parse(v).ok_or(ERR_INVALID))
         .collect::<Result<Vec<_>, _>>()?;
      self.mutate_json_target(key, path, |target| match target {
         JsonValue::Array(arr) => {
            let idx = clamp_index(index, arr.len());
            arr.splice(idx..idx, parsed.iter().cloned());
            Ok(arr.len())
         }
         _ => Err("ERR path value is not an array"),
      })
   }

   pub fn json_arrtrim(
      &self,
      key: &str,
      path: &str,
      start: i64,
      stop: i64,
   ) -> Result<Option<usize>, &'static str> {
      self.mutate_json_target(key, path, |target| match target {
         JsonValue::Array(arr) => {
            let from = clamp_index(start, arr.len());
            let past = if stop < 0 {
               (arr.len() as i64)
                  .saturating_add(stop)
                  .saturating_add(1)
                  .max(0) as usize
            } else {
               (stop as usize).saturating_add(1).min(arr.len())
            };
            arr.truncate(past);
            arr.drain(..from.min(arr.len()));
            Ok(arr.len())
         }
         _ => Err("ERR path value is not an array"),
      })
   }

   pub fn json_nummultby(
      &self,
      key: &str,
      path: &str,
      by: f64,
   ) -> Result<Option<f64>, &'static str> {
      self.mutate_json_target(key, path, |target| match target {
         JsonValue::Number(n) => {
            let next = *n * by;
            if !next.is_finite() {
               return Err(ERR_NOT_FINITE);
            }
            *n = next;
            Ok(next)
         }
         _ => Err("ERR path value is not a number"),
      })
   }
}

/// Redis-style index (negative counts from the end), clamped to `0..=len`.
fn clamp_index(index: i64, len: usize) -> usize {
   if index < 0 {
      (len as i64).saturating_add(index).max(0) as usize
   } else {
      (index as usize).min(len)
   }
}

fn json_values_equal(a: &JsonValue, b: &JsonValue) -> bool {
   match (a, b) {
      (JsonValue::Null, JsonValue::Null) => true,
      (JsonValue::Bool(a), JsonValue::Bool(b)) => a == b,
      (JsonValue::Number(a), JsonValue::Number(b)) => (a - b).abs() < f64::EPSILON,
      (JsonValue::String(a), JsonValue::String(b)) => a == b,
      _ => false,
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn single_path_replies_match_json_encoding() {
      for token in [
         "0",
         "-0",
         "123",
         "-123",
         "1.00",
         "2e3",
         "true",
         "false",
         "null",
         "999999999999999",
         "9007199254740993",
         r#""hello""#,
         r#""a\u0062\n""#,
         r#"[1, false, null]"#,
         r#"{"n": 1.0}"#,
      ] {
         let doc = format!(r#"{{"prefix":[1,2],"target":{token}}}"#);
         let mut out = Vec::new();
         assert!(write_path(&doc, "$.target", &mut out).unwrap());
         let mut expected = Vec::new();
         crate::utils::resp::write_bulk(
            &mut expected,
            &JsonValue::parse(token).unwrap().to_resp_string(),
         );
         assert_eq!(out, expected, "{token}");
         out.clear();
         assert!(!write_path(&doc, "$.absent", &mut out).unwrap());
         assert!(out.is_empty());
      }
   }

   #[test]
   fn a_corrupt_stored_document_is_an_error_for_every_command() {
      let s = std::sync::Arc::new(Store::new());
      let corrupt = StoreValue::json_str("{broken");
      let commands: &[&[&str]] = &[
         &["JSON.SET", "k", "$.a", "1"],
         &["JSON.GET", "k", "$.a"],
         &["JSON.DEL", "k", "$.a"],
         &["JSON.TYPE", "k", "$.a"],
         &["JSON.NUMINCRBY", "k", "$.a", "1"],
         &["JSON.NUMMULTBY", "k", "$.a", "2"],
         &["JSON.STRAPPEND", "k", "$.a", "x"],
         &["JSON.STRLEN", "k", "$.a"],
         &["JSON.ARRAPPEND", "k", "$.a", "1"],
         &["JSON.ARRINDEX", "k", "$.a", "1"],
         &["JSON.ARRINSERT", "k", "$.a", "0", "1"],
         &["JSON.ARRLEN", "k", "$.a"],
         &["JSON.ARRPOP", "k", "$.a"],
         &["JSON.ARRTRIM", "k", "$.a", "0", "1"],
         &["JSON.OBJKEYS", "k", "$.a"],
         &["JSON.OBJLEN", "k", "$.a"],
         &["JSON.TOGGLE", "k", "$.a"],
         &["JSON.CLEAR", "k", "$.a"],
      ];
      for parts in commands {
         s.data.insert_str("k", corrupt.clone());
         let mut out = Vec::new();
         crate::commands::execute(parts, &s, &mut out);
         let reply = String::from_utf8_lossy(&out);
         assert!(
            reply.starts_with("-ERR stored value is not valid JSON"),
            "{parts:?} -> {reply}"
         );
      }
   }
}
