//! Hierarchical agent memory (`AI.MEMORY.*`): bounded `aimem:{s}:turns` list plus
//! `aimem:{s}:facts` vector set, kept co-slotted by `{s}` with hashing fallback embeddings.

use crate::storage::store::Store;
use crate::storage::value::{FyroDB, ListInner, StoreValue, now_ms};
use crate::storage::vset::{DEFAULT_EF_SEARCH, Filter, QueryShape, QuerySource, VsetParams};
use fyro_semcache::HashEmbedder;
use serde_json::{Map, Value, json};
use std::io::Write;
use std::sync::OnceLock;

pub const DEFAULT_WINDOW: usize = 20;
pub const EMBED_DIMS: usize = 256;

pub fn turns_key(session: &str) -> String {
   format!("aimem:{{{session}}}:turns")
}

pub fn facts_key(session: &str) -> String {
   format!("aimem:{{{session}}}:facts")
}

fn embedder() -> &'static HashEmbedder {
   static E: OnceLock<HashEmbedder> = OnceLock::new();
   E.get_or_init(|| HashEmbedder::new(EMBED_DIMS))
}

pub fn embed_text(text: &str) -> Vec<f32> {
   embedder().embed_text(text)
}

pub enum MemoryQuery<'a> {
   Text(&'a str),
   Vector(Vec<f32>),
}

#[derive(Debug, Clone)]
pub struct Recalled {
   pub id: String,
   pub score: f64,
   pub text: String,
   pub attrs: Option<String>,
}

fn format_turn_json(role: &str, content: &str, ts: u64) -> String {
   let mut buf = Vec::with_capacity(role.len() + content.len() + 40);
   buf.extend_from_slice(br#"{"role":"#);
   let _ = serde_json::to_writer(&mut buf, role);
   buf.extend_from_slice(br#","content":"#);
   let _ = serde_json::to_writer(&mut buf, content);
   let _ = write!(&mut buf, ",\"ts\":{ts}}}");
   String::from_utf8(buf).unwrap_or_default()
}

impl Store {
   /// Atomically appends a turn and trims to the newest `window`.
   pub fn memory_append(
      &self,
      session: &str,
      role: &str,
      content: &str,
      window: usize,
   ) -> Result<usize, &'static str> {
      let key = turns_key(session);
      let window = window.max(1);
      let turn = format_turn_json(role, content, now_ms());
      let len = loop {
         let mut expired_had_ttl = false;
         let existing = self.data.update_with(&key, |val| {
            if val.is_expired() {
               expired_had_ttl = val.expires_ms != 0;
               let mut l = ListInner::new();
               l.push_back(turn.as_str());
               val.value = FyroDB::List(Box::new(l));
               val.expires_ms = 0;
               return Ok(1usize);
            }
            match val.value.as_list_mut() {
               Some(l) => {
                  l.push_back(turn.as_str());
                  if l.len() > window {
                     l.trim(l.len() - window, window);
                  }
                  Ok(l.len())
               }
               None => Err("WRONGTYPE"),
            }
         });
         if let Some(res) = existing {
            if expired_had_ttl {
               self.sub_ttl();
            }
            break res?;
         }
         let mut l = ListInner::new();
         l.push_back(turn.as_str());
         let v = StoreValue {
            value: FyroDB::List(Box::new(l)),
            expires_ms: 0,
         };
         if self.data.insert_if_absent_str(&key, v) {
            break 1;
         }
      };
      self.record_current_value(&key);
      Ok(len)
   }

   /// The newest `count` turns, oldest first.
   pub fn memory_turns(&self, session: &str, count: usize) -> Result<Vec<String>, &'static str> {
      if count == 0 {
         return Ok(Vec::new());
      }
      self.lrange(&turns_key(session), -(count as i64), -1)
   }

   /// Stores (or replaces) a fact. `tags` must be a JSON object; its keys
   /// become filterable attributes next to `text` and `ts`.
   pub fn memory_remember(
      &self,
      session: &str,
      id: &str,
      text: &str,
      vector: Option<Vec<f32>>,
      tags: Option<Value>,
   ) -> Result<bool, String> {
      let mut attrs = match tags {
         Some(Value::Object(m)) => m,
         Some(_) => return Err("ERR TAGS must be a JSON object".into()),
         None => Map::new(),
      };
      attrs.insert("text".into(), Value::String(text.to_string()));
      attrs.insert("ts".into(), json!(now_ms()));
      let v = vector.unwrap_or_else(|| embed_text(text));
      let key = facts_key(session);
      let added = self
         .vadd(
            &key,
            id,
            &v,
            Some(Some(Value::Object(attrs))),
            VsetParams::default(),
         )
         .map_err(String::from)?;
      self.record_current_value(&key);
      Ok(added)
   }

   pub fn memory_forget(&self, session: &str, ids: &[&str]) -> Result<usize, &'static str> {
      let key = facts_key(session);
      let n = self.vrem(&key, ids)?;
      if n > 0 {
         self.record_current_value(&key);
      }
      Ok(n)
   }

   /// Top-`k` facts matching `query`, best first, above `min_score` (`#[cfg(test)]` convenience wrapper).
   #[cfg(test)]
   pub fn memory_recall(
      &self,
      session: &str,
      query: MemoryQuery<'_>,
      k: usize,
      filter: Option<&Filter>,
      min_score: f64,
   ) -> Result<Vec<Recalled>, String> {
      self.memory_recall_scored(session, query, k, filter, min_score, None, true)
   }

   /// Top-`k` facts with optional exponential recency decay (`HALFLIFE` in ms).
   #[allow(clippy::too_many_arguments)]
   pub fn memory_recall_scored(
      &self,
      session: &str,
      query: MemoryQuery<'_>,
      k: usize,
      filter: Option<&Filter>,
      min_score: f64,
      halflife_ms: Option<f64>,
      with_attrs: bool,
   ) -> Result<Vec<Recalled>, String> {
      let q = match query {
         MemoryQuery::Text(t) => embed_text(t),
         MemoryQuery::Vector(v) => v,
      };
      let k = k.max(1);
      let fetch_k = if halflife_ms.is_some() {
         k.saturating_mul(4)
      } else {
         k
      };
      let now = now_ms();
      let mut out: Vec<Recalled> = self
         .vquery(
            &facts_key(session),
            QuerySource::Vector(&q),
            &QueryShape::Knn { k: fetch_k },
            DEFAULT_EF_SEARCH.max(fetch_k),
            filter,
            |name, attrs, _, similarity| {
               let field = |name: &str| attrs.and_then(|a| a.get(name));
               let score = match (halflife_ms, field("ts").and_then(Value::as_u64)) {
                  (Some(hl), Some(ts)) if hl > 0.0 => {
                     similarity * 0.5f64.powf(now.saturating_sub(ts) as f64 / hl)
                  }
                  _ => similarity,
               };
               (score >= min_score).then(|| Recalled {
                  id: name.to_string(),
                  score,
                  text: field("text")
                     .and_then(Value::as_str)
                     .unwrap_or_default()
                     .to_string(),
                  attrs: attrs.filter(|_| with_attrs).map(Value::to_string),
               })
            },
         )
         .map_err(String::from)?;
      if halflife_ms.is_some() {
         out.sort_by(|a, b| b.score.total_cmp(&a.score));
         out.truncate(k);
      }
      Ok(out)
   }

   /// Deletes both tiers of a session; returns how many keys existed.
   pub fn memory_clear(&self, session: &str) -> usize {
      [turns_key(session), facts_key(session)]
         .iter()
         .filter(|k| self.del(k))
         .count()
   }
}

/// Renders recalled memories and recent turns into one prompt-ready block.
pub fn render_context(memories: &[Recalled], turns: &[String]) -> String {
   let mut out = String::new();
   if !memories.is_empty() {
      out.push_str("### Relevant memories\n");
      for m in memories {
         out.push_str("- ");
         out.push_str(&m.text);
         out.push('\n');
      }
   }
   if !turns.is_empty() {
      if !out.is_empty() {
         out.push('\n');
      }
      out.push_str("### Recent conversation\n");
      for t in turns {
         let v: Value = serde_json::from_str(t).unwrap_or(Value::Null);
         let role = v.get("role").and_then(Value::as_str).unwrap_or("unknown");
         let content = v.get("content").and_then(Value::as_str).unwrap_or("");
         out.push_str(role);
         out.push_str(": ");
         out.push_str(content);
         out.push('\n');
      }
   }
   out
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn working_window_and_episodic_recall() {
      let store = Store::new();
      for i in 0..5 {
         store
            .memory_append("s1", "user", &format!("msg {i}"), 3)
            .unwrap();
      }
      let turns = store.memory_turns("s1", 10).unwrap();
      assert_eq!(turns.len(), 3);
      assert!(turns[0].contains("msg 2"));
      store
         .memory_remember(
            "s1",
            "f1",
            "The user prefers dark mode in the editor",
            None,
            None,
         )
         .unwrap();
      store
         .memory_remember(
            "s1",
            "f2",
            "Flight to Tokyo on March 3rd",
            None,
            Some(json!({"kind": "travel"})),
         )
         .unwrap();
      let hits = store
         .memory_recall(
            "s1",
            MemoryQuery::Text("what editor theme does the user prefer"),
            1,
            None,
            0.0,
         )
         .unwrap();
      assert_eq!(hits[0].id, "f1");
      let f = Filter::parse(".kind == 'travel'").unwrap();
      let hits = store
         .memory_recall("s1", MemoryQuery::Text("editor"), 5, Some(&f), 0.0)
         .unwrap();
      assert_eq!(hits.len(), 1);
      assert_eq!(hits[0].id, "f2");
      let ctx = render_context(&hits, &turns);
      assert!(ctx.contains("### Relevant memories") && ctx.contains("user: msg 4"));
      assert_eq!(store.memory_clear("s1"), 2);
   }
}
