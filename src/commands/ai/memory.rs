//! Agent memory handlers (`AI.MEMORY.{APPEND,TURNS,REMEMBER,FORGET,RECALL,CONTEXT,CLEAR}`).
//! Accepts `VECTOR` in comma-separated or JSON array form (`"0.1,0.2"`, `[0.1, 0.2]`).

use super::{Opts, tri};
use crate::ai::memory::{DEFAULT_WINDOW, MemoryQuery, Recalled, render_context};
use crate::commands::args;
use crate::storage::store::Store;
use crate::storage::vset::Filter;
use crate::utils::resp;
use serde_json::Value;

const DEFAULT_K: u64 = 5;
const DEFAULT_TURNS: u64 = 10;

pub fn append(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, session, role, content, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.memory.append");
   };
   let o = tri!(out, Opts::parse(rest, &["WINDOW"], &[]));
   let window = tri!(out, o.uint("WINDOW")).unwrap_or(DEFAULT_WINDOW as u64) as usize;
   if window == 0 {
      return resp::write_err(out, "WINDOW must be >= 1");
   }
   let n = tri!(out, store.memory_append(session, role, content, window));
   resp::write_integer(out, n as i64);
}

pub fn turns(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, session, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.memory.turns");
   };
   let o = tri!(out, Opts::parse(rest, &["COUNT"], &[]));
   let count = tri!(out, o.uint("COUNT")).unwrap_or(DEFAULT_TURNS) as usize;
   resp::write_array(out, &tri!(out, store.memory_turns(session, count)));
}

fn parse_vector(raw: &str) -> Result<Vec<f32>, String> {
   args::float_list(raw).map_err(String::from)
}

pub fn remember(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, session, id, text, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.memory.remember");
   };
   let o = tri!(out, Opts::parse(rest, &["VECTOR", "TAGS"], &[]));
   let vector = match o.get("VECTOR") {
      Some(v) => Some(tri!(out, parse_vector(v))),
      None => None,
   };
   let tags = match o.get("TAGS") {
      Some(t) => Some(tri!(
         out,
         serde_json::from_str::<Value>(t).map_err(|e| format!("ERR TAGS is not JSON: {e}"))
      )),
      None => None,
   };
   let added = tri!(out, store.memory_remember(session, id, text, vector, tags));
   resp::write_integer(out, added as i64);
}

pub fn forget(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, session, ids @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.memory.forget");
   };
   if ids.is_empty() {
      return resp::write_wrong_args(out, "ai.memory.forget");
   }
   resp::write_integer(out, tri!(out, store.memory_forget(session, ids)) as i64);
}

/// The shared query part of RECALL and CONTEXT.
struct RecallSpec<'a> {
   query: MemoryQuery<'a>,
   k: usize,
   filter: Option<Filter>,
   min_score: f64,
   halflife_ms: Option<f64>,
}

fn parse_recall<'a>(o: &Opts<'a>) -> Result<RecallSpec<'a>, String> {
   let query = match (o.get("TEXT"), o.get("VECTOR")) {
      (Some(t), None) => MemoryQuery::Text(t),
      (None, Some(v)) => MemoryQuery::Vector(parse_vector(v)?),
      _ => return Err("ERR exactly one of TEXT or VECTOR is required".into()),
   };
   let filter = match o.get("FILTER") {
      Some(f) => {
         Some(Filter::parse(f).map_err(|e| format!("ERR syntax error in FILTER expression: {e}"))?)
      }
      None => None,
   };
   let halflife_ms = match o.float("HALFLIFE")? {
      Some(hl) if hl <= 0.0 => return Err("ERR HALFLIFE must be positive milliseconds".into()),
      other => other,
   };
   Ok(RecallSpec {
      query,
      k: o.uint("K")?.unwrap_or(DEFAULT_K) as usize,
      filter,
      min_score: o.float("MINSCORE")?.unwrap_or(0.0),
      halflife_ms,
   })
}

fn recall_with(
   store: &Store,
   session: &str,
   spec: RecallSpec<'_>,
   with_attrs: bool,
) -> Result<Vec<Recalled>, String> {
   let filter = spec.filter.as_ref();
   store.memory_recall_scored(
      session,
      spec.query,
      spec.k,
      filter,
      spec.min_score,
      spec.halflife_ms,
      with_attrs,
   )
}

pub fn recall(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, session, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.memory.recall");
   };
   let o = tri!(
      out,
      Opts::parse(
         rest,
         &["TEXT", "VECTOR", "K", "FILTER", "MINSCORE", "HALFLIFE"],
         &["WITHATTRIBS"]
      )
   );
   let spec = tri!(out, parse_recall(&o));
   let with_attrs = o.flag("WITHATTRIBS");
   let hits = tri!(out, recall_with(store, session, spec, with_attrs));
   resp::write_array_header(out, hits.len());
   for h in &hits {
      resp::write_array_header(out, if with_attrs { 4 } else { 3 });
      resp::write_bulk(out, &h.id);
      resp::write_float(out, h.score);
      resp::write_bulk(out, &h.text);
      if with_attrs {
         resp::write_opt_bulk_ref(out, h.attrs.as_deref());
      }
   }
}

pub fn context(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, session, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.memory.context");
   };
   let o = tri!(
      out,
      Opts::parse(
         rest,
         &[
            "TEXT", "VECTOR", "K", "TURNS", "FILTER", "MINSCORE", "HALFLIFE", "FORMAT"
         ],
         &[]
      )
   );
   let turns_n = tri!(out, o.uint("TURNS")).unwrap_or(DEFAULT_TURNS) as usize;
   let text_format = match o.get("FORMAT") {
      None => false,
      Some(s) if s.eq_ignore_ascii_case("JSON") => false,
      Some(s) if s.eq_ignore_ascii_case("TEXT") => true,
      Some(_) => return resp::write_err(out, "FORMAT must be JSON or TEXT"),
   };
   let spec = tri!(out, parse_recall(&o));
   let memories = tri!(out, recall_with(store, session, spec, false));
   let turns = tri!(out, store.memory_turns(session, turns_n));
   if text_format {
      return resp::write_bulk(out, &render_context(&memories, &turns));
   }
   let mut buf = Vec::with_capacity(64 + memories.len() * 80 + turns.len() * 96);
   buf.extend_from_slice(br#"{"memories":["#);
   for (i, m) in memories.iter().enumerate() {
      if i > 0 {
         buf.push(b',');
      }
      buf.extend_from_slice(br#"{"id":"#);
      let _ = serde_json::to_writer(&mut buf, &m.id);
      buf.extend_from_slice(br#","score":"#);
      let _ = serde_json::to_writer(&mut buf, &m.score);
      buf.extend_from_slice(br#","text":"#);
      let _ = serde_json::to_writer(&mut buf, &m.text);
      buf.push(b'}');
   }
   buf.extend_from_slice(br#"],"turns":["#);
   for (i, t) in turns.iter().enumerate() {
      if i > 0 {
         buf.push(b',');
      }
      let trimmed = t.trim();
      if trimmed.starts_with('{') && trimmed.ends_with('}') {
         buf.extend_from_slice(trimmed.as_bytes());
      } else {
         buf.extend_from_slice(b"null");
      }
   }
   buf.extend_from_slice(b"]}");
   resp::write_bulk_bytes(out, &buf);
}

pub fn clear(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, session] = parts else {
      return resp::write_wrong_args(out, "ai.memory.clear");
   };
   resp::write_integer(out, store.memory_clear(session) as i64);
}

#[cfg(test)]
mod tests {
   use super::*;

   fn run(f: fn(&[&str], &Store, &mut Vec<u8>), parts: &[&str], store: &Store) -> String {
      let mut out = Vec::new();
      f(parts, store, &mut out);
      String::from_utf8(out).unwrap()
   }

   #[test]
   fn assembles_context_from_both_tiers() {
      let store = Store::new();
      assert_eq!(
         run(
            append,
            &["AI.MEMORY.APPEND", "s", "user", "hi there"],
            &store
         ),
         ":1\r\n"
      );
      assert_eq!(
         run(
            remember,
            &[
               "AI.MEMORY.REMEMBER",
               "s",
               "f1",
               "User's name is Ada",
               "TAGS",
               r#"{"kind":"profile"}"#
            ],
            &store
         ),
         ":1\r\n"
      );
      let r = run(
         recall,
         &[
            "AI.MEMORY.RECALL",
            "s",
            "TEXT",
            "what is the user's name",
            "K",
            "1",
         ],
         &store,
      );
      assert!(r.starts_with("*1\r\n*3\r\n$2\r\nf1\r\n"));
      let c = run(
         context,
         &["AI.MEMORY.CONTEXT", "s", "TEXT", "name", "FORMAT", "TEXT"],
         &store,
      );
      assert!(c.contains("Ada") && c.contains("user: hi there"));
      assert!(run(recall, &["AI.MEMORY.RECALL", "s", "K", "1"], &store).starts_with("-ERR"));
      assert_eq!(run(clear, &["AI.MEMORY.CLEAR", "s"], &store), ":2\r\n");
   }
}
