//! OpenAI wire-format extraction, scope hashing, and zero-DOM SSE assembly.
//! Only the final user message embeds; context fields form the exact `scope` hash.

use serde_json::{Value, json};

#[inline]
fn fnv(bytes: &[u8], mut h: u64) -> u64 {
   for &b in bytes {
      h = (h ^ b as u64).wrapping_mul(0x100_0000_01b3);
   }
   h
}

pub fn hash_str(s: &str) -> u64 {
   hash_bytes(s.as_bytes())
}

pub fn hash_bytes(b: &[u8]) -> u64 {
   fnv(b, 0xcbf2_9ce4_8422_2325)
}

/// FNV-1a over trimmed, collapsed-ASCII-whitespace, ASCII-lowercased prompt bytes.
pub fn prompt_norm_hash(s: &str) -> u64 {
   let mut h = 0xcbf2_9ce4_8422_2325u64;
   let mut in_ws = false;
   let mut started = false;
   for &b in s.as_bytes() {
      if b.is_ascii_whitespace() {
         if started {
            in_ws = true;
         }
         continue;
      }
      if in_ws {
         h = (h ^ b' ' as u64).wrapping_mul(0x100_0000_01b3);
         in_ws = false;
      }
      started = true;
      h = (h ^ b.to_ascii_lowercase() as u64).wrapping_mul(0x100_0000_01b3);
   }
   h
}

/// Zero-alloc equality matching [`prompt_norm_hash`] normalization.
pub fn prompt_norm_eq(a: &str, b: &str) -> bool {
   fn next_norm(bytes: &[u8], pos: &mut usize, pending_space: &mut bool) -> Option<u8> {
      if *pending_space {
         *pending_space = false;
         return Some(b' ');
      }
      while *pos < bytes.len() && bytes[*pos].is_ascii_whitespace() {
         *pos += 1;
      }
      let &ch = bytes.get(*pos)?;
      *pos += 1;
      let mut i = *pos;
      let mut had_ws = false;
      while i < bytes.len() && bytes[i].is_ascii_whitespace() {
         had_ws = true;
         i += 1;
      }
      if had_ws && i < bytes.len() {
         *pending_space = true;
         *pos = i;
      }
      Some(ch.to_ascii_lowercase())
   }
   let (ab, bb) = (a.as_bytes(), b.as_bytes());
   let (mut pa, mut pb) = (0, 0);
   let (mut sa, mut sb) = (false, false);
   loop {
      match (
         next_norm(ab, &mut pa, &mut sa),
         next_norm(bb, &mut pb, &mut sb),
      ) {
         (Some(x), Some(y)) if x == y => continue,
         (None, None) => return true,
         _ => return false,
      }
   }
}

/// Why a request skips the cache.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Bypass {
   MultipleChoices,
   HighTemperature,
   NotUserTurn,
   NonTextContent,
   Requested,
}

impl Bypass {
   pub fn as_str(self) -> &'static str {
      match self {
         Self::MultipleChoices => "n>1",
         Self::HighTemperature => "temperature",
         Self::NotUserTurn => "last-message-not-user",
         Self::NonTextContent => "non-text-content",
         Self::Requested => "client-bypass",
      }
   }
}

#[derive(Debug, Clone)]
pub struct CacheKey {
   pub model: String,
   pub stream: bool,
   /// Text matched semantically.
   pub prompt: String,
   /// Exact-match context hash.
   pub scope: u64,
   /// `user` field, a tenant fallback.
   pub user: Option<String>,
   pub bypass: Option<Bypass>,
}

fn text_of(content: &Value) -> Option<String> {
   match content {
      Value::String(s) => Some(s.clone()),
      Value::Null => Some(String::new()),
      Value::Array(parts) => {
         let mut out = String::new();
         for p in parts {
            match p.get("type").and_then(Value::as_str) {
               Some("text") | Some("input_text") => {
                  if !out.is_empty() {
                     out.push('\n');
                  }
                  out.push_str(p.get("text").and_then(Value::as_str).unwrap_or(""));
               }
               _ => return None,
            }
         }
         Some(out)
      }
      _ => None,
   }
}

/// Request fields that must match exactly for a cached answer to apply.
const SCOPE_FIELDS: &[&str] = &[
   "tools",
   "tool_choice",
   "functions",
   "function_call",
   "response_format",
   "stop",
   "max_tokens",
   "max_completion_tokens",
   "temperature",
   "top_p",
   "presence_penalty",
   "frequency_penalty",
   "parallel_tool_calls",
   "service_tier",
   "stream_options",
   "verbosity",
   "seed",
   "logprobs",
   "top_logprobs",
   "logit_bias",
   "reasoning_effort",
   "system",
];

fn hash_framed(h: u64, bytes: &[u8]) -> u64 {
   let h = fnv(&(bytes.len() as u64).to_le_bytes(), h);
   fnv(bytes, h)
}

fn scope_hash(body: &Value, model: &str, prefix: &[Value]) -> u64 {
   let mut h = hash_framed(0xcbf2_9ce4_8422_2325, model.as_bytes());
   let mut scratch = Vec::with_capacity(256);
   for f in SCOPE_FIELDS {
      if let Some(v) = body.get(*f) {
         h = hash_framed(h, f.as_bytes());
         scratch.clear();
         let _ = serde_json::to_writer(&mut scratch, v);
         h = hash_framed(h, &scratch);
      }
   }
   h = fnv(&[0xff], h);
   for m in prefix {
      scratch.clear();
      let _ = serde_json::to_writer(&mut scratch, m);
      h = hash_framed(h, &scratch);
   }
   h
}

fn common(body: &Value, max_temperature: f64) -> (String, bool, Option<String>, Option<Bypass>) {
   let model = body
      .get("model")
      .and_then(Value::as_str)
      .unwrap_or("")
      .to_string();
   let stream = body.get("stream").and_then(Value::as_bool).unwrap_or(false);
   let user = body.get("user").and_then(Value::as_str).map(str::to_string);
   let mut bypass = None;
   if body.get("n").and_then(Value::as_u64).is_some_and(|n| n > 1) {
      bypass = Some(Bypass::MultipleChoices);
   }
   if body
      .get("temperature")
      .and_then(Value::as_f64)
      .is_some_and(|t| t > max_temperature)
   {
      bypass = Some(Bypass::HighTemperature);
   }
   (model, stream, user, bypass)
}

/// `/v1/chat/completions`.
pub fn chat_key(body: &Value, max_temperature: f64) -> Result<CacheKey, String> {
   let (model, stream, user, mut bypass) = common(body, max_temperature);
   let messages = body
      .get("messages")
      .and_then(Value::as_array)
      .ok_or("request has no messages array")?;
   let Some((last, prefix)) = messages.split_last() else {
      return Err("messages array is empty".into());
   };
   if last.get("role").and_then(Value::as_str) != Some("user") {
      bypass = bypass.or(Some(Bypass::NotUserTurn));
   }
   let prompt = match last.get("content").and_then(text_of) {
      Some(t) => t,
      None => {
         bypass = bypass.or(Some(Bypass::NonTextContent));
         String::new()
      }
   };
   if prefix
      .iter()
      .any(|m| m.get("content").is_some_and(|c| text_of(c).is_none()))
   {
      bypass = bypass.or(Some(Bypass::NonTextContent));
   }
   Ok(CacheKey {
      scope: scope_hash(body, &model, prefix),
      model,
      stream,
      prompt,
      user,
      bypass,
   })
}

/// Legacy `/v1/completions` (`prompt` string).
pub fn completion_key(body: &Value, max_temperature: f64) -> Result<CacheKey, String> {
   let (model, stream, user, mut bypass) = common(body, max_temperature);
   let prompt = match body.get("prompt") {
      Some(Value::String(s)) => s.clone(),
      Some(_) => {
         bypass = Some(Bypass::NonTextContent);
         String::new()
      }
      None => return Err("request has no prompt".into()),
   };
   Ok(CacheKey {
      scope: scope_hash(body, &model, &[]) ^ 0x5eed,
      model,
      stream,
      prompt,
      user,
      bypass,
   })
}

/// Replays a cached completion as an SSE stream without DOM cloning.
pub fn completion_to_sse(completion: &Value) -> Vec<u8> {
   let default_id = json!("chatcmpl-fyro");
   let default_zero = json!(0);
   let default_stop = json!("stop");
   let empty_str = json!("");
   let id = completion.get("id").unwrap_or(&default_id);
   let model = completion.get("model").unwrap_or(&Value::Null);
   let created = completion.get("created").unwrap_or(&default_zero);
   let mut out = Vec::with_capacity(512);
   let write_common_head = |out: &mut Vec<u8>| {
      out.extend_from_slice(br#"data: {"id":"#);
      let _ = serde_json::to_writer(&mut *out, id);
      out.extend_from_slice(br#","object":"chat.completion.chunk","created":"#);
      let _ = serde_json::to_writer(&mut *out, created);
      out.extend_from_slice(br#","model":"#);
      let _ = serde_json::to_writer(&mut *out, model);
      out.extend_from_slice(br#","choices":[{"index":"#);
   };
   let choices = completion.get("choices").and_then(Value::as_array);
   for (i, choice) in choices.into_iter().flatten().enumerate() {
      let idx_num = json!(i);
      let index = choice.get("index").unwrap_or(&idx_num);
      let content = choice
         .pointer("/message/content")
         .or_else(|| choice.get("text"))
         .unwrap_or(&empty_str);
      write_common_head(&mut out);
      let _ = serde_json::to_writer(&mut out, index);
      out.extend_from_slice(br#","delta":{"role":"assistant","content":"#);
      let _ = serde_json::to_writer(&mut out, content);
      out.extend_from_slice(b"},\"finish_reason\":null}]}\n\n");

      let finish = choice.get("finish_reason").unwrap_or(&default_stop);
      write_common_head(&mut out);
      let _ = serde_json::to_writer(&mut out, index);
      out.extend_from_slice(br#","delta":{},"finish_reason":"#);
      let _ = serde_json::to_writer(&mut out, finish);
      out.extend_from_slice(b"}]}\n\n");
   }
   out.extend_from_slice(b"data: [DONE]\n\n");
   out
}

const MAX_SSE_PENDING: usize = 8 << 20;

/// Rebuilds a non-streaming completion from relayed SSE so streamed
/// answers can be cached too. Tool-call streams are not reassembled.
#[derive(Default)]
pub struct SseCollector {
   pending: Vec<u8>,
   pos: usize,
   acc: SseAccum,
}

#[derive(Default)]
struct SseAccum {
   id: Option<Value>,
   model: Option<Value>,
   created: Option<Value>,
   usage: Option<Value>,
   contents: Vec<String>,
   finish: Vec<Option<Value>>,
   done: bool,
   uncacheable: bool,
}

impl SseCollector {
   pub fn feed(&mut self, bytes: &[u8]) {
      if self.acc.uncacheable {
         return;
      }
      self.pending.extend_from_slice(bytes);
      if self.pending.len().saturating_sub(self.pos) > MAX_SSE_PENDING {
         self.pending.clear();
         self.pos = 0;
         self.acc.uncacheable = true;
         return;
      }
      while let Some(rel) = self.pending[self.pos..].iter().position(|&b| b == b'\n') {
         let end = self.pos + rel + 1;
         let start = self.pos;
         self.pos = end;
         if let Ok(line) = std::str::from_utf8(&self.pending[start..end]) {
            self.acc.parse_line(line);
         } else {
            self.acc.uncacheable = true;
            break;
         }
      }
      if self.pos >= self.pending.len() {
         self.pending.clear();
         self.pos = 0;
      } else if self.pos > 4096 && self.pos * 2 >= self.pending.len() {
         self.pending.drain(..self.pos);
         self.pos = 0;
      }
   }

   /// The equivalent `chat.completion`, when the stream finished cleanly.
   pub fn into_completion(self) -> Option<Value> {
      let acc = self.acc;
      if !acc.done || acc.uncacheable || acc.contents.is_empty() {
         return None;
      }
      let choices: Vec<Value> = acc
         .contents
         .into_iter()
         .zip(acc.finish)
         .enumerate()
         .map(|(i, (content, finish))| {
            json!({
               "index": i,
               "message": {"role": "assistant", "content": content},
               "finish_reason": finish.unwrap_or(json!("stop")),
            })
         })
         .collect();
      let mut out = json!({
         "id": acc.id.unwrap_or(json!("chatcmpl-fyro")),
         "object": "chat.completion",
         "created": acc.created.unwrap_or(json!(0)),
         "model": acc.model.unwrap_or(Value::Null),
         "choices": choices,
      });
      if let Some(u) = acc.usage {
         out["usage"] = u;
      }
      Some(out)
   }
}

struct JsonCursor<'a> {
   raw: &'a str,
   b: &'a [u8],
   pos: usize,
}

impl<'a> JsonCursor<'a> {
   fn new(raw: &'a str) -> Self {
      Self {
         raw,
         b: raw.as_bytes(),
         pos: 0,
      }
   }

   #[inline]
   fn skip_ws(&mut self) {
      while self.pos < self.b.len() && self.b[self.pos].is_ascii_whitespace() {
         self.pos += 1;
      }
   }

   #[inline]
   fn eat(&mut self, ch: u8) -> bool {
      self.skip_ws();
      if self.b.get(self.pos) == Some(&ch) {
         self.pos += 1;
         true
      } else {
         false
      }
   }

   /// Returns raw slice of string bytes (`unquoted`), plus whether `\` escapes exist.
   fn scan_str_span(&mut self) -> Result<(&'a str, bool), ()> {
      self.skip_ws();
      if self.b.get(self.pos) != Some(&b'"') {
         return Err(());
      }
      self.pos += 1;
      let start = self.pos;
      let mut escaped = false;
      while self.pos < self.b.len() {
         match self.b[self.pos] {
            b'"' => {
               let end = self.pos;
               self.pos += 1;
               return Ok((&self.raw[start..end], escaped));
            }
            b'\\' => {
               escaped = true;
               self.pos += 2;
               if self.pos > self.b.len() {
                  return Err(());
               }
            }
            c if c < 0x20 => return Err(()),
            _ => self.pos += 1,
         }
      }
      Err(())
   }

   fn scan_val_span(&mut self) -> Result<&'a str, ()> {
      self.skip_ws();
      let start = self.pos;
      let mut depth = 0usize;
      loop {
         let &c = self.b.get(self.pos).ok_or(())?;
         match c {
            b'"' => {
               self.scan_str_span()?;
               if depth == 0 {
                  return Ok(&self.raw[start..self.pos]);
               }
            }
            b'{' | b'[' => {
               depth += 1;
               self.pos += 1;
            }
            b'}' | b']' => {
               if depth == 0 {
                  return Err(());
               }
               depth -= 1;
               self.pos += 1;
               if depth == 0 {
                  return Ok(&self.raw[start..self.pos]);
               }
            }
            _ if depth > 0 => self.pos += 1,
            _ => {
               while self.pos < self.b.len()
                  && !self.b[self.pos].is_ascii_whitespace()
                  && !matches!(self.b[self.pos], b',' | b'}' | b']')
               {
                  self.pos += 1;
               }
               if self.pos == start {
                  return Err(());
               }
               return Ok(&self.raw[start..self.pos]);
            }
         }
      }
   }

   fn scan_key(&mut self) -> Result<Option<&'a str>, ()> {
      let (inner, escaped) = self.scan_str_span()?;
      if !self.eat(b':') {
         return Err(());
      }
      if !escaped {
         return Ok(Some(inner));
      }
      Ok(None)
   }
}

fn append_json_str(
   dst: &mut String,
   inner: &str,
   escaped: bool,
   full_quoted: &str,
) -> Result<(), ()> {
   if !escaped {
      dst.push_str(inner);
      Ok(())
   } else {
      let s: String = serde_json::from_str(full_quoted).map_err(|_| ())?;
      dst.push_str(&s);
      Ok(())
   }
}

impl SseAccum {
   fn parse_line(&mut self, line: &str) {
      let Some(data) = line.trim_end().strip_prefix("data:") else {
         return;
      };
      let data = data.trim();
      if data == "[DONE]" {
         self.done = true;
         return;
      }
      if !self.parse_fast(data) {
         self.uncacheable = true;
      }
   }

   fn parse_fast(&mut self, data: &str) -> bool {
      let mut cur = JsonCursor::new(data);
      if !cur.eat(b'{') {
         return false;
      }
      if cur.eat(b'}') {
         cur.skip_ws();
         return cur.pos == cur.b.len();
      }
      loop {
         let Ok(key_opt) = cur.scan_key() else {
            return false;
         };
         let Some(key) = key_opt else {
            // Fallback to Value parser if top-level object keys contain escapes.
            let Ok(v) = serde_json::from_str::<Value>(data) else {
               return false;
            };
            self.apply_value(&v);
            return true;
         };
         match key {
            "id" if self.id.is_none() => {
               let Ok(span) = cur.scan_val_span() else {
                  return false;
               };
               let Ok(val) = serde_json::from_str::<Value>(span) else {
                  return false;
               };
               self.id = Some(val);
            }
            "model" if self.model.is_none() => {
               let Ok(span) = cur.scan_val_span() else {
                  return false;
               };
               let Ok(val) = serde_json::from_str::<Value>(span) else {
                  return false;
               };
               self.model = Some(val);
            }
            "created" if self.created.is_none() => {
               let Ok(span) = cur.scan_val_span() else {
                  return false;
               };
               let Ok(val) = serde_json::from_str::<Value>(span) else {
                  return false;
               };
               self.created = Some(val);
            }
            "usage" => {
               let Ok(span) = cur.scan_val_span() else {
                  return false;
               };
               if span != "null" {
                  let Ok(val) = serde_json::from_str::<Value>(span) else {
                     return false;
                  };
                  if !val.is_null() {
                     self.usage = Some(val);
                  }
               }
            }
            "choices" => {
               if !self.parse_choices(&mut cur) {
                  return false;
               }
            }
            _ => {
               if cur.scan_val_span().is_err() {
                  return false;
               }
            }
         }
         if cur.eat(b',') {
            continue;
         }
         if cur.eat(b'}') {
            cur.skip_ws();
            return cur.pos == cur.b.len();
         }
         return false;
      }
   }

   fn parse_choices(&mut self, cur: &mut JsonCursor<'_>) -> bool {
      if cur.eat(b'n') {
         return cur.raw[cur.pos - 1..].starts_with("null") && {
            cur.pos += 3;
            true
         };
      }
      if !cur.eat(b'[') {
         return false;
      }
      if cur.eat(b']') {
         return true;
      }
      loop {
         if !cur.eat(b'{') {
            return false;
         }
         let mut idx = 0usize;
         let mut delta_text: Option<(usize, usize, bool)> = None;
         let mut legacy_text: Option<(usize, usize, bool)> = None;
         let mut finish_span: Option<(usize, usize)> = None;
         let mut has_tools = false;
         if !cur.eat(b'}') {
            loop {
               let Ok(Some(k)) = cur.scan_key() else {
                  return false;
               };
               match k {
                  "index" => {
                     let Ok(s) = cur.scan_val_span() else {
                        return false;
                     };
                     idx = s.parse::<usize>().unwrap_or(0);
                  }
                  "delta" => {
                     cur.skip_ws();
                     if cur.b.get(cur.pos) == Some(&b'{') {
                        cur.pos += 1;
                        if !cur.eat(b'}') {
                           loop {
                              let Ok(Some(dk)) = cur.scan_key() else {
                                 return false;
                              };
                              match dk {
                                 "tool_calls" => {
                                    let Ok(s) = cur.scan_val_span() else {
                                       return false;
                                    };
                                    if s != "null" {
                                       has_tools = true;
                                    }
                                 }
                                 "content" => {
                                    cur.skip_ws();
                                    let qstart = cur.pos;
                                    if cur.b.get(cur.pos) == Some(&b'"') {
                                       let Ok((_, esc)) = cur.scan_str_span() else {
                                          return false;
                                       };
                                       delta_text = Some((qstart, cur.pos, esc));
                                    } else if cur.scan_val_span().is_err() {
                                       return false;
                                    }
                                 }
                                 _ => {
                                    if cur.scan_val_span().is_err() {
                                       return false;
                                    }
                                 }
                              }
                              if cur.eat(b',') {
                                 continue;
                              }
                              if cur.eat(b'}') {
                                 break;
                              }
                              return false;
                           }
                        }
                     } else if cur.scan_val_span().is_err() {
                        return false;
                     }
                  }
                  "text" => {
                     cur.skip_ws();
                     let qstart = cur.pos;
                     if cur.b.get(cur.pos) == Some(&b'"') {
                        let Ok((_, esc)) = cur.scan_str_span() else {
                           return false;
                        };
                        legacy_text = Some((qstart, cur.pos, esc));
                     } else if cur.scan_val_span().is_err() {
                        return false;
                     }
                  }
                  "finish_reason" => {
                     cur.skip_ws();
                     let fstart = cur.pos;
                     let Ok(s) = cur.scan_val_span() else {
                        return false;
                     };
                     if s != "null" {
                        finish_span = Some((fstart, cur.pos));
                     }
                  }
                  _ => {
                     if cur.scan_val_span().is_err() {
                        return false;
                     }
                  }
               }
               if cur.eat(b',') {
                  continue;
               }
               if cur.eat(b'}') {
                  break;
               }
               return false;
            }
         }
         if idx > 16 {
            self.uncacheable = true;
         } else {
            if self.contents.len() <= idx {
               self.contents.resize(idx + 1, String::new());
               self.finish.resize(idx + 1, None);
            }
            if has_tools {
               self.uncacheable = true;
            }
            if let Some((qs, qe, esc)) = delta_text.or(legacy_text) {
               let quoted = &cur.raw[qs..qe];
               if append_json_str(
                  &mut self.contents[idx],
                  &cur.raw[qs + 1..qe - 1],
                  esc,
                  quoted,
               )
               .is_err()
               {
                  return false;
               }
            }
            if let Some((fs, fe)) = finish_span {
               let Ok(val) = serde_json::from_str::<Value>(&cur.raw[fs..fe]) else {
                  return false;
               };
               self.finish[idx] = Some(val);
            }
         }
         if cur.eat(b',') {
            continue;
         }
         if cur.eat(b']') {
            return true;
         }
         return false;
      }
   }

   fn apply_value(&mut self, v: &Value) {
      self.id = self.id.take().or_else(|| v.get("id").cloned());
      self.model = self.model.take().or_else(|| v.get("model").cloned());
      self.created = self.created.take().or_else(|| v.get("created").cloned());
      if let Some(u) = v.get("usage").filter(|u| !u.is_null()) {
         self.usage = Some(u.clone());
      }
      for choice in v
         .get("choices")
         .and_then(Value::as_array)
         .into_iter()
         .flatten()
      {
         let i = choice.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
         if i > 16 {
            self.uncacheable = true;
            continue;
         }
         if self.contents.len() <= i {
            self.contents.resize(i + 1, String::new());
            self.finish.resize(i + 1, None);
         }
         let delta = choice.get("delta");
         if delta
            .and_then(|d| d.get("tool_calls"))
            .is_some_and(|t| !t.is_null())
         {
            self.uncacheable = true;
         }
         if let Some(text) = delta
            .and_then(|d| d.get("content"))
            .and_then(Value::as_str)
            .or_else(|| choice.get("text").and_then(Value::as_str))
         {
            self.contents[i].push_str(text);
         }
         if let Some(f) = choice.get("finish_reason").filter(|f| !f.is_null()) {
            self.finish[i] = Some(f.clone());
         }
      }
   }
}

/// Fast-path check on raw completion JSON bytes before DOM parsing; skips `Value` tree when clean.
pub fn is_cacheable_completion_bytes(raw: &[u8]) -> bool {
   if !raw.windows(10).any(|w| w == b"tool_calls")
      && !raw.windows(13).any(|w| w == b"function_call")
      && let Ok(s) = std::str::from_utf8(raw)
   {
      let mut cur = JsonCursor::new(s);
      if cur.eat(b'{') {
         let mut has_choices = false;
         while let Ok(Some(key)) = cur.scan_key() {
            if key == "choices" {
               cur.skip_ws();
               has_choices = cur.b.get(cur.pos) == Some(&b'[')
                  && !cur.raw[cur.pos + 1..].trim_start().starts_with(']');
            }
            if cur.scan_val_span().is_err() {
               break;
            }
            if cur.eat(b',') {
               continue;
            }
            if cur.eat(b'}') {
               cur.skip_ws();
               if has_choices && cur.pos == cur.b.len() {
                  return true;
               }
               break;
            }
            break;
         }
      }
   }
   serde_json::from_slice::<Value>(raw).is_ok_and(|v| is_cacheable_completion(&v))
}

/// Cacheable completion: non-empty choices with no tool or function calls.
pub fn is_cacheable_completion(v: &Value) -> bool {
   let Some(choices) = v.get("choices").and_then(Value::as_array) else {
      return false;
   };
   !choices.is_empty()
      && choices.iter().all(|c| {
         c.pointer("/message/tool_calls").is_none_or(Value::is_null)
            && c
               .pointer("/message/function_call")
               .is_none_or(Value::is_null)
      })
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn scope_separates_contexts_and_prompt_is_last_user_turn() {
      let a = json!({"model": "m", "messages": [
         {"role": "system", "content": "be brief"},
         {"role": "user", "content": "How do I reset my password?"}]});
      let b = json!({"model": "m", "messages": [
         {"role": "system", "content": "be verbose"},
         {"role": "user", "content": "How do I reset my password?"}]});
      let ka = chat_key(&a, 1.0).unwrap();
      let kb = chat_key(&b, 1.0).unwrap();
      assert_eq!(ka.prompt, "How do I reset my password?");
      assert_ne!(ka.scope, kb.scope);
      assert!(ka.bypass.is_none());
      let hot =
         json!({"model": "m", "temperature": 1.5, "messages": [{"role": "user", "content": "x"}]});
      assert_eq!(
         chat_key(&hot, 1.0).unwrap().bypass,
         Some(Bypass::HighTemperature)
      );
      let image =
         json!({"model": "m", "messages": [{"role": "user", "content": [{"type": "image_url"}]}]});
      assert_eq!(
         chat_key(&image, 1.0).unwrap().bypass,
         Some(Bypass::NonTextContent)
      );
   }

   #[test]
   fn sse_round_trip_rebuilds_the_completion() {
      let completion = json!({"id": "c1", "model": "m", "created": 7, "choices": [
         {"index": 0, "message": {"role": "assistant", "content": "Hello"}, "finish_reason": "stop"}]});
      let sse = completion_to_sse(&completion);
      let mut c = SseCollector::default();
      for piece in sse.chunks(7) {
         c.feed(piece);
      }
      let back = c.into_completion().unwrap();
      assert_eq!(back["choices"][0]["message"]["content"], "Hello");
      assert_eq!(back["id"], "c1");
      assert!(is_cacheable_completion(&back));
      let tool = json!({"choices": [{"message": {"tool_calls": [{"id": "t"}]}}]});
      assert!(!is_cacheable_completion(&tool));
   }
}
