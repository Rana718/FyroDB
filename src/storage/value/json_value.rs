use super::small_str::SmallStr;

#[derive(Clone, Debug)]
pub enum JsonValue {
   Null,
   Bool(bool),
   Number(f64),
   String(SmallStr),
   Array(Vec<JsonValue>),
   Object(Vec<(SmallStr, JsonValue)>),
}

pub(crate) fn write_json_string(out: &mut String, value: &str) {
   const HEX: &[u8; 16] = b"0123456789abcdef";
   out.push('"');
   let bytes = value.as_bytes();
   let mut start = 0;
   for (idx, &byte) in bytes.iter().enumerate() {
      if byte >= 0x20 && byte != b'"' && byte != b'\\' {
         continue;
      }
      out.push_str(&value[start..idx]);
      start = idx + 1;
      out.push('\\');
      match byte {
         b'"' | b'\\' => out.push(byte as char),
         b'\n' => out.push('n'),
         b'\r' => out.push('r'),
         b'\t' => out.push('t'),
         0x08 => out.push('b'),
         0x0c => out.push('f'),
         _ => {
            out.push_str("u00");
            out.push(HEX[(byte >> 4) as usize] as char);
            out.push(HEX[(byte & 15) as usize] as char);
         }
      }
   }
   out.push_str(&value[start..]);
   out.push('"');
}

/// Decodes the escapes of a string body; `None` on a malformed escape.
pub(crate) fn unescape(raw: &str) -> Option<String> {
   let hex4 = |at: usize| -> Option<u32> {
      let digits = raw.get(at..at + 4)?;
      // `from_str_radix` would also accept a leading sign.
      if !digits.bytes().all(|b| b.is_ascii_hexdigit()) {
         return None;
      }
      u32::from_str_radix(digits, 16).ok()
   };
   let mut out = String::with_capacity(raw.len());
   let mut i = 0;
   while let Some(skip) = memchr::memchr(b'\\', &raw.as_bytes()[i..]) {
      out.push_str(&raw[i..i + skip]);
      i += skip + 1;
      let code = *raw.as_bytes().get(i)?;
      i += 1;
      match code {
         b'"' | b'\\' | b'/' => out.push(code as char),
         b'n' => out.push('\n'),
         b'r' => out.push('\r'),
         b't' => out.push('\t'),
         b'b' => out.push('\x08'),
         b'f' => out.push('\x0c'),
         b'u' => {
            let hi = hex4(i)?;
            i += 4;
            let low = (0xD800..0xDC00)
               .contains(&hi)
               .then(|| {
                  raw.get(i..i + 2)
                     .filter(|s| *s == "\\u")
                     .and_then(|_| hex4(i + 2))
               })
               .flatten()
               .filter(|lo| (0xDC00..0xE000).contains(lo));
            let cp = match low {
               Some(lo) => {
                  i += 6;
                  0x10000 + ((hi - 0xD800) << 10) + (lo - 0xDC00)
               }
               None => hi,
            };
            out.push(char::from_u32(cp).unwrap_or('\u{FFFD}'));
         }
         _ => return None,
      }
   }
   out.push_str(&raw[i..]);
   Some(out)
}

impl JsonValue {
   pub fn type_name(&self) -> &'static str {
      match self {
         Self::Null => "null",
         Self::Bool(_) => "boolean",
         Self::Number(_) => "number",
         Self::String(_) => "string",
         Self::Array(_) => "array",
         Self::Object(_) => "object",
      }
   }

   pub fn estimated_size(&self) -> usize {
      match self {
         Self::Null => 4,
         Self::Bool(b) => {
            if *b {
               4
            } else {
               5
            }
         }
         Self::Number(_) => 16,
         Self::String(s) => s.len() + 2,
         Self::Array(arr) => 2 + arr.iter().map(Self::estimated_size).sum::<usize>() + arr.len(),
         Self::Object(obj) => {
            2 + obj
               .iter()
               .map(|(k, v)| k.len() + 3 + v.estimated_size())
               .sum::<usize>()
               + obj.len()
         }
      }
   }

   pub fn to_resp_string(&self) -> String {
      let mut out = String::with_capacity(self.estimated_size().max(64));
      self.write_json(&mut out);
      out
   }

   fn write_json(&self, out: &mut String) {
      match self {
         Self::Null => out.push_str("null"),
         Self::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
         Self::Number(n) => {
            if *n == (*n as i64) as f64 {
               let mut buf = [0u8; 20];
               out.push_str(crate::utils::int_format::write_i64_to(&mut buf, *n as i64));
            } else {
               out.push_str(ryu::Buffer::new().format(*n));
            }
         }
         Self::String(s) => write_json_string(out, s),
         Self::Array(arr) => {
            out.push('[');
            for (i, value) in arr.iter().enumerate() {
               if i != 0 {
                  out.push(',');
               }
               value.write_json(out);
            }
            out.push(']');
         }
         Self::Object(obj) => {
            out.push('{');
            for (i, (key, value)) in obj.iter().enumerate() {
               if i != 0 {
                  out.push(',');
               }
               write_json_string(out, key);
               out.push(':');
               value.write_json(out);
            }
            out.push('}');
         }
      }
   }

   pub fn get_path(&self, path: &str) -> Option<&JsonValue> {
      if path == "." || path == "$" || path.is_empty() {
         return Some(self);
      }
      let normalized = path.strip_prefix("$.").or_else(|| path.strip_prefix('.'))?;
      let mut current = self;
      for part in normalized.split('.') {
         if let Some(idx_str) = part.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            if let Ok(idx) = idx_str.parse::<usize>() {
               match current {
                  Self::Array(arr) => current = arr.get(idx)?,
                  _ => return None,
               }
            } else {
               return None;
            }
         } else {
            match current {
               Self::Object(obj) => {
                  current = obj.iter().find(|(k, _)| k == part).map(|(_, v)| v)?;
               }
               _ => return None,
            }
         }
      }
      Some(current)
   }

   pub fn get_path_mut(&mut self, path: &str) -> Option<&mut JsonValue> {
      if path == "." || path == "$" || path.is_empty() {
         return Some(self);
      }
      let normalized = path.strip_prefix("$.").or_else(|| path.strip_prefix('.'))?;
      let mut current = self;
      for part in normalized.split('.') {
         if let Some(idx_str) = part.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            if let Ok(idx) = idx_str.parse::<usize>() {
               match current {
                  Self::Array(arr) => current = arr.get_mut(idx)?,
                  _ => return None,
               }
            } else {
               return None;
            }
         } else {
            match current {
               Self::Object(obj) => {
                  current = obj.iter_mut().find(|(k, _)| k == part).map(|(_, v)| v)?;
               }
               _ => return None,
            }
         }
      }
      Some(current)
   }

   pub fn set_path(&mut self, path: &str, value: JsonValue) -> bool {
      if path == "." || path == "$" || path.is_empty() {
         *self = value;
         return true;
      }
      let normalized = match path.strip_prefix("$.").or_else(|| path.strip_prefix('.')) {
         Some(n) => n,
         None => return false,
      };
      let parts: Vec<&str> = normalized.split('.').collect();
      if parts.is_empty() {
         return false;
      }
      let (parent_parts, last) = parts.split_at(parts.len() - 1);
      let last = last[0];

      let mut current = self;
      for part in parent_parts {
         if let Some(idx_str) = part.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
            if let Ok(idx) = idx_str.parse::<usize>() {
               match current {
                  Self::Array(arr) => match arr.get_mut(idx) {
                     Some(v) => current = v,
                     None => return false,
                  },
                  _ => return false,
               }
            } else {
               return false;
            }
         } else {
            match current {
               Self::Object(obj) => match obj.iter_mut().find(|(k, _)| k == part).map(|(_, v)| v) {
                  Some(v) => current = v,
                  None => return false,
               },
               _ => return false,
            }
         }
      }

      if let Some(idx_str) = last.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
         if let Ok(idx) = idx_str.parse::<usize>() {
            match current {
               Self::Array(arr) if idx < arr.len() => {
                  arr[idx] = value;
                  true
               }
               _ => false,
            }
         } else {
            false
         }
      } else {
         match current {
            Self::Object(obj) => {
               if let Some((_, v)) = obj.iter_mut().find(|(k, _)| k == last) {
                  *v = value;
               } else {
                  obj.push((SmallStr::new(last), value));
               }
               true
            }
            _ => false,
         }
      }
   }

   pub fn insert_member(&mut self, name: &str, value: JsonValue) {
      if let Self::Object(obj) = self {
         match obj.iter_mut().find(|(k, _)| k == name) {
            Some((_, v)) => *v = value,
            None => obj.push((SmallStr::new(name), value)),
         }
      }
   }

   pub fn del_path(&mut self, path: &str) -> bool {
      if path == "." || path == "$" || path.is_empty() {
         return false;
      }
      let normalized = match path.strip_prefix("$.").or_else(|| path.strip_prefix('.')) {
         Some(n) => n,
         None => return false,
      };
      let parts: Vec<&str> = normalized.split('.').collect();
      if parts.is_empty() {
         return false;
      }
      let (parent_parts, last) = parts.split_at(parts.len() - 1);
      let last = last[0];

      let mut current = self;
      for part in parent_parts {
         match current {
            Self::Object(obj) => match obj.iter_mut().find(|(k, _)| k == part).map(|(_, v)| v) {
               Some(v) => current = v,
               None => return false,
            },
            _ => return false,
         }
      }

      match current {
         Self::Object(obj) => {
            let before = obj.len();
            obj.retain(|(k, _)| k != last);
            obj.len() < before
         }
         Self::Array(arr) => {
            if let Ok(idx) = last.parse::<usize>() {
               if idx < arr.len() {
                  arr.remove(idx);
                  true
               } else {
                  false
               }
            } else {
               false
            }
         }
         _ => false,
      }
   }

   pub fn parse(input: &str) -> Option<JsonValue> {
      let input = input.trim();
      if input.is_empty() {
         return None;
      }
      let (val, rest) = parse_json_value(input.as_bytes(), 0)?;
      if rest.iter().all(|b| b.is_ascii_whitespace()) {
         Some(val)
      } else {
         None
      }
   }
}

fn parse_json_value(input: &[u8], depth: usize) -> Option<(JsonValue, &[u8])> {
   let input = skip_ws(input);
   if input.is_empty() || depth > super::json_scan::MAX_DEPTH {
      return None;
   }
   match input[0] {
      b'"' => parse_json_string(input),
      b'{' => parse_json_object(input, depth + 1),
      b'[' => parse_json_array(input, depth + 1),
      b't' if input.starts_with(b"true") => Some((JsonValue::Bool(true), &input[4..])),
      b'f' if input.starts_with(b"false") => Some((JsonValue::Bool(false), &input[5..])),
      b'n' if input.starts_with(b"null") => Some((JsonValue::Null, &input[4..])),
      _ => parse_json_number(input),
   }
}

fn skip_ws(input: &[u8]) -> &[u8] {
   let mut i = 0;
   while i < input.len() && input[i].is_ascii_whitespace() {
      i += 1;
   }
   &input[i..]
}

fn parse_json_string(input: &[u8]) -> Option<(JsonValue, &[u8])> {
   if input.first() != Some(&b'"') {
      return None;
   }
   let mut i = 1;
   let mut has_escape = false;
   loop {
      i += memchr::memchr2(b'"', b'\\', input.get(i..)?)?;
      if input[i] == b'"' {
         break;
      }
      has_escape = true;
      i += 2;
   }
   // Both ends sit on ASCII quotes of a UTF-8 document.
   let raw = unsafe { std::str::from_utf8_unchecked(&input[1..i]) };
   let text = if has_escape {
      SmallStr::from_string(unescape(raw)?)
   } else {
      SmallStr::new(raw)
   };
   Some((JsonValue::String(text), &input[i + 1..]))
}

fn parse_json_number(input: &[u8]) -> Option<(JsonValue, &[u8])> {
   let mut i = 0;
   if i < input.len() && input[i] == b'-' {
      i += 1;
   }
   while i < input.len() && input[i].is_ascii_digit() {
      i += 1;
   }
   if i < input.len() && input[i] == b'.' {
      i += 1;
      while i < input.len() && input[i].is_ascii_digit() {
         i += 1;
      }
   }
   if i < input.len() && (input[i] == b'e' || input[i] == b'E') {
      i += 1;
      if i < input.len() && (input[i] == b'+' || input[i] == b'-') {
         i += 1;
      }
      while i < input.len() && input[i].is_ascii_digit() {
         i += 1;
      }
   }
   if i == 0 {
      return None;
   }
   let s = std::str::from_utf8(&input[..i]).ok()?;
   let n = s.parse::<f64>().ok().filter(|n| n.is_finite())?;
   Some((JsonValue::Number(n), &input[i..]))
}

fn parse_json_object(input: &[u8], depth: usize) -> Option<(JsonValue, &[u8])> {
   let mut rest = skip_ws(&input[1..]);
   let mut obj = Vec::new();
   if rest.first() == Some(&b'}') {
      return Some((JsonValue::Object(obj), &rest[1..]));
   }
   loop {
      rest = skip_ws(rest);
      let (key_val, r) = parse_json_string(rest)?;
      let key = match key_val {
         JsonValue::String(s) => s,
         _ => return None,
      };
      rest = skip_ws(r);
      if rest.first() != Some(&b':') {
         return None;
      }
      rest = skip_ws(&rest[1..]);
      let (val, r) = parse_json_value(rest, depth)?;
      obj.push((key, val));
      rest = skip_ws(r);
      match rest.first() {
         Some(&b',') => rest = &rest[1..],
         Some(&b'}') => return Some((JsonValue::Object(obj), &rest[1..])),
         _ => return None,
      }
   }
}

fn parse_json_array(input: &[u8], depth: usize) -> Option<(JsonValue, &[u8])> {
   let mut rest = skip_ws(&input[1..]);
   let mut arr = Vec::new();
   if rest.first() == Some(&b']') {
      return Some((JsonValue::Array(arr), &rest[1..]));
   }
   loop {
      rest = skip_ws(rest);
      let (val, r) = parse_json_value(rest, depth)?;
      arr.push(val);
      rest = skip_ws(r);
      match rest.first() {
         Some(&b',') => rest = &rest[1..],
         Some(&b']') => return Some((JsonValue::Array(arr), &rest[1..])),
         _ => return None,
      }
   }
}
