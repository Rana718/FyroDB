//! Allocation-free JSON validation and path lookup over raw document text.

use std::borrow::Cow;
use std::ops::Range;

/// Nesting cap shared with the recursive parser, so a document can't overflow the stack.
pub(crate) const MAX_DEPTH: usize = 128;

#[inline(always)]
fn skip_ws(b: &[u8], mut i: usize) -> usize {
   while i < b.len() && matches!(b[i], b' ' | b'\n' | b'\r' | b'\t') {
      i += 1;
   }
   i
}

/// Index of the first byte that ends or interrupts a plain string run.
#[inline(always)]
fn string_run(b: &[u8], mut i: usize) -> usize {
   const LO: u64 = 0x0101_0101_0101_0101;
   const HI: u64 = 0x8080_8080_8080_8080;
   while i + 8 <= b.len() {
      let w = u64::from_le_bytes(b[i..i + 8].try_into().expect("8 bytes"));
      let quote = w ^ (LO * b'"' as u64);
      let slash = w ^ (LO * b'\\' as u64);
      let hit = (quote.wrapping_sub(LO) & !quote)
         | (slash.wrapping_sub(LO) & !slash)
         | (w.wrapping_sub(LO * 0x20) & !w);
      let hit = hit & HI;
      if hit != 0 {
         return i + (hit.trailing_zeros() / 8) as usize;
      }
      i += 8;
   }
   while i < b.len() && b[i] >= 0x20 && b[i] != b'"' && b[i] != b'\\' {
      i += 1;
   }
   i
}

/// `i` is just past the opening quote; returns the index past the closing one.
fn check_string(b: &[u8], mut i: usize) -> Option<usize> {
   loop {
      i = string_run(b, i);
      match *b.get(i)? {
         b'"' => return Some(i + 1),
         b'\\' => match *b.get(i + 1)? {
            b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => i += 2,
            b'u' => {
               if !b.get(i + 2..i + 6)?.iter().all(u8::is_ascii_hexdigit) {
                  return None;
               }
               i += 6;
            }
            _ => return None,
         },
         _ => return None,
      }
   }
}

fn digits(b: &[u8], mut i: usize) -> Option<usize> {
   let start = i;
   while i < b.len() && b[i].is_ascii_digit() {
      i += 1;
   }
   (i > start).then_some(i)
}

fn check_number(b: &[u8], mut i: usize) -> Option<usize> {
   let start = i;
   if b[i] == b'-' {
      i += 1;
   }
   i = if b.get(i) == Some(&b'0') {
      i + 1
   } else {
      digits(b, i)?
   };
   if b.get(i) == Some(&b'.') {
      i = digits(b, i + 1)?;
   }
   if matches!(b.get(i), Some(b'e' | b'E')) {
      i += 1;
      if matches!(b.get(i), Some(b'+' | b'-')) {
         i += 1;
      }
      i = digits(b, i)?;
      // Only an exponent can push a short literal out of f64 range.
      let text = std::str::from_utf8(&b[start..i]).ok()?;
      if !text.parse::<f64>().ok()?.is_finite() {
         return None;
      }
   } else if i - start > 300 {
      let text = std::str::from_utf8(&b[start..i]).ok()?;
      if !text.parse::<f64>().ok()?.is_finite() {
         return None;
      }
   }
   Some(i)
}

/// Strict RFC 8259 check of a whole document (nesting capped at `MAX_DEPTH`).
pub fn is_valid(text: &str) -> bool {
   let b = text.as_bytes();
   check_value(b).is_some_and(|end| skip_ws(b, end) == b.len())
}

fn check_value(b: &[u8]) -> Option<usize> {
   // One bit per open container: set for an object, clear for an array.
   let mut kinds = 0u128;
   let mut depth = 0usize;
   let mut i = skip_ws(b, 0);
   loop {
      match *b.get(i)? {
         b'"' => i = check_string(b, i + 1)?,
         c @ (b'{' | b'[') => {
            if depth == MAX_DEPTH {
               return None;
            }
            let object = c == b'{';
            kinds = (kinds << 1) | u128::from(object);
            depth += 1;
            i = skip_ws(b, i + 1);
            if *b.get(i)? == if object { b'}' } else { b']' } {
               kinds >>= 1;
               depth -= 1;
               i += 1;
            } else {
               if object {
                  i = check_key(b, i)?;
               }
               continue;
            }
         }
         b't' if b[i..].starts_with(b"true") => i += 4,
         b'f' if b[i..].starts_with(b"false") => i += 5,
         b'n' if b[i..].starts_with(b"null") => i += 4,
         b'-' | b'0'..=b'9' => i = check_number(b, i)?,
         _ => return None,
      }
      loop {
         if depth == 0 {
            return Some(i);
         }
         i = skip_ws(b, i);
         let object = kinds & 1 == 1;
         match *b.get(i)? {
            b',' => {
               i = skip_ws(b, i + 1);
               if object {
                  i = check_key(b, i)?;
               }
               break;
            }
            b'}' if object => i += 1,
            b']' if !object => i += 1,
            _ => return None,
         }
         kinds >>= 1;
         depth -= 1;
      }
   }
}

/// A quoted key and its colon; returns where the member's value starts.
#[inline(always)]
fn check_key(b: &[u8], i: usize) -> Option<usize> {
   if *b.get(i)? != b'"' {
      return None;
   }
   let i = skip_ws(b, check_string(b, i + 1)?);
   (*b.get(i)? == b':').then(|| skip_ws(b, i + 1))
}

/// End of the string whose opening quote precedes `i` (no escape validation).
#[inline(always)]
fn skip_string(b: &[u8], mut i: usize) -> Option<usize> {
   loop {
      i = string_run(b, i);
      match *b.get(i)? {
         b'"' => return Some(i + 1),
         b'\\' => i += 2,
         _ => i += 1,
      }
   }
}

/// One bit per byte of a block; `open` and `close` cover both bracket kinds.
struct Marks {
   quote: u64,
   slash: u64,
   comma: u64,
   open: u64,
   close: u64,
}

#[cfg(target_arch = "x86_64")]
#[inline(always)]
fn marks(block: &[u8; 64]) -> Marks {
   use std::arch::x86_64::*;
   let mut m = Marks {
      quote: 0,
      slash: 0,
      comma: 0,
      open: 0,
      close: 0,
   };
   for lane in 0..4 {
      // SAFETY: SSE2 is part of x86-64, and lane 3 ends at byte 64.
      unsafe {
         let v = _mm_loadu_si128(block.as_ptr().add(lane * 16).cast());
         let eq = |v, byte: u8| {
            let hits = _mm_cmpeq_epi8(v, _mm_set1_epi8(byte as i8));
            (_mm_movemask_epi8(hits) as u32 as u64) << (lane * 16)
         };
         let folded = _mm_or_si128(v, _mm_set1_epi8(0x20));
         m.quote |= eq(v, b'"');
         m.slash |= eq(v, b'\\');
         m.comma |= eq(v, b',');
         m.open |= eq(folded, b'{');
         m.close |= eq(folded, b'}');
      }
   }
   m
}

#[cfg(not(target_arch = "x86_64"))]
#[inline(always)]
fn marks(block: &[u8; 64]) -> Marks {
   let bits = |hit: fn(u8) -> bool| {
      let bytes = block.iter().enumerate();
      bytes.fold(0, |acc, (i, &b)| acc | (hit(b) as u64) << i)
   };
   Marks {
      quote: bits(|b| b == b'"'),
      slash: bits(|b| b == b'\\'),
      comma: bits(|b| b == b','),
      open: bits(|b| b | 0x20 == b'{'),
      close: bits(|b| b | 0x20 == b'}'),
   }
}

/// Structural bytes outside strings, 64 bytes at a time.
struct Blocks<'a> {
   rest: &'a [u8],
   escaped: u64,
   in_string: u64,
}

impl<'a> Blocks<'a> {
   fn new(rest: &'a [u8]) -> Self {
      Self {
         rest,
         escaped: 0,
         in_string: 0,
      }
   }
}

impl Iterator for Blocks<'_> {
   /// Openers, closers and commas.
   type Item = (u64, u64, u64);

   #[inline(always)]
   fn next(&mut self) -> Option<Self::Item> {
      const EVEN: u64 = 0x5555_5555_5555_5555;
      if self.rest.is_empty() {
         return None;
      }
      let m = match self.rest.split_first_chunk::<64>() {
         Some((block, rest)) => {
            self.rest = rest;
            marks(block)
         }
         None => {
            let mut block = [b' '; 64];
            block[..self.rest.len()].copy_from_slice(self.rest);
            self.rest = &[];
            marks(&block)
         }
      };
      let escaped = if m.slash == 0 {
         std::mem::take(&mut self.escaped)
      } else {
         // A byte is escaped when an odd run of backslashes ends before it.
         let slash = m.slash & !self.escaped;
         let follows = slash << 1 | self.escaped;
         let odd_starts = slash & !EVEN & !follows;
         let (ends, carry) = odd_starts.overflowing_add(slash);
         self.escaped = carry as u64;
         (EVEN ^ (ends << 1)) & follows
      };
      let mut inside = m.quote & !escaped;
      for shift in [1, 2, 4, 8, 16, 32] {
         inside ^= inside << shift;
      }
      inside ^= self.in_string;
      self.in_string = ((inside as i64) >> 63) as u64;
      Some((m.open & !inside, m.close & !inside, m.comma & !inside))
   }
}

/// Index past the container opening at `i`.
fn skip_container(b: &[u8], i: usize) -> Option<usize> {
   let mut depth = 0usize;
   for (n, (open, close, _)) in Blocks::new(&b[i..]).enumerate() {
      let closing = close.count_ones() as usize;
      if depth > closing {
         depth = depth + open.count_ones() as usize - closing;
         continue;
      }
      let mut bits = open | close;
      while bits != 0 {
         let at = bits.trailing_zeros();
         bits &= bits - 1;
         if open >> at & 1 == 1 {
            depth += 1;
            continue;
         }
         depth = depth.checked_sub(1)?;
         if depth == 0 {
            return Some(i + n * 64 + at as usize + 1);
         }
      }
   }
   None
}

/// Calls `visit` with the position of each comma and of the closing bracket
/// directly inside the container opening at `i`, until it returns false.
fn separators(b: &[u8], i: usize, mut visit: impl FnMut(usize) -> bool) {
   let mut depth = 0usize;
   for (n, (open, close, comma)) in Blocks::new(&b[i..]).enumerate() {
      let closing = close.count_ones() as usize;
      if depth > closing + 1 {
         depth = depth + open.count_ones() as usize - closing;
         continue;
      }
      let mut bits = open | close | comma;
      while bits != 0 {
         let at = bits.trailing_zeros();
         bits &= bits - 1;
         let pos = i + n * 64 + at as usize;
         if open >> at & 1 == 1 {
            depth += 1;
         } else if comma >> at & 1 == 1 {
            if depth == 1 && !visit(pos) {
               return;
            }
         } else {
            depth = depth.saturating_sub(1);
            if depth == 0 {
               visit(pos);
               return;
            }
         }
      }
   }
}

/// End of the value starting at `i`; tolerant, but never panics on bad input.
fn skip_value(b: &[u8], i: usize) -> Option<usize> {
   match *b.get(i)? {
      b'"' => skip_string(b, i + 1),
      b'{' | b'[' => skip_container(b, i),
      _ => {
         let mut end = i;
         while end < b.len() && !matches!(b[end], b',' | b'}' | b']' | b' ' | b'\n' | b'\r' | b'\t')
         {
            end += 1;
         }
         (end > i).then_some(end)
      }
   }
}

/// Number of elements of the array `text`, `None` when it is not an array.
pub fn array_len(text: &str) -> Option<usize> {
   let b = text.as_bytes();
   if b.first() != Some(&b'[') {
      return None;
   }
   if b.get(skip_ws(b, 1)) == Some(&b']') {
      return Some(0);
   }
   let mut found = 0;
   separators(b, 0, |_| {
      found += 1;
      true
   });
   Some(found)
}

/// Byte range of element `index` of the array `text`, with the separator that
/// goes when the element is removed: the one before it, or after the first.
pub fn array_element(text: &str, index: usize) -> Option<(Range<usize>, Range<usize>)> {
   let b = text.as_bytes();
   if b.first() != Some(&b'[') {
      return None;
   }
   let (mut seen, mut before, mut after) = (0, 0, None);
   separators(b, 0, |pos| {
      if seen == index {
         after = Some(pos);
         return false;
      }
      seen += 1;
      before = pos;
      true
   });
   let after = after?;
   let start = skip_ws(b, before + 1);
   let end = start + text[start..after].trim_end().len();
   let cut = match index {
      0 if b[after] == b',' => start..skip_ws(b, after + 1),
      0 => start..end,
      _ => before..end,
   };
   (end > start).then_some((start..end, cut))
}

fn key_text(raw: &[u8]) -> Option<Cow<'_, str>> {
   let text = std::str::from_utf8(raw).ok()?;
   if memchr::memchr(b'\\', raw).is_none() {
      return Some(Cow::Borrowed(text));
   }
   super::json_value::unescape(text).map(Cow::Owned)
}

fn object_member(b: &[u8], start: usize, name: &str) -> Option<usize> {
   if b.get(start) != Some(&b'{') {
      return None;
   }
   let mut i = skip_ws(b, start + 1);
   while *b.get(i)? == b'"' {
      let key_end = skip_string(b, i + 1)?;
      let matched = key_text(&b[i + 1..key_end - 1]).is_some_and(|k| k == name);
      i = skip_ws(b, key_end);
      if *b.get(i)? != b':' {
         return None;
      }
      i = skip_ws(b, i + 1);
      if matched {
         return Some(i);
      }
      i = skip_ws(b, skip_value(b, i)?);
      if *b.get(i)? != b',' {
         return None;
      }
      i = skip_ws(b, i + 1);
   }
   None
}

fn array_item(b: &[u8], start: usize, index: usize) -> Option<usize> {
   if b.get(start) != Some(&b'[') {
      return None;
   }
   let mut i = skip_ws(b, start + 1);
   if *b.get(i)? == b']' {
      return None;
   }
   if index > 0 {
      let (mut seen, mut at) = (0, None);
      separators(b, start, |pos| {
         seen += 1;
         at = (seen == index && b[pos] == b',').then_some(pos);
         seen < index
      });
      i = skip_ws(b, at? + 1);
   }
   Some(i)
}

#[inline]
pub fn is_root(path: &str) -> bool {
   path.is_empty() || path == "." || path == "$"
}

/// `$.a.[0].b` or `.a.b` without its root marker.
#[inline]
pub fn strip_root(path: &str) -> Option<&str> {
   path.strip_prefix("$.").or_else(|| path.strip_prefix('.'))
}

/// `[7]` as an array index.
#[inline]
pub fn index_part(part: &str) -> Option<&str> {
   part.strip_prefix('[')?.strip_suffix(']')
}

/// Byte range of the value at `path`; `None` when it is absent.
pub fn locate(text: &str, path: &str) -> Option<Range<usize>> {
   let b = text.as_bytes();
   let mut at = skip_ws(b, 0);
   if !is_root(path) {
      for part in strip_root(path)?.split('.') {
         at = match index_part(part) {
            Some(index) => array_item(b, at, index.parse().ok()?)?,
            None => object_member(b, at, part)?,
         };
      }
   }
   Some(at..skip_value(b, at)?)
}

/// Splits `$.a.b` into its parent path and last part.
pub fn split_last(path: &str) -> Option<(&str, &str)> {
   let inner = strip_root(path)?;
   Some(match inner.rfind('.') {
      Some(dot) => {
         let cut = path.len() - inner.len() + dot;
         (&path[..cut], &inner[dot + 1..])
      }
      None => (".", inner),
   })
}

#[cfg(test)]
mod tests {
   use super::*;

   const VALID: &[&str] = &[
      "null",
      " true ",
      "0",
      "-0",
      "12.5e-3",
      "\"\"",
      "\"a\\u00e9\\n\\\"b\"",
      "[]",
      "{}",
      "[1,[2,{}],\"x\"]",
      "{\"a\":{\"b\":[1,2,{\"c\":null}]},\"d\":\"caf\u{e9} \u{1f600} long enough to use the word loop\"}",
      "1e308",
      "123456789012345678901234567890",
   ];
   const INVALID: &[&str] = &[
      "",
      "  ",
      "garbage",
      "nul",
      "truex",
      "01",
      "1.",
      ".5",
      "-",
      "+1",
      "1e",
      "1e400",
      "\"",
      "\"\\x\"",
      "\"\\u12g4\"",
      "\"line\nbreak\"",
      "[1,]",
      "[1 2]",
      "[,1]",
      "{\"a\"}",
      "{\"a\":}",
      "{\"a\":1,}",
      "{a:1}",
      "{\"a\":1]",
      "[1}",
      "[1] x",
      "]",
      "{\"a\" 1}",
      "\u{feff}1",
   ];

   #[test]
   fn agrees_with_serde_json_on_known_cases() {
      for doc in VALID {
         assert!(is_valid(doc), "should accept {doc}");
         assert!(
            serde_json::from_str::<serde_json::Value>(doc).is_ok(),
            "serde rejects {doc}"
         );
      }
      for doc in INVALID {
         assert!(!is_valid(doc), "should reject {doc:?}");
         assert!(
            serde_json::from_str::<serde_json::Value>(doc).is_err(),
            "serde accepts {doc:?}"
         );
      }
   }

   #[test]
   fn agrees_with_serde_json_on_mutated_documents() {
      let mut seed = 0x9e37_79b9_7f4a_7c15u64;
      let mut next = || {
         seed ^= seed << 13;
         seed ^= seed >> 7;
         seed ^= seed << 17;
         seed
      };
      const ALPHABET: &[u8] = b"{}[]\",:\\0129.eE+-tfnul x\n\x01";
      for _ in 0..60_000 {
         let mut doc = VALID[next() as usize % VALID.len()].as_bytes().to_vec();
         for _ in 0..1 + next() % 3 {
            let at = next() as usize % (doc.len() + 1);
            let byte = ALPHABET[next() as usize % ALPHABET.len()];
            match next() % 3 {
               0 if at < doc.len() => doc[at] = byte,
               1 if at < doc.len() => {
                  doc.remove(at);
               }
               _ => doc.insert(at, byte),
            }
         }
         let Ok(text) = std::str::from_utf8(&doc) else {
            continue;
         };
         let expected = serde_json::from_str::<serde_json::Value>(text).is_ok();
         assert_eq!(is_valid(text), expected, "{text:?}");
         let _ = locate(text, "$.a.b.[1]");
      }
   }

   fn plain_skip(b: &[u8], start: usize) -> Option<usize> {
      let (mut i, mut depth) = (start, 0usize);
      while i < b.len() {
         match b[i] {
            b'"' => {
               i += 1;
               while *b.get(i)? != b'"' {
                  i += if b[i] == b'\\' { 2 } else { 1 };
               }
            }
            b'{' | b'[' => depth += 1,
            b'}' | b']' => {
               depth -= 1;
               if depth == 0 {
                  return Some(i + 1);
               }
            }
            _ => {}
         }
         i += 1;
      }
      None
   }

   #[test]
   fn block_scans_agree_with_a_plain_walk_and_serde() {
      let mut seed = 0x1234_5678_9abc_def1u64;
      let mut next = |n: u64| {
         seed ^= seed << 13;
         seed ^= seed >> 7;
         seed ^= seed << 17;
         seed % n
      };
      const TEXTS: &[&str] = &[
         "",
         "a]b,",
         "\\\\",
         "q\"x",
         "\\\\\\",
         "{[",
         "caf\u{e9}",
         "long text, with , commas and [ brackets ] over sixty four bytes \\",
      ];
      for round in 0..4000 {
         let mut doc = String::from("[");
         let n = next(9);
         for k in 0..n {
            if k > 0 {
               doc += [",", " , ", ",\n  "][next(3) as usize];
            }
            let text = serde_json::to_string(TEXTS[next(8) as usize]).unwrap();
            doc += &match next(5) {
               0 => next(1_000_000).to_string(),
               1 => text,
               2 => format!("{{\"k\":{text},\"n\":[{}, {text}]}}", next(99)),
               3 => format!("[[{text}],[],{{}}]"),
               _ => "null".into(),
            };
         }
         doc += [" ]", "]"][next(2) as usize];
         let pad = " ".repeat(next(70) as usize);
         let padded = format!("{pad}{doc}{}", "x".repeat(next(70) as usize));
         let at = pad.len();
         assert_eq!(
            skip_container(padded.as_bytes(), at),
            plain_skip(padded.as_bytes(), at),
            "{doc}"
         );
         let parsed: Vec<serde_json::Value> = serde_json::from_str(&doc).unwrap();
         assert_eq!(array_len(&doc), Some(parsed.len()), "{doc}");
         for (i, want) in parsed.iter().enumerate() {
            let (element, cut) = array_element(&doc, i).unwrap();
            assert_eq!(
               serde_json::from_str::<serde_json::Value>(&doc[element]).unwrap(),
               *want
            );
            let mut rest = doc.clone();
            rest.replace_range(cut, "");
            let mut expected = parsed.clone();
            expected.remove(i);
            assert_eq!(
               serde_json::from_str::<Vec<serde_json::Value>>(&rest).unwrap(),
               expected,
               "{doc}"
            );
            let found = locate(&doc, &format!("$.[{i}]")).unwrap();
            assert_eq!(
               serde_json::from_str::<serde_json::Value>(&doc[found]).unwrap(),
               *want
            );
         }
         assert_eq!(
            array_element(&doc, parsed.len()),
            None,
            "round {round} {doc}"
         );
         assert_eq!(locate(&doc, &format!("$.[{}]", parsed.len())), None);
      }
   }

   #[test]
   fn nesting_is_capped() {
      let nested = |n: usize| format!("{}{}", "[".repeat(n), "]".repeat(n));
      assert!(is_valid(&nested(MAX_DEPTH)));
      assert!(!is_valid(&nested(MAX_DEPTH + 1)));
      assert!(!is_valid(&nested(1_000_000)));
   }

   #[test]
   fn locates_members_items_and_escaped_keys() {
      let doc = r#" { "a" : [ 1, {"b":"x]}"} ], "k\"q" : 7, "e" : [] , "a" : 9 } "#;
      let at = |p: &str| locate(doc, p).map(|r| &doc[r]);
      assert_eq!(at("$.a.[0]"), Some("1"));
      assert_eq!(at("$.a.[1].b"), Some("\"x]}\""));
      assert_eq!(at("$.k\"q"), Some("7"));
      assert_eq!(at(".e"), Some("[]"));
      assert_eq!(at("$.e.[0]"), None);
      assert_eq!(at("$.a.[2]"), None);
      assert_eq!(at("$.missing"), None);
      assert_eq!(at("nope"), None);
      assert_eq!(locate("[1,2", "$"), None);
      assert_eq!(split_last("$.a.b.[0]"), Some(("$.a.b", "[0]")));
      assert_eq!(split_last(".x"), Some((".", "x")));
   }
}
