//! Turns the RESP2 reply of a command into its RESP3 form, for clients that sent `HELLO 3`.

/// What becomes of a reply. Nulls become `_` in all of them.
#[derive(Clone, Copy, Debug)]
pub enum Shape {
   Plain,
   Push,
   Set,
   /// Every bulk string in it is a number.
   Double,
   /// Every integer in it is a truth value.
   Bool,
   /// `[k, v, k, v]` as a map, with this shape for the values.
   Map(&'static Shape),
   /// `[[k, v], [k, v]]` as a map.
   Entries,
   /// `[k, v, k, v]` as `[[k, v], [k, v]]`.
   Pairs(&'static Shape),
   Each(&'static Shape),
   /// For the last element, the others are plain.
   Last(&'static Shape),
   /// `[total, id, score, fields, id, ..]`, where scores and fields are optional.
   Search {
      scores: bool,
      fields: bool,
   },
   /// `[total, row, row]`
   Rows,
   IndexInfo,
   /// For the elements that are arrays.
   Arrays(&'static Shape),
}

use Shape::*;

/// The shape of the reply to a command, whose name comes first in `args`.
pub fn shape_of(args: &[&[u8]]) -> Shape {
   let Some(name) = args.first().filter(|name| name.len() <= 20) else {
      return Plain;
   };
   let mut upper = [0; 20];
   let upper = &mut upper[..name.len()];
   upper.copy_from_slice(name);
   upper.make_ascii_uppercase();
   let is = |at: usize, option: &str| {
      args
         .get(at)
         .is_some_and(|arg| arg.eq_ignore_ascii_case(option.as_bytes()))
   };
   let has = |from: usize, option: &str| (from..args.len()).any(|at| is(at, option));
   // Options come after the keys, which may be called like one.
   let keys_end = || {
      let keys = args
         .get(1)
         .and_then(|n| std::str::from_utf8(n).ok()?.parse::<usize>().ok());
      keys.unwrap_or(0).saturating_add(2)
   };
   match &*upper {
      b"HGETALL" => Map(&Plain),
      b"SMEMBERS" | b"SINTER" | b"SUNION" | b"SDIFF" => Set,
      b"SPOP" if args.len() > 2 => Set,
      b"ZSCORE" | b"ZMSCORE" | b"ZINCRBY" | b"ZADD" | b"GEOPOS" => Double,
      b"ZRANGE" | b"ZREVRANGE" | b"ZRANGEBYSCORE" | b"ZREVRANGEBYSCORE" if has(4, "WITHSCORES") => {
         Pairs(&Double)
      }
      b"ZRANDMEMBER" if has(3, "WITHSCORES") => Pairs(&Double),
      b"ZUNION" | b"ZINTER" | b"ZDIFF" if has(keys_end(), "WITHSCORES") => Pairs(&Double),
      b"ZPOPMIN" | b"ZPOPMAX" if args.len() > 2 => Pairs(&Double),
      b"ZPOPMIN" | b"ZPOPMAX" | b"BZPOPMIN" | b"BZPOPMAX" | b"ZRANK" | b"ZREVRANK" => Last(&Double),
      b"HRANDFIELD" if has(3, "WITHVALUES") => Pairs(&Plain),
      b"GEOSEARCH" if has(4, "WITHCOORD") => Each(&Arrays(&Double)),
      b"XREAD" | b"XREADGROUP" => Entries,
      b"XINFO" if is(1, "STREAM") => Map(&Plain),
      b"XINFO" if is(1, "GROUPS") || is(1, "CONSUMERS") => Each(&Map(&Plain)),
      b"CONFIG" if is(1, "GET") => Map(&Plain),
      b"BF.INFO" | b"CF.INFO" | b"CMS.INFO" | b"TOPK.INFO" => Map(&Plain),
      b"BF.ADD" | b"BF.MADD" | b"BF.EXISTS" | b"BF.MEXISTS" | b"CF.EXISTS" | b"CF.MEXISTS"
      | b"TOPK.QUERY" | b"VADD" => Bool,
      b"VSIM" if has(3, "WITHSCORES") => Map(&Double),
      b"VEMB" => Double,
      b"VINFO" => Map(&Plain),
      b"FT.SEARCH" => Search {
         scores: has(3, "WITHSCORES"),
         fields: !has(3, "NOCONTENT"),
      },
      b"FT.AGGREGATE" | b"FT.CURSOR" => Rows,
      b"FT.INFO" => IndexInfo,
      b"SUBSCRIBE" | b"UNSUBSCRIBE" | b"PSUBSCRIBE" | b"PUNSUBSCRIBE" => Push,
      _ => Plain,
   }
}

/// Converts the replies in `out` from `start` on, all of which have this shape.
pub fn convert(out: &mut Vec<u8>, start: usize, shape: Shape) {
   match shape {
      Plain => nulls(out, start),
      Push => pushes(&mut out[start..]),
      _ => {
         let mut converted = Vec::with_capacity(out.len() - start + 16);
         let mut from = Reader(&out[start..]);
         while !from.0.is_empty() {
            if from.reply(shape, &mut converted).is_none() {
               debug_assert!(false, "a malformed reply");
               return;
            }
         }
         out.truncate(start);
         out.extend_from_slice(&converted);
      }
   }
}

/// Appends messages to a subscriber, as pushes if it speaks RESP3.
pub fn append_messages(out: &mut Vec<u8>, frames: &[u8], resp3: bool) {
   let start = out.len();
   out.extend_from_slice(frames);
   if resp3 {
      pushes(&mut out[start..]);
   }
}

pub fn pushes(replies: &mut [u8]) {
   let mut at = 0;
   while at < replies.len() {
      let mut left = 1;
      if replies[at] == b'*' {
         replies[at] = b'>';
      }
      while left != 0 {
         let Some(token) = token(&replies[at..]) else {
            return;
         };
         left = left - 1 + token.children;
         at += token.len;
      }
   }
}

/// In place, and without copying anything when there is no null.
fn nulls(out: &mut Vec<u8>, start: usize) {
   let (mut at, mut copied, mut end) = (start, start, start);
   while at < out.len() {
      let Some(token) = token(&out[at..]) else {
         break;
      };
      if token.null && out[at] != b'_' {
         out.copy_within(copied..at, end);
         end += at - copied;
         out[end..end + 3].copy_from_slice(super::RESP3_NULL);
         end += 3;
         copied = at + token.len;
      }
      at += token.len;
   }
   if copied != start {
      out.copy_within(copied.., end);
      end += out.len() - copied;
      out.truncate(end);
   }
}

/// One value, or the header of one that has others in it.
struct Token {
   len: usize,
   children: usize,
   null: bool,
}

#[inline]
fn token(bytes: &[u8]) -> Option<Token> {
   let line = memchr::memchr(b'\n', bytes)? + 1;
   let mut token = Token {
      len: line,
      children: 0,
      null: bytes[0] == b'_',
   };
   if matches!(bytes[0], b'$' | b'=' | b'*' | b'~' | b'>' | b'%') {
      if bytes.get(1) == Some(&b'-') {
         token.null = true;
         return Some(token);
      }
      let digits = bytes.get(1..line - 2)?;
      let n = digits
         .iter()
         .fold(0, |n, digit| n * 10 + usize::from(digit - b'0'));
      match bytes[0] {
         b'$' | b'=' => token.len += n + 2,
         b'%' => token.children = 2 * n,
         _ => token.children = n,
      }
   }
   (token.len <= bytes.len()).then_some(token)
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
   fn take(&mut self) -> Option<(Token, &'a [u8])> {
      let token = token(self.0)?;
      let (bytes, rest) = self.0.split_at(token.len);
      self.0 = rest;
      Some((token, bytes))
   }

   /// Copies `count` replies.
   fn plain(&mut self, mut count: usize, out: &mut Vec<u8>) -> Option<()> {
      while count != 0 {
         let (token, bytes) = self.take()?;
         count = count - 1 + token.children;
         out.extend_from_slice(if token.null { super::RESP3_NULL } else { bytes });
      }
      Some(())
   }

   fn reply(&mut self, shape: Shape, out: &mut Vec<u8>) -> Option<()> {
      let is_array = self.0.first() == Some(&b'*');
      if matches!(shape, Plain | Push) || !(is_array || matches!(shape, Double | Bool)) {
         return self.plain(1, out);
      }
      let (Token { children, null, .. }, bytes) = self.take()?;
      if null {
         out.extend_from_slice(super::RESP3_NULL);
         return Some(());
      }
      if !is_array {
         match (shape, bytes[0]) {
            // `$3\r\n1.5\r\n`
            (Double, b'$') => {
               out.push(b',');
               out.extend_from_slice(&bytes[memchr::memchr(b'\n', bytes)? + 1..]);
            }
            (Bool, b':') => super::write_boolean_r3(out, bytes != b":0\r\n"),
            _ => out.extend_from_slice(bytes),
         }
         return Some(());
      }
      match shape {
         Map(_) | Pairs(_) | IndexInfo if children % 2 != 0 => {
            out.extend_from_slice(bytes);
            self.plain(children, out)?;
         }
         Map(values) => {
            super::write_map_header(out, children / 2);
            for _ in 0..children / 2 {
               self.plain(1, out)?;
               self.reply(*values, out)?;
            }
         }
         IndexInfo => {
            super::write_map_header(out, children / 2);
            for _ in 0..children / 2 {
               let value = if self.0.starts_with(b"$16\r\nindex_definition\r\n") {
                  Map(&Plain)
               } else if self.0.starts_with(b"$10\r\nattributes\r\n") {
                  Each(&Map(&Plain))
               } else {
                  Plain
               };
               self.plain(1, out)?;
               self.reply(value, out)?;
            }
         }
         // With a cursor: `[[total, row, row], cursor]`
         Rows if self.0.first() == Some(&b'*') => {
            out.extend_from_slice(bytes);
            self.reply(Rows, out)?;
            self.plain(children - 1, out)?;
         }
         Search { .. } | Rows if children != 0 => {
            use crate::utils::resp::{write_array_header, write_simple};
            let (name, scores, fields) = match shape {
               Search { scores, fields } => (true, scores, fields),
               _ => (false, false, true),
            };
            let parts = usize::from(name) + usize::from(scores) + usize::from(fields);
            let (_, total) = self.take()?;
            super::write_map_header(out, 5);
            for (key, value) in [
               ("attributes", &b"*0\r\n"[..]),
               ("warning", b"*0\r\n"),
               ("format", b"+STRING\r\n"),
               ("total_results", total),
               ("results", b""),
            ] {
               write_simple(out, key);
               out.extend_from_slice(value);
            }
            write_array_header(out, (children - 1) / parts);
            for _ in 0..(children - 1) / parts {
               super::write_map_header(out, parts + 1);
               if name {
                  write_simple(out, "id");
                  self.plain(1, out)?;
               }
               if scores {
                  write_simple(out, "score");
                  self.reply(Double, out)?;
               }
               if fields {
                  write_simple(out, "extra_attributes");
                  self.reply(Map(&Plain), out)?;
               }
               write_simple(out, "values");
               out.extend_from_slice(b"*0\r\n");
            }
         }
         Entries => {
            super::write_map_header(out, children);
            for _ in 0..children {
               self.take()?;
               self.plain(2, out)?;
            }
         }
         Pairs(values) => {
            crate::utils::resp::write_array_header(out, children / 2);
            for _ in 0..children / 2 {
               out.extend_from_slice(b"*2\r\n");
               self.plain(1, out)?;
               self.reply(*values, out)?;
            }
         }
         Set => {
            super::write_set_header(out, children);
            self.plain(children, out)?;
         }
         _ => {
            out.extend_from_slice(bytes);
            for i in 0..children {
               let element = match shape {
                  Each(element) => *element,
                  Last(element) if i + 1 == children => *element,
                  Arrays(element) if self.0.first() == Some(&b'*') => *element,
                  Double | Bool => shape,
                  _ => Plain,
               };
               self.reply(element, out)?;
            }
         }
      }
      Some(())
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   fn converted(command: &str, reply: &str) -> String {
      let args: Vec<&[u8]> = command.split(' ').map(str::as_bytes).collect();
      let mut out = b"+before\r\n".to_vec();
      out.extend_from_slice(reply.as_bytes());
      convert(&mut out, 9, shape_of(&args));
      String::from_utf8(out).unwrap()[9..].to_owned()
   }

   #[test]
   fn every_shape_gets_its_resp3_type() {
      for (command, resp2, resp3) in [
         (
            "GET a",
            "$-1\r\n$1\r\nx\r\n$-1\r\n",
            "_\r\n$1\r\nx\r\n_\r\n",
         ),
         ("GET a", "$5\r\n$-1\r\n\r\n", "$5\r\n$-1\r\n\r\n"),
         (
            "MGET a b",
            "*2\r\n$-1\r\n$1\r\nx\r\n",
            "*2\r\n_\r\n$1\r\nx\r\n",
         ),
         ("EXEC", "*-1\r\n", "_\r\n"),
         (
            "hgetall h",
            "*2\r\n$1\r\nf\r\n$1\r\nv\r\n",
            "%1\r\n$1\r\nf\r\n$1\r\nv\r\n",
         ),
         ("HGETALL h", "*0\r\n", "%0\r\n"),
         ("HGETALL h", "-WRONGTYPE x\r\n", "-WRONGTYPE x\r\n"),
         ("SMEMBERS s", "*1\r\n$1\r\na\r\n", "~1\r\n$1\r\na\r\n"),
         ("SPOP s", "$1\r\na\r\n", "$1\r\na\r\n"),
         ("ZSCORE z m", "$3\r\n1.5\r\n", ",1.5\r\n"),
         ("ZSCORE z m", "$-1\r\n", "_\r\n"),
         ("BF.MADD b x y", "*2\r\n:1\r\n:0\r\n", "*2\r\n#t\r\n#f\r\n"),
         ("ZADD z 1 m", ":1\r\n", ":1\r\n"),
         (
            "ZPOPMIN z",
            "*2\r\n$1\r\nm\r\n$3\r\ninf\r\n",
            "*2\r\n$1\r\nm\r\n,inf\r\n",
         ),
         (
            "ZRANGE z 0 -1 WITHSCORES",
            "*4\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n",
            "*2\r\n*2\r\n$1\r\na\r\n,1\r\n*2\r\n$1\r\nb\r\n,2\r\n",
         ),
         (
            "ZUNION 1 withscores",
            "*1\r\n$1\r\na\r\n",
            "*1\r\n$1\r\na\r\n",
         ),
         (
            "XREAD STREAMS s 0",
            "*1\r\n*2\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n1-1\r\n*-1\r\n",
            "%1\r\n$1\r\ns\r\n*1\r\n*2\r\n$3\r\n1-1\r\n_\r\n",
         ),
         (
            "FT.SEARCH i x WITHSCORES",
            "*4\r\n:1\r\n$1\r\nd\r\n$1\r\n2\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n",
            "%5\r\n+attributes\r\n*0\r\n+warning\r\n*0\r\n+format\r\n+STRING\r\n+total_results\r\n:1\r\n+results\r\n*1\r\n%4\r\n+id\r\n$1\r\nd\r\n+score\r\n,2\r\n+extra_attributes\r\n%1\r\n$1\r\nf\r\n$1\r\nv\r\n+values\r\n*0\r\n",
         ),
         (
            "GEOPOS g a b",
            "*2\r\n*2\r\n$1\r\n1\r\n$1\r\n2\r\n*-1\r\n",
            "*2\r\n*2\r\n,1\r\n,2\r\n_\r\n",
         ),
         (
            "SUBSCRIBE a",
            "*3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n",
            ">3\r\n$9\r\nsubscribe\r\n$1\r\na\r\n:1\r\n",
         ),
      ] {
         assert_eq!(converted(command, resp2), resp3, "{command}");
      }
   }
}
