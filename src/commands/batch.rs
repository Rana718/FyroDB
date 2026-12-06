//! Batch list moves and allocation-free set cardinality:
//! `LMOVEM`, `BLMOVEM` (non-blocking fallback), `SUNIONCARD`, `SDIFFCARD`.

use super::args::{self, eq};
use crate::storage::store::Store;
use crate::utils::resp;

pub fn side(s: &str) -> Option<bool> {
   if eq(s, "LEFT") {
      Some(true)
   } else if eq(s, "RIGHT") {
      Some(false)
   } else {
      None
   }
}

/// Parsed `source destination LEFT|RIGHT LEFT|RIGHT count`.
pub struct MoveSpec {
   pub src: String,
   pub dst: String,
   pub left_src: bool,
   pub left_dst: bool,
   pub count: usize,
}

pub fn parse_move(args: &[&str]) -> Result<MoveSpec, &'static str> {
   let [src, dst, from, to, count] = args else {
      return Err("ERR wrong number of arguments for 'lmovem' command");
   };
   let (Some(left_src), Some(left_dst)) = (side(from), side(to)) else {
      return Err(args::ERR_SYNTAX);
   };
   let count = args::usize_arg(count)?;
   if count == 0 {
      return Err("ERR count should be greater than 0");
   }
   Ok(MoveSpec {
      src: src.to_string(),
      dst: dst.to_string(),
      left_src,
      left_dst,
      count,
   })
}

pub fn write_moved(out: &mut Vec<u8>, moved: &[String]) {
   if moved.is_empty() {
      return resp::write_nil(out);
   }
   resp::write_array_header(out, moved.len());
   for v in moved {
      resp::write_bulk(out, v);
   }
}

/// `LMOVEM source destination LEFT|RIGHT LEFT|RIGHT count` → the moved
/// elements in move order, or nil when the source is empty.
pub fn lmovem(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let spec = match parse_move(&parts[1..]) {
      Ok(s) => s,
      Err(e) => return resp::write_store_err(out, e),
   };
   match store.lmovem(
      &spec.src,
      &spec.dst,
      spec.left_src,
      spec.left_dst,
      spec.count,
   ) {
      Ok(moved) => write_moved(out, &moved),
      Err(e) => resp::write_store_err(out, e),
   }
}

/// Reached only where blocking is impossible (inside `MULTI`/scripts):
/// behaves like `LMOVEM`, as Redis does for blocking commands there.
pub fn blmovem(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   if parts.len() != 7 {
      return resp::write_wrong_args(out, "blmovem");
   }
   match args::float(parts[6]) {
      Ok(secs) if secs >= 0.0 => {}
      Ok(_) => return resp::write_store_err(out, "ERR timeout is negative"),
      Err(_) => return resp::write_store_err(out, "ERR timeout is not a float or out of range"),
   }
   lmovem(&parts[..6], store, out);
}

/// `numkeys key [key ...] [LIMIT limit]` → (keys, limit).
fn numkeys_limit<'a>(rest: &'a [&'a str], name: &str) -> Result<(&'a [&'a str], usize), String> {
   let [n, rest @ ..] = rest else {
      return Err(format!(
         "ERR wrong number of arguments for '{name}' command"
      ));
   };
   let n = args::usize_arg(n).map_err(String::from)?;
   if n == 0 {
      return Err("ERR numkeys should be greater than 0".into());
   }
   if rest.len() < n {
      return Err("ERR Number of keys can't be greater than number of args".into());
   }
   let (keys, tail) = rest.split_at(n);
   let limit = match tail {
      [] => 0,
      [kw, l] if eq(kw, "LIMIT") => args::usize_arg(l).map_err(String::from)?,
      _ => return Err("ERR syntax error".into()),
   };
   Ok((keys, limit))
}

fn card(
   parts: &[&str],
   store: &Store,
   out: &mut Vec<u8>,
   name: &str,
   f: fn(&Store, &[&str], usize) -> Result<usize, &'static str>,
) {
   match numkeys_limit(&parts[1..], name) {
      Ok((keys, limit)) => match f(store, keys, limit) {
         Ok(n) => resp::write_integer(out, n as i64),
         Err(e) => resp::write_store_err(out, e),
      },
      Err(e) => resp::write_store_err(out, &e),
   }
}

pub fn sunioncard(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   card(parts, store, out, "sunioncard", Store::sunioncard);
}

pub fn sdiffcard(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   card(parts, store, out, "sdiffcard", Store::sdiffcard);
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn lmovem_and_cards_reply_shapes() {
      let store = Store::new();
      store.rpush("q", &["a", "b", "c"]).unwrap();
      let mut out = Vec::new();
      lmovem(
         &["LMOVEM", "q", "w", "LEFT", "RIGHT", "2"],
         &store,
         &mut out,
      );
      assert_eq!(out, b"*2\r\n$1\r\na\r\n$1\r\nb\r\n");
      out.clear();
      lmovem(
         &["LMOVEM", "none", "w", "LEFT", "RIGHT", "2"],
         &store,
         &mut out,
      );
      assert_eq!(out, b"$-1\r\n");
      store.sadd("s1", &["1", "2"]).unwrap();
      store.sadd("s2", &["2", "3"]).unwrap();
      out.clear();
      sunioncard(&["SUNIONCARD", "2", "s1", "s2"], &store, &mut out);
      assert_eq!(out, b":3\r\n");
      out.clear();
      sdiffcard(
         &["SDIFFCARD", "2", "s1", "s2", "LIMIT", "5"],
         &store,
         &mut out,
      );
      assert_eq!(out, b":1\r\n");
   }
}
