//! `TOPK.RESERVE TOPK.ADD TOPK.INCRBY TOPK.QUERY TOPK.COUNT TOPK.LIST
//! TOPK.INFO`

use super::{reply, write_bools, write_ints};
use crate::commands::args::{self, eq};
use crate::storage::sketch::topk::{DEFAULT_DECAY, DEFAULT_DEPTH, DEFAULT_WIDTH};
use crate::storage::sketch::{ERR_NOT_FOUND, Sketch, TopK};
use crate::storage::store::Store;
use crate::utils::resp;

const ERR_NO_KEY: &str = "ERR TopK: key does not exist";

/// `TOPK.RESERVE key topk [width depth decay]`
pub fn reserve(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let r = (|| {
      let (key, k, width, depth, decay) = match parts {
         [_, key, k] => (
            *key,
            args::uint(k)?,
            DEFAULT_WIDTH as u64,
            DEFAULT_DEPTH as u64,
            DEFAULT_DECAY,
         ),
         [_, key, k, w, d, decay] => (
            *key,
            args::uint(k)?,
            args::uint(w)?,
            args::uint(d)?,
            args::float(decay)?,
         ),
         _ => return Err("ERR wrong number of arguments for 'topk.reserve' command"),
      };
      let clamp = |n: u64| n.min(u32::MAX as u64) as u32;
      let topk = TopK::new(clamp(k), clamp(width), clamp(depth), decay)?;
      store.sketch_create(key, Sketch::TopK(topk))
   })();
   reply(out, r, |out, ()| resp::write_ok(out));
}

fn write_expelled(out: &mut Vec<u8>, expelled: &[Option<String>]) {
   resp::write_array_header(out, expelled.len());
   for e in expelled {
      resp::write_opt_bulk_ref(out, e.as_deref());
   }
}

fn incr_many(
   store: &Store,
   key: &str,
   incs: &[(&str, u64)],
) -> Result<Vec<Option<String>>, &'static str> {
   store
      .sketch_write(key, |s| {
         let t = s.topk_mut()?;
         Ok(incs.iter().map(|(item, n)| t.incr_by(item, *n)).collect())
      })?
      .ok_or(ERR_NO_KEY)
}

/// Replies, per item, with the leader it expelled (or nil).
pub fn add(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, items @ ..] = parts else {
      return resp::write_wrong_args(out, "topk.add");
   };
   if items.is_empty() {
      return resp::write_wrong_args(out, "topk.add");
   }
   let incs: Vec<(&str, u64)> = items.iter().map(|i| (*i, 1)).collect();
   reply(out, incr_many(store, key, &incs), |out, v| {
      write_expelled(out, &v)
   });
}

pub fn incrby(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, pairs @ ..] = parts else {
      return resp::write_wrong_args(out, "topk.incrby");
   };
   if pairs.is_empty() || !pairs.len().is_multiple_of(2) {
      return resp::write_wrong_args(out, "topk.incrby");
   }
   let r = pairs
      .as_chunks::<2>()
      .0
      .iter()
      .map(|&[item, count]| Ok((item, args::uint(count)?)))
      .collect::<Result<Vec<(&str, u64)>, &'static str>>()
      .and_then(|incs| incr_many(store, key, &incs));
   reply(out, r, |out, v| write_expelled(out, &v));
}

pub fn query(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, items @ ..] = parts else {
      return resp::write_wrong_args(out, "topk.query");
   };
   let r = store
      .sketch_read(key, |s| {
         let t = s.topk()?;
         Ok(items.iter().map(|i| t.contains(i)).collect::<Vec<bool>>())
      })
      .and_then(|v| v.ok_or(ERR_NO_KEY));
   reply(out, r, |out, v| write_bools(out, &v));
}

pub fn count(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, items @ ..] = parts else {
      return resp::write_wrong_args(out, "topk.count");
   };
   let r = store
      .sketch_read(key, |s| {
         let t = s.topk()?;
         Ok(items
            .iter()
            .map(|i| t.count(i) as i64)
            .collect::<Vec<i64>>())
      })
      .and_then(|v| v.ok_or(ERR_NO_KEY));
   reply(out, r, |out, v| write_ints(out, &v));
}

/// `TOPK.LIST key [WITHCOUNT]`
pub fn list(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let (key, withcount) = match parts {
      [_, key] => (*key, false),
      [_, key, w] if eq(w, "WITHCOUNT") => (*key, true),
      _ => return resp::write_wrong_args(out, "topk.list"),
   };
   let r = store
      .sketch_read(key, |s| Ok(s.topk()?.list()))
      .and_then(|v| v.ok_or(ERR_NO_KEY));
   reply(out, r, |out, leaders| {
      resp::write_array_header(out, leaders.len() * if withcount { 2 } else { 1 });
      for (name, c) in leaders {
         resp::write_bulk(out, &name);
         if withcount {
            resp::write_integer(out, c as i64);
         }
      }
   });
}

pub fn info(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key] = parts else {
      return resp::write_wrong_args(out, "topk.info");
   };
   let r = store
      .sketch_read(key, |s| Ok(s.topk()?.params()))
      .and_then(|v| v.ok_or(ERR_NOT_FOUND));
   reply(out, r, |out, (k, width, depth, decay)| {
      resp::write_array_header(out, 8);
      resp::write_bulk(out, "k");
      resp::write_integer(out, k as i64);
      resp::write_bulk(out, "width");
      resp::write_integer(out, width as i64);
      resp::write_bulk(out, "depth");
      resp::write_integer(out, depth as i64);
      resp::write_bulk(out, "decay");
      resp::write_float(out, decay);
   });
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
   fn topk_command_flow() {
      let store = Store::new();
      assert_eq!(
         run(
            reserve,
            &["TOPK.RESERVE", "t", "2", "50", "4", "0.9"],
            &store
         ),
         "+OK\r\n"
      );
      assert_eq!(
         run(add, &["TOPK.ADD", "t", "a", "b"], &store),
         "*2\r\n$-1\r\n$-1\r\n"
      );
      run(incrby, &["TOPK.INCRBY", "t", "a", "10"], &store);
      assert_eq!(
         run(query, &["TOPK.QUERY", "t", "a", "zz"], &store),
         "*2\r\n:1\r\n:0\r\n"
      );
      assert!(run(list, &["TOPK.LIST", "t", "WITHCOUNT"], &store).starts_with("*4\r\n$1\r\na\r\n"));
      assert!(run(add, &["TOPK.ADD", "missing", "a"], &store).starts_with("-ERR TopK"));
   }
}
