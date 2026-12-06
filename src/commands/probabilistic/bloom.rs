//! `BF.RESERVE BF.ADD BF.MADD BF.INSERT BF.EXISTS BF.MEXISTS BF.INFO BF.CARD`

use super::{items_after, reply, write_bools, write_info};
use crate::commands::args::{self, eq};
use crate::storage::sketch::bloom::{DEFAULT_CAPACITY, DEFAULT_ERROR, DEFAULT_EXPANSION};
use crate::storage::sketch::{ScalableBloom, Sketch};
use crate::storage::store::Store;
use crate::utils::resp;

fn default_filter() -> Result<Sketch, &'static str> {
   ScalableBloom::new(DEFAULT_ERROR, DEFAULT_CAPACITY, DEFAULT_EXPANSION).map(Sketch::Bloom)
}

/// `BF.RESERVE key error_rate capacity [EXPANSION n] [NONSCALING]`
pub fn reserve(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, error, capacity, opts @ ..] = parts else {
      return resp::write_wrong_args(out, "bf.reserve");
   };
   let r = (|| {
      let error = args::float(error)?;
      let capacity = args::uint(capacity)?;
      let mut expansion = DEFAULT_EXPANSION;
      let mut i = 0;
      while i < opts.len() {
         if eq(opts[i], "NONSCALING") {
            expansion = 0;
            i += 1;
         } else if eq(opts[i], "EXPANSION") {
            let n = args::uint(opts.get(i + 1).ok_or(args::ERR_SYNTAX)?)?;
            if n == 0 {
               return Err("ERR expansion should be greater or equal to 1");
            }
            expansion = n.min(u32::MAX as u64) as u32;
            i += 2;
         } else {
            return Err(args::ERR_SYNTAX);
         }
      }
      let bloom = ScalableBloom::new(error, capacity, expansion)?;
      store.sketch_create(key, Sketch::Bloom(bloom))
   })();
   reply(out, r, |out, ()| resp::write_ok(out));
}

fn add_many(
   store: &Store,
   key: &str,
   items: &[&str],
   create: impl Fn() -> Result<Sketch, &'static str>,
) -> Result<Vec<Result<bool, &'static str>>, &'static str> {
   store.sketch_upsert(key, create, |s| {
      let b = s.bloom_mut()?;
      Ok(items.iter().map(|i| b.add(i.as_bytes())).collect())
   })
}

fn write_add_results(out: &mut Vec<u8>, results: Vec<Result<bool, &'static str>>) {
   resp::write_array_header(out, results.len());
   for r in results {
      match r {
         Ok(b) => resp::write_integer(out, b as i64),
         Err(e) => resp::write_store_err(out, e),
      }
   }
}

pub fn add(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, item] = parts else {
      return resp::write_wrong_args(out, "bf.add");
   };
   let r = store.sketch_upsert(key, default_filter, |s| s.bloom_mut()?.add(item.as_bytes()));
   reply(out, r, |out, b| resp::write_integer(out, b as i64));
}

pub fn madd(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, items @ ..] = parts else {
      return resp::write_wrong_args(out, "bf.madd");
   };
   if items.is_empty() {
      return resp::write_wrong_args(out, "bf.madd");
   }
   reply(
      out,
      add_many(store, key, items, default_filter),
      write_add_results,
   );
}

/// `BF.INSERT key [CAPACITY c] [ERROR e] [EXPANSION n] [NOCREATE]
/// [NONSCALING] ITEMS item ...`
pub fn insert(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "bf.insert");
   };
   let r = (|| {
      let (opts, items) = items_after(rest)?;
      let mut capacity = DEFAULT_CAPACITY;
      let mut error = DEFAULT_ERROR;
      let mut expansion = DEFAULT_EXPANSION;
      let mut nocreate = false;
      let mut i = 0;
      while i < opts.len() {
         let opt = opts[i];
         let next = opts.get(i + 1).copied();
         if eq(opt, "CAPACITY") {
            capacity = args::uint(next.ok_or(args::ERR_SYNTAX)?)?;
            i += 1;
         } else if eq(opt, "ERROR") {
            error = args::float(next.ok_or(args::ERR_SYNTAX)?)?;
            i += 1;
         } else if eq(opt, "EXPANSION") {
            expansion = args::uint(next.ok_or(args::ERR_SYNTAX)?)?.clamp(1, u32::MAX as u64) as u32;
            i += 1;
         } else if eq(opt, "NOCREATE") {
            nocreate = true;
         } else if eq(opt, "NONSCALING") {
            expansion = 0;
         } else {
            return Err(args::ERR_SYNTAX);
         }
         i += 1;
      }
      if nocreate {
         return store
            .sketch_write(key, |s| {
               let b = s.bloom_mut()?;
               Ok(items.iter().map(|i| b.add(i.as_bytes())).collect())
            })?
            .ok_or(crate::storage::sketch::ERR_NOT_FOUND);
      }
      add_many(store, key, items, || {
         ScalableBloom::new(error, capacity, expansion).map(Sketch::Bloom)
      })
   })();
   reply(out, r, write_add_results);
}

fn exists_many(store: &Store, key: &str, items: &[&str]) -> Result<Vec<bool>, &'static str> {
   Ok(store
      .sketch_read(key, |s| {
         let b = s.bloom()?;
         Ok(items.iter().map(|i| b.contains(i.as_bytes())).collect())
      })?
      .unwrap_or_else(|| vec![false; items.len()]))
}

pub fn exists(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, item] = parts else {
      return resp::write_wrong_args(out, "bf.exists");
   };
   reply(out, exists_many(store, key, &[item]), |out, v| {
      resp::write_integer(out, v[0] as i64)
   });
}

pub fn mexists(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, items @ ..] = parts else {
      return resp::write_wrong_args(out, "bf.mexists");
   };
   if items.is_empty() {
      return resp::write_wrong_args(out, "bf.mexists");
   }
   reply(out, exists_many(store, key, items), |out, v| {
      write_bools(out, &v)
   });
}

pub fn card(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key] = parts else {
      return resp::write_wrong_args(out, "bf.card");
   };
   let r = store.sketch_read(key, |s| Ok(s.bloom()?.items()));
   reply(out, r, |out, n| {
      resp::write_integer(out, n.unwrap_or(0) as i64)
   });
}

/// `BF.INFO key [CAPACITY | SIZE | FILTERS | ITEMS | EXPANSION]`
pub fn info(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let (key, field) = match parts {
      [_, key] => (*key, None),
      [_, key, f] => (*key, Some(*f)),
      _ => return resp::write_wrong_args(out, "bf.info"),
   };
   let r = store
      .sketch_read(key, |s| Ok(s.bloom()?.info()))
      .and_then(|i| i.ok_or(crate::storage::sketch::ERR_NOT_FOUND));
   reply(out, r, |out, i| {
      let expansion = i.expansion.map_or(-1, |e| e as i64);
      let all = [
         ("Capacity", i.capacity as i64),
         ("Size", i.size as i64),
         ("Number of filters", i.filters as i64),
         ("Number of items inserted", i.items as i64),
         ("Expansion rate", expansion),
      ];
      let pick = match field {
         None => return write_info(out, &all),
         Some(f) if eq(f, "CAPACITY") => all[0].1,
         Some(f) if eq(f, "SIZE") => all[1].1,
         Some(f) if eq(f, "FILTERS") => all[2].1,
         Some(f) if eq(f, "ITEMS") => all[3].1,
         Some(f) if eq(f, "EXPANSION") => all[4].1,
         Some(_) => return resp::write_err(out, "Invalid information value"),
      };
      resp::write_array_header(out, 1);
      resp::write_integer(out, pick);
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
   fn bloom_command_flow() {
      let store = Store::new();
      assert_eq!(
         run(reserve, &["BF.RESERVE", "b", "0.01", "100"], &store),
         "+OK\r\n"
      );
      assert!(
         run(reserve, &["BF.RESERVE", "b", "0.01", "100"], &store).starts_with("-ERR item exists")
      );
      assert_eq!(run(add, &["BF.ADD", "b", "x"], &store), ":1\r\n");
      assert_eq!(run(add, &["BF.ADD", "b", "x"], &store), ":0\r\n");
      assert_eq!(
         run(madd, &["BF.MADD", "b", "x", "y"], &store),
         "*2\r\n:0\r\n:1\r\n"
      );
      assert_eq!(
         run(mexists, &["BF.MEXISTS", "b", "x", "zz"], &store),
         "*2\r\n:1\r\n:0\r\n"
      );
      assert_eq!(run(card, &["BF.CARD", "b"], &store), ":2\r\n");
      assert!(
         run(
            insert,
            &["BF.INSERT", "nb", "NOCREATE", "ITEMS", "a"],
            &store
         )
         .starts_with("-ERR not found")
      );
      assert_eq!(
         run(
            insert,
            &["BF.INSERT", "nb", "CAPACITY", "10", "ITEMS", "a"],
            &store
         ),
         "*1\r\n:1\r\n"
      );
      assert!(run(info, &["BF.INFO", "b"], &store).starts_with("*10\r\n"));
   }
}
