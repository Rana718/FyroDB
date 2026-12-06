//! `CF.RESERVE CF.ADD CF.ADDNX CF.INSERT CF.INSERTNX CF.EXISTS CF.MEXISTS
//! CF.DEL CF.COUNT CF.INFO`

use super::{items_after, reply, write_bools, write_info, write_ints};
use crate::commands::args::{self, eq};
use crate::storage::sketch::cuckoo::{
   DEFAULT_BUCKET_SIZE, DEFAULT_CAPACITY, DEFAULT_EXPANSION, DEFAULT_MAX_ITERATIONS,
};
use crate::storage::sketch::{CuckooFilter, ERR_NOT_FOUND, Sketch};
use crate::storage::store::Store;
use crate::utils::resp;

fn default_filter() -> Result<Sketch, &'static str> {
   CuckooFilter::new(
      DEFAULT_CAPACITY,
      DEFAULT_BUCKET_SIZE,
      DEFAULT_MAX_ITERATIONS,
      DEFAULT_EXPANSION,
   )
   .map(Sketch::Cuckoo)
}

/// `CF.RESERVE key capacity [BUCKETSIZE n] [MAXITERATIONS n] [EXPANSION n]`
pub fn reserve(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, capacity, opts @ ..] = parts else {
      return resp::write_wrong_args(out, "cf.reserve");
   };
   let r = (|| {
      let capacity = args::uint(capacity)?;
      let mut bucket_size = DEFAULT_BUCKET_SIZE;
      let mut max_iter = DEFAULT_MAX_ITERATIONS;
      let mut expansion = DEFAULT_EXPANSION;
      for pair in opts.chunks(2) {
         let [name, value] = pair else {
            return Err(args::ERR_SYNTAX);
         };
         let n = args::uint(value)?;
         if eq(name, "BUCKETSIZE") {
            bucket_size = n.clamp(1, 255) as u8;
         } else if eq(name, "MAXITERATIONS") {
            max_iter = n.clamp(1, u16::MAX as u64) as u16;
         } else if eq(name, "EXPANSION") {
            expansion = n.min(u16::MAX as u64) as u16;
         } else {
            return Err(args::ERR_SYNTAX);
         }
      }
      let f = CuckooFilter::new(capacity, bucket_size, max_iter, expansion)?;
      store.sketch_create(key, Sketch::Cuckoo(f))
   })();
   reply(out, r, |out, ()| resp::write_ok(out));
}

pub fn add(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, item] = parts else {
      return resp::write_wrong_args(out, "cf.add");
   };
   let r = store.sketch_upsert(key, default_filter, |s| {
      s.cuckoo_mut()?.add(item.as_bytes())
   });
   reply(out, r, |out, ()| resp::write_integer(out, 1));
}

pub fn addnx(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, item] = parts else {
      return resp::write_wrong_args(out, "cf.addnx");
   };
   let r = store.sketch_upsert(key, default_filter, |s| {
      s.cuckoo_mut()?.add_nx(item.as_bytes())
   });
   reply(out, r, |out, b| resp::write_integer(out, b as i64));
}

/// Per-item codes: 1 added, 0 already present (NX only), -1 filter full.
fn insert_generic(parts: &[&str], store: &Store, out: &mut Vec<u8>, nx: bool, name: &str) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, name);
   };
   let r = (|| {
      let (opts, items) = items_after(rest)?;
      let mut capacity = DEFAULT_CAPACITY;
      let mut nocreate = false;
      let mut i = 0;
      while i < opts.len() {
         if eq(opts[i], "CAPACITY") {
            capacity = args::uint(opts.get(i + 1).ok_or(args::ERR_SYNTAX)?)?;
            i += 2;
         } else if eq(opts[i], "NOCREATE") {
            nocreate = true;
            i += 1;
         } else {
            return Err(args::ERR_SYNTAX);
         }
      }
      let apply = |s: &mut Sketch| -> Result<Vec<i64>, &'static str> {
         let f = s.cuckoo_mut()?;
         Ok(items
            .iter()
            .map(|item| {
               let r = if nx {
                  f.add_nx(item.as_bytes())
               } else {
                  f.add(item.as_bytes()).map(|_| true)
               };
               match r {
                  Ok(true) => 1,
                  Ok(false) => 0,
                  Err(_) => -1,
               }
            })
            .collect())
      };
      if nocreate {
         return store.sketch_write(key, apply)?.ok_or(ERR_NOT_FOUND);
      }
      store.sketch_upsert(
         key,
         || {
            CuckooFilter::new(
               capacity,
               DEFAULT_BUCKET_SIZE,
               DEFAULT_MAX_ITERATIONS,
               DEFAULT_EXPANSION,
            )
            .map(Sketch::Cuckoo)
         },
         apply,
      )
   })();
   reply(out, r, |out, v| write_ints(out, &v));
}

pub fn insert(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   insert_generic(parts, store, out, false, "cf.insert");
}

pub fn insertnx(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   insert_generic(parts, store, out, true, "cf.insertnx");
}

fn exists_many(store: &Store, key: &str, items: &[&str]) -> Result<Vec<bool>, &'static str> {
   Ok(store
      .sketch_read(key, |s| {
         let f = s.cuckoo()?;
         Ok(items.iter().map(|i| f.contains(i.as_bytes())).collect())
      })?
      .unwrap_or_else(|| vec![false; items.len()]))
}

pub fn exists(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, item] = parts else {
      return resp::write_wrong_args(out, "cf.exists");
   };
   reply(out, exists_many(store, key, &[item]), |out, v| {
      resp::write_integer(out, v[0] as i64)
   });
}

pub fn mexists(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, items @ ..] = parts else {
      return resp::write_wrong_args(out, "cf.mexists");
   };
   if items.is_empty() {
      return resp::write_wrong_args(out, "cf.mexists");
   }
   reply(out, exists_many(store, key, items), |out, v| {
      write_bools(out, &v)
   });
}

pub fn del(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, item] = parts else {
      return resp::write_wrong_args(out, "cf.del");
   };
   let r = store
      .sketch_write(key, |s| Ok(s.cuckoo_mut()?.delete(item.as_bytes())))
      .and_then(|r| r.ok_or(ERR_NOT_FOUND));
   reply(out, r, |out, b| resp::write_integer(out, b as i64));
}

pub fn count(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, item] = parts else {
      return resp::write_wrong_args(out, "cf.count");
   };
   let r = store.sketch_read(key, |s| Ok(s.cuckoo()?.count(item.as_bytes())));
   reply(out, r, |out, n| {
      resp::write_integer(out, n.unwrap_or(0) as i64)
   });
}

pub fn info(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key] = parts else {
      return resp::write_wrong_args(out, "cf.info");
   };
   let r = store
      .sketch_read(key, |s| Ok(s.cuckoo()?.info()))
      .and_then(|i| i.ok_or(ERR_NOT_FOUND));
   reply(out, r, |out, i| {
      write_info(
         out,
         &[
            ("Size", i.size as i64),
            ("Number of buckets", i.buckets as i64),
            ("Number of filters", i.filters as i64),
            ("Number of items inserted", i.inserted as i64),
            ("Number of items deleted", i.deleted as i64),
            ("Bucket size", i.bucket_size as i64),
            ("Expansion rate", i.expansion as i64),
            ("Max iterations", i.max_iterations as i64),
         ],
      )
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
   fn cuckoo_command_flow() {
      let store = Store::new();
      assert_eq!(
         run(
            reserve,
            &["CF.RESERVE", "c", "64", "BUCKETSIZE", "4"],
            &store
         ),
         "+OK\r\n"
      );
      assert_eq!(run(add, &["CF.ADD", "c", "x"], &store), ":1\r\n");
      assert_eq!(run(addnx, &["CF.ADDNX", "c", "x"], &store), ":0\r\n");
      assert_eq!(run(count, &["CF.COUNT", "c", "x"], &store), ":1\r\n");
      assert_eq!(
         run(insertnx, &["CF.INSERTNX", "c", "ITEMS", "x", "y"], &store),
         "*2\r\n:0\r\n:1\r\n"
      );
      assert_eq!(run(del, &["CF.DEL", "c", "x"], &store), ":1\r\n");
      assert_eq!(run(exists, &["CF.EXISTS", "c", "x"], &store), ":0\r\n");
      assert!(run(del, &["CF.DEL", "missing", "x"], &store).starts_with("-ERR not found"));
      assert!(run(info, &["CF.INFO", "c"], &store).starts_with("*16\r\n"));
   }
}
