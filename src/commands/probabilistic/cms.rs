//! `CMS.INITBYDIM CMS.INITBYPROB CMS.INCRBY CMS.QUERY CMS.MERGE CMS.INFO`

use super::{reply, write_info, write_ints};
use crate::commands::args::{self, eq};
use crate::storage::sketch::{CountMinSketch, ERR_NOT_FOUND, Sketch};
use crate::storage::store::Store;
use crate::utils::resp;

pub fn initbydim(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, width, depth] = parts else {
      return resp::write_wrong_args(out, "cms.initbydim");
   };
   let r = (|| {
      let w = args::uint(width)?.min(u32::MAX as u64) as u32;
      let d = args::uint(depth)?.min(u32::MAX as u64) as u32;
      store.sketch_create(key, Sketch::Cms(CountMinSketch::new(w, d)?))
   })();
   reply(out, r, |out, ()| resp::write_ok(out));
}

pub fn initbyprob(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, error, prob] = parts else {
      return resp::write_wrong_args(out, "cms.initbyprob");
   };
   let r = (|| {
      let cms = CountMinSketch::by_prob(args::float(error)?, args::float(prob)?)?;
      store.sketch_create(key, Sketch::Cms(cms))
   })();
   reply(out, r, |out, ()| resp::write_ok(out));
}

/// `CMS.INCRBY key item increment [item increment ...]` → new estimates.
pub fn incrby(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, pairs @ ..] = parts else {
      return resp::write_wrong_args(out, "cms.incrby");
   };
   if pairs.is_empty() || !pairs.len().is_multiple_of(2) {
      return resp::write_wrong_args(out, "cms.incrby");
   }
   let r = (|| {
      let incs = pairs
         .as_chunks::<2>()
         .0
         .iter()
         .map(|&[item, count]| {
            Ok((
               item,
               args::uint(count).map_err(|_| "ERR CMS: Cannot parse number")?,
            ))
         })
         .collect::<Result<Vec<(&str, u64)>, &'static str>>()?;
      store
         .sketch_write(key, |s| {
            let cms = s.cms_mut()?;
            Ok(incs
               .iter()
               .map(|(item, n)| cms.incr_by(item.as_bytes(), *n) as i64)
               .collect::<Vec<i64>>())
         })?
         .ok_or("ERR CMS: key does not exist")
   })();
   reply(out, r, |out, v| write_ints(out, &v));
}

pub fn query(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, items @ ..] = parts else {
      return resp::write_wrong_args(out, "cms.query");
   };
   if items.is_empty() {
      return resp::write_wrong_args(out, "cms.query");
   }
   let r = store
      .sketch_read(key, |s| {
         let cms = s.cms()?;
         Ok(items
            .iter()
            .map(|i| cms.query(i.as_bytes()) as i64)
            .collect::<Vec<i64>>())
      })
      .and_then(|v| v.ok_or("ERR CMS: key does not exist"));
   reply(out, r, |out, v| write_ints(out, &v));
}

/// `CMS.MERGE destination numKeys source [source ...] [WEIGHTS w ...]`
pub fn merge(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, dest, numkeys, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "cms.merge");
   };
   let r = (|| {
      let n = args::usize_arg(numkeys)?;
      if n == 0 || rest.len() < n {
         return Err("ERR CMS: wrong number of keys");
      }
      let (sources, tail) = rest.split_at(n);
      let weights: Vec<i64> = match tail {
         [] => vec![1; n],
         [kw, ws @ ..] if eq(kw, "WEIGHTS") && ws.len() == n => {
            ws.iter().map(|w| args::int(w)).collect::<Result<_, _>>()?
         }
         _ => return Err(args::ERR_SYNTAX),
      };
      let first_dims = store
         .sketch_read(sources[0], |s| Ok(s.cms()?.dims()))?
         .ok_or(ERR_NOT_FOUND)?;
      let (w, d) = first_dims;
      if let Some((dw, dd)) = store.sketch_read(dest, |s| Ok(s.cms()?.dims()))?
         && (dw, dd) != (w, d)
      {
         return Err("ERR CMS: width/depth is not equal");
      }
      let mut merged = CountMinSketch::new(w, d)?;
      let mut accum = vec![0i128; merged.cell_count()];
      let mut total_acc = 0i128;
      for (src, weight) in sources.iter().zip(weights) {
         store
            .sketch_read(src, |s| {
               let cms = s.cms()?;
               if cms.dims() != (w, d) {
                  return Err("ERR CMS: width/depth is not equal");
               }
               CountMinSketch::merge_accumulate(&mut accum, &mut total_acc, cms, weight);
               Ok(())
            })?
            .ok_or(ERR_NOT_FOUND)?;
      }
      merged.finish_merge(&accum, total_acc);
      store.sketch_store(dest, Sketch::Cms(merged))
   })();
   reply(out, r, |out, ()| resp::write_ok(out));
}

pub fn info(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key] = parts else {
      return resp::write_wrong_args(out, "cms.info");
   };
   let r = store
      .sketch_read(key, |s| {
         let cms = s.cms()?;
         Ok((cms.dims(), cms.total()))
      })
      .and_then(|v| v.ok_or(ERR_NOT_FOUND));
   reply(out, r, |out, ((w, d), total)| {
      write_info(
         out,
         &[
            ("width", w as i64),
            ("depth", d as i64),
            ("count", total as i64),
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
   fn cms_command_flow() {
      let store = Store::new();
      assert_eq!(
         run(initbydim, &["CMS.INITBYDIM", "a", "100", "5"], &store),
         "+OK\r\n"
      );
      assert_eq!(
         run(initbyprob, &["CMS.INITBYPROB", "b", "0.01", "0.01"], &store),
         "+OK\r\n"
      );
      assert_eq!(
         run(incrby, &["CMS.INCRBY", "a", "x", "3", "y", "1"], &store),
         "*2\r\n:3\r\n:1\r\n"
      );
      assert_eq!(
         run(query, &["CMS.QUERY", "a", "x", "nope"], &store),
         "*2\r\n:3\r\n:0\r\n"
      );
      assert_eq!(
         run(
            merge,
            &["CMS.MERGE", "m", "2", "a", "a", "WEIGHTS", "1", "2"],
            &store
         ),
         "+OK\r\n"
      );
      assert_eq!(run(query, &["CMS.QUERY", "m", "x"], &store), "*1\r\n:9\r\n");
      assert!(run(merge, &["CMS.MERGE", "m", "1", "b"], &store).starts_with('-'));
      assert!(run(info, &["CMS.INFO", "a"], &store).starts_with("*6\r\n"));
   }
}
