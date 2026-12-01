//! RedisBloom-compatible probabilistic commands, one module per structure.

pub mod bloom;
pub mod cms;
pub mod cuckoo;
pub mod topk;

use crate::utils::resp;

/// Writes an `Ok` value with `w`, or the error.
pub(crate) fn reply<T>(
   out: &mut Vec<u8>,
   r: Result<T, &'static str>,
   w: impl FnOnce(&mut Vec<u8>, T),
) {
   match r {
      Ok(v) => w(out, v),
      Err(e) => resp::write_store_err(out, e),
   }
}

pub(crate) fn write_bools(out: &mut Vec<u8>, v: &[bool]) {
   resp::write_array_header(out, v.len());
   for &b in v {
      resp::write_integer(out, b as i64);
   }
}

pub(crate) fn write_ints(out: &mut Vec<u8>, v: &[i64]) {
   resp::write_array_header(out, v.len());
   for &n in v {
      resp::write_integer(out, n);
   }
}

/// Flat `name, value` info reply.
pub(crate) fn write_info(out: &mut Vec<u8>, pairs: &[(&str, i64)]) {
   resp::write_array_header(out, pairs.len() * 2);
   for (k, v) in pairs {
      resp::write_bulk(out, k);
      resp::write_integer(out, *v);
   }
}

/// The values after an `ITEMS` keyword, which must be present and non-empty.
pub(crate) fn items_after<'a>(
   args: &'a [&'a str],
) -> Result<(&'a [&'a str], &'a [&'a str]), &'static str> {
   let pos = args
      .iter()
      .position(|a| a.eq_ignore_ascii_case("ITEMS"))
      .ok_or("ERR ITEMS keyword is required")?;
   let items = &args[pos + 1..];
   if items.is_empty() {
      return Err("ERR wrong number of arguments: no items");
   }
   Ok((&args[..pos], items))
}
