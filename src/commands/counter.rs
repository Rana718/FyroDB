//! `INCREX key delta [MIN min] [MAX max] [EX s | PX ms | EXAT ts | PXAT ms]
//! [RENEW] [SATURATE]`
//!
//! Atomic bounded increment with an expiring window. Replies with
//! `[value, applied, pttl]`: `applied` is 0 when the bound rejected the
//! increment (the counter is left unchanged), `pttl` is -1 for no expiry
//! and -2 when the key does not exist.

use super::args::{self, TimeUnit, eq};
use crate::storage::counter::IncrExOpts;
use crate::storage::store::Store;
use crate::utils::resp;

fn parse(rest: &[&str]) -> Result<IncrExOpts, &'static str> {
   let mut o = IncrExOpts::default();
   let mut i = 0;
   while i < rest.len() {
      let opt = rest[i];
      let value = || rest.get(i + 1).copied().ok_or(args::ERR_SYNTAX);
      if eq(opt, "MIN") {
         o.min = Some(args::int(value()?)?);
         i += 2;
      } else if eq(opt, "MAX") {
         o.max = Some(args::int(value()?)?);
         i += 2;
      } else if let Some(unit) = TimeUnit::from_option(opt) {
         if o.expire_at.is_some() {
            return Err(args::ERR_SYNTAX);
         }
         o.expire_at = Some(unit.positive_deadline(value()?)?);
         i += 2;
      } else if eq(opt, "RENEW") {
         o.renew = true;
         i += 1;
      } else if eq(opt, "SATURATE") {
         o.saturate = true;
         i += 1;
      } else {
         return Err(args::ERR_SYNTAX);
      }
   }
   Ok(o)
}

pub fn increx(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, delta, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "increx");
   };
   let result = args::int(delta)
      .and_then(|d| Ok((d, parse(rest)?)))
      .and_then(|(d, o)| store.increx(key, d, o));
   match result {
      Ok(r) => {
         resp::write_array_header(out, 3);
         resp::write_integer(out, r.value);
         resp::write_integer(out, r.applied as i64);
         resp::write_integer(out, r.pttl);
      }
      Err(e) => resp::write_store_err(out, e),
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn replies_value_applied_and_ttl() {
      let store = Store::new();
      let mut out = Vec::new();
      increx(
         &["INCREX", "k", "3", "MAX", "5", "EX", "60"],
         &store,
         &mut out,
      );
      assert!(out.starts_with(b"*3\r\n:3\r\n:1\r\n:"));
      out.clear();
      increx(&["INCREX", "k", "3", "MAX", "5"], &store, &mut out);
      assert!(out.starts_with(b"*3\r\n:3\r\n:0\r\n"));
      out.clear();
      increx(&["INCREX", "k", "1", "BOGUS"], &store, &mut out);
      assert!(out.starts_with(b"-"));
   }
}
