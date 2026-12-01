//! `XNACK key group consumer id [id ...] [RETRYCOUNT count]`
//!
//! Negative acknowledgement: releases entries the consumer owns so the next
//! `XREADGROUP ... >` (by any consumer) receives them immediately, before
//! new entries. Replies with the number of entries released.

use super::args;
use crate::storage::store::Store;
use crate::storage::stream::NackMode;
use crate::utils::resp;

pub fn xnack(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, group, consumer, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "xnack");
   };
   let (ids, mode) = match rest {
      [ids @ .., kw, n] if args::eq(kw, "RETRYCOUNT") => match args::uint(n) {
         Ok(n) => (ids, NackMode::RetryCount(n)),
         Err(e) => return resp::write_store_err(out, e),
      },
      ids => (ids, NackMode::Keep),
   };
   if ids.is_empty() {
      return resp::write_wrong_args(out, "xnack");
   }
   match store.xnack(key, group, consumer, ids, mode) {
      Ok(n) => resp::write_integer(out, n as i64),
      Err(e) => resp::write_store_err(out, e),
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn releases_owned_entries() {
      let store = Store::new();
      store.xadd("s", "1-0", &[("k", "v")], None, false).unwrap();
      store.xgroup_create("s", "g", "0", false).unwrap();
      store.xreadgroup("s", "g", "c", None, 10, false).unwrap();
      let mut out = Vec::new();
      xnack(
         &["XNACK", "s", "g", "c", "1-0", "RETRYCOUNT", "0"],
         &store,
         &mut out,
      );
      assert_eq!(out, b":1\r\n");
      let again = store.xreadgroup("s", "g", "d", None, 10, false).unwrap();
      assert_eq!(again.len(), 1);
   }
}
