//! Command handlers for `AI.IDEMPOTENT`, `AI.IDEMPOTENT.COMPLETE`, and `AI.IDEMPOTENT.RELEASE`.

use super::{Opts, tri};
use crate::ai::idempotency::Acquire;
use crate::commands::args::TimeUnit;
use crate::storage::store::Store;
use crate::utils::resp;

const DEFAULT_TTL_SECS: &str = "86400";
const PENDING: &str = "PENDING";

fn deadline(secs: Option<&str>) -> Result<u64, &'static str> {
   TimeUnit::Seconds.positive_deadline(secs.unwrap_or(DEFAULT_TTL_SECS))
}

pub fn acquire(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.idempotent");
   };
   let o = tri!(out, Opts::parse(rest, &["TTL", "SET_IF_NONE"], &[]));
   let at = tri!(out, deadline(o.get("TTL")));
   let value = o.get("SET_IF_NONE").unwrap_or(PENDING);
   match tri!(out, store.idempotent_acquire(key, value, at)) {
      Acquire::Acquired => {
         resp::write_array_header(out, 2);
         resp::write_integer(out, 1);
         resp::write_nil(out);
      }
      Acquire::Exists(v) => {
         resp::write_array_header(out, 2);
         resp::write_integer(out, 0);
         resp::write_bulk_bytes(out, v.as_bytes());
      }
   }
}

pub fn complete(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, result, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.idempotent.complete");
   };
   let o = tri!(out, Opts::parse(rest, &["TTL"], &[]));
   let at = match o.get("TTL") {
      Some(s) => tri!(out, TimeUnit::Seconds.positive_deadline(s)),
      None => 0,
   };
   resp::write_integer(
      out,
      tri!(out, store.idempotent_complete(key, result, at)) as i64,
   );
}

pub fn release(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.idempotent.release");
   };
   let o = tri!(out, Opts::parse(rest, &["IFEQ"], &[]));
   resp::write_integer(out, store.idempotent_release(key, o.get("IFEQ")) as i64);
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn acquire_then_exists() {
      let store = Store::new();
      let mut out = Vec::new();
      acquire(
         &[
            "AI.IDEMPOTENT",
            "tool:42",
            "TTL",
            "3600",
            "SET_IF_NONE",
            "running",
         ],
         &store,
         &mut out,
      );
      assert_eq!(out, b"*2\r\n:1\r\n$-1\r\n");
      out.clear();
      acquire(&["AI.IDEMPOTENT", "tool:42"], &store, &mut out);
      assert_eq!(out, b"*2\r\n:0\r\n$7\r\nrunning\r\n");
   }
}
