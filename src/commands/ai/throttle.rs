//! Rate-limit command handlers (`AI.THROTTLE{,.ADJUST,.INFO,.RESET}`);
//! unlimited dimensions return `-1`, unserviceable requests set `retry_after_ms = -1`.

use super::{Opts, tri, write_int_map};
use crate::ai::throttle::Decision;
use crate::commands::args;
use crate::storage::store::Store;
use crate::utils::resp;

fn write_decision(out: &mut Vec<u8>, d: &Decision) {
   resp::write_array_header(out, 4);
   resp::write_integer(out, d.allowed as i64);
   resp::write_integer(out, d.remaining_requests);
   resp::write_integer(out, d.remaining_tokens);
   resp::write_integer(out, d.retry_after_ms);
}

pub fn throttle(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, tenant, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.throttle");
   };
   let o = tri!(
      out,
      Opts::parse(
         rest,
         &["RPM", "TPM", "TOKENS_REQUESTED", "TOKENS"],
         &["DRYRUN"]
      )
   );
   let rpm = tri!(out, o.uint("RPM"));
   let tpm = tri!(out, o.uint("TPM"));
   let tokens = tri!(out, o.uint("TOKENS_REQUESTED"))
      .or(tri!(out, o.uint("TOKENS")))
      .unwrap_or(0);
   let d = tri!(
      out,
      store
         .ai()
         .throttle
         .check(tenant, rpm, tpm, tokens, o.flag("DRYRUN"))
   );
   write_decision(out, &d);
}

pub fn adjust(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, tenant, delta] = parts else {
      return resp::write_wrong_args(out, "ai.throttle.adjust");
   };
   let delta = tri!(out, args::int(delta));
   match store.ai().throttle.adjust(tenant, delta) {
      Some(d) => write_decision(out, &d),
      None => resp::write_nil(out),
   }
}

pub fn info(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, tenant] = parts else {
      return resp::write_wrong_args(out, "ai.throttle.info");
   };
   match store.ai().throttle.info(tenant) {
      Some((rpm, tpm, d)) => write_int_map(
         out,
         &[
            ("rpm", rpm.map_or(-1, |n| n as i64)),
            ("tpm", tpm.map_or(-1, |n| n as i64)),
            ("remaining_requests", d.remaining_requests),
            ("remaining_tokens", d.remaining_tokens),
         ],
      ),
      None => resp::write_nil(out),
   }
}

pub fn reset(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, tenant] = parts else {
      return resp::write_wrong_args(out, "ai.throttle.reset");
   };
   resp::write_integer(out, store.ai().throttle.reset(tenant) as i64);
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn reply_shape() {
      let store = Store::new();
      let mut out = Vec::new();
      throttle(
         &[
            "AI.THROTTLE",
            "t",
            "RPM",
            "500",
            "TPM",
            "200000",
            "TOKENS_REQUESTED",
            "1450",
         ],
         &store,
         &mut out,
      );
      assert_eq!(out, b"*4\r\n:1\r\n:499\r\n:198550\r\n:0\r\n");
      out.clear();
      throttle(&["AI.THROTTLE", "t"], &store, &mut out);
      assert!(out.starts_with(b"-ERR"));
   }
}
