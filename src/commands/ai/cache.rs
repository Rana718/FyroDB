//! Semantic LLM cache RESP commands (`AI.CACHE.{LOOKUP,STORE,INVALIDATE,BLOCK,FLUSH,STATS}`).
//! Shares entries with the HTTP proxy partitioned by `(tenant, scope)`.

use super::{Opts, tri, write_int_map};
use crate::commands::args;
use crate::storage::store::Store;
use crate::utils::resp;
use fyro_semcache::Lookup;
use fyro_semcache::openai::hash_str;
use std::time::Duration;

fn scope_hash(scope: &str) -> u64 {
   if scope == "-" || scope.is_empty() {
      0
   } else {
      hash_str(scope)
   }
}

pub fn lookup(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, tenant, scope, prompt, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.cache.lookup");
   };
   let o = tri!(out, Opts::parse(rest, &["THRESHOLD"], &[]));
   let threshold = tri!(out, o.float("THRESHOLD")).map(|t| t.clamp(0.0, 1.0) as f32);
   let cache = store.ai().semcache();
   match tri!(
      out,
      cache.lookup(tenant, scope_hash(scope), prompt, threshold)
   ) {
      Lookup::Hit(h) => {
         resp::write_array_header(out, 4);
         resp::write_integer(out, h.id as i64);
         resp::write_float(out, h.similarity as f64);
         resp::write_integer(out, h.exact as i64);
         resp::write_bulk_bytes(out, &h.response);
      }
      Lookup::Miss | Lookup::Blocked => resp::write_nil(out),
   }
}

pub fn store_cmd(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, tenant, scope, prompt, response, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.cache.store");
   };
   let o = tri!(out, Opts::parse(rest, &["TTL"], &[]));
   let ttl = tri!(out, o.uint("TTL")).map(Duration::from_secs);
   let cache = store.ai().semcache();
   match tri!(
      out,
      cache.store(
         tenant,
         scope_hash(scope),
         prompt,
         args::bytes(response),
         ttl
      )
   ) {
      Some(id) => resp::write_integer(out, id as i64),
      None => resp::write_nil(out),
   }
}

pub fn invalidate(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, id] = parts else {
      return resp::write_wrong_args(out, "ai.cache.invalidate");
   };
   let id = tri!(out, args::uint(id));
   resp::write_integer(out, store.ai().semcache().invalidate(id) as i64);
}

pub fn block(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, tenant, scope, prompt] = parts else {
      return resp::write_wrong_args(out, "ai.cache.block");
   };
   let n = tri!(
      out,
      store
         .ai()
         .semcache()
         .invalidate_prompt(tenant, scope_hash(scope), prompt)
   );
   resp::write_integer(out, n as i64);
}

pub fn flush(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let tenant = match parts {
      [_] => None,
      [_, t] => Some(*t),
      _ => return resp::write_wrong_args(out, "ai.cache.flush"),
   };
   resp::write_integer(out, store.ai().semcache().flush(tenant) as i64);
}

pub fn stats(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   if parts.len() != 1 {
      return resp::write_wrong_args(out, "ai.cache.stats");
   }
   let snap = store.ai().semcache().stats();
   let pairs: Vec<(&str, i64)> = snap
      .pairs()
      .into_iter()
      .map(|(k, v)| (k, v as i64))
      .collect();
   write_int_map(out, &pairs);
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn store_then_semantic_lookup() {
      let store = Store::new();
      let mut out = Vec::new();
      store_cmd(
         &[
            "AI.CACHE.STORE",
            "t",
            "gpt",
            "How do I reset my password?",
            "{\"a\":1}",
         ],
         &store,
         &mut out,
      );
      assert!(out.starts_with(b":"));
      out.clear();
      lookup(
         &[
            "AI.CACHE.LOOKUP",
            "t",
            "gpt",
            "how to reset password",
            "THRESHOLD",
            "0.8",
         ],
         &store,
         &mut out,
      );
      assert!(
         out.starts_with(b"*4\r\n"),
         "{}",
         String::from_utf8_lossy(&out)
      );
      out.clear();
      lookup(
         &["AI.CACHE.LOOKUP", "other", "gpt", "how to reset password"],
         &store,
         &mut out,
      );
      assert_eq!(out, b"$-1\r\n");
   }
}
