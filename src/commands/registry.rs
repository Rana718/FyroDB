//! One table for every extension command (Redis 7.4/8 parity, vector sets,
//! probabilistic structures, `AI.*`). Each entry carries its handler and
//! the metadata the server needs elsewhere, so adding a command is one
//! line here instead of edits across dispatch, cluster routing, replica
//! write protection and replication capture:
//!
//! - `keys` — which arguments are keys (cluster slot routing, `CROSSSLOT`)
//! - `write` — rejected on replicas / under memory pressure
//! - `capture` — the dispatcher records the key(s) for replication; off for
//!   commands that touch derived keys and record those themselves
//! - `atomic` — runs under the exclusive command guard (multi-key steps)

use super::{ai, batch, counter, hash_ttl, probabilistic as prob, vset, xnack};
use crate::storage::store::Store;
use std::collections::HashMap;
use std::sync::OnceLock;

pub type Handler = fn(&[&str], &Store, &mut Vec<u8>);

/// Key positions, relative to the arguments after the command name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Keys {
   None,
   First,
   FirstTwo,
   /// `numkeys key [key ...] ...`
   NumKeys,
   /// `dest numkeys key [key ...] ...`
   DestNumKeys,
}

#[derive(Clone, Copy)]
pub struct Spec {
   pub name: &'static str,
   pub handler: Handler,
   pub keys: Keys,
   pub write: bool,
   pub capture: bool,
   pub atomic: bool,
}

#[derive(Clone, Copy)]
enum Kind {
   /// Read-only.
   R,
   /// Write; the dispatcher captures the key arguments.
   W,
   /// Write; the command records its own (derived) keys.
   Ws,
   /// Like `Ws`, under the exclusive guard.
   Wsa,
   /// Like `W`, under the exclusive guard.
   Wa,
}

const fn spec(name: &'static str, handler: Handler, keys: Keys, kind: Kind) -> Spec {
   let (write, capture, atomic) = match kind {
      Kind::R => (false, false, false),
      Kind::W => (true, true, false),
      Kind::Ws => (true, false, false),
      Kind::Wsa => (true, false, true),
      Kind::Wa => (true, true, true),
   };
   Spec {
      name,
      handler,
      keys,
      write,
      capture,
      atomic,
   }
}

use Keys::{DestNumKeys, First, FirstTwo, NumKeys};
use Kind::{R, W, Wa, Ws, Wsa};

static TABLE: &[Spec] = &[
   // Hash field expiration (Redis 7.4 / 8)
   spec("HEXPIRE", hash_ttl::hexpire, First, W),
   spec("HPEXPIRE", hash_ttl::hpexpire, First, W),
   spec("HEXPIREAT", hash_ttl::hexpireat, First, W),
   spec("HPEXPIREAT", hash_ttl::hpexpireat, First, W),
   spec("HTTL", hash_ttl::httl, First, R),
   spec("HPTTL", hash_ttl::hpttl, First, R),
   spec("HEXPIRETIME", hash_ttl::hexpiretime, First, R),
   spec("HPEXPIRETIME", hash_ttl::hpexpiretime, First, R),
   spec("HPERSIST", hash_ttl::hpersist, First, W),
   spec("HGETDEL", hash_ttl::hgetdel, First, W),
   spec("HGETEX", hash_ttl::hgetex, First, W),
   spec("HSETEX", hash_ttl::hsetex, First, W),
   // Streams
   spec("XNACK", xnack::xnack, First, W),
   // Batch primitives
   spec("INCREX", counter::increx, First, W),
   spec("LMOVEM", batch::lmovem, FirstTwo, Wa),
   spec("BLMOVEM", batch::blmovem, FirstTwo, W),
   spec("SUNIONCARD", batch::sunioncard, NumKeys, R),
   spec("SDIFFCARD", batch::sdiffcard, NumKeys, R),
   // Vector sets
   spec("VADD", vset::vadd, First, W),
   spec("VREM", vset::vrem, First, W),
   spec("VSETATTR", vset::vsetattr, First, W),
   spec("VSIM", vset::vsim, First, R),
   spec("VQUERY", vset::vquery, First, R),
   spec("VCARD", vset::vcard, First, R),
   spec("VDIM", vset::vdim, First, R),
   spec("VEMB", vset::vemb, First, R),
   spec("VGETATTR", vset::vgetattr, First, R),
   spec("VISMEMBER", vset::vismember, First, R),
   spec("VRANDMEMBER", vset::vrandmember, First, R),
   spec("VINFO", vset::vinfo, First, R),
   // Bloom
   spec("BF.RESERVE", prob::bloom::reserve, First, W),
   spec("BF.ADD", prob::bloom::add, First, W),
   spec("BF.MADD", prob::bloom::madd, First, W),
   spec("BF.INSERT", prob::bloom::insert, First, W),
   spec("BF.EXISTS", prob::bloom::exists, First, R),
   spec("BF.MEXISTS", prob::bloom::mexists, First, R),
   spec("BF.CARD", prob::bloom::card, First, R),
   spec("BF.INFO", prob::bloom::info, First, R),
   // Cuckoo
   spec("CF.RESERVE", prob::cuckoo::reserve, First, W),
   spec("CF.ADD", prob::cuckoo::add, First, W),
   spec("CF.ADDNX", prob::cuckoo::addnx, First, W),
   spec("CF.INSERT", prob::cuckoo::insert, First, W),
   spec("CF.INSERTNX", prob::cuckoo::insertnx, First, W),
   spec("CF.DEL", prob::cuckoo::del, First, W),
   spec("CF.EXISTS", prob::cuckoo::exists, First, R),
   spec("CF.MEXISTS", prob::cuckoo::mexists, First, R),
   spec("CF.COUNT", prob::cuckoo::count, First, R),
   spec("CF.INFO", prob::cuckoo::info, First, R),
   // Count-Min Sketch
   spec("CMS.INITBYDIM", prob::cms::initbydim, First, W),
   spec("CMS.INITBYPROB", prob::cms::initbyprob, First, W),
   spec("CMS.INCRBY", prob::cms::incrby, First, W),
   spec("CMS.MERGE", prob::cms::merge, DestNumKeys, Wa),
   spec("CMS.QUERY", prob::cms::query, First, R),
   spec("CMS.INFO", prob::cms::info, First, R),
   // Top-K
   spec("TOPK.RESERVE", prob::topk::reserve, First, W),
   spec("TOPK.ADD", prob::topk::add, First, W),
   spec("TOPK.INCRBY", prob::topk::incrby, First, W),
   spec("TOPK.QUERY", prob::topk::query, First, R),
   spec("TOPK.COUNT", prob::topk::count, First, R),
   spec("TOPK.LIST", prob::topk::list, First, R),
   spec("TOPK.INFO", prob::topk::info, First, R),
   // AI: rate limiting (node-local state, routed by tenant)
   spec("AI.THROTTLE", ai::throttle::throttle, First, Ws),
   spec("AI.THROTTLE.ADJUST", ai::throttle::adjust, First, Ws),
   spec("AI.THROTTLE.INFO", ai::throttle::info, First, R),
   spec("AI.THROTTLE.RESET", ai::throttle::reset, First, Ws),
   // AI: idempotency
   spec("AI.IDEMPOTENT", ai::idempotency::acquire, First, W),
   spec("AI.IDEMPOTENT.COMPLETE", ai::idempotency::complete, First, W),
   spec("AI.IDEMPOTENT.RELEASE", ai::idempotency::release, First, W),
   // AI: schema guardrails (schemas live at __fyro:schema:{name})
   spec("AI.SCHEMA.SET", ai::schema::set, First, Ws),
   spec("AI.SCHEMA.GET", ai::schema::get, First, R),
   spec("AI.SCHEMA.DEL", ai::schema::del, First, Ws),
   spec("AI.SCHEMA.LIST", ai::schema::list, Keys::None, R),
   spec("AI.SCHEMA.VALIDATE", ai::schema::validate, First, R),
   spec("AI.TOOLRESULT.SET", ai::schema::toolresult_set, FirstTwo, Ws),
   // AI: agent memory (keys aimem:{session}:*)
   spec("AI.MEMORY.APPEND", ai::memory::append, First, Ws),
   spec("AI.MEMORY.TURNS", ai::memory::turns, First, R),
   spec("AI.MEMORY.REMEMBER", ai::memory::remember, First, Ws),
   spec("AI.MEMORY.FORGET", ai::memory::forget, First, Ws),
   spec("AI.MEMORY.RECALL", ai::memory::recall, First, R),
   spec("AI.MEMORY.CONTEXT", ai::memory::context, First, R),
   spec("AI.MEMORY.CLEAR", ai::memory::clear, First, Ws),
   // AI: task blackboard (keys aitask:{board}:*)
   spec("AI.TASK.PUSH", ai::task::push, First, Wsa),
   spec("AI.TASK.CLAIM", ai::task::claim, First, Wsa),
   spec("AI.TASK.ACK", ai::task::ack, First, Wsa),
   spec("AI.TASK.NACK", ai::task::nack, First, Wsa),
   spec("AI.TASK.EXTEND", ai::task::extend, First, Wsa),
   spec("AI.TASK.STATS", ai::task::stats, First, R),
   // AI: semantic cache (node-local, shared with the HTTP proxy)
   spec("AI.CACHE.LOOKUP", ai::cache::lookup, Keys::None, R),
   spec("AI.CACHE.STORE", ai::cache::store_cmd, Keys::None, Ws),
   spec("AI.CACHE.INVALIDATE", ai::cache::invalidate, Keys::None, Ws),
   spec("AI.CACHE.BLOCK", ai::cache::block, Keys::None, Ws),
   spec("AI.CACHE.FLUSH", ai::cache::flush, Keys::None, Ws),
   spec("AI.CACHE.STATS", ai::cache::stats, Keys::None, R),
];

#[inline]
pub const fn command_count() -> usize {
   TABLE.len()
}

fn map() -> &'static HashMap<&'static str, Spec> {
   static MAP: OnceLock<HashMap<&'static str, Spec>> = OnceLock::new();
   MAP.get_or_init(|| TABLE.iter().map(|s| (s.name, *s)).collect())
}

/// Case-insensitive lookup without allocating.
pub fn lookup(cmd: &[u8]) -> Option<&'static Spec> {
   if cmd.is_empty() || cmd.len() > 32 {
      return None;
   }
   let mut buf = [0u8; 32];
   for (d, s) in buf.iter_mut().zip(cmd) {
      *d = s.to_ascii_uppercase();
   }
   let name = std::str::from_utf8(&buf[..cmd.len()]).ok()?;
   map().get(name)
}

#[inline]
pub fn is_write(cmd: &[u8]) -> bool {
   lookup(cmd).is_some_and(|s| s.write)
}

fn parse_count(arg: Option<&[u8]>) -> usize {
   arg.and_then(|a| std::str::from_utf8(a).ok())
      .and_then(|s| s.parse::<usize>().ok())
      .unwrap_or(0)
}

impl Spec {
   /// Key positions within `args` (the arguments after the command name).
   pub fn key_indices<A: AsRef<[u8]>>(&self, args: &[A]) -> Vec<usize> {
      let len = args.len();
      match self.keys {
         Keys::None => Vec::new(),
         Keys::First => (0..len.min(1)).collect(),
         Keys::FirstTwo => (0..len.min(2)).collect(),
         Keys::NumKeys => {
            let n = parse_count(args.first().map(AsRef::as_ref));
            (1..(1 + n).min(len)).collect()
         }
         Keys::DestNumKeys => {
            let n = parse_count(args.get(1).map(AsRef::as_ref));
            std::iter::once(0)
               .filter(|_| len > 0)
               .chain(2..(2 + n).min(len))
               .collect()
         }
      }
   }
}

/// Runs an extension command; false when `parts[0]` is not one.
pub fn execute(parts: &[&str], store: &Store, out: &mut Vec<u8>) -> bool {
   let Some(spec) = parts.first().and_then(|c| lookup(c.as_bytes())) else {
      return false;
   };
   let _guard = if spec.atomic {
      store.atomic_command_guard()
   } else {
      store.command_guard(usize::MAX)
   };
   (spec.handler)(parts, store, out);
   true
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn table_is_consistent_and_lookups_ignore_case() {
      assert_eq!(map().len(), TABLE.len(), "duplicate command names");
      assert!(TABLE.iter().all(|s| s.name.bytes().all(|b| !b.is_ascii_lowercase())));
      assert!(lookup(b"hexpire").is_some());
      assert!(lookup(b"Bf.Add").is_some());
      assert!(lookup(b"GET").is_none());
      assert!(is_write(b"vadd") && !is_write(b"vsim"));
   }

   #[test]
   fn key_positions() {
      let s = lookup(b"SUNIONCARD").unwrap();
      assert_eq!(s.key_indices(&["2", "a", "b", "LIMIT", "1"]), vec![1, 2]);
      let m = lookup(b"CMS.MERGE").unwrap();
      assert_eq!(m.key_indices(&["dst", "2", "a", "b", "WEIGHTS", "1", "1"]), vec![0, 2, 3]);
      let l = lookup(b"LMOVEM").unwrap();
      assert_eq!(l.key_indices(&["a", "b", "LEFT", "RIGHT", "3"]), vec![0, 1]);
   }

   #[test]
   fn dispatches_through_the_table() {
      let store = Store::new();
      let mut out = Vec::new();
      assert!(execute(&["bf.add", "f", "x"], &store, &mut out));
      assert_eq!(out, b":1\r\n");
      assert!(!execute(&["NOPE"], &store, &mut out));
   }
}
