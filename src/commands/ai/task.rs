//! Blackboard task queue handlers (`AI.TASK.{PUSH,CLAIM,ACK,NACK,EXTEND,STATS}`).

use super::{Opts, tri, write_int_map};
use crate::ai::blackboard::DEFAULT_LEASE_MS;
use crate::commands::args;
use crate::storage::store::Store;
use crate::utils::resp;

pub fn push(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, board, payload, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.task.push");
   };
   let o = tri!(out, Opts::parse(rest, &["PRIORITY", "ID"], &[]));
   let priority = tri!(out, o.int("PRIORITY")).unwrap_or(0);
   let id = tri!(out, store.task_push(board, payload, priority, o.get("ID")));
   resp::write_bulk(out, &id);
}

pub fn claim(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, board, consumer, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.task.claim");
   };
   let o = tri!(out, Opts::parse(rest, &["LEASE", "COUNT"], &[]));
   let lease = tri!(out, o.uint("LEASE")).unwrap_or(DEFAULT_LEASE_MS);
   let count = tri!(out, o.uint("COUNT")).unwrap_or(1) as usize;
   let tasks = tri!(out, store.task_claim(board, consumer, lease, count));
   resp::write_array_header(out, tasks.len());
   for t in tasks {
      resp::write_array_header(out, 4);
      resp::write_bulk(out, &t.id);
      resp::write_bulk(out, &t.payload);
      resp::write_integer(out, t.attempts as i64);
      resp::write_integer(out, t.priority);
   }
}

fn lease_op(
   parts: &[&str],
   store: &Store,
   out: &mut Vec<u8>,
   name: &str,
   f: fn(&Store, &str, &str, Option<&str>) -> Result<bool, &'static str>,
) {
   let [_, board, id, rest @ ..] = parts else {
      return resp::write_wrong_args(out, name);
   };
   let o = tri!(out, Opts::parse(rest, &["CONSUMER"], &[]));
   resp::write_integer(
      out,
      tri!(out, f(store, board, id, o.get("CONSUMER"))) as i64,
   );
}

pub fn ack(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   lease_op(parts, store, out, "ai.task.ack", Store::task_ack);
}

pub fn nack(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   lease_op(parts, store, out, "ai.task.nack", Store::task_nack);
}

pub fn extend(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, board, id, ms, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "ai.task.extend");
   };
   let ms = tri!(out, args::uint(ms));
   let o = tri!(out, Opts::parse(rest, &["CONSUMER"], &[]));
   resp::write_integer(
      out,
      tri!(out, store.task_extend(board, id, o.get("CONSUMER"), ms)) as i64,
   );
}

pub fn stats(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, board] = parts else {
      return resp::write_wrong_args(out, "ai.task.stats");
   };
   let s = tri!(out, store.task_stats(board));
   write_int_map(
      out,
      &[
         ("ready", s.ready as i64),
         ("leased", s.leased as i64),
         ("expired_leases", s.expired_leases as i64),
      ],
   );
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn push_claim_ack_over_resp() {
      let store = Store::new();
      let mut out = Vec::new();
      push(
         &["AI.TASK.PUSH", "b", "job-1", "PRIORITY", "5", "ID", "j1"],
         &store,
         &mut out,
      );
      assert_eq!(out, b"$2\r\nj1\r\n");
      out.clear();
      claim(
         &["AI.TASK.CLAIM", "b", "w1", "LEASE", "5000"],
         &store,
         &mut out,
      );
      assert_eq!(out, b"*1\r\n*4\r\n$2\r\nj1\r\n$5\r\njob-1\r\n:1\r\n:5\r\n");
      out.clear();
      ack(
         &["AI.TASK.ACK", "b", "j1", "CONSUMER", "w1"],
         &store,
         &mut out,
      );
      assert_eq!(out, b":1\r\n");
   }
}
