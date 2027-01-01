//! Priority work queue with leases, ACK, NACK, and expiry requeuing (`AI.TASK.*`).
//! Composes `aitask:{b}:{ready,leased,data,meta,seq}` under that board's lock.

use crate::storage::store::Store;
use crate::storage::value::{SmallStr, now_ms};
use crate::storage::zset::ZAddOptions;
use smallvec::SmallVec;

pub const MAX_PRIORITY: i64 = 1000;
pub const DEFAULT_LEASE_MS: u64 = 30_000;
const SEQ_SPAN: u64 = 1 << 40;

struct TaskMeta {
   priority: i64,
   seq: u64,
   attempts: u64,
   owner: Option<String>,
}

fn decode_meta(raw: &str, read_owner: bool) -> Option<TaskMeta> {
   if let Some(rest) = raw.strip_prefix('~') {
      let mut parts = rest.splitn(5, '|');
      let priority = parts.next()?.parse().ok()?;
      let seq = parts.next()?.parse().ok()?;
      let attempts = parts.next()?.parse().ok()?;
      let has_owner = parts.next()?;
      let owner_raw = parts.next()?;
      let owner = if read_owner && has_owner == "1" {
         Some(owner_raw.to_owned())
      } else {
         None
      };
      return Some(TaskMeta {
         priority,
         seq,
         attempts,
         owner,
      });
   }
   decode_legacy_meta(raw)
}

#[cold]
fn decode_legacy_meta(raw: &str) -> Option<TaskMeta> {
   let v: serde_json::Value = serde_json::from_str(raw).ok()?;
   Some(TaskMeta {
      priority: v["p"].as_i64().unwrap_or(0),
      seq: v["s"].as_u64().unwrap_or(0),
      attempts: v["a"].as_u64().unwrap_or(0),
      owner: v["o"].as_str().map(ToOwned::to_owned),
   })
}

fn k(board: &str, part: &str) -> String {
   format!("aitask:{{{board}}}:{part}")
}

/// Higher priority first; equal priority in submission order.
fn ready_score(priority: i64, seq: u64) -> f64 {
   let p = (MAX_PRIORITY - priority.clamp(0, MAX_PRIORITY)) as f64;
   p * SEQ_SPAN as f64 + (seq % SEQ_SPAN) as f64
}

#[derive(Debug, Clone)]
pub struct ClaimedTask {
   pub id: String,
   pub payload: String,
   pub attempts: u64,
   pub priority: i64,
   pub lease_deadline_ms: u64,
}

#[derive(Debug, Clone, Default)]
pub struct BoardStats {
   pub ready: usize,
   pub leased: usize,
   pub expired_leases: usize,
}

fn with_encoded_meta<R>(
   priority: i64,
   seq: u64,
   attempts: u64,
   owner: Option<&str>,
   emit: impl FnOnce(&str) -> R,
) -> R {
   use std::io::Write;
   let has_owner = u8::from(owner.is_some());
   let owner = owner.unwrap_or("");
   let mut stack = [0u8; 96];
   let mut cur = &mut stack[..];
   if write!(cur, "~{priority}|{seq}|{attempts}|{has_owner}|{owner}").is_ok() {
      let written = 96 - cur.len();
      return emit(std::str::from_utf8(&stack[..written]).expect("formatted UTF-8"));
   }
   emit(&format!("~{priority}|{seq}|{attempts}|{has_owner}|{owner}"))
}

impl Store {
   fn task_meta(&self, meta_k: &str, id: &str) -> Result<Option<TaskMeta>, &'static str> {
      self.with_hash_ref(meta_k, None, |h| {
         h.get(id).and_then(|raw| decode_meta(raw.as_str(), true))
      })
   }

   fn put_meta_fields(
      &self,
      meta_k: &str,
      id: &str,
      priority: i64,
      seq: u64,
      attempts: u64,
      owner: Option<&str>,
   ) -> Result<(), &'static str> {
      with_encoded_meta(priority, seq, attempts, owner, |encoded| {
         self.hset(meta_k, &[(id, encoded)]).map(|_| ())
      })
   }

   fn touch_board_keys(&self, keys: &[&str]) {
      for key in keys {
         self.record_current_value(key);
      }
   }

   pub fn task_push(
      &self,
      board: &str,
      payload: &str,
      priority: i64,
      id: Option<&str>,
   ) -> Result<String, String> {
      let _board = self.ai().lock_board(board);
      let data_k = k(board, "data");
      let meta_k = k(board, "meta");
      let ready_k = k(board, "ready");
      let seq_k = k(board, "seq");
      if let Some(id) = id
         && self.hexists(&data_k, id).map_err(String::from)?
      {
         return Err(format!("ERR task '{id}' already exists on board"));
      }
      let seq = self.incrby(&seq_k, 1).map_err(String::from)? as u64;
      let id = match id {
         Some(id) => id.to_string(),
         None => {
            let generated = seq.to_string();
            if self.hexists(&data_k, &generated).map_err(String::from)? {
               return Err(format!("ERR task '{generated}' already exists on board"));
            }
            generated
         }
      };
      let priority = priority.clamp(0, MAX_PRIORITY);
      self
         .hset(&data_k, &[(id.as_str(), payload)])
         .map_err(String::from)?;
      self
         .put_meta_fields(&meta_k, &id, priority, seq, 0, None)
         .map_err(String::from)?;
      self
         .zadd(
            &ready_k,
            &[(ready_score(priority, seq), id.as_str())],
            ZAddOptions::default(),
         )
         .map_err(String::from)?;
      for key in [&ready_k, &data_k, &meta_k] {
         self.record_member(key, &id);
      }
      self.record_current_value(&seq_k);
      Ok(id)
   }

   fn requeue(&self, meta_k: &str, ready_k: &str, id: &str) -> Result<bool, &'static str> {
      let Some(meta) = self.task_meta(meta_k, id)? else {
         return Ok(false);
      };
      self.put_meta_fields(meta_k, id, meta.priority, meta.seq, meta.attempts, None)?;
      self.zadd(
         ready_k,
         &[(ready_score(meta.priority, meta.seq), id)],
         ZAddOptions::default(),
      )?;
      Ok(true)
   }

   fn requeue_expired(
      &self,
      leased_k: &str,
      meta_k: &str,
      ready_k: &str,
      now: u64,
   ) -> Result<usize, &'static str> {
      // No mutation (or WATCH notification) on a board with only live leases.
      let due = self.with_zset_ref(leased_k, false, |z| {
         z.get(0).is_some_and(|e| e.score <= now as f64)
      })?;
      if !due {
         return Ok(0);
      }

      // Move IDs out of the leased set. Release each key before touching
      // the next. All batches must rejoin ready before we choose a winner.
      const BATCH: usize = 64;
      let mut total = 0;
      loop {
         let mut expired = SmallVec::<[SmallStr; BATCH]>::new();
         let more = self
            .update_collection(leased_k, |v| {
               if v.is_expired() {
                  return Ok(false);
               }
               let z = v.value.as_zset_mut().ok_or("WRONGTYPE")?;
               while z.get(0).is_some_and(|e| e.score <= now as f64) {
                  if expired.len() == BATCH {
                     return Ok(true);
                  }
                  expired.push(z.pop_min().unwrap().member);
               }
               Ok(false)
            })
            .unwrap_or(Ok(false))?;
         if expired.is_empty() {
            break;
         }
         total += expired.len();
         let ready = self.write_hash(meta_k, 0, |h| {
            let mut ready = SmallVec::<[(f64, &str); BATCH]>::new();
            for id in &expired {
               let Some(meta) = h.get(id).and_then(|v| decode_meta(v.as_str(), false)) else {
                  continue;
               };
               with_encoded_meta(meta.priority, meta.seq, meta.attempts, None, |encoded| {
                  h.insert_ref(id, encoded);
               });
               ready.push((ready_score(meta.priority, meta.seq), id.as_str()));
            }
            ready
         })?;
         if !ready.is_empty() {
            self.zadd(ready_k, &ready, ZAddOptions::default())?;
         }
         if !more {
            break;
         }
      }
      Ok(total)
   }

   pub fn task_claim(
      &self,
      board: &str,
      consumer: &str,
      lease_ms: u64,
      count: usize,
   ) -> Result<Vec<ClaimedTask>, &'static str> {
      let _board = self.ai().lock_board(board);
      let ready_k = k(board, "ready");
      let leased_k = k(board, "leased");
      let data_k = k(board, "data");
      let meta_k = k(board, "meta");
      let now = now_ms();
      let requeued = self.requeue_expired(&leased_k, &meta_k, &ready_k, now)?;
      let popped = self.zpopmin(&ready_k, count.max(1))?;
      let removed = popped.len();
      let deadline = now.saturating_add(lease_ms.max(1));
      let mut out = Vec::with_capacity(popped.len());
      for (id, _) in popped {
         let Some(payload) = self.hget(&data_k, &id)? else {
            continue;
         };
         let meta = self.task_meta(&meta_k, &id)?;
         let p = meta.as_ref().map_or(0, |m| m.priority);
         let s = meta.as_ref().map_or(0, |m| m.seq);
         let attempts = meta.as_ref().map_or(0, |m| m.attempts) + 1;
         self.put_meta_fields(&meta_k, &id, p, s, attempts, Some(consumer))?;
         self.zadd(
            &leased_k,
            &[(deadline as f64, id.as_str())],
            ZAddOptions::default(),
         )?;
         out.push(ClaimedTask {
            priority: p,
            id,
            payload,
            attempts,
            lease_deadline_ms: deadline,
         });
      }
      if requeued > 0 || removed != out.len() {
         self.touch_board_keys(&[&ready_k, &leased_k, &meta_k]);
      } else if !out.is_empty() {
         self.record_task_changes(
            [&ready_k, &leased_k, &meta_k],
            out.iter().map(|task| task.id.as_str()),
         );
      }
      Ok(out)
   }

   fn holds_lease(
      &self,
      leased_k: &str,
      meta_k: &str,
      id: &str,
      consumer: Option<&str>,
      now: u64,
   ) -> Result<bool, &'static str> {
      let Some(deadline) = self.zscore(leased_k, id)? else {
         return Ok(false);
      };
      if deadline <= now as f64 {
         return Ok(false);
      }
      let meta = self.task_meta(meta_k, id)?;
      let owner = meta.as_ref().and_then(|m| m.owner.as_deref());
      Ok(match (owner, consumer) {
         (Some(o), Some(c)) => o == c,
         (Some(_), None) => false,
         (None, _) => true,
      })
   }

   pub fn task_ack(
      &self,
      board: &str,
      id: &str,
      consumer: Option<&str>,
   ) -> Result<bool, &'static str> {
      let _board = self.ai().lock_board(board);
      let leased_k = k(board, "leased");
      let data_k = k(board, "data");
      let meta_k = k(board, "meta");
      if !self.holds_lease(&leased_k, &meta_k, id, consumer, now_ms())? {
         return Ok(false);
      }
      self.zrem(&leased_k, &[id])?;
      self.hdel(&data_k, &[id])?;
      self.hdel(&meta_k, &[id])?;
      self.record_task_changes([&leased_k, &data_k, &meta_k], std::iter::once(id));
      Ok(true)
   }

   /// Releases a leased task for immediate redelivery, keeping its place.
   pub fn task_nack(
      &self,
      board: &str,
      id: &str,
      consumer: Option<&str>,
   ) -> Result<bool, &'static str> {
      let _board = self.ai().lock_board(board);
      let leased_k = k(board, "leased");
      let meta_k = k(board, "meta");
      let ready_k = k(board, "ready");
      if !self.holds_lease(&leased_k, &meta_k, id, consumer, now_ms())? {
         return Ok(false);
      }
      self.zrem(&leased_k, &[id])?;
      let ok = self.requeue(&meta_k, &ready_k, id)?;
      self.record_task_changes([&ready_k, &leased_k, &meta_k], std::iter::once(id));
      Ok(ok)
   }

   pub fn task_extend(
      &self,
      board: &str,
      id: &str,
      consumer: Option<&str>,
      lease_ms: u64,
   ) -> Result<bool, &'static str> {
      let _board = self.ai().lock_board(board);
      let leased_k = k(board, "leased");
      let meta_k = k(board, "meta");
      let now = now_ms();
      if !self.holds_lease(&leased_k, &meta_k, id, consumer, now)? {
         return Ok(false);
      }
      let deadline = now.saturating_add(lease_ms.max(1));
      self.zadd(&leased_k, &[(deadline as f64, id)], ZAddOptions::default())?;
      self.record_member(&leased_k, id);
      Ok(true)
   }

   pub fn task_stats(&self, board: &str) -> Result<BoardStats, &'static str> {
      let now = now_ms() as f64;
      Ok(BoardStats {
         ready: self.zcard(&k(board, "ready"))?,
         leased: self.zcard(&k(board, "leased"))?,
         expired_leases: self.zcount(&k(board, "leased"), f64::NEG_INFINITY, now)?,
      })
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn every_expired_batch_competes_before_the_next_claim() {
      let store = Store::new();
      for i in 0..151 {
         let id = format!("job{i}");
         store
            .task_push("b", "payload", i64::from(i >= 148), Some(&id))
            .unwrap();
      }
      assert_eq!(store.task_claim("b", "a|b", 60000, 151).unwrap().len(), 151);
      // Higher-priority jobs expire in the third batch. Leave one lease live.
      for i in 0..150 {
         store
            .zadd(
               &k("b", "leased"),
               &[(i as f64 + 1.0, &format!("job{i}"))],
               Default::default(),
            )
            .unwrap();
      }
      let jobs = store.task_claim("b", "next", 60000, 3).unwrap();
      assert_eq!(
         jobs.iter().map(|j| j.id.as_str()).collect::<Vec<_>>(),
         ["job148", "job149", "job0"]
      );
      assert!(jobs.iter().all(|j| j.attempts == 2));
      assert!(!store.task_ack("b", "job148", Some("a|b")).unwrap());
      assert!(store.task_ack("b", "job150", Some("a|b")).unwrap());
      let stats = store.task_stats("b").unwrap();
      assert_eq!(
         (stats.ready, stats.leased, stats.expired_leases),
         (147, 3, 0)
      );
   }

   #[test]
   fn priority_lease_ack_nack_flow() {
      let store = Store::new();
      store.task_push("b", "low", 1, None).unwrap();
      let hi = store.task_push("b", "high", 9, Some("urgent")).unwrap();
      assert!(store.task_push("b", "dup", 1, Some("urgent")).is_err());
      let first = store.task_claim("b", "agent-a", 10_000, 1).unwrap();
      assert_eq!(first[0].id, hi);
      assert_eq!(first[0].payload, "high");
      assert!(!store.task_ack("b", &hi, Some("agent-b")).unwrap());
      assert!(store.task_nack("b", &hi, Some("agent-a")).unwrap());
      let again = store.task_claim("b", "agent-b", 10_000, 2).unwrap();
      assert_eq!(again.len(), 2);
      assert_eq!(again[0].id, hi);
      assert_eq!(again[0].attempts, 2);
      assert!(store.task_ack("b", &hi, Some("agent-b")).unwrap());
      let stats = store.task_stats("b").unwrap();
      assert_eq!((stats.ready, stats.leased), (0, 1));
   }

   #[test]
   fn expired_leases_are_requeued_on_claim() {
      let store = Store::new();
      let id = store.task_push("q", "job", 5, None).unwrap();
      store.task_claim("q", "dead-agent", 1, 1).unwrap();
      std::thread::sleep(std::time::Duration::from_millis(5));
      let reclaimed = store.task_claim("q", "live-agent", 1000, 1).unwrap();
      assert_eq!(reclaimed[0].id, id);
      assert_eq!(reclaimed[0].attempts, 2);
   }
}
