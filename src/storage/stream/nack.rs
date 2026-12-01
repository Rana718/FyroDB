//! `XNACK`: explicit negative acknowledgement for consumer groups.
//!
//! A worker that cannot process a message releases it instead of letting
//! it sit in the PEL until an `XAUTOCLAIM` idle timeout fires. Released
//! entries leave the consumer's PEL and are handed to the very next
//! `XREADGROUP ... >` of any consumer in the group, ahead of new entries,
//! with their delivery count preserved. Blocked readers are woken at once.

use super::*;

/// How `XNACK` treats the delivery counter of released entries.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NackMode {
   /// Keep the count; the redelivery increments it as usual.
   Keep,
   /// Reset to this value (e.g. 0 to forgive a transient failure).
   RetryCount(u64),
}

impl ConsumerGroup {
   /// Moves `ids` owned by `consumer` from the PEL to the redelivery
   /// queue; entries owned by someone else are left alone.
   fn nack(&mut self, consumer: &str, ids: &[StreamId], mode: NackMode) -> usize {
      let mut released = 0;
      for id in ids {
         let owned = self
            .pel
            .get(id)
            .is_some_and(|p| p.consumer.as_str() == consumer);
         if !owned {
            continue;
         }
         let Some(entry) = self.pel.remove(id) else {
            continue;
         };
         if let Some(c) = self.consumers.get_mut(consumer) {
            c.pel.remove(id);
         }
         let count = match mode {
            NackMode::Keep => entry.delivery_count,
            NackMode::RetryCount(n) => n,
         };
         self.nacked.insert(*id, count);
         released += 1;
      }
      released
   }
}

impl StreamData {
   pub fn nack(
      &mut self,
      group: &str,
      consumer: &str,
      ids: &[StreamId],
      mode: NackMode,
   ) -> Result<usize, &'static str> {
      Ok(self.group_mut(group)?.nack(consumer, ids, mode))
   }

   /// Pops up to `limit` released entries still present in the stream,
   /// with their prior delivery count. Deleted or trimmed ones are dropped.
   pub(super) fn take_nacked(
      &mut self,
      group: &str,
      limit: usize,
   ) -> Result<Vec<(StreamId, Fields, u64)>, &'static str> {
      if limit == 0 {
         return Ok(Vec::new());
      }
      if self.groups.get(group).ok_or(ERR_NOGROUP)?.nacked.is_empty() {
         return Ok(Vec::new());
      }
      let mut out = Vec::with_capacity(limit.min(64));
      while out.len() < limit {
         let Some((id, prior)) = self
            .groups
            .get_mut(group)
            .ok_or(ERR_NOGROUP)?
            .nacked
            .pop_first()
         else {
            break;
         };
         if let Some(fields) = self.get(id) {
            out.push((id, fields, prior));
         }
      }
      Ok(out)
   }

   /// Released entries waiting for redelivery in `group`.
   pub fn nacked_len(&self, group: &str) -> Result<usize, &'static str> {
      Ok(self.groups.get(group).ok_or(ERR_NOGROUP)?.nacked.len())
   }

   /// `(group name, released ids)` for every group with a queue; used by
   /// persistence.
   pub fn nacked_queues(&self) -> impl Iterator<Item = (&SmallStr, &BTreeMap<StreamId, u64>)> {
      self
         .groups
         .iter()
         .filter(|(_, g)| !g.nacked.is_empty())
         .map(|(name, g)| (name, &g.nacked))
   }

   pub fn has_nacked(&self) -> bool {
      self.groups.values().any(|g| !g.nacked.is_empty())
   }

   /// Restores a persisted queue; unknown groups are ignored.
   pub fn restore_nacked(&mut self, group: &str, id: StreamId, count: u64) {
      if let Some(g) = self.groups.get_mut(group) {
         g.nacked.insert(id, count);
      }
   }
}

impl Store {
   /// Returns how many entries were released for immediate redelivery.
   pub fn xnack(
      &self,
      key: &str,
      group: &str,
      consumer: &str,
      ids: &[&str],
      mode: NackMode,
   ) -> Result<usize, &'static str> {
      let parsed: Vec<StreamId> = ids
         .iter()
         .map(|s| StreamId::parse(s).ok_or(ERR_INVALID_ID))
         .collect::<Result<_, _>>()?;
      let released = self
         .stream_write(key, |s| s.nack(group, consumer, &parsed, mode))?
         .ok_or(ERR_NOGROUP)?;
      if released > 0 {
         self.blocking.signal_many(key, released);
      }
      Ok(released)
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn nacked_entries_are_redelivered_first_with_counts() {
      let mut s = StreamData::new();
      for i in 1..=3u64 {
         s.add(IdSpec::Exact(StreamId::new(i, 0)), &[("k", i.to_string())])
            .unwrap();
      }
      s.group_create("g", Some(StreamId::MIN)).unwrap();
      let first = s.read_group_new("g", "a", 2, false).unwrap();
      assert_eq!(first.len(), 2);
      let id1 = StreamId::new(1, 0);
      assert_eq!(s.nack("g", "b", &[id1], NackMode::Keep).unwrap(), 0);
      assert_eq!(s.nack("g", "a", &[id1], NackMode::Keep).unwrap(), 1);
      assert_eq!(s.nacked_len("g").unwrap(), 1);
      let next = s.read_group_new("g", "b", 2, false).unwrap();
      assert_eq!(next[0].0, id1);
      assert_eq!(next[1].0, StreamId::new(3, 0));
      assert_eq!(s.groups["g"].pel[&id1].delivery_count, 2);
      assert_eq!(s.groups["g"].pel[&id1].consumer.as_str(), "b");
      assert_eq!(s.nacked_len("g").unwrap(), 0);
   }

   #[test]
   fn ack_clears_a_pending_redelivery() {
      let mut s = StreamData::new();
      s.add(IdSpec::Exact(StreamId::new(1, 0)), &[("k", "v")])
         .unwrap();
      s.group_create("g", Some(StreamId::MIN)).unwrap();
      s.read_group_new("g", "a", 1, false).unwrap();
      let id = StreamId::new(1, 0);
      s.nack("g", "a", &[id], NackMode::RetryCount(0)).unwrap();
      assert_eq!(s.ack("g", &[id]), 1);
      assert!(s.read_group_new("g", "a", 1, false).unwrap().is_empty());
   }
}
