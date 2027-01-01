//! A bounded set of collection after-images in one checksummed edit.
//! A single frame also keeps a task's queue, payload and metadata together.

use super::Aof;
use super::edit::{invalid, put_bytes};
use crate::storage::codec::ByteReader;
use crate::storage::store::Store;
use crate::storage::value::{FyroDB, StoreValue};
use smallvec::SmallVec;
use std::io;

pub(super) const CHANGES: u8 = 5;
const LIMIT: usize = 64;
const DELETE_KEY: u8 = 0;
const HASH_SET: u8 = 1;
const HASH_REMOVE: u8 = 2;
const SCORE_SET: u8 = 3;
const SCORE_REMOVE: u8 = 4;
const SET_ADD: u8 = 5;
const SET_REMOVE: u8 = 6;
const FACT_REMOVE: u8 = 7;

enum Change<'a> {
   DeleteKey,
   Hash(Option<&'a [u8]>),
   Score(Option<f64>),
   Set(bool),
   Forget,
}

impl<'a> Change<'a> {
   fn capture(value: Option<&'a StoreValue>, member: &str) -> Option<Self> {
      let Some(value) = value else {
         return Some(Self::DeleteKey);
      };
      if value.expires_ms != 0 {
         return None;
      }
      match &value.value {
         FyroDB::Hash(h) if !h.has_field_ttls() => {
            Some(Self::Hash(h.get(member).map(|v| v.as_bytes())))
         }
         FyroDB::ZSet(z) => Some(Self::Score(z.get_score(member))),
         FyroDB::Set(s) => Some(Self::Set(s.contains(member))),
         FyroDB::VectorSet(v) if !v.core().contains(member) => Some(Self::Forget),
         _ => None,
      }
   }

   fn encode(&self, buf: &mut Vec<u8>) -> io::Result<()> {
      match self {
         Self::DeleteKey => buf.push(DELETE_KEY),
         Self::Hash(Some(v)) => {
            buf.push(HASH_SET);
            put_bytes(buf, v)?;
         }
         Self::Hash(None) => buf.push(HASH_REMOVE),
         Self::Score(Some(score)) => {
            buf.push(SCORE_SET);
            buf.extend_from_slice(&score.to_le_bytes());
         }
         Self::Score(None) => buf.push(SCORE_REMOVE),
         Self::Set(present) => buf.push(if *present { SET_ADD } else { SET_REMOVE }),
         Self::Forget => buf.push(FACT_REMOVE),
      }
      Ok(())
   }

   fn decode(r: &mut ByteReader<'a>) -> io::Result<Self> {
      match r.u8()? {
         DELETE_KEY => Ok(Self::DeleteKey),
         HASH_SET => Ok(Self::Hash(Some(r.bytes()?))),
         HASH_REMOVE => Ok(Self::Hash(None)),
         SCORE_SET => {
            let score = r.f64()?;
            if score.is_nan() {
               return Err(invalid("invalid score"));
            }
            Ok(Self::Score(Some(score)))
         }
         SCORE_REMOVE => Ok(Self::Score(None)),
         SET_ADD => Ok(Self::Set(true)),
         SET_REMOVE => Ok(Self::Set(false)),
         FACT_REMOVE => Ok(Self::Forget),
         _ => Err(invalid("unknown collection change")),
      }
   }

   fn apply(&self, store: &Store, key: &str, member: &str) -> io::Result<()> {
      let result = match self {
         Self::DeleteKey => {
            store.data.remove_no_clone_bytes(key.as_bytes());
            return Ok(());
         }
         Self::Hash(Some(v)) => store.hset_bytes(key, &[(member, v)]),
         Self::Hash(None) => store.hdel(key, &[member]),
         Self::Score(Some(score)) => store.zadd(key, &[(*score, member)], Default::default()),
         Self::Score(None) => store.zrem(key, &[member]),
         Self::Set(true) => store.sadd(key, &[member]),
         Self::Set(false) => store.srem(key, &[member]),
         Self::Forget => store.vrem(key, &[member]),
      };
      result.map(|_| ()).map_err(invalid)
   }
}

impl Aof {
   fn changes<'a, const N: usize>(
      &self,
      store: &Store,
      keys: [&str; N],
      members: impl ExactSizeIterator<Item = &'a str>,
   ) -> bool {
      let n = members.len();
      if n == 0
         || n > LIMIT / N
         || keys
            .iter()
            .any(|k| std::str::from_utf8(k.as_bytes()).is_err())
      {
         return false;
      }
      // A board transition may empty a key. A short epoch protects even
      // absent entries until sequence assignment. Never wait for writers.
      let epoch = if N > 1 {
         let Some(guard) = store.data.try_read_epoch() else {
            return false;
         };
         Some(guard)
      } else {
         None
      };
      let values = keys.map(|key| store.data.get_ref(key));
      // Keep the original full-image path for small collections and missing keys.
      if N == 1 && values[0].as_ref().is_none_or(|v| !v.value.is_bulky()) {
         return false;
      }
      let mut changes = SmallVec::<[(&str, Change<'_>); LIMIT]>::new();
      for member in members {
         if std::str::from_utf8(member.as_bytes()).is_err() {
            return false;
         }
         for value in &values {
            let Some(change) = Change::capture(value.as_deref(), member) else {
               return false;
            };
            changes.push((member, change));
         }
      }
      self.edit(keys[0], CHANGES, |buf| {
         // edit has assigned the sequence. Only the individual read guards
         // need to stay alive while encoding borrowed hash values.
         drop(epoch);
         buf.push(N as u8);
         for key in &keys[1..] {
            put_bytes(buf, key.as_bytes())?;
         }
         buf.push(n as u8);
         for row in changes.as_chunks::<N>().0 {
            put_bytes(buf, row[0].0.as_bytes())?;
            for (_, change) in row {
               change.encode(buf)?;
            }
         }
         Ok(())
      });
      true
   }
}

impl Store {
   pub(crate) fn record_members<'a>(
      &self,
      key: &str,
      members: impl ExactSizeIterator<Item = &'a str>,
   ) {
      if let Some(aof) = self.standalone_aof(&[key])
         && aof.changes(self, [key], members)
      {
         return;
      }
      self.record_current_value(key);
   }

   /// Called with the board lock held. A claim that also recovered leases
   /// must use full records, since other task IDs changed too.
   pub(crate) fn record_task_changes<'a>(
      &self,
      keys: [&str; 3],
      ids: impl ExactSizeIterator<Item = &'a str>,
   ) {
      if let Some(aof) = self.standalone_aof(&keys)
         && aof.changes(self, keys, ids)
      {
         return;
      }
      for key in keys {
         self.record_current_value(key);
      }
   }
}

pub(super) fn apply(store: &Store, key: &str, mut r: ByteReader<'_>) -> io::Result<()> {
   let width = usize::from(r.u8()?);
   if !matches!(width, 1 | 3) {
      return Err(invalid("bad collection key count"));
   }
   let mut keys = [key; 3];
   for slot in &mut keys[1..width] {
      *slot = std::str::from_utf8(r.bytes()?).map_err(|_| invalid("invalid task key"))?;
   }
   let n = usize::from(r.u8()?);
   if n == 0 || n > LIMIT / width {
      return Err(invalid("bad collection member count"));
   }
   // Check the entire payload before changing any key, including during salvage.
   let mut changes = SmallVec::<[(&str, Change<'_>); LIMIT]>::new();
   for _ in 0..n {
      let member = std::str::from_utf8(r.bytes()?).map_err(|_| invalid("invalid member"))?;
      for _ in 0..width {
         changes.push((member, Change::decode(&mut r)?));
      }
   }
   r.finish()?;
   for row in changes.chunks_exact(width) {
      for (key, (member, change)) in keys.iter().zip(row) {
         change.apply(store, key, member)?;
      }
   }
   Ok(())
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn incomplete_or_trailing_changes_do_not_partially_apply() {
      let store = Store::new();
      let mut bytes = vec![1, 2];
      put_bytes(&mut bytes, b"one").unwrap();
      Change::Set(true).encode(&mut bytes).unwrap();
      put_bytes(&mut bytes, b"two").unwrap();
      Change::Set(true).encode(&mut bytes).unwrap();
      for end in 0..bytes.len() {
         assert!(apply(&store, "s", ByteReader::new(&bytes[..end])).is_err());
         assert!(!store.exists("s"));
      }
      bytes.push(0);
      assert!(apply(&store, "s", ByteReader::new(&bytes)).is_err());
      assert!(!store.exists("s"));
      bytes.pop();
      for _ in 0..2 {
         apply(&store, "s", ByteReader::new(&bytes)).unwrap();
         assert_eq!(store.scard("s").unwrap(), 2);
      }
   }
}
