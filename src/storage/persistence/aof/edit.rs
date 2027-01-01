//! Single-member after-images and ordered turn appends. They use the regular
//! checksummed SET envelope with a reserved value type. Older readers see an
//! unknown value and stop, rather than silently discarding a new record kind.

use super::{Aof, KIND_SET, begin_frame, finish_frame};
use crate::storage::codec::ByteReader;
use crate::storage::store::Store;
use crate::storage::value::{FyroDB, StoreValue};
use crate::storage::vset::VsetParams;
use std::io;

// Zero expiry, then an AOF-only type and format version. Never sent to replicas.
pub(super) const PREFIX: &[u8] = b"\0\0\0\0\0\0\0\0\xf0\x01";
const HASH: u8 = 1;
const SCORE: u8 = 2;
const FACT: u8 = 3;
const TURN: u8 = 4;

pub(super) fn invalid(msg: &str) -> io::Error {
   io::Error::new(io::ErrorKind::InvalidData, msg.to_owned())
}

pub(super) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> io::Result<()> {
   let n = u32::try_from(bytes.len()).map_err(|_| invalid("oversize edit field"))?;
   out.extend_from_slice(&n.to_le_bytes());
   out.extend_from_slice(bytes);
   Ok(())
}

impl Aof {
   pub(super) fn edit(
      &self,
      key: &str,
      kind: u8,
      encode: impl FnOnce(&mut Vec<u8>) -> io::Result<()>,
   ) {
      self.with_local(|w| {
         let start = begin_frame(&mut w.buf, self.reserve_seq(), KIND_SET, key.as_bytes());
         w.buf.extend_from_slice(PREFIX);
         w.buf.push(kind);
         encode(&mut w.buf)
            .and_then(|()| finish_frame(&mut w.buf, start))
            .unwrap_or_else(|e| self.stop_on_error("encode edit", e));
         self.finish_record(w);
      });
   }

   /// Called inside the list mutation, before a second append can overtake it.
   pub(crate) fn record_turn(&self, key: &str, turn: &str, window: usize) {
      self.edit(key, TURN, |buf| {
         buf.extend_from_slice(&(window as u64).to_le_bytes());
         put_bytes(buf, turn.as_bytes())
      });
   }

   /// The caller holds the key's read guard through sequence assignment.
   fn record_member(&self, key: &str, member: &str, value: &StoreValue) -> bool {
      if value.expires_ms != 0 {
         return false;
      }
      match &value.value {
         FyroDB::Hash(h) if h.len() > 16 && !h.has_field_ttls() => {
            let Some(v) = h.get(member) else { return false };
            self.edit(key, HASH, |buf| {
               put_bytes(buf, member.as_bytes())?;
               put_bytes(buf, v.as_bytes())
            });
         }
         FyroDB::ZSet(z) if z.len() > 16 => {
            let Some(score) = z.get_score(member) else {
               return false;
            };
            self.edit(key, SCORE, |buf| {
               put_bytes(buf, member.as_bytes())?;
               buf.extend_from_slice(&score.to_le_bytes());
               Ok(())
            });
         }
         FyroDB::VectorSet(set) if set.len() > 1 => {
            let core = set.core();
            let p = core.params();
            let defaults = VsetParams::default();
            if p.metric != defaults.metric
               || p.quant != defaults.quant
               || p.m != defaults.m
               || p.ef_construction != defaults.ef_construction
            {
               return false;
            }
            let (Some(v), Some(attrs)) = (core.vector(member), core.attrs(member)) else {
               return false;
            };
            self.edit(key, FACT, |buf| {
               put_bytes(buf, member.as_bytes())?;
               buf.extend_from_slice(&(v.len() as u32).to_le_bytes());
               for f in v {
                  buf.extend_from_slice(&f.to_le_bytes());
               }
               serde_json::to_writer(buf, attrs).map_err(io::Error::other)
            });
         }
         _ => return false,
      }
      true
   }
}

impl Store {
   pub(crate) fn standalone_aof(&self, keys: &[&str]) -> Option<&'static Aof> {
      super::get().filter(|_| {
         !self.cluster.enabled && self.replication.get().is_none() && !self.has_deferred_image(keys)
      })
   }

   /// For a write affecting exactly one field, vector or sorted-set member.
   /// Full images also cover TTLs, replacements, and absent members.
   pub(crate) fn record_member(&self, key: &str, member: &str) {
      if let Some(aof) = self.standalone_aof(&[key])
         && let Some(value) = self.data.get_ref(key)
         && !value.is_expired()
      {
         if !aof.record_member(key, member, &value) {
            aof.record_value(key.as_bytes(), &value);
         }
         return;
      }
      self.record_current_value(key);
   }
}

pub(super) fn apply(store: &Store, key: &[u8], payload: &[u8]) -> io::Result<()> {
   let mut r = ByteReader::new(payload);
   let kind = r.u8()?;
   if kind == super::changes::CHANGES {
      let key = std::str::from_utf8(key).map_err(|_| invalid("invalid collection key"))?;
      return super::changes::apply(store, key, r);
   }
   let key = crate::storage::key_str(key);
   if kind == TURN {
      let window = usize::try_from(r.u64()?).map_err(|_| invalid("bad turn window"))?;
      let turn = std::str::from_utf8(r.bytes()?).map_err(|_| invalid("bad turn text"))?;
      r.finish()?;
      if window == 0 {
         return Err(invalid("empty turn window"));
      }
      return store
         .data
         .update_with(key, |v| {
            let list = v
               .value
               .as_list_mut()
               .ok_or_else(|| invalid("expected turn list"))?;
            list.push_back(turn);
            if list.len() > window {
               list.trim(list.len() - window, window);
            }
            Ok(())
         })
         .unwrap_or_else(|| Err(invalid("missing turn list")));
   }
   let member = crate::storage::key_str(r.bytes()?);
   match kind {
      HASH => {
         let value = r.bytes()?;
         r.finish()?;
         store.hset_bytes(key, &[(member, value)]).map_err(invalid)?;
      }
      SCORE => {
         let score = r.f64()?;
         r.finish()?;
         if score.is_nan() {
            return Err(invalid("invalid score"));
         }
         store
            .zadd(key, &[(score, member)], Default::default())
            .map_err(invalid)?;
      }
      FACT => {
         let dims = r.len()?;
         if dims == 0 || dims > 1 << 20 || dims > r.remaining() / 4 {
            return Err(invalid("bad fact dimensions"));
         }
         let vector = (0..dims).map(|_| r.f32()).collect::<io::Result<Vec<_>>>()?;
         let attrs = serde_json::from_slice(r.raw(r.remaining())?)
            .map_err(|_| invalid("invalid fact attributes"))?;
         store
            .vadd(
               key,
               member,
               &vector,
               Some(Some(attrs)),
               VsetParams::default(),
            )
            .map_err(invalid)?;
      }
      _ => return Err(invalid("unknown edit type")),
   }
   Ok(())
}
