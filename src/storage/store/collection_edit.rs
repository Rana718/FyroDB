//! Absolute overwrites of a single element. The previous log record must
//! describe the same key, and only this command may have written since.
use super::Store;
use crate::cluster::{ApplyError, MutationKind, MutationRecord, hash_slot};
use crate::storage::codec::{ByteReader, ByteWriter};
use crate::storage::value::{FyroDB, StoreValue};

const HASH: u8 = 1;
const LIST: u8 = 2;
const SCORE: u8 = 3;

impl Store {
   pub(crate) fn write_count(&self) -> Option<u64> {
      self.data.read_stamp()?.write_count()
   }

   pub(super) fn can_edit_value(value: &StoreValue) -> bool {
      value.expires_ms == 0
         && match &value.value {
            FyroDB::Hash(h) => h.len() > 16 && !h.has_field_ttls(),
            FyroDB::List(l) => l.len() > 16,
            FyroDB::ZSet(z) => z.len() > 16,
            _ => false,
         }
   }

   /// Only called after a successful single-element overwrite, without AOF.
   /// The read guard keeps the value stable through offset assignment.
   pub(crate) fn record_collection_edit(&self, parts: &[&str], before: u64) -> bool {
      let ([cmd, key, arg, last], Some(log)) = (parts, self.replication.get()) else {
         return false;
      };
      if self.has_deferred_image(&[key])
         || parts[2..]
            .iter()
            .any(|s| std::str::from_utf8(s.as_bytes()).is_err())
      {
         return false;
      }
      let Some(value) = self.data.get_ref(key) else {
         return false;
      };
      if !Self::can_edit_value(&value) {
         return false;
      }
      // A competing writer, a nested write epoch or a pending full image
      // makes the base uncertain. Fall back to capturing the entire value.
      let Some(after) = self.write_count() else {
         return false;
      };
      if before.checked_add(1) != Some(after) {
         return false;
      }
      let mut out = ByteWriter::with_capacity(13 + arg.len() + last.len());
      match &value.value {
         FyroDB::Hash(h) if cmd.eq_ignore_ascii_case("HSET") => {
            let Some(v) = h.get(arg) else { return false };
            out.u8(HASH).bytes(arg.as_bytes()).bytes(v.as_bytes());
         }
         FyroDB::List(l) if cmd.eq_ignore_ascii_case("LSET") => {
            let Some(i) = arg
               .parse()
               .ok()
               .and_then(|n| crate::storage::list::normalize_index(n, l.len()))
            else {
               return false;
            };
            let Some(item) = l.get(i) else { return false };
            out.u8(LIST).u64(i as u64).bytes(item.as_bytes());
         }
         FyroDB::ZSet(z) if cmd.eq_ignore_ascii_case("ZADD") => {
            let Some(score) = z.get_score(last) else {
               return false;
            };
            out.u8(SCORE).bytes(last.as_bytes()).f64(score);
         }
         _ => return false,
      }
      let mut append = log.lock_append();
      if !append.can_edit(key.as_bytes(), before) {
         return false;
      }
      let record = MutationRecord {
         offset: 0,
         slot: hash_slot(key.as_bytes()),
         kind: MutationKind::Edit,
         key: key.as_bytes().to_vec(),
         value: out.finish(),
         expire_at_ms: None,
      };
      append.append_collection(record, Some(after));
      true
   }

   pub(super) fn apply_collection_edit(&self, record: &MutationRecord) -> Result<(), ApplyError> {
      let invalid = ApplyError::InvalidValue;
      if record.expire_at_ms.is_some() {
         return Err(invalid);
      }
      let edit = Edit::decode(&record.value).ok_or(invalid)?;
      self
         .data
         .update_with_hinted_bytes(&record.key, None, |v| {
            if !Self::can_edit_value(v) {
               return Err(invalid);
            }
            match (&mut v.value, &edit) {
               (FyroDB::Hash(h), Edit::Hash(field, bytes)) if h.get(field).is_some() => {
                  h.insert_bytes(field, bytes);
               }
               (FyroDB::List(l), Edit::List(i, item)) if *i < l.len() => {
                  l.set(*i, item);
               }
               (FyroDB::ZSet(z), Edit::Score(member, score)) if z.get_score(member).is_some() => {
                  z.insert(*score, member);
               }
               _ => return Err(invalid),
            }
            Ok(())
         })
         .unwrap_or(Err(invalid))
   }
}

enum Edit<'a> {
   Hash(&'a str, &'a [u8]),
   List(usize, &'a str),
   Score(&'a str, f64),
}

impl<'a> Edit<'a> {
   fn decode(bytes: &'a [u8]) -> Option<Self> {
      let mut r = ByteReader::new(bytes);
      let edit = match r.u8().ok()? {
         HASH => Self::Hash(std::str::from_utf8(r.bytes().ok()?).ok()?, r.bytes().ok()?),
         LIST => Self::List(
            usize::try_from(r.u64().ok()?).ok()?,
            std::str::from_utf8(r.bytes().ok()?).ok()?,
         ),
         SCORE => {
            let member = std::str::from_utf8(r.bytes().ok()?).ok()?;
            let score = r.f64().ok()?;
            if score.is_nan() {
               return None;
            }
            Self::Score(member, score)
         }
         _ => return None,
      };
      r.finish().ok()?;
      Some(edit)
   }
}
