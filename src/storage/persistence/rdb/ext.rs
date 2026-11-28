//! Record codecs for the v4 value kinds: hashes with field deadlines,
//! vector sets, probabilistic sketches and streams with NACK queues.
//! Each payload is a single length-prefixed blob so a loader can skip an
//! expired record without understanding it.

use super::*;
use crate::storage::codec::{ByteReader, ByteWriter};
use crate::storage::sketch::Sketch;
use crate::storage::stream::{StreamData, StreamId};
use crate::storage::vset::VectorSet;

fn bad(msg: &'static str) -> io::Error {
   io::Error::new(io::ErrorKind::InvalidData, msg)
}

/// `count, (field, value, deadline-or-0)*`; already-expired fields are
/// dropped at encode time.
pub(super) fn encode_hash_ttl(h: &HashInner) -> Vec<u8> {
   let deadlines: HashMap<&str, u64> = h
      .field_deadlines()
      .into_iter()
      .map(|(f, at)| (f.as_str(), at))
      .collect();
   let live: Vec<_> = h.iter().collect();
   let mut w = ByteWriter::with_capacity(live.len() * 32);
   w.u32(live.len() as u32);
   for (f, v) in live {
      w.bytes(f.as_bytes())
         .bytes(v.as_bytes())
         .u64(deadlines.get(f.as_str()).copied().unwrap_or(0));
   }
   w.finish()
}

pub(super) fn decode_hash_ttl(bytes: &[u8]) -> io::Result<HashInner> {
   let mut r = ByteReader::new(bytes);
   let n = r.len()?;
   let now = now_ms();
   let mut h = HashInner::with_capacity(n.min(1 << 16));
   for _ in 0..n {
      let field = r.string()?;
      let value = r.bytes()?;
      let at = r.u64()?;
      if at != 0 && at <= now {
         continue;
      }
      h.insert_bytes(&field, value);
      if at != 0 {
         h.set_field_expiry(&field, at);
      }
   }
   r.finish()?;
   Ok(h)
}

/// Stream v2 payload followed by every group's NACK queue.
pub(super) fn write_stream_with_nacks(w: &mut impl Write, s: &StreamData) -> io::Result<()> {
   write_stream(w, s)?;
   let queues: Vec<_> = s.nacked_queues().collect();
   write_u32(w, queues.len() as u32)?;
   for (group, ids) in queues {
      write_bytes(w, group.as_bytes())?;
      write_u32(w, ids.len() as u32)?;
      for (id, count) in ids {
         write_u64(w, id.ms)?;
         write_u64(w, id.seq)?;
         write_u64(w, *count)?;
      }
   }
   Ok(())
}

pub(super) fn read_stream_with_nacks(r: &mut impl Read) -> io::Result<StreamData> {
   let mut s = read_stream(r)?;
   let groups = read_count_bounded(r)?;
   for _ in 0..groups {
      let group = read_string_bounded(r)?;
      let n = read_count_bounded(r)?;
      for _ in 0..n {
         let id = StreamId::new(read_u64(r)?, read_u64(r)?);
         let count = read_u64(r)?;
         s.restore_nacked(&group, id, count);
      }
   }
   Ok(s)
}

/// The record type and payload writer for values that need a v4 record,
/// or `None` for kinds the original codecs already cover.
pub(super) fn ext_record_type(value: &FyroDB) -> Option<u8> {
   match value {
      FyroDB::Hash(h) if h.has_field_ttls() => Some(TYPE_HASH_TTL),
      FyroDB::VectorSet(_) => Some(TYPE_VSET),
      FyroDB::Sketch(_) => Some(TYPE_SKETCH),
      FyroDB::Stream(s) if s.has_nacked() => Some(TYPE_STREAM3),
      _ => None,
   }
}

/// Writes the payload of a v4 record (the part after the record head).
pub(super) fn write_ext_payload(w: &mut impl Write, value: &FyroDB) -> io::Result<()> {
   match value {
      FyroDB::Hash(h) => write_bytes(w, &encode_hash_ttl(h)),
      FyroDB::VectorSet(v) => write_bytes(w, &v.encode()),
      FyroDB::Sketch(s) => write_bytes(w, &s.encode()),
      FyroDB::Stream(s) => write_stream_with_nacks(w, s),
      _ => Err(io::Error::other("not an extension value")),
   }
}

/// Reads the payload of a v4 record of `type_byte`.
pub(super) fn read_ext_payload(r: &mut impl Read, type_byte: u8) -> io::Result<FyroDB> {
   Ok(match type_byte {
      TYPE_HASH_TTL => FyroDB::Hash(Box::new(decode_hash_ttl(&read_bytes_bounded(r)?)?)),
      TYPE_VSET => FyroDB::VectorSet(Box::new(VectorSet::decode(&read_bytes_bounded(r)?)?)),
      TYPE_SKETCH => FyroDB::Sketch(Box::new(Sketch::decode(&read_bytes_bounded(r)?)?)),
      TYPE_STREAM3 => FyroDB::Stream(Box::new(read_stream_with_nacks(r)?)),
      _ => return Err(bad("unknown extension record type")),
   })
}

/// Skips the payload of an expired v4 record.
pub(super) fn skip_ext_payload(r: &mut impl Read, type_byte: u8) -> io::Result<()> {
   match type_byte {
      TYPE_HASH_TTL | TYPE_VSET | TYPE_SKETCH => skip_string(r),
      TYPE_STREAM3 => read_stream_with_nacks(r).map(|_| ()),
      _ => Err(bad("unknown extension record type")),
   }
}

#[inline]
pub(super) fn is_ext_type(type_byte: u8) -> bool {
   matches!(
      type_byte,
      TYPE_HASH_TTL | TYPE_VSET | TYPE_SKETCH | TYPE_STREAM3
   )
}

/// Registers a loaded hash with the active field-expiry sweep.
pub(super) fn after_load(store: &Store, key: &str, value: &FyroDB) {
   if let FyroDB::Hash(h) = value
      && let Some(at) = h.next_field_deadline()
   {
      store.hash_field_index().track(key, Some(at));
   }
}

pub(super) fn write_semcache_record(w: &mut impl Write, store: &Store) -> io::Result<()> {
   let entries = store.ai().snapshot_semcache();
   if entries.is_empty() {
      return Ok(());
   }
   let mut bw = ByteWriter::with_capacity(entries.len() * 256);
   bw.u32(entries.len() as u32);
   for e in entries {
      bw.bytes(e.tenant.as_bytes())
         .u64(e.scope)
         .bytes(e.prompt.as_bytes())
         .bytes(&e.response)
         .u64(e.created_ms)
         .u64(e.expires_ms)
         .u64(e.hits)
         .u32(e.vector.len() as u32);
      for f in e.vector {
         bw.f32(f);
      }
   }
   write_u8(w, TYPE_SEMCACHE)?;
   write_bytes(w, &bw.finish())
}

pub(super) fn read_semcache_record(r: &mut impl Read, store: &Store) -> io::Result<()> {
   let blob = read_bytes_bounded(r)?;
   let mut br = ByteReader::new(&blob);
   let n = br.len()?;
   let mut entries = Vec::with_capacity(n.min(4096));
   for _ in 0..n {
      let tenant = br.string()?;
      let scope = br.u64()?;
      let prompt = br.string()?;
      let response = br.bytes()?.to_vec();
      let created_ms = br.u64()?;
      let expires_ms = br.u64()?;
      let hits = br.u64()?;
      let dims = br.len()?;
      if dims > 16_384 {
         return Err(bad("semcache vector dimension too large in RDB"));
      }
      let mut vector = Vec::with_capacity(dims);
      for _ in 0..dims {
         vector.push(br.f32()?);
      }
      entries.push(fyro_semcache::CachedEntrySnapshot {
         tenant,
         scope,
         prompt,
         response,
         vector,
         created_ms,
         expires_ms,
         hits,
      });
   }
   br.finish()?;
   store.ai().restore_semcache(entries);
   Ok(())
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn hash_ttl_records_round_trip() {
      let mut h = HashInner::new();
      h.insert_ref("keep", "1");
      h.insert_ref("ttl", "2");
      h.insert_ref("gone", "3");
      let later = now_ms() + 60_000;
      h.set_field_expiry("ttl", later);
      h.set_field_expiry("gone", 1);
      let back = decode_hash_ttl(&encode_hash_ttl(&h)).unwrap();
      assert_eq!(back.len(), 2);
      assert_eq!(
         back.field_ttl("ttl"),
         crate::storage::value::FieldTtl::At(later)
      );
      assert_eq!(
         back.field_ttl("keep"),
         crate::storage::value::FieldTtl::Persistent
      );
   }

   #[test]
   fn single_value_codec_covers_extension_kinds() {
      let mut v = VectorSet::new(2, Default::default());
      v.core_mut().add("a", &[1.0, 0.0], None).unwrap();
      let value = StoreValue {
         value: FyroDB::VectorSet(Box::new(v)),
         expires_ms: 0,
      };
      let encoded = encode_single_value(&value).unwrap();
      let back = decode_single_value(&encoded).unwrap();
      assert!(matches!(back.value, FyroDB::VectorSet(ref s) if s.len() == 1));
   }
}
