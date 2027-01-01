use super::*;

/// Loads a snapshot; one that is damaged or cut short is an error, and what
/// was read of it stays in the store.
pub fn load(store: &Store, path: &str) -> io::Result<usize> {
   load_checked(store, path, true)
}

pub fn load_strict(store: &Store, path: &str) -> io::Result<usize> {
   load(store, path)
}

/// Loads as many records as possible from a damaged snapshot.
pub fn salvage(store: &Store, path: &str) -> io::Result<usize> {
   load_checked(store, path, false)
}

fn load_checked(store: &Store, path: &str, verify: bool) -> io::Result<usize> {
   store.snapshot_aof_floor.store(0, Ordering::Relaxed);
   if !Path::new(path).exists() {
      return Ok(0);
   }

   let f = File::open(path)?;
   let file_len = f.metadata()?.len();
   if file_len < 6 {
      return Err(io::Error::new(
         io::ErrorKind::InvalidData,
         "RDB file too short",
      ));
   }

   let mut r = BufReader::with_capacity(1 << 20, f);

   let mut magic = [0u8; 4];
   r.read_exact(&mut magic)?;
   if &magic != MAGIC {
      return Err(io::Error::new(
         io::ErrorKind::InvalidData,
         "invalid RDB magic",
      ));
   }
   let version = read_u8(&mut r)?;
   if version > VERSION {
      return Err(io::Error::new(
         io::ErrorKind::InvalidData,
         "unsupported RDB version",
      ));
   }

   if verify && version >= CRC_VERSION {
      check_crc(path, file_len)?;
   }

   let now = now_ms();
   let mut count = 0usize;

   loop {
      let type_byte = match read_u8(&mut r) {
         Ok(b) => b,
         Err(ref e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            return Err(io::Error::new(
               io::ErrorKind::InvalidData,
               "truncated RDB snapshot",
            ));
         }
         Err(e) => return Err(e),
      };

      if type_byte == TYPE_EOF {
         if verify && version >= CRC_VERSION {
            // A rename can reach disk before compaction advances aof-base.
            // In that case the snapshot itself tells us where to resume.
            use std::io::Seek;
            match file_len - r.stream_position()? {
               4 => {} // Legacy CRC only.
               16 => {
                  let mut mark = [0; 4];
                  r.read_exact(&mut mark)?;
                  let floor = read_u64(&mut r)?;
                  if &mark != AOF_MARK || floor == 0 || floor >= u64::MAX - 1 {
                     return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "invalid AOF snapshot boundary",
                     ));
                  }
                  store.snapshot_aof_floor.store(floor, Ordering::Relaxed);
               }
               _ => {
                  return Err(io::Error::new(
                     io::ErrorKind::InvalidData,
                     "invalid RDB footer",
                  ));
               }
            }
         }
         // Bytes after the end of an old file mean its version was damaged.
         if verify && version < CRC_VERSION && read_u8(&mut r).is_ok() {
            return Err(io::Error::new(
               io::ErrorKind::InvalidData,
               "RDB has bytes after its end",
            ));
         }
         break;
      }

      if type_byte == TYPE_INDEX {
         read_search_index(&mut r, store, version)?;
         continue;
      }
      if type_byte == TYPE_VECTOR_GRAPH {
         read_vector_graph(&mut r, store)?;
         continue;
      }
      if type_byte == TYPE_SEMCACHE {
         read_semcache_record(&mut r, store)?;
         continue;
      }

      let ttl_ms = read_u64(&mut r)?;
      let key = read_bytes_bounded(&mut r)?;

      if ttl_ms != 0 && ttl_ms <= now {
         match type_byte {
            TYPE_STRING => {
               skip_string(&mut r)?;
            }
            TYPE_HASH => {
               let n = read_u32(&mut r)? as usize;
               for _ in 0..n {
                  skip_string(&mut r)?;
                  skip_string(&mut r)?;
               }
            }
            TYPE_LIST | TYPE_SET => {
               let n = read_u32(&mut r)? as usize;
               for _ in 0..n {
                  skip_string(&mut r)?;
               }
            }
            TYPE_ZSET => {
               let n = read_u32(&mut r)? as usize;
               for _ in 0..n {
                  skip_string(&mut r)?;
                  let _ = read_u64(&mut r)?;
               }
            }
            TYPE_JSON => {
               skip_string(&mut r)?;
            }
            TYPE_STREAM => {
               read_stream_v1(&mut r, false)?;
            }
            TYPE_STREAM2 => {
               read_stream(&mut r)?;
            }
            t if is_ext_type(t) => skip_ext_payload(&mut r, t)?,
            _ => {
               return Err(io::Error::new(
                  io::ErrorKind::InvalidData,
                  "unknown type byte in RDB",
               ));
            }
         }
         continue;
      }

      let store_value = match type_byte {
         TYPE_STRING => {
            let val = read_bytes_bounded(&mut r)?;
            StoreValue {
               value: FyroDB::String(SmallStr::from_bytes(val)),
               expires_ms: ttl_ms,
            }
         }
         TYPE_HASH => {
            let n = read_u32(&mut r)? as usize;
            let mut h = HashInner::with_capacity(n.min(1024));
            for _ in 0..n {
               h.insert_small(read_member(&mut r)?, read_member(&mut r)?);
            }
            StoreValue {
               value: FyroDB::Hash(Box::new(h)),
               expires_ms: ttl_ms,
            }
         }
         TYPE_LIST => {
            let n = read_u32(&mut r)? as usize;
            let mut l = ListInner::new();
            for _ in 0..n {
               l.push_back(&read_member(&mut r)?);
            }
            StoreValue {
               value: FyroDB::List(Box::new(l)),
               expires_ms: ttl_ms,
            }
         }
         TYPE_SET => {
            let n = read_u32(&mut r)? as usize;
            StoreValue {
               value: FyroDB::Set(Box::new(read_set_members(&mut r, n)?)),
               expires_ms: ttl_ms,
            }
         }
         TYPE_ZSET => {
            let n = read_u32(&mut r)? as usize;
            let mut z = crate::storage::value::ZSetData::new();
            for _ in 0..n {
               let member = read_member(&mut r)?;
               z.insert(read_score(&mut r)?, member.as_str());
            }
            StoreValue {
               value: FyroDB::ZSet(Box::new(z)),
               expires_ms: ttl_ms,
            }
         }
         TYPE_JSON => {
            let json_str = read_string_bounded(&mut r)?;
            StoreValue {
               value: FyroDB::Json(json_str.into_boxed_str()),
               expires_ms: ttl_ms,
            }
         }
         TYPE_STREAM | TYPE_STREAM2 => {
            let stream = if type_byte == TYPE_STREAM2 {
               read_stream(&mut r)?
            } else {
               read_stream_v1(&mut r, false)?
            };
            StoreValue {
               value: FyroDB::Stream(Box::new(stream)),
               expires_ms: ttl_ms,
            }
         }
         t if is_ext_type(t) => StoreValue {
            value: read_ext_payload(&mut r, t)?,
            expires_ms: ttl_ms,
         },
         _ => {
            return Err(io::Error::new(
               io::ErrorKind::InvalidData,
               "unknown type byte",
            ));
         }
      };

      restore(store, &key, store_value);
      count += 1;
   }

   Ok(count)
}

/// Puts a persisted value into the keyspace.
pub fn restore(store: &Store, key: &[u8], value: StoreValue) {
   if value.expires_ms != 0 {
      store.add_ttl();
   }
   after_load(store, crate::storage::key_str(key), &value.value);
   store.data.insert_bytes(key, value);
}

/// A member without an order cannot be found again.
fn read_score(r: &mut impl Read) -> io::Result<f64> {
   let score = f64::from_bits(read_u64(r)?);
   if score.is_nan() {
      return Err(io::Error::new(io::ErrorKind::InvalidData, "bad zset score"));
   }
   Ok(score)
}

fn read_set_members(reader: &mut impl Read, count: usize) -> io::Result<SetInner> {
   let mut numbers = Vec::new();
   let mut members = (0..count).map(|_| read_member(reader));
   let mut first_text = None;
   for member in members.by_ref() {
      let member = member?;
      if let Some(n) = crate::storage::value::canonical_i64(&member) {
         numbers.push(n);
      } else {
         first_text = Some(member);
         break;
      }
   }
   numbers.sort_unstable();
   numbers.dedup();
   if let Some(text) = first_text {
      let mut set = SetInner::Integers(numbers);
      set.insert_str(&text);
      for member in members {
         set.insert_str(&member?);
      }
      return Ok(set);
   }
   Ok(SetInner::Integers(numbers))
}

pub fn decode_single_value(bytes: &[u8]) -> io::Result<StoreValue> {
   let mut reader = std::io::Cursor::new(bytes);
   let expires_ms = read_u64(&mut reader)?;
   let kind = read_u8(&mut reader)?;
   let value = match kind {
      TYPE_STRING => FyroDB::String(SmallStr::from_bytes(read_bytes_bounded(&mut reader)?)),
      TYPE_HASH => {
         let count = read_count_bounded(&mut reader)? as usize;
         let mut map = HashInner::with_capacity(count.min(1024));
         for _ in 0..count {
            map.insert_small(read_member(&mut reader)?, read_member(&mut reader)?);
         }
         FyroDB::Hash(Box::new(map))
      }
      TYPE_LIST => {
         let count = read_count_bounded(&mut reader)? as usize;
         let mut list = ListInner::new();
         for _ in 0..count {
            list.push_back(&read_member(&mut reader)?);
         }
         FyroDB::List(Box::new(list))
      }
      TYPE_SET => {
         let count = read_count_bounded(&mut reader)? as usize;
         FyroDB::Set(Box::new(read_set_members(&mut reader, count)?))
      }
      TYPE_ZSET => {
         let count = read_count_bounded(&mut reader)? as usize;
         let mut zset = crate::storage::value::ZSetData::new();
         for _ in 0..count {
            let member = read_member(&mut reader)?;
            zset.insert(read_score(&mut reader)?, &member);
         }
         FyroDB::ZSet(Box::new(zset))
      }
      TYPE_JSON => FyroDB::Json(read_string_bounded(&mut reader)?.into_boxed_str()),
      TYPE_STREAM => FyroDB::Stream(Box::new(read_stream_v1(&mut reader, true)?)),
      TYPE_STREAM2 => FyroDB::Stream(Box::new(read_stream(&mut reader)?)),
      t if is_ext_type(t) => read_ext_payload(&mut reader, t)?,
      _ => {
         return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unknown value type",
         ));
      }
   };
   if reader.position() != bytes.len() as u64 {
      return Err(io::Error::new(
         io::ErrorKind::InvalidData,
         "trailing value bytes",
      ));
   }
   Ok(StoreValue { value, expires_ms })
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn restore_set_members_from_arbitrary_order() {
      for (members, integers) in [
         (vec!["2", "-3", "2", "1"], true),
         (
            vec!["9223372036854775807", "0", "-9223372036854775808", "0"],
            true,
         ),
         (vec!["2", "2", "-0", "02", "2", "-0", "0"], false),
         (vec!["name", "2", "2", "-0"], false),
         (vec![], true),
      ] {
         let mut frame = Vec::new();
         write_u64(&mut frame, 6789).unwrap();
         write_u8(&mut frame, TYPE_SET).unwrap();
         write_u32(&mut frame, members.len() as u32).unwrap();
         for member in &members {
            write_bytes(&mut frame, member.as_bytes()).unwrap();
         }
         let value = decode_single_value(&frame).unwrap();
         assert_eq!(value.expires_ms, 6789);
         let set = value.value.as_set().unwrap();
         assert_eq!(matches!(set, SetInner::Integers(_)), integers);
         assert_eq!(
            set.len(),
            members
               .iter()
               .collect::<std::collections::BTreeSet<_>>()
               .len()
         );
         assert!(members.iter().all(|member| set.contains(member)));
         assert!(decode_single_value(&frame[..frame.len() - 1]).is_err());
      }
   }
}
