use super::*;

pub fn load(store: &Store, path: &str) -> io::Result<usize> {
   load_with_policy(store, path, false)
}

pub fn load_strict(store: &Store, path: &str) -> io::Result<usize> {
   load_with_policy(store, path, true)
}

fn load_with_policy(store: &Store, path: &str, strict: bool) -> io::Result<usize> {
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

   let now = now_ms();
   let mut count = 0usize;

   loop {
      let type_byte = match read_u8(&mut r) {
         Ok(b) => b,
         Err(ref e) if e.kind() == io::ErrorKind::UnexpectedEof => {
            if strict {
               return Err(io::Error::new(
                  io::ErrorKind::InvalidData,
                  "truncated RDB snapshot",
               ));
            }
            eprintln!("[rdb] warning: truncated file, loaded {count} keys");
            break;
         }
         Err(e) => return Err(e),
      };

      if type_byte == TYPE_EOF {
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

      let ttl_ms = read_u64(&mut r)?;
      reject_unsupported_expiration(ttl_ms)?;
      let key = read_string_bounded(&mut r)?;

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
            StoreValue::with_expiry(FyroDB::String(SmallStr::from_bytes(val)), ttl_ms)
         }
         TYPE_HASH => {
            let n = read_u32(&mut r)? as usize;
            if n > 10_000_000 {
               return Err(io::Error::new(
                  io::ErrorKind::InvalidData,
                  "hash field count too large",
               ));
            }
            let mut h = HashMap::with_capacity(n.min(1024));
            for _ in 0..n {
               let field = read_string_bounded(&mut r)?;
               let val = read_bytes_bounded(&mut r)?;
               h.insert(
                  SmallStr::from_bytes(field.into_bytes()),
                  SmallStr::from_bytes(val),
               );
            }
            StoreValue::with_expiry(FyroDB::Hash(Box::new(HashInner::Full(Box::new(h)))), ttl_ms)
         }
         TYPE_LIST => {
            let n = read_u32(&mut r)? as usize;
            if n > 10_000_000 {
               return Err(io::Error::new(
                  io::ErrorKind::InvalidData,
                  "list length too large",
               ));
            }
            let mut l = ListInner::new();
            for _ in 0..n {
               l.push_back(&read_string_bounded(&mut r)?);
            }
            StoreValue::with_expiry(FyroDB::List(Box::new(l)), ttl_ms)
         }
         TYPE_SET => {
            let n = read_u32(&mut r)? as usize;
            if n > 10_000_000 {
               return Err(io::Error::new(
                  io::ErrorKind::InvalidData,
                  "set size too large",
               ));
            }
            StoreValue::with_expiry(FyroDB::Set(Box::new(read_set_members(&mut r, n)?)), ttl_ms)
         }
         TYPE_ZSET => {
            let n = read_u32(&mut r)? as usize;
            if n > 10_000_000 {
               return Err(io::Error::new(
                  io::ErrorKind::InvalidData,
                  "zset size too large",
               ));
            }
            let mut z = crate::storage::value::ZSetData::new();
            for _ in 0..n {
               let member = read_string_bounded(&mut r)?;
               let score_bits = read_u64(&mut r)?;
               let score = f64::from_bits(score_bits);
               z.insert(score, member.as_str());
            }
            StoreValue::with_expiry(FyroDB::ZSet(Box::new(z)), ttl_ms)
         }
         TYPE_JSON => {
            let json_str = read_string_bounded(&mut r)?;
            StoreValue::with_expiry(FyroDB::Json(json_str.into_boxed_str()), ttl_ms)
         }
         TYPE_STREAM | TYPE_STREAM2 => {
            let stream = if type_byte == TYPE_STREAM2 {
               read_stream(&mut r)?
            } else {
               read_stream_v1(&mut r, false)?
            };
            StoreValue::with_expiry(FyroDB::Stream(Box::new(stream)), ttl_ms)
         }
         _ => {
            return Err(io::Error::new(
               io::ErrorKind::InvalidData,
               "unknown type byte",
            ));
         }
      };

      if store_value.expires_ms().is_some() {
         store.add_ttl();
      }
      store.data.insert(key, store_value);
      count += 1;
   }

   Ok(count)
}

#[inline]
fn reject_unsupported_expiration(deadline: u64) -> io::Result<()> {
   if !cfg!(feature = "expiration") && deadline != 0 {
      return Err(io::Error::new(
         io::ErrorKind::InvalidData,
         "expiration is disabled",
      ));
   }
   Ok(())
}

fn read_set_members(reader: &mut impl Read, count: usize) -> io::Result<SetInner> {
   let mut numbers = Vec::new();
   let mut members = (0..count).map(|_| read_string_bounded(reader));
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
      set.insert(text);
      for member in members {
         set.insert(member?);
      }
      return Ok(set);
   }
   Ok(SetInner::Integers(numbers))
}

pub fn decode_single_value(bytes: &[u8]) -> io::Result<StoreValue> {
   let mut reader = std::io::Cursor::new(bytes);
   let expires_ms = read_u64(&mut reader)?;
   reject_unsupported_expiration(expires_ms)?;
   let kind = read_u8(&mut reader)?;
   let value = match kind {
      TYPE_STRING => FyroDB::String(SmallStr::from_bytes(read_bytes_bounded(&mut reader)?)),
      TYPE_HASH => {
         let count = read_count_bounded(&mut reader)? as usize;
         let mut map = HashMap::with_capacity(count.min(1024));
         for _ in 0..count {
            map.insert(
               SmallStr::from_string(read_string_bounded(&mut reader)?),
               SmallStr::from_bytes(read_bytes_bounded(&mut reader)?),
            );
         }
         FyroDB::Hash(Box::new(HashInner::Full(Box::new(map))))
      }
      TYPE_LIST => {
         let count = read_count_bounded(&mut reader)? as usize;
         let mut list = ListInner::new();
         for _ in 0..count {
            list.push_back(&read_string_bounded(&mut reader)?);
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
            let member = read_string_bounded(&mut reader)?;
            zset.insert(f64::from_bits(read_u64(&mut reader)?), &member);
         }
         FyroDB::ZSet(Box::new(zset))
      }
      TYPE_JSON => FyroDB::Json(read_string_bounded(&mut reader)?.into_boxed_str()),
      TYPE_STREAM => FyroDB::Stream(Box::new(read_stream_v1(&mut reader, true)?)),
      TYPE_STREAM2 => FyroDB::Stream(Box::new(read_stream(&mut reader)?)),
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
   Ok(StoreValue::with_expiry(value, expires_ms))
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn restore_set_members_from_arbitrary_order() {
      let deadline = if cfg!(feature = "expiration") {
         6789
      } else {
         0
      };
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
         write_u64(&mut frame, deadline).unwrap();
         write_u8(&mut frame, TYPE_SET).unwrap();
         write_u32(&mut frame, members.len() as u32).unwrap();
         for member in &members {
            write_bytes(&mut frame, member.as_bytes()).unwrap();
         }
         let value = decode_single_value(&frame).unwrap();
         assert_eq!(value.expires_ms(), (deadline != 0).then_some(deadline));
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

   #[test]
   fn single_value_expiration_feature() {
      for deadline in [0, 1, u64::MAX] {
         let frame = crate::storage::rdb::encode_string_value(b"value", deadline);
         let result = decode_single_value(&frame);
         if cfg!(feature = "expiration") || deadline == 0 {
            let value = result.unwrap();
            assert_eq!(value.expires_ms(), (deadline != 0).then_some(deadline));
            assert_eq!(
               crate::storage::rdb::encode_single_value(&value).unwrap(),
               frame
            );
         } else {
            assert_eq!(result.err().unwrap().kind(), io::ErrorKind::InvalidData);
         }
      }
   }

   #[test]
   fn snapshot_expiration_feature() {
      let path = Path::new(env!("CARGO_MANIFEST_DIR"))
         .join("target")
         .join(format!("rdb-expiration-feature-{}", std::process::id()));
      for strict in [false, true] {
         for deadline in [0, 1, u64::MAX] {
            let mut frame = Vec::new();
            frame.extend_from_slice(MAGIC);
            write_u8(&mut frame, VERSION).unwrap();
            write_u8(&mut frame, TYPE_STRING).unwrap();
            write_u64(&mut frame, deadline).unwrap();
            write_bytes(&mut frame, b"key").unwrap();
            write_bytes(&mut frame, b"new").unwrap();
            write_u8(&mut frame, TYPE_EOF).unwrap();
            fs::write(&path, frame).unwrap();
            let store = Store::new();
            store.set("key", StoreValue::string("old".to_owned()));
            let result = load_with_policy(&store, path.to_str().unwrap(), strict);
            if !cfg!(feature = "expiration") && deadline != 0 {
               assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
               assert_eq!(store.get("key").as_deref(), Some("old"));
            } else if deadline == 1 {
               assert_eq!(result.unwrap(), 0);
               assert_eq!(store.get("key").as_deref(), Some("old"));
            } else {
               assert_eq!(result.unwrap(), 1);
               assert_eq!(store.get("key").as_deref(), Some("new"));
               assert_eq!(
                  store.data.get_ref("key").unwrap().expires_ms(),
                  (deadline != 0).then_some(deadline)
               );
            }
         }
      }
      fs::remove_file(path).unwrap();
   }
}
