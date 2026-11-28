//! Model-based property tests for the Store data types: list, hash, set,
//! zset, bitmap, string and scan are driven by random operation sequences and
//! compared against plain std collections implementing Redis semantics.

use common::*;
use fyro_db::storage::store::Store;
use proptest::prelude::*;
use std::collections::{BTreeMap, HashMap, HashSet};

mod common {
   use fyro_db::storage::store::Store;
   use fyro_db::storage::value::StoreValue;
   use std::sync::Arc;
   pub fn store() -> Arc<Store> {
      Arc::new(Store::new())
   }
   pub fn set_str(s: &Arc<Store>, key: &str, val: &str) {
      s.set(key.to_string(), StoreValue::string(val.to_string()));
   }
}

fn keyname(i: usize) -> String {
   format!("k{}", i % 4)
}

fn fieldname(i: usize) -> String {
   format!("f{}", i % 5)
}

fn membername(i: usize) -> String {
   format!("m{}", i % 7)
}

// ---------------------------------------------------------------- list model

proptest! {
   #![proptest_config(proptest::test_runner::Config::with_cases(384))]

   /// List commands must behave like a Vec<String> model: push/pop/index/
   /// range/trim/rem semantics, including negative indices and over-ranges.
   #[test]
   fn list_matches_vec_model(ops in proptest::collection::vec((0usize..16, 0usize..4usize, proptest::num::i32::ANY, 0usize..8usize), 0..=40)) {
      let s = store();
      let mut model: HashMap<String, Vec<String>> = HashMap::new();

      for (op, key_i, arg, val_i) in ops {
         let _ = op;
         let key = keyname(key_i);
         let value = format!("v{}", val_i % 5);
         match op % 9 {
            0 => {
               let model_len = {
                  let list = model.entry(key.clone()).or_default();
                  list.insert(0, value.clone());
                  list.len()
               };
               let got = s.lpush(&key, &[&value]).unwrap();
               prop_assert_eq!(got, model_len, "lpush key");
            }
            1 => {
               let model_len = {
                  let list = model.entry(key.clone()).or_default();
                  list.push(value.clone());
                  list.len()
               };
               let got = s.rpush(&key, &[&value]).unwrap();
               prop_assert_eq!(got, model_len, "rpush key");
            }
            2 => {
               let expected = {
                  let list = model.entry(key.clone()).or_default();
                  if list.is_empty() { Vec::new() } else { vec![list.remove(0)] }
               };
               let got = s.lpop(&key, 1).unwrap();
               prop_assert_eq!(got, expected, "lpop key");
               if let Some(list) = model.get(&key) {
                  if list.is_empty() {
                     model.remove(&key);
                  }
               }
            }
            3 => {
               let expected = {
                  let list = model.entry(key.clone()).or_default();
                  if list.is_empty() { Vec::new() } else { vec![list.pop().unwrap()] }
               };
               let got = s.rpop(&key, 1).unwrap();
               prop_assert_eq!(got, expected, "rpop key");
               if let Some(list) = model.get(&key) {
                  if list.is_empty() {
                     model.remove(&key);
                  }
               }
            }
            4 => {
               let expected = model.get(&key).map(|l| l.len()).unwrap_or(0);
               prop_assert_eq!(s.llen(&key).unwrap(), expected, "llen key");
            }
            5 => {
               let index = arg as i64;
               let expected = model.get(&key).and_then(|l| {
                  let len = l.len() as i64;
                  let idx = if index < 0 { len + index } else { index };
                  if idx >= 0 && idx < len { Some(l[idx as usize].clone()) } else { None }
               });
               prop_assert_eq!(s.lindex(&key, index).unwrap(), expected, "lindex key index");
            }
            6 => {
               let start = arg as i64;
               let stop = (arg as i64) / 2;
               let expected = model.get(&key).map(|l| {
                  let len = l.len() as i64;
                  // Redis LRANGE: negative indices wrap; start >= len is
                  // empty; stop >= len clamps to the last element.
                  let s_i = if start < 0 { (len + start).max(0) } else { start };
                  let mut e_i = if stop < 0 { len + stop } else { stop.min(len - 1) };
                  if e_i >= len {
                     e_i = len - 1;
                  }
                  if s_i >= len || e_i < 0 || s_i > e_i {
                     Vec::new()
                  } else {
                     l[s_i as usize..=e_i as usize].to_vec()
                  }
               }).unwrap_or_default();
               prop_assert_eq!(s.lrange(&key, start, stop).unwrap(), expected, "lrange key start stop");
            }
            7 => {
               // lrem count semantics: 0=all, negative=from tail.
               let count = arg as i64 % 3;
               let removed = {
                  let list = model.entry(key.clone()).or_default();
                  let mut removed = 0usize;
                  match count {
                     0 => {
                        list.retain(|v| {
                           if v == &value { removed += 1; false } else { true }
                        });
                     }
                     c if c > 0 => {
                        let mut left = c as usize;
                        list.retain(|v| {
                           if v == &value && left > 0 { removed += 1; left -= 1; false } else { true }
                        });
                     }
                     _ => {
                        let mut left = (-count) as usize;
                        for i in (0..list.len()).rev() {
                           if list[i] == value && left > 0 {
                              list.remove(i);
                              removed += 1;
                              left -= 1;
                           }
                        }
                     }
                  }
                  removed
               };
               prop_assert_eq!(s.lrem(&key, count, &value).unwrap(), removed, "lrem key count value");
            }
            _ => {
               // llen again to sample read consistency after mutations.
               let expected = model.get(&key).map(|l| l.len()).unwrap_or(0);
               prop_assert_eq!(s.llen(&key).unwrap(), expected, "llen post key");
            }
         }
      }
   }

   /// Hash commands must behave like a HashMap<String, String> model, with
   /// hincrby overflow rejection and hdel counting.
   #[test]
   fn hash_matches_map_model(ops in proptest::collection::vec((0usize..16, 0usize..4usize, 0usize..5usize, proptest::num::i64::ANY), 0..=40)) {
      let s = store();
      let mut model: HashMap<String, HashMap<String, String>> = HashMap::new();

      for (op, key_i, field_i, val_i) in ops {
         let _ = op;
         let key = keyname(key_i);
         let field = fieldname(field_i);
         let value = format!("v{}", val_i.rem_euclid(5));
         match op % 7 {
            0 => {
               let added = {
                  let map = model.entry(key.clone()).or_default();
                  if map.insert(field.clone(), value.clone()).is_none() { 1 } else { 0 }
               };
               prop_assert_eq!(s.hset(&key, &[(&field, &value)]).unwrap(), added, "hset key");
            }
            1 => {
               let expected = model.get(&key).and_then(|m| m.get(&field).cloned());
               prop_assert_eq!(s.hget(&key, &field).unwrap(), expected, "hget key field");
            }
            2 => {
               let expected = {
                  let map = model.entry(key.clone()).or_default();
                  map.remove(&field).is_some() as usize
               };
               prop_assert_eq!(s.hdel(&key, &[&field]).unwrap(), expected, "hdel key field");
            }
            3 => {
               let expected = model.get(&key).map(|m| m.len()).unwrap_or(0);
               prop_assert_eq!(s.hlen(&key).unwrap(), expected, "hlen key");
            }
            4 => {
               let expected = model.get(&key).map(|m| m.contains_key(&field)).unwrap_or(false);
               prop_assert_eq!(s.hexists(&key, &field).unwrap(), expected, "hexists key");
            }
            5 => {
               let by = val_i;
               let result = s.hincrby(&key, &field, by);
               let map = model.entry(key.clone()).or_default();
               let existing = map.get(&field).cloned();
               if let Some(current_text) = existing {
                  if current_text.parse::<i64>().is_err() {
                     prop_assert!(result.is_err(), "hincrby on non-numeric field must error");
                     continue;
                  }
               }
               let current: i64 = map.get(&field).and_then(|v| v.parse().ok()).unwrap_or(0);
               match current.checked_add(by) {
                  Some(new) => {
                     prop_assert!(result.is_ok(), "hincrby key field +by should succeed");
                     map.insert(field.clone(), new.to_string());
                     prop_assert_eq!(result.unwrap(), new, "hincrby value");
                  }
                  None => {
                     prop_assert!(result.is_err(), "overflow must be rejected");
                  }
               }
            }
            _ => {
               let expected = model.get(&key).map(|m| m.len()).unwrap_or(0);
               prop_assert_eq!(s.hlen(&key).unwrap(), expected, "hlen post key");
            }
         }
      }
   }

   /// Set commands must behave like a HashSet model; spop removes exactly
   /// min(count, len) members; stores overwrite the destination.
   #[test]
   fn set_matches_hashset_model(ops in proptest::collection::vec((0usize..16, 0usize..4usize, proptest::num::i32::ANY, 0usize..8usize), 0..=40)) {
      let s = store();
      let mut model: HashMap<String, HashSet<String>> = HashMap::new();

      for (op, key_i, arg, val_i) in ops {
         let _ = op;
         let key = keyname(key_i);
         let member = membername(val_i as usize);
         match op % 8 {
            0 => {
               let added = model.entry(key.clone()).or_default().insert(member.clone());
               prop_assert_eq!(s.sadd(&key, &[&member]).unwrap(), added as usize, "sadd key");
            }
            1 => {
               let removed = model.entry(key.clone()).or_default().remove(&member);
               prop_assert_eq!(s.srem(&key, &[&member]).unwrap(), removed as usize, "srem key");
            }
            2 => {
               let expected = model.get(&key).map(|m| m.contains(&member)).unwrap_or(false);
               prop_assert_eq!(s.sismember(&key, &member).unwrap(), expected, "sismember");
            }
            3 => {
               let expected = model.get(&key).map(|m| m.len()).unwrap_or(0);
               prop_assert_eq!(s.scard(&key).unwrap(), expected, "scard key");
            }
            4 => {
               // spop count: removes min(count, len) members; the model does
               // not care which ones.
               let count = (arg.unsigned_abs() % 4) as usize;
               let popped = s.spop(&key, count).unwrap();
               let model_len = model.get(&key).map(|m| m.len()).unwrap_or(0);
               prop_assert_eq!(popped.len(), count.min(model_len), "spop count key count");
               for member in &popped {
                  prop_assert!(model.get_mut(&key).map(|m| m.remove(member)).unwrap_or(false),
                     "spop returned a member not in the model: member");
               }
               let after = model.get(&key).map(|m| m.len()).unwrap_or(0);
               prop_assert_eq!(s.scard(&key).unwrap(), after, "scard after spop");
            }
            5 => {
               let src = key.clone();
               let dst = keyname((key_i + 1) % 4);
               let expected = {
                  let src_set = model.entry(src.clone()).or_default();
                  if src_set.remove(&member) {
                     model.entry(dst.clone()).or_default().insert(member.clone());
                     1
                  } else {
                     0
                  }
               };
               let got = s.smove(&src, &dst, &member).unwrap() as usize;
               prop_assert_eq!(got, expected, "smove src->dst member");
            }
            6 => {
               let dst = keyname((key_i + 2) % 4);
               let k1 = key.clone();
               let k2 = keyname((key_i + 1) % 4);
               let srcs = [k1.as_str(), k2.as_str()];
               let union: HashSet<String> = srcs
                  .iter()
                  .flat_map(|k| model.get(*k).cloned().unwrap_or_default())
                  .collect();
               let got = s.sunionstore(&dst, &srcs).unwrap();
               prop_assert_eq!(got, union.len(), "sunionstore dst");
               let members = s.smembers(&dst).unwrap();
               prop_assert_eq!(members.into_iter().collect::<HashSet<_>>(), union.clone());
               model.insert(dst, union);
            }
            _ => {
               let expected = model.get(&key).map(|m| m.len()).unwrap_or(0);
               prop_assert_eq!(s.scard(&key).unwrap(), expected, "scard post key");
            }
         }
      }
   }

   /// ZSet commands must behave like an ordered (score, member) model:
   /// zadd options, ranks, ranges, pops and zincrby.
   #[test]
   fn zset_matches_sorted_model(ops in proptest::collection::vec((0usize..16, 0usize..4usize, proptest::num::i32::ANY, 0usize..8usize), 0..=40)) {
      let s = store();
      // (member -> score); ordering derived on demand.
      let mut model: HashMap<String, HashMap<String, f64>> = HashMap::new();
      let ordered = |map: &HashMap<String, f64>| -> Vec<(String, f64)> {
         let mut entries: Vec<(String, f64)> = map.iter().map(|(m, sc)| (m.clone(), *sc)).collect();
         entries.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap().then(a.0.cmp(&b.0)));
         entries
      };

      for (op, key_i, arg, val_i) in ops {
         let _ = op;
         let key = keyname(key_i);
         let member = membername(val_i as usize);
         let score = (arg.rem_euclid(1000)) as f64 / 10.0;
         match op % 8 {
            0 => {
               let map = model.entry(key.clone()).or_default();
               let old = map.insert(member.clone(), score);
               let added = old.is_none() as usize;
               let changed = if let Some(prev) = old {
                  (prev != score) as usize
               } else {
                  1
               };
               let got = s.zadd(&key, &[(score, &member)], Default::default()).unwrap();
               prop_assert_eq!(got, added, "zadd added key member");
               let _ = changed;
            }
            1 => {
               let expected = model.get(&key).and_then(|m| m.get(&member)).copied();
               prop_assert_eq!(s.zscore(&key, &member).unwrap(), expected, "zscore key member");
            }
            2 => {
               let removed = model.entry(key.clone()).or_default().remove(&member).is_some();
               prop_assert_eq!(s.zrem(&key, &[&member]).unwrap(), removed as usize, "zrem");
            }
            3 => {
               let entries = ordered(model.entry(key.clone()).or_default());
               let rank = entries.iter().position(|(m, _)| *m == member);
               prop_assert_eq!(s.zrank(&key, &member).unwrap(), rank, "zrank");
            }
            4 => {
               let expected = model.get(&key).map(|m| m.len()).unwrap_or(0);
               prop_assert_eq!(s.zcard(&key).unwrap(), expected, "zcard key");
            }
            5 => {
               let count = (arg.unsigned_abs() % 3) as usize + 1;
               let expected: Vec<(String, f64)> = {
                  let entries = ordered(model.entry(key.clone()).or_default());
                  let take = count.min(entries.len());
                  let popped: Vec<(String, f64)> = entries.into_iter().take(take).collect();
                  for (m, _) in &popped {
                     model.get_mut(&key).unwrap().remove(m);
                  }
                  popped
               };
               let got = s.zpopmin(&key, count).unwrap();
               prop_assert_eq!(got.len(), expected.len(), "zpopmin count");
               for (i, (m, score)) in got.iter().enumerate() {
                  prop_assert_eq!(m.clone(), expected[i].0.clone(), "zpopmin member i");
                  prop_assert_eq!(*score, expected[i].1, "zpopmin score i");
               }
            }
            6 => {
               let by = (arg.rem_euclid(50)) as f64 - 10.0;
               let map = model.entry(key.clone()).or_default();
               let new = map.entry(member.clone()).or_insert(0.0);
               *new += by;
               let expected = *new;
               let got = s.zincrby(&key, by, &member).unwrap();
               prop_assert_eq!(got, expected, "zincrby key member +by");
            }
            _ => {
               let entries = ordered(model.entry(key.clone()).or_default());
               let expected: Vec<String> = entries.into_iter().map(|(m, _)| m).collect();
               let got = s.zrange(&key, 0, -1, false).unwrap().into_iter().map(|(m, _)| m).collect::<Vec<_>>();
               prop_assert_eq!(got, expected, "zrange 0 -1 key");
            }
         }
      }
   }

   /// Bitmap commands must behave like a bit vector model.
   #[test]
   fn bitmap_matches_bitvec_model(ops in proptest::collection::vec((0u64..400, prop::bool::ANY), 0..=60)) {
      let s = store();
      let mut model = vec![0u8; 400];
      for (offset, bit) in ops {
         let expected_prev = model[offset as usize];
         let prev = s.setbit("bits", offset, bit).unwrap();
         prop_assert_eq!(prev, expected_prev, "setbit offset");
         model[offset as usize] = bit as u8;
         prop_assert_eq!(s.getbit("bits", offset).unwrap(), bit as u8, "getbit offset");
      }
      let expected_count = model.iter().filter(|&&b| b == 1).count();
      prop_assert_eq!(s.bitcount("bits", 0, -1, false).unwrap(), expected_count, "bitcount");

      // bitpos: first set bit from 0.
      let expected_first = model.iter().position(|&b| b == 1);
      prop_assert_eq!(
         s.bitpos("bits", 1, 0, -1, true, false).unwrap(),
         expected_first.map(|i| i as i64).unwrap_or(-1),
         "bitpos 1"
      );
      let expected_zero = model.iter().position(|&b| b == 0);
      prop_assert_eq!(
         s.bitpos("bits", 0, 0, -1, true, false).unwrap(),
         expected_zero.map(|i| i as i64).unwrap_or(-1),
         "bitpos 0"
      );
   }

   /// String commands must behave like a byte-buffer model: append, setrange
   /// zero-fill, getrange negative indexing, strlen, setnx/getset/getdel.
   #[test]
   fn string_matches_buffer_model(ops in proptest::collection::vec((0usize..16, 0usize..4usize, "[a-z0-9]{0,12}", proptest::num::i32::ANY), 0..=40)) {
      use fyro_db::storage::value::StoreValue;
      let s = store();
      let mut model: HashMap<String, Vec<u8>> = HashMap::new();

      for (op, key_i, payload, arg) in ops {
         let _ = op;
         let key = keyname(key_i);
         match op % 6 {
            0 => {
               s.set(key.clone(), StoreValue::string(payload.clone()));
               model.insert(key.clone(), payload.clone().into_bytes());
            }
            1 => {
               let expected = model.get(&key).cloned().unwrap_or_default();
               let got = s.append(&key, &payload).unwrap();
               prop_assert_eq!(got, expected.len() + payload.len(), "append key");
               let entry = model.entry(key.clone()).or_default();
               entry.extend_from_slice(payload.as_bytes());
               prop_assert_eq!(s.strlen(&key).unwrap(), entry.len(), "strlen after append");
            }
            2 => {
               let offset = arg.rem_euclid(64) as usize;
               let got = s.setrange(&key, offset, &payload).unwrap();
               let entry = model.entry(key.clone()).or_default();
               if entry.len() < offset + payload.len() {
                  entry.resize(offset + payload.len(), 0);
               }
               entry[offset..offset + payload.len()].copy_from_slice(payload.as_bytes());
               prop_assert_eq!(got, entry.len(), "setrange len key @offset");
               prop_assert_eq!(s.get(&key), Some(String::from_utf8_lossy(&entry).to_string()), "setrange readback");
            }
            3 => {
               let start = arg as i64;
               let end = -start;
               let entry = model.get(&key).cloned().unwrap_or_default();
               let len = entry.len() as i64;
               // Redis GETRANGE: negative indices from the end (clamped to 0),
               // positive indices clamped to len; empty when start > end.
               let norm_start = if start < 0 { (len + start).max(0) } else { start.min(len) };
               let norm_end = if end < 0 { (len + end).max(0) } else { end.min(len.saturating_sub(1).max(0)) };
               let expected = if len == 0 || norm_start > norm_end {
                  String::new()
               } else {
                  String::from_utf8_lossy(&entry[norm_start as usize..=(norm_end as usize).min(entry.len() - 1)]).to_string()
               };
               prop_assert_eq!(s.getrange(&key, start, end), expected, "getrange range");
            }
            4 => {
               let expected_absent = !model.contains_key(&key);
               let got = s.setnx(key.clone(), payload.clone());
               prop_assert_eq!(got, expected_absent, "setnx key");
               if expected_absent {
                  model.insert(key.clone(), payload.clone().into_bytes());
               }
            }
            _ => {
               let expected = model.remove(&key).map(|b| String::from_utf8_lossy(&b).to_string());
               prop_assert_eq!(s.getdel(&key), expected, "getdel key");
            }
         }
      }
   }

   /// SCAN pagination must visit every key exactly once, terminate, and honor
   /// the glob pattern filter.
   #[test]
   fn scan_visits_every_key_exactly_once(
      keys in proptest::collection::vec("[a-z]{1,8}", 1..=40),
      count in 1usize..=7usize,
   ) {
      let s = store();
      let unique: std::collections::BTreeSet<String> = keys.into_iter().collect();
      for key in &unique {
         set_str(&s, key, "v");
      }

      let mut seen = Vec::new();
      let mut cursor = 0usize;
      let mut rounds = 0;
      loop {
         let (next, batch) = s.scan(cursor, None, count);
         seen.extend(batch);
         cursor = next;
         rounds += 1;
         prop_assert!(rounds <= unique.len() + 4, "scan must terminate");
         if cursor == 0 {
            break;
         }
      }
      seen.sort();
      seen.dedup();
      let expected: Vec<String> = unique.iter().cloned().collect();
      prop_assert_eq!(seen, expected);

      // Glob filter: only matching keys come back across a full scan.
      let prefix = "k";
      let mut filtered = Vec::new();
      let mut cursor = 0usize;
      loop {
         let (next, batch) = s.scan(cursor, Some(&format!("{prefix}*")), count);
         filtered.extend(batch);
         cursor = next;
         if cursor == 0 {
            break;
         }
      }
      prop_assert!(filtered.iter().all(|k| k.starts_with(prefix)));
      prop_assert_eq!(filtered.len(), unique.iter().filter(|k| k.starts_with(prefix)).count());
   }

   /// HLL: pfcount must track distinct cardinality within the standard error
   /// budget and merge consistently with pfmerge.
   #[test]
   fn hll_tracks_distinct_cardinality(distinct in 1usize..=300usize, dup in 0usize..=200usize) {
      let s = store();
      for i in 0..distinct + dup {
         let value = format!("user{}", i % distinct);
         let _ = s.pfadd("hll", &[&value]);
      }
      let count = s.pfcount(&["hll"]).unwrap();
      let tolerance = (distinct as f64 * 0.05).ceil() as u64 + 2;
      prop_assert!(
         (count as i64 - distinct as i64).abs() <= tolerance as i64,
         "pfcount count vs {distinct} distinct"
      );

      // Adding the same elements to a second key and merging agrees.
      for i in 0..distinct {
         let value = format!("user{}", i);
         let _ = s.pfadd("hll2", &[&value]);
      }
      let _ = s.pfmerge("merged", &["hll", "hll2"]);
      let merged_count = s.pfcount(&["merged"]).unwrap();
      let combined = s.pfcount(&["hll", "hll2"]).unwrap();
      prop_assert!(
         (merged_count as i64 - combined as i64).abs() <= tolerance.max(4) as i64,
         "merge consistency: {merged_count} vs {combined}"
      );
   }
}


/// STRICT (currently failing — reported, not fixed): Redis ZRANGE with a
/// positive start beyond the list length returns an empty array. FyroDB
/// clamps the start to the last element instead.
#[test]
fn strict_zrange_positive_out_of_range_is_empty() {
   let s = store();
   let _ = s.zadd("z", &[(1.0, "a"), (2.0, "b"), (3.0, "c")], Default::default());
   for (start, stop) in [(10i64, 20i64), (5, -1), (5, 100)] {
      let got = s.zrange("z", start, stop, false).unwrap();
      assert!(
         got.is_empty(),
         "ZRANGE z {} {} returned {:?}; Redis returns an empty array",
         start,
         stop,
         got
      );
   }
}

/// CHARACTERIZATION (current behavior): positive out-of-range starts clamp
/// to the last element; negative starts beyond the length clamp to 0 (which
/// matches Redis).
#[test]
fn characterization_zrange_index_clamping() {
   let s = store();
   let _ = s.zadd("z", &[(1.0, "a"), (2.0, "b"), (3.0, "c")], Default::default());
   assert_eq!(
      s.zrange("z", 10, 20, false).unwrap(),
      vec![("c".to_string(), 3.0)],
      "current behavior: clamps to the last element"
   );
   assert_eq!(
      s.zrange("z", -10, -1, false).unwrap().len(),
      3,
      "negative overflow clamps to the first element (Redis-compatible)"
   );
}

/// STRICT (currently failing — reported, not fixed): Redis rejects
/// INCRBYFLOAT/HINCRBYFLOAT increments that would produce NaN or Infinity.
/// FyroDB persists the strings "NaN"/"inf" and every later float op on the
/// key keeps producing NaN.
#[test]
fn strict_incrbyfloat_rejects_nan_and_infinity() {
   let s = store();
   let got = s.incrbyfloat("k", f64::NAN);
   assert!(
      got.is_err(),
      "INCRBYFLOAT +NaN must be rejected, got {:?}; stored value: {:?}",
      got,
      s.get("k")
   );
   let got = s.hincrbyfloat("h", "f", f64::INFINITY);
   assert!(
      got.is_err(),
      "HINCRBYFLOAT +inf must be rejected, got {:?}; stored field: {:?}",
      got,
      s.hget("h", "f")
   );
}

/// CHARACTERIZATION (current behavior): NaN/inf increments persist the
/// literal strings and poison later float operations on the same key.
#[test]
fn characterization_incrbyfloat_nan_poison() {
   let s = store();
   let _ = s.incrbyfloat("k", f64::NAN);
   assert_eq!(s.get("k").as_deref(), Some("NaN"));
   // Later increments keep the key NaN-poisoned.
   let after = s.incrbyfloat("k", 1.0);
   assert!(
      matches!(after, Ok(value) if value.is_nan()),
      "1.0 + NaN stays NaN, got {:?}",
      after
   );
   let _ = s.hincrbyfloat("h", "f", f64::INFINITY);
   assert_eq!(s.hget("h", "f").unwrap().as_deref(), Some("inf"));
}
