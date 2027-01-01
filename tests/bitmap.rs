mod common;
use common::*;
use fyro_db::storage::bitmap::{BitField, BitOp, FieldOp, Overflow};
use fyro_db::storage::value::{SmallStr, StoreValue};
use std::collections::VecDeque;
use std::sync::{Arc, Barrier};

#[test]
fn setbit_creates_key() {
   let s = store();
   assert_eq!(s.setbit("k", 7, true), Ok(0));
   assert_eq!(s.getbit("k", 7), Ok(1));
}

#[test]
fn setbit_returns_old_value() {
   let s = store();
   s.setbit("k", 7, true).unwrap();
   assert_eq!(s.setbit("k", 7, false), Ok(1));
   assert_eq!(s.getbit("k", 7), Ok(0));
}

#[test]
fn getbit_missing_key() {
   let s = store();
   assert_eq!(s.getbit("k", 100), Ok(0));
}

#[test]
fn getbit_beyond_length() {
   let s = store();
   s.setbit("k", 0, true).unwrap();
   assert_eq!(s.getbit("k", 100), Ok(0));
}

#[test]
fn setbit_expands_string() {
   let s = store();
   assert_eq!(s.setbit("k", 32, true), Ok(0));
   assert_eq!(s.getbit("k", 32), Ok(1));
   assert_eq!(s.getbit("k", 0), Ok(0));
}

#[test]
fn bitcount_full_string() {
   let s = store();
   s.setbit("k", 0, true).unwrap();
   s.setbit("k", 1, true).unwrap();
   s.setbit("k", 7, true).unwrap();
   assert_eq!(s.bitcount("k", 0, -1, false), Ok(3));
}

#[test]
fn bitcount_byte_range() {
   let s = store();
   for i in 0..8 {
      s.setbit("k", i, true).unwrap();
   }
   s.setbit("k", 8, true).unwrap();
   assert_eq!(s.bitcount("k", 0, 0, false), Ok(8));
   assert_eq!(s.bitcount("k", 1, 1, false), Ok(1));
}

#[test]
fn bitcount_bit_mode() {
   let s = store();
   s.setbit("k", 0, true).unwrap();
   s.setbit("k", 2, true).unwrap();
   s.setbit("k", 4, true).unwrap();
   assert_eq!(s.bitcount("k", 0, 4, true), Ok(3));
   assert_eq!(s.bitcount("k", 0, 1, true), Ok(1));
}

#[test]
fn bitcount_missing_key() {
   let s = store();
   assert_eq!(s.bitcount("k", 0, -1, false), Ok(0));
}

#[test]
fn bitpos_find_first_set() {
   let s = store();
   s.setbit("k", 10, true).unwrap();
   assert_eq!(s.bitpos("k", true, 0, -1, false, false), Ok(10));
}

#[test]
fn bitpos_find_first_clear() {
   let s = store();
   for i in 0..8 {
      s.setbit("k", i, true).unwrap();
   }
   assert_eq!(s.bitpos("k", false, 0, -1, false, false), Ok(8));
}

#[test]
fn bitpos_not_found() {
   let s = store();
   assert_eq!(s.bitpos("k", true, 0, -1, false, false), Ok(-1));
}

#[test]
fn bitpos_zero_on_empty_string_returns_minus_one() {
   let s = store();
   s.set_string("empty", "", 0);

   assert_eq!(s.bitpos("empty", false, 0, -1, false, false), Ok(-1));
   assert_eq!(s.bitpos("missing", false, 0, -1, false, false), Ok(0));
}

#[test]
fn bitpos_bounded_final_byte_mask() {
   let s = store();
   s.setbit("k", 0, true).unwrap();
   assert_eq!(s.bitpos("k", true, 0, 0, true, true), Ok(0));
   assert_eq!(s.bitpos("k", false, 0, 0, true, true), Ok(-1));

   s.setbit("k", 15, true).unwrap();
   assert_eq!(s.bitpos("k", true, 8, 15, true, true), Ok(15));
   assert_eq!(s.bitpos("k", false, 8, 15, true, true), Ok(8));

   for bit in [1, 6, 10] {
      s.setbit("bounded", bit, true).unwrap();
   }
   assert_eq!(s.bitpos("bounded", true, 2, 5, true, true), Ok(-1));
   assert_eq!(s.bitpos("bounded", true, 2, 10, true, true), Ok(6));
   assert_eq!(s.bitpos("bounded", false, 1, 1, true, true), Ok(-1));
   assert_eq!(s.bitpos("bounded", false, 2, 5, true, true), Ok(2));
}

#[test]
fn bitop_and_wrong_type() {
   let s = store();
   s.setbit("a", 0, true).unwrap();
   s.setbit("a", 3, true).unwrap();
   s.lpush("b", &["hello"]).unwrap();
   let r = s.bitop(BitOp::And, "dst", &["a", "b"]);
   assert_eq!(r, Err("WRONGTYPE"));
}

#[test]
fn bitop_or() {
   let s = store();
   s.setbit("a", 0, true).unwrap();
   s.setbit("b", 1, true).unwrap();
   let len = s.bitop(BitOp::Or, "dst", &["a", "b"]).unwrap();
   assert_eq!(len, 1);
   assert_eq!(s.getbit("dst", 0), Ok(1));
   assert_eq!(s.getbit("dst", 1), Ok(1));
}

#[test]
fn bitop_and() {
   let s = store();
   s.setbit("a", 0, true).unwrap();
   s.setbit("a", 1, true).unwrap();
   s.setbit("b", 0, true).unwrap();
   let len = s.bitop(BitOp::And, "dst", &["a", "b"]).unwrap();
   assert_eq!(len, 1);
   assert_eq!(s.getbit("dst", 0), Ok(1));
   assert_eq!(s.getbit("dst", 1), Ok(0));
}

#[test]
fn bitop_xor() {
   let s = store();
   s.setbit("a", 0, true).unwrap();
   s.setbit("a", 1, true).unwrap();
   s.setbit("b", 1, true).unwrap();
   s.bitop(BitOp::Xor, "dst", &["a", "b"]).unwrap();
   assert_eq!(s.getbit("dst", 0), Ok(1));
   assert_eq!(s.getbit("dst", 1), Ok(0));
}

#[test]
fn bitop_not() {
   let s = store();
   s.setbit("a", 0, true).unwrap();
   s.bitop(BitOp::Not, "dst", &["a"]).unwrap();
   assert_eq!(s.getbit("dst", 0), Ok(0));
   assert_eq!(s.getbit("dst", 1), Ok(1));
}

#[test]
fn bitop_different_lengths() {
   let s = store();
   let a = [
      0xF0, 0x0F, 0xAA, 0x55, 0x81, 0x7E, 0x33, 0xCC, 0xA5, 0x5A, 0xFF,
   ];
   let b = [0x0F, 0xF0, 0x0F, 0xF0, 0x81, 0x00, 0xFF, 0x00, 0xFF];
   let set_bytes = |key: &str, bytes: &[u8]| {
      for (byte_idx, byte) in bytes.iter().enumerate() {
         for bit_idx in 0..8 {
            s.setbit(
               key,
               (byte_idx * 8 + bit_idx) as u64,
               *byte & (1 << (7 - bit_idx)) != 0,
            )
            .unwrap();
         }
      }
   };
   let assert_bytes = |key: &str, expected: &[u8]| {
      for (byte_idx, byte) in expected.iter().enumerate() {
         for bit_idx in 0..8 {
            assert_eq!(
               s.getbit(key, (byte_idx * 8 + bit_idx) as u64),
               Ok((byte >> (7 - bit_idx)) & 1)
            );
         }
      }
   };

   set_bytes("a", &a);
   set_bytes("b", &b);

   assert_eq!(s.bitop(BitOp::And, "dst", &["a", "b"]), Ok(11));
   assert_bytes(
      "dst",
      &[
         0x00, 0x00, 0x0A, 0x50, 0x81, 0x00, 0x33, 0x00, 0xA5, 0x00, 0x00,
      ],
   );

   assert_eq!(s.bitop(BitOp::Or, "dst", &["a", "b"]), Ok(11));
   assert_bytes(
      "dst",
      &[
         0xFF, 0xFF, 0xAF, 0xF5, 0x81, 0x7E, 0xFF, 0xCC, 0xFF, 0x5A, 0xFF,
      ],
   );

   assert_eq!(s.bitop(BitOp::Xor, "dst", &["a", "b"]), Ok(11));
   assert_bytes(
      "dst",
      &[
         0xFF, 0xFF, 0xA5, 0xA5, 0x00, 0x7E, 0xCC, 0xCC, 0x5A, 0x5A, 0xFF,
      ],
   );

   assert_eq!(s.bitop(BitOp::Not, "dst", &["a"]), Ok(11));
   assert_bytes(
      "dst",
      &[
         0x0F, 0xF0, 0x55, 0xAA, 0x7E, 0x81, 0xCC, 0x33, 0x5A, 0xA5, 0x00,
      ],
   );
}

#[test]
fn bitop_sources_grow_result() {
   let s = store();
   let short = [0xF0, 0x0F];
   let long = [
      0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xA0, 0xB0,
   ];
   let set_bytes = |key: &str, bytes: &[u8]| {
      for (byte_idx, byte) in bytes.iter().enumerate() {
         for bit_idx in 0..8 {
            s.setbit(
               key,
               (byte_idx * 8 + bit_idx) as u64,
               *byte & (1 << (7 - bit_idx)) != 0,
            )
            .unwrap();
         }
      }
   };
   let assert_bytes = |key: &str, expected: &[u8]| {
      for (byte_idx, byte) in expected.iter().enumerate() {
         for bit_idx in 0..8 {
            assert_eq!(
               s.getbit(key, (byte_idx * 8 + bit_idx) as u64),
               Ok((byte >> (7 - bit_idx)) & 1)
            );
         }
      }
   };

   set_bytes("short", &short);
   set_bytes("long", &long);

   assert_eq!(s.bitop(BitOp::And, "dst", &["short", "long"]), Ok(11));
   assert_bytes("dst", &[0x10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);

   assert_eq!(s.bitop(BitOp::Or, "dst", &["short", "long"]), Ok(11));
   assert_bytes(
      "dst",
      &[
         0xF0, 0x2F, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xA0, 0xB0,
      ],
   );

   assert_eq!(s.bitop(BitOp::Xor, "dst", &["short", "long"]), Ok(11));
   assert_bytes(
      "dst",
      &[
         0xE0, 0x2F, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80, 0x90, 0xA0, 0xB0,
      ],
   );

   assert_eq!(s.bitop(BitOp::And, "dst", &["missing", "long"]), Ok(11));
   assert_bytes("dst", &[0; 11]);

   assert_eq!(s.bitop(BitOp::Or, "dst", &["missing", "long"]), Ok(11));
   assert_bytes("dst", &long);

   assert_eq!(s.bitop(BitOp::Xor, "dst", &["missing", "long"]), Ok(11));
   assert_bytes("dst", &long);
}

#[test]
fn bitop_vector_sized_sources_and_destination_aliases() {
   let a: Vec<u8> = (0..81).map(|i| (i as u8).wrapping_mul(37) ^ 0xA5).collect();
   let b: Vec<u8> = (0..65).map(|i| (i as u8).wrapping_mul(53) ^ 0x5A).collect();
   let c: Vec<u8> = (0..43).map(|i| (i as u8).wrapping_mul(19) ^ 0xC3).collect();
   let fixtures = [("a", &a[..]), ("b", &b[..]), ("c", &c[..])];

   for (name, op) in [
      ("AND", BitOp::And),
      ("OR", BitOp::Or),
      ("XOR", BitOp::Xor),
      ("NOT", BitOp::Not),
   ] {
      let source_cases: &[&[&str]] = if matches!(op, BitOp::Not) {
         &[&["a"]]
      } else {
         &[
            &["a", "b", "c"],
            &["c", "a", "b"],
            &["a", "b", "a", "c"],
            &["a", "missing", "b", "c"],
         ]
      };
      let destinations: &[&str] = if matches!(op, BitOp::Not) {
         &["dst", "a"]
      } else {
         &["dst", "a", "b", "c"]
      };

      for &sources in source_cases {
         for &dest in destinations {
            let s = store();
            let set_bytes = |key: &str, bytes: &[u8]| {
               for (byte_idx, byte) in bytes.iter().enumerate() {
                  for bit_idx in 0..8 {
                     s.setbit(
                        key,
                        (byte_idx * 8 + bit_idx) as u64,
                        *byte & (1 << (7 - bit_idx)) != 0,
                     )
                     .unwrap();
                  }
               }
            };
            let assert_bytes = |key: &str, expected: &[u8]| {
               for (byte_idx, byte) in expected.iter().enumerate() {
                  for bit_idx in 0..8 {
                     assert_eq!(
                        s.getbit(key, (byte_idx * 8 + bit_idx) as u64),
                        Ok((byte >> (7 - bit_idx)) & 1),
                        "{name} sources {sources:?}, destination {dest}, key {key}, byte {byte_idx}, bit {bit_idx}"
                     );
                  }
               }
            };

            for &(key, bytes) in &fixtures {
               set_bytes(key, bytes);
            }
            if dest == "dst" {
               s.setbit("dst", 97 * 8 - 1, true).unwrap();
            }

            let expected: Vec<u8> = (0..a.len())
               .map(|index| {
                  let initial = if matches!(op, BitOp::And) { 0xFF } else { 0 };
                  sources.iter().fold(initial, |result, key| {
                     let byte = fixtures
                        .iter()
                        .find(|(fixture, _)| fixture == key)
                        .and_then(|(_, bytes)| bytes.get(index))
                        .copied()
                        .unwrap_or(0);
                     match op {
                        BitOp::And => result & byte,
                        BitOp::Or => result | byte,
                        BitOp::Xor => result ^ byte,
                        BitOp::Not => !byte,
                     }
                  })
               })
               .collect();

            assert_eq!(
               s.bitop(op, dest, sources),
               Ok(expected.len()),
               "{name} {sources:?} {dest}"
            );
            assert_bytes(dest, &expected);
            assert_eq!(s.getbit(dest, 97 * 8 - 1), Ok(0));
            assert_eq!(s.bitop(BitOp::Or, "check", &[dest]), Ok(expected.len()));
            for &(key, bytes) in &fixtures {
               if key != dest {
                  assert_bytes(key, bytes);
                  assert_eq!(s.bitop(BitOp::Or, "check", &[key]), Ok(bytes.len()));
               }
            }
         }
      }
   }
}

#[test]
fn bitop_not_arity_precedes_source_validation() {
   let s = store();
   s.setbit("dst", 0, true).unwrap();
   s.sadd("wrong", &["member"]).unwrap();
   let long_source = vec![0xA5; 4096];
   s.set(
      "long",
      StoreValue::string_small(SmallStr::from_slice(&long_source)),
   );

   assert_eq!(
      s.bitop(BitOp::Not, "dst", &["missing", "wrong"]),
      Err("ERR BITOP NOT must be called with a single source key.")
   );
   assert_eq!(
      s.bitop(BitOp::Not, "dst", &["missing", "long"]),
      Err("ERR BITOP NOT must be called with a single source key.")
   );
   assert_eq!(s.getbit("dst", 0), Ok(1));
}

#[test]
fn bitop_not_missing_or_expired_source_is_empty() {
   let s = store();
   s.setbit("dst", 7, true).unwrap();

   assert_eq!(s.bitop(BitOp::Not, "dst", &["missing"]), Ok(0));
   assert_eq!(s.getbit("dst", 7), Ok(0));

   set_expired(&s, "expired", "source");
   assert_eq!(s.bitop(BitOp::Not, "dst", &["expired"]), Ok(0));
   assert_eq!(s.getbit("dst", 7), Ok(0));
}

#[test]
fn bitop_matches_byte_operations_at_vector_boundaries() {
   for len in 0..=257 {
      let s = store();
      let input: Vec<u8> = (0..len).map(|i| (i * 73 + 19) as u8).collect();
      let original: Vec<u8> = (0..len + 3).map(|i| (i * 29 + 7) as u8).collect();
      s.set(
         "input",
         StoreValue::string_small(SmallStr::from_slice(&input)),
      );
      s.set(
         "original",
         StoreValue::string_small(SmallStr::from_slice(&original)),
      );

      let assert_bytes = |key: &str, expected: &[u8]| {
         for (byte_idx, byte) in expected.iter().enumerate() {
            for bit_idx in 0..8 {
               assert_eq!(
                  s.getbit(key, (byte_idx * 8 + bit_idx) as u64),
                  Ok((byte >> (7 - bit_idx)) & 1),
                  "len={len}, key={key}, byte={byte_idx}, bit={bit_idx}"
               );
            }
         }
      };

      for (name, op) in [("AND", BitOp::And), ("OR", BitOp::Or), ("XOR", BitOp::Xor)] {
         let expected: Vec<u8> = original
            .iter()
            .enumerate()
            .map(|(i, &byte)| {
               let other = input.get(i).copied().unwrap_or(0);
               match op {
                  BitOp::And => byte & other,
                  BitOp::Or => byte | other,
                  BitOp::Xor => byte ^ other,
                  BitOp::Not => unreachable!(),
               }
            })
            .collect();
         assert_eq!(
            s.bitop(op, "dst", &["original", "input"]),
            Ok(expected.len()),
            "{name}, len={len}"
         );
         assert_bytes("dst", &expected);
      }

      let expected: Vec<u8> = input.iter().map(|byte| !byte).collect();
      assert_eq!(s.bitop(BitOp::Not, "dst", &["input"]), Ok(len));
      assert_bytes("dst", &expected);
   }
}

#[test]
fn setbit_wrong_type() {
   let s = store();
   s.sadd("k", &["member"]).unwrap();
   assert_eq!(s.setbit("k", 0, true), Err("WRONGTYPE"));
}

#[test]
fn getbit_wrong_type() {
   let s = store();
   s.sadd("k", &["member"]).unwrap();
   assert_eq!(s.getbit("k", 0), Err("WRONGTYPE"));
}

// BITFIELD and offset limits

fn run(s: &std::sync::Arc<fyro_db::storage::store::Store>, line: &str) -> String {
   let parts: Vec<&str> = line.split(' ').collect();
   let mut out = Vec::new();
   fyro_db::commands::execute(&parts, s, &mut out);
   String::from_utf8(out).unwrap()
}

#[test]
fn bitfield_matches_redis_semantics() {
   let s = store();
   let ints = |line: &str| run(&s, line).replace("\r\n", " ");
   assert_eq!(ints("BITFIELD f GET u8 100"), "*1 :0 ");
   assert!(!s.exists("f"), "a read must not create the key");
   assert_eq!(ints("BITFIELD f INCRBY i5 100 1 GET u4 0"), "*2 :1 :0 ");
   assert_eq!(
      ints("BITFIELD g SET u8 0 255 SET u8 0 -1 GET i8 0"),
      "*3 :0 :255 :-1 "
   );
   assert_eq!(ints("BITFIELD w INCRBY u2 0 3 INCRBY u2 0 1"), "*2 :3 :0 ");
   assert_eq!(
      ints("BITFIELD t OVERFLOW SAT INCRBY u2 0 9 INCRBY u2 0 -9 INCRBY i8 8 500"),
      "*3 :3 :0 :127 "
   );
   assert_eq!(
      ints("BITFIELD t OVERFLOW FAIL INCRBY u2 0 4 SET i8 8 300 GET i8 8"),
      "*3 $-1 $-1 :127 "
   );
   assert_eq!(ints("BITFIELD t OVERFLOW SAT SET u8 16 -1"), "*1 :0 ");
   assert_eq!(ints("BITFIELD t GET u8 16 GET u8 #2"), "*2 :255 :255 ");
   let (min, max) = (i64::MIN, i64::MAX);
   assert_eq!(
      ints(&format!(
         "BITFIELD m SET i64 3 {max} INCRBY i64 3 1 GET i64 3"
      )),
      format!("*3 :0 :{min} :{min} ")
   );
   assert_eq!(
      ints(&format!(
         "BITFIELD m OVERFLOW SAT INCRBY i64 3 {min} OVERFLOW FAIL INCRBY i64 3 -1"
      )),
      format!("*2 :{min} $-1 ")
   );
   for bad in [
      "GET u8",
      "GET u65 0",
      "GET u0 0",
      "GET é8 0",
      "GET x8 0",
      "SET u8 0 x",
      "GET u8 -1",
      "GET u8 #4611686018427387904",
      "SET u8 4294967289 1",
      "NOPE u8 0 1",
      "OVERFLOW",
      "OVERFLOW X",
   ] {
      assert!(
         run(&s, &format!("BITFIELD bad {bad}")).starts_with("-ERR"),
         "{bad}"
      );
   }
   s.sadd("set", &["x"]).unwrap();
   assert!(run(&s, "BITFIELD set GET u8 0").starts_with("-WRONGTYPE"));
   assert!(run(&s, "BITFIELD set SET u8 0 1").starts_with("-WRONGTYPE"));
}

#[test]
fn bitfield_agrees_with_single_bit_commands() {
   let s = store();
   let mut seed = 0x9e37_79b9_7f4a_7c15u64;
   let mut next = || {
      seed ^= seed << 13;
      seed ^= seed >> 7;
      seed ^= seed << 17;
      seed
   };
   let mut model = vec![false; 400];
   for _ in 0..4000 {
      let bits = (next() % 64 + 1) as usize;
      let offset = (next() % 300) as usize;
      let signed = next() % 2 == 0;
      let value = next() as i64;
      let kind = if signed { 'i' } else { 'u' };
      let raw = model[offset..offset + bits]
         .iter()
         .fold(0u64, |acc, &b| acc << 1 | b as u64);
      let old = if signed && bits < 64 && raw >> (bits - 1) == 1 {
         (raw | !0 << bits) as i64
      } else {
         raw as i64
      };
      let reply = run(&s, &format!("BITFIELD k SET {kind}{bits} {offset} {value}"));
      assert_eq!(reply, format!("*1\r\n:{old}\r\n"));
      for (i, bit) in model[offset..offset + bits].iter_mut().enumerate() {
         *bit = value as u64 >> (bits - 1 - i) & 1 == 1;
      }
      let at = (next() % 400) as usize;
      assert_eq!(s.getbit("k", at as u64), Ok(model[at] as u8));
   }
}

#[test]
fn offsets_beyond_the_string_limit_are_errors() {
   let s = store();
   s.sadd("wrong", &["member"]).unwrap();
   for line in [
      "SETBIT k 4294967296 1",
      "SETBIT k 18446744073709551615 1",
      "BITFIELD k SET u8 4611686018427387904 1",
      "BITFIELD k GET u8 18446744073709551615",
   ] {
      assert_eq!(
         run(&s, line),
         "-ERR bit offset is not an integer or out of range\r\n",
         "{line}"
      );
   }
   assert_eq!(
      s.bitfield(
         "wrong",
         &[(
            BitField {
               signed: false,
               bits: 8,
               offset: u64::MAX,
            },
            FieldOp::Get,
         )]
      ),
      Err("ERR bit offset is not an integer or out of range")
   );
   assert_eq!(
      s.bitfield(
         "wrong",
         &[(
            BitField {
               signed: false,
               bits: 8,
               offset: 0,
            },
            FieldOp::Get,
         )]
      ),
      Err("WRONGTYPE")
   );
   assert_eq!(s.getbit("k", u64::MAX), Ok(0));
}

#[test]
fn bitfield_replaces_expired_collections_but_rejects_live_ones() {
   let s = store();
   let mut expired_set = StoreValue::set(
      ["member".to_owned()]
         .into_iter()
         .collect::<foldhash::HashSet<_>>(),
   );
   expired_set.expires_ms = 1;
   s.set("expired-set", expired_set);
   let mut expired_list = StoreValue::list(VecDeque::from(["member".to_owned()]));
   expired_list.expires_ms = 1;
   s.set("expired-list", expired_list);

   let field = BitField {
      signed: false,
      bits: 8,
      offset: 8,
   };
   for key in ["expired-set", "expired-list"] {
      assert_eq!(
         s.bitfield(key, &[(field, FieldOp::Set(0xA5, Overflow::Wrap))]),
         Ok(vec![Some(0)])
      );
      assert_eq!(
         s.bitfield(key, &[(field, FieldOp::Get)]),
         Ok(vec![Some(0xA5)])
      );
      assert_eq!(s.getbit(key, 0), Ok(0));
   }

   s.sadd("live-set", &["member"]).unwrap();
   s.lpush("live-list", &["member"]).unwrap();
   let field = BitField { offset: 0, ..field };
   let set = [(field, FieldOp::Set(1, Overflow::Wrap))];
   assert_eq!(s.bitfield("live-set", &set), Err("WRONGTYPE"));
   assert_eq!(s.bitfield("live-list", &set), Err("WRONGTYPE"));
}

#[test]
fn concurrent_bitfield_sets_preserve_disjoint_writes_on_missing_keys() {
   const KEY_COUNT: usize = 256;
   let s = store();
   let barrier = Arc::new(Barrier::new(3));
   let left_store = Arc::clone(&s);
   let left_barrier = Arc::clone(&barrier);
   let right_store = Arc::clone(&s);
   let right_barrier = Arc::clone(&barrier);

   std::thread::scope(|scope| {
      scope.spawn(move || {
         for i in 0..KEY_COUNT {
            let key = format!("k{i}");
            left_barrier.wait();
            left_store
               .bitfield(
                  &key,
                  &[(
                     BitField {
                        signed: false,
                        bits: 8,
                        offset: 0,
                     },
                     FieldOp::Set(0xA5, Overflow::Wrap),
                  )],
               )
               .unwrap();
            left_barrier.wait();
         }
      });
      scope.spawn(move || {
         for i in 0..KEY_COUNT {
            let key = format!("k{i}");
            right_barrier.wait();
            right_store
               .bitfield(
                  &key,
                  &[(
                     BitField {
                        signed: false,
                        bits: 8,
                        offset: 128,
                     },
                     FieldOp::Set(0x5A, Overflow::Wrap),
                  )],
               )
               .unwrap();
            right_barrier.wait();
         }
      });
      for _ in 0..KEY_COUNT {
         barrier.wait();
         barrier.wait();
      }
   });

   for i in 0..KEY_COUNT {
      let key = format!("k{i}");
      assert_eq!(
         s.bitfield(
            &key,
            &[(
               BitField {
                  signed: false,
                  bits: 8,
                  offset: 0,
               },
               FieldOp::Get,
            )]
         ),
         Ok(vec![Some(0xA5)]),
         "{key}"
      );
      assert_eq!(
         s.bitfield(
            &key,
            &[(
               BitField {
                  signed: false,
                  bits: 8,
                  offset: 128,
               },
               FieldOp::Get,
            )]
         ),
         Ok(vec![Some(0x5A)]),
         "{key}"
      );
   }
}

#[test]
fn bitfield_signed_fields_sign_extend() {
   let s = store();
   let unsigned_8 = BitField {
      signed: false,
      bits: 8,
      offset: 0,
   };
   let signed_8 = BitField {
      signed: true,
      ..unsigned_8
   };
   s.bitfield("k", &[(unsigned_8, FieldOp::Set(0xFF, Overflow::Wrap))])
      .unwrap();
   assert_eq!(
      s.bitfield("k", &[(signed_8, FieldOp::Get)]),
      Ok(vec![Some(-1)])
   );
   assert_eq!(
      s.bitfield("k", &[(unsigned_8, FieldOp::Get)]),
      Ok(vec![Some(255)])
   );

   let unsigned_4 = BitField {
      bits: 4,
      offset: 8,
      ..unsigned_8
   };
   let signed_4 = BitField {
      signed: true,
      ..unsigned_4
   };
   s.bitfield("k", &[(unsigned_4, FieldOp::Set(0b1111, Overflow::Wrap))])
      .unwrap();
   assert_eq!(
      s.bitfield("k", &[(signed_4, FieldOp::Get)]),
      Ok(vec![Some(-1)])
   );
   assert_eq!(
      s.bitfield("k", &[(unsigned_4, FieldOp::Get)]),
      Ok(vec![Some(15)])
   );

   let unsigned_4 = BitField {
      offset: 12,
      ..unsigned_4
   };
   let signed_4 = BitField {
      signed: true,
      ..unsigned_4
   };
   s.bitfield("k", &[(unsigned_4, FieldOp::Set(0b0111, Overflow::Wrap))])
      .unwrap();
   assert_eq!(
      s.bitfield("k", &[(signed_4, FieldOp::Get)]),
      Ok(vec![Some(7)])
   );
   assert_eq!(
      s.bitfield("k", &[(unsigned_4, FieldOp::Get)]),
      Ok(vec![Some(7)])
   );
}

#[test]
fn bitfield_unaligned_fields_preserve_neighboring_bits() {
   let s = store();
   s.setbit("k", 0, true).unwrap();
   s.setbit("k", 71, true).unwrap();
   let field = BitField {
      signed: false,
      bits: 8,
      offset: 4,
   };
   s.bitfield("k", &[(field, FieldOp::Set(0xAB, Overflow::Wrap))])
      .unwrap();
   assert_eq!(
      s.bitfield("k", &[(field, FieldOp::Get)]),
      Ok(vec![Some(0xAB)])
   );
   assert_eq!(
      s.bitfield(
         "k",
         &[(
            BitField {
               bits: 4,
               offset: 0,
               ..field
            },
            FieldOp::Get,
         )]
      ),
      Ok(vec![Some(0b1000)])
   );

   let field = BitField {
      bits: 13,
      offset: 2,
      ..field
   };
   s.bitfield("k", &[(field, FieldOp::Set(0x1ABC, Overflow::Wrap))])
      .unwrap();
   assert_eq!(
      s.bitfield("k", &[(field, FieldOp::Get)]),
      Ok(vec![Some(0x1ABC)])
   );

   let signed_64 = BitField {
      signed: true,
      bits: 64,
      offset: 3,
   };
   s.bitfield(
      "k",
      &[(signed_64, FieldOp::Set(-123456789012345678, Overflow::Wrap))],
   )
   .unwrap();
   assert_eq!(
      s.bitfield("k", &[(signed_64, FieldOp::Get)]),
      Ok(vec![Some(-123456789012345678)])
   );
   assert_eq!(s.getbit("k", 0), Ok(1));
   assert_eq!(s.getbit("k", 71), Ok(1));
}

#[test]
fn bitfield_command_get_set_incrby() {
   let s = store();
   let mut out = Vec::new();
   fyro_db::commands::bitmap::bitfield(&["BITFIELD", "k", "SET", "u8", "0", "200"], &s, &mut out);
   assert_eq!(String::from_utf8_lossy(&out), "*1\r\n:0\r\n");

   out.clear();
   fyro_db::commands::bitmap::bitfield(&["BITFIELD", "k", "GET", "u8", "0"], &s, &mut out);
   assert_eq!(String::from_utf8_lossy(&out), "*1\r\n:200\r\n");

   out.clear();
   fyro_db::commands::bitmap::bitfield(&["BITFIELD", "k", "INCRBY", "u8", "0", "10"], &s, &mut out);
   assert_eq!(String::from_utf8_lossy(&out), "*1\r\n:210\r\n");

   out.clear();
   fyro_db::commands::bitmap::bitfield(
      &[
         "BITFIELD", "k", "OVERFLOW", "SAT", "INCRBY", "u8", "0", "100",
      ],
      &s,
      &mut out,
   );
   assert_eq!(String::from_utf8_lossy(&out), "*1\r\n:255\r\n");
}
