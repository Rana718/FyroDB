mod common;
use common::*;
use fyro_db::storage::bitmap::BitOp;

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
   assert_eq!(s.bitpos("k", 1, 0, -1, false, false), Ok(10));
}

#[test]
fn bitpos_find_first_clear() {
   let s = store();
   for i in 0..8 {
      s.setbit("k", i, true).unwrap();
   }
   assert_eq!(s.bitpos("k", 0, 0, -1, false, false), Ok(8));
}

#[test]
fn bitpos_not_found() {
   let s = store();
   assert_eq!(s.bitpos("k", 1, 0, -1, false, false), Ok(-1));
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
   assert_eq!(s.getbit("k", u64::MAX), Ok(0));
}
