use crate::commands::args::{ERR_SYNTAX, eq, int, tri};
use crate::storage::bitmap::{BitField, BitOp, FieldOp, Overflow};
use crate::storage::store::Store;
use crate::utils::resp;
use crate::{parse_int, store_ok, wt};

pub fn setbit(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, offset, value] = parts else {
      return resp::write_wrong_args(out, "setbit");
   };
   let off = parse_int!(out, offset, u64);
   let val = parse_int!(out, value, u8);
   if val > 1 {
      return resp::write_err(out, "bit is not an integer or out of range");
   }
   resp::write_integer(out, store_ok!(out, store.setbit(key, off, val == 1)) as i64);
}

pub fn getbit(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, offset] = parts else {
      return resp::write_wrong_args(out, "getbit");
   };
   let Ok(off) = offset.parse::<u32>() else {
      return resp::write_err(out, "bit offset is not an integer or out of range");
   };
   resp::write_integer(out, wt!(out, store.getbit(key, u64::from(off))) as i64);
}

fn bit_unit(mode: &str) -> Result<bool, &'static str> {
   if eq(mode, "BIT") {
      Ok(true)
   } else if eq(mode, "BYTE") {
      Ok(false)
   } else {
      Err(ERR_SYNTAX)
   }
}

pub fn bitcount(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let (key, start, end, use_bit) = match parts {
      [_, key] => (*key, 0i64, -1i64, false),
      [_, key, start, end] => {
         let s = parse_int!(out, start);
         let e = parse_int!(out, end);
         (*key, s, e, false)
      }
      [_, key, start, end, mode] => {
         let s = parse_int!(out, start);
         let e = parse_int!(out, end);
         let use_bit = tri!(out, bit_unit(mode));
         (*key, s, e, use_bit)
      }
      _ => return resp::write_wrong_args(out, "bitcount"),
   };
   resp::write_integer(
      out,
      wt!(out, store.bitcount(key, start, end, use_bit)) as i64,
   );
}

pub fn bitpos(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, bit_str, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "bitpos");
   };
   let bit = parse_int!(out, bit_str, u8);
   if bit > 1 {
      return resp::write_err(out, "bit is not an integer or out of range");
   }
   let (start, end, has_end, use_bit) = match rest {
      [] => (0i64, -1i64, false, false),
      [s] => (parse_int!(out, s), -1i64, false, false),
      [s, e] => (parse_int!(out, s), parse_int!(out, e), true, false),
      [s, e, mode] => {
         let use_bit = tri!(out, bit_unit(mode));
         (parse_int!(out, s), parse_int!(out, e), true, use_bit)
      }
      _ => return resp::write_wrong_args(out, "bitpos"),
   };
   resp::write_integer(
      out,
      store_ok!(
         out,
         store.bitpos(key, bit != 0, start, end, has_end, use_bit)
      ),
   );
}

pub fn bitop(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, op_str, dest, keys @ ..] = parts else {
      return resp::write_wrong_args(out, "bitop");
   };
   if keys.is_empty() {
      return resp::write_wrong_args(out, "bitop");
   }
   let op = if op_str.eq_ignore_ascii_case("AND") {
      BitOp::And
   } else if op_str.eq_ignore_ascii_case("OR") {
      BitOp::Or
   } else if op_str.eq_ignore_ascii_case("XOR") {
      BitOp::Xor
   } else if op_str.eq_ignore_ascii_case("NOT") {
      BitOp::Not
   } else {
      return resp::write_err(out, "syntax error");
   };
   resp::write_integer(out, store_ok!(out, store.bitop(op, dest, keys)) as i64);
}

pub fn bitfield(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "bitfield");
   };
   let ops = tri!(out, parse_bitfield(rest));
   let replies = store_ok!(out, store.bitfield(key, &ops));
   resp::write_array_header(out, replies.len());
   for reply in replies {
      match reply {
         Some(v) => resp::write_integer(out, v),
         None => resp::write_nil(out),
      }
   }
}

fn parse_bitfield(args: &[&str]) -> Result<Vec<(BitField, FieldOp)>, &'static str> {
   let mut ops = Vec::new();
   let mut overflow = Overflow::Wrap;
   let mut rest = args;
   while let [name, tail @ ..] = rest {
      if eq(name, "OVERFLOW") {
         let [mode, tail @ ..] = tail else {
            return Err(ERR_SYNTAX);
         };
         overflow = if eq(mode, "WRAP") {
            Overflow::Wrap
         } else if eq(mode, "SAT") {
            Overflow::Sat
         } else if eq(mode, "FAIL") {
            Overflow::Fail
         } else {
            return Err("ERR Invalid OVERFLOW type specified");
         };
         rest = tail;
         continue;
      }
      let [kind, offset, tail @ ..] = tail else {
         return Err(ERR_SYNTAX);
      };
      if eq(name, "GET") {
         ops.push((parse_field(kind, offset)?, FieldOp::Get));
         rest = tail;
         continue;
      }
      let [value, tail @ ..] = tail else {
         return Err(ERR_SYNTAX);
      };
      let op: fn(i64, Overflow) -> FieldOp = if eq(name, "SET") {
         FieldOp::Set
      } else if eq(name, "INCRBY") {
         FieldOp::IncrBy
      } else {
         return Err(ERR_SYNTAX);
      };
      let field = parse_field(kind, offset)?;
      ops.push((field, op(int(value)?, overflow)));
      rest = tail;
   }
   Ok(ops)
}

fn parse_field(kind: &str, offset: &str) -> Result<BitField, &'static str> {
   const ERR_TYPE: &str = "ERR invalid bitfield type";
   let signed = match kind.as_bytes().first() {
      Some(b'i' | b'I') => true,
      Some(b'u' | b'U') => false,
      _ => return Err(ERR_TYPE),
   };
   let bits = match kind[1..].parse::<u32>() {
      Ok(bits @ 1..=64) => bits,
      _ => return Err(ERR_TYPE),
   };
   let (digits, unit) = match offset.strip_prefix('#') {
      Some(index) => (index, bits as u64),
      None => (offset, 1),
   };
   let offset = digits.parse::<u64>().ok().and_then(|n| n.checked_mul(unit));
   let offset = offset.ok_or("ERR bit offset is not an integer or out of range")?;
   Ok(BitField {
      signed,
      bits,
      offset,
   })
}
