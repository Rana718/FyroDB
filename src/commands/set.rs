use crate::commands::args::{ScanArgs, random_count, tri};
use crate::storage::store::Store;
use crate::storage::value::SetMemberRef;
use crate::utils::resp;
use crate::{parse_int, store_ok, wt};

#[inline]
fn set_op_members(
   parts: &[&str],
   out: &mut Vec<u8>,
   cmd: &'static str,
   op: impl FnOnce(&str, &[&str]) -> Result<usize, &'static str>,
) {
   match parts {
      [_, key, members @ ..] if !members.is_empty() => {
         resp::write_integer(out, wt!(out, op(key, members)) as i64);
      }
      _ => resp::write_wrong_args(out, cmd),
   }
}

pub fn sadd(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   set_op_members(parts, out, "sadd", |k, m| store.sadd(k, m));
}

pub fn srem(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   set_op_members(parts, out, "srem", |k, m| store.srem(k, m));
}

pub fn sismember(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, member] => resp::write_boolean(out, wt!(out, store.sismember(key, member))),
      _ => resp::write_wrong_args(out, "sismember"),
   }
}

pub fn smismember(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, members @ ..] if !members.is_empty() => {
         wt!(out, store.smismember_to_buf(key, members, out));
      }
      _ => resp::write_wrong_args(out, "smismember"),
   }
}

pub fn smembers(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key] = parts else {
      return resp::write_wrong_args(out, "smembers");
   };
   wt!(out, store.smembers_to_buf(key, out));
}

pub fn scard(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key] => resp::write_integer(out, wt!(out, store.scard(key)) as i64),
      _ => resp::write_wrong_args(out, "scard"),
   }
}

pub fn spop(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   if let [_, key] = parts {
      return match wt!(out, store.spop_one_to_buf(key, out)) {
         true => {}
         false => resp::write_nil(out),
      };
   }
   let [_, key, cnt] = parts else {
      return resp::write_wrong_args(out, "spop");
   };
   let count = parse_int!(out, cnt, usize);
   let at = out.len();
   let popped = wt!(out, store.spop_to_buf(key, count, out));
   resp::insert_array_header(out, at, popped);
}

pub fn srandmember(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let (key, count, single) = match parts {
      [_, key] => (*key, 1i64, true),
      [_, key, cnt] => {
         let c = tri!(out, random_count(cnt));
         (*key, c, false)
      }
      _ => return resp::write_wrong_args(out, "srandmember"),
   };
   wt!(out, store.srandmember_to_buf(key, count, single, out));
}

pub fn smove(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, src, dst, member] => resp::write_boolean(out, wt!(out, store.smove(src, dst, member))),
      _ => resp::write_wrong_args(out, "smove"),
   }
}

pub fn sunion(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, keys @ ..] if !keys.is_empty() => wt!(out, store.sunion_to_buf(keys, out)),
      _ => resp::write_wrong_args(out, "sunion"),
   }
}

pub fn sinter(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, keys @ ..] if !keys.is_empty() => wt!(out, store.sinter_to_buf(keys, out)),
      _ => resp::write_wrong_args(out, "sinter"),
   }
}

pub fn sdiff(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, keys @ ..] if !keys.is_empty() => wt!(out, store.sdiff_to_buf(keys, out)),
      _ => resp::write_wrong_args(out, "sdiff"),
   }
}

#[inline]
fn set_store_op(
   parts: &[&str],
   out: &mut Vec<u8>,
   cmd: &'static str,
   op: impl FnOnce(&str, &[&str]) -> Result<usize, &'static str>,
) {
   match parts {
      [_, dst, keys @ ..] if !keys.is_empty() => {
         resp::write_integer(out, store_ok!(out, op(dst, keys)) as i64);
      }
      _ => resp::write_wrong_args(out, cmd),
   }
}

pub fn sunionstore(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   set_store_op(parts, out, "sunionstore", |dst, k| {
      store.sunionstore(dst, k)
   });
}

pub fn sinterstore(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   set_store_op(parts, out, "sinterstore", |dst, k| {
      store.sinterstore(dst, k)
   });
}

pub fn sdiffstore(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   set_store_op(parts, out, "sdiffstore", |dst, k| store.sdiffstore(dst, k));
}

pub fn sintercard(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, numkeys_str, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "sintercard");
   };
   let numkeys = parse_int!(out, numkeys_str, usize);
   if rest.len() < numkeys {
      return resp::write_wrong_args(out, "sintercard");
   }
   let keys = &rest[..numkeys];
   let mut limit = 0usize;
   let remaining = &rest[numkeys..];
   let mut i = 0;
   while i < remaining.len() {
      if remaining[i].eq_ignore_ascii_case("LIMIT") {
         i += 1;
         if i >= remaining.len() {
            return resp::write_err(out, "syntax error");
         }
         limit = parse_int!(out, remaining[i], usize);
      } else {
         return resp::write_err(out, "syntax error");
      }
      i += 1;
   }
   resp::write_integer(out, store_ok!(out, store.sintercard(keys, limit)) as i64);
}

pub fn sscan(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, cursor, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "sscan");
   };
   let args = tri!(out, ScanArgs::parse(cursor, rest));
   let Some(e) = store.data.get_ref(key).filter(|e| !e.is_expired()) else {
      return resp::write_scan_cursor_header(out, "0", 0);
   };
   let Some(set) = e.value.as_set() else {
      return resp::write_wrong_type(out);
   };
   ScanArgs::reply(out, |out| {
      let mut elements = 0;
      let mut digits = [0u8; 20];
      let next = set.scan(args.cursor, args.count, |member| {
         let name = match member {
            SetMemberRef::String(s) => s.as_str(),
            SetMemberRef::Integer(n) => {
               crate::utils::int_format::write_i64_to(&mut digits, n)
            }
         };
         if args.matches(name) {
            member.write_bulk_to(out);
            elements += 1;
         }
      });
      (next, elements)
   });
}
