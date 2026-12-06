//! Redis 7.4/8 hash field expiration (`HEXPIRE*`, `HTTL*`, `HPERSIST`, `HGETDEL`, `HGETEX`, `HSETEX`).

use super::args::{self, TimeUnit, eq, fields_block, tri};
use crate::storage::hash_ttl::{ExpireCond, FieldCond, GetExAction, SetExTtl};
use crate::storage::store::Store;
use crate::storage::value::{FieldTtl, SmallStr, now_ms};
use crate::utils::resp;

fn write_codes(out: &mut Vec<u8>, codes: &[i64]) {
   resp::write_array_header(out, codes.len());
   for &c in codes {
      resp::write_integer(out, c);
   }
}

fn write_values(out: &mut Vec<u8>, values: &[Option<SmallStr>]) {
   resp::write_array_header(out, values.len());
   for v in values {
      match v {
         Some(v) => v.write_resp(out),
         None => resp::write_nil(out),
      }
   }
}

fn expire_generic(parts: &[&str], store: &Store, out: &mut Vec<u8>, unit: TimeUnit, name: &str) {
   let [_, key, time, rest @ ..] = parts else {
      return resp::write_wrong_args(out, name);
   };
   let (cond, rest) = match rest.first().copied() {
      Some(s) if eq(s, "NX") => (ExpireCond::Nx, &rest[1..]),
      Some(s) if eq(s, "XX") => (ExpireCond::Xx, &rest[1..]),
      Some(s) if eq(s, "GT") => (ExpireCond::Gt, &rest[1..]),
      Some(s) if eq(s, "LT") => (ExpireCond::Lt, &rest[1..]),
      _ => (ExpireCond::Always, rest),
   };
   let fields = tri!(out, fields_block(rest));
   let at = tri!(out, unit.deadline(time));
   let codes = tri!(out, store.hexpire_at(key, at, cond, fields));
   write_codes(out, &codes);
}

pub fn hexpire(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   expire_generic(parts, store, out, TimeUnit::Seconds, "hexpire");
}

pub fn hpexpire(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   expire_generic(parts, store, out, TimeUnit::Millis, "hpexpire");
}

pub fn hexpireat(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   expire_generic(parts, store, out, TimeUnit::UnixSeconds, "hexpireat");
}

pub fn hpexpireat(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   expire_generic(parts, store, out, TimeUnit::UnixMillis, "hpexpireat");
}

#[derive(Clone, Copy)]
enum TtlView {
   RemainingSecs,
   RemainingMillis,
   AbsoluteSecs,
   AbsoluteMillis,
}

fn ttl_generic(parts: &[&str], store: &Store, out: &mut Vec<u8>, view: TtlView, name: &str) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, name);
   };
   let fields = tri!(out, fields_block(rest));
   let ttls = tri!(out, store.hfield_ttls(key, fields));
   let now = now_ms();
   resp::write_array_header(out, ttls.len());
   for t in ttls {
      let code = match t {
         FieldTtl::Missing => -2,
         FieldTtl::Persistent => -1,
         FieldTtl::At(at) => match view {
            TtlView::RemainingSecs => args::ms_to_secs_rounded(at.saturating_sub(now)),
            TtlView::RemainingMillis => at.saturating_sub(now) as i64,
            TtlView::AbsoluteSecs => (at / 1000) as i64,
            TtlView::AbsoluteMillis => at as i64,
         },
      };
      resp::write_integer(out, code);
   }
}

pub fn httl(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   ttl_generic(parts, store, out, TtlView::RemainingSecs, "httl");
}

pub fn hpttl(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   ttl_generic(parts, store, out, TtlView::RemainingMillis, "hpttl");
}

pub fn hexpiretime(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   ttl_generic(parts, store, out, TtlView::AbsoluteSecs, "hexpiretime");
}

pub fn hpexpiretime(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   ttl_generic(parts, store, out, TtlView::AbsoluteMillis, "hpexpiretime");
}

pub fn hpersist(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "hpersist");
   };
   let fields = tri!(out, fields_block(rest));
   let codes = tri!(out, store.hpersist(key, fields));
   write_codes(out, &codes);
}

/// `HGETDEL key FIELDS numfields field ...` (Redis 8), also accepting the
/// short form `HGETDEL key field [field ...]`.
pub fn hgetdel(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "hgetdel");
   };
   if rest.is_empty() {
      return resp::write_wrong_args(out, "hgetdel");
   }
   let fields = if eq(rest[0], "FIELDS") {
      tri!(out, fields_block(rest))
   } else {
      rest
   };
   let values = tri!(out, store.hgetdel(key, fields));
   write_values(out, &values);
}

/// `HGETEX key [EX s | PX ms | EXAT ts | PXAT ms | PERSIST] FIELDS n f ...`
pub fn hgetex(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "hgetex");
   };
   let (action, rest) = match rest.first() {
      Some(opt) if eq(opt, "PERSIST") => (GetExAction::Persist, &rest[1..]),
      Some(opt) => match TimeUnit::from_option(opt) {
         Some(unit) => {
            let Some(raw) = rest.get(1) else {
               return resp::write_err(out, "syntax error");
            };
            let at = tri!(out, unit.positive_deadline(raw));
            (GetExAction::ExpireAt(at), &rest[2..])
         }
         None => (GetExAction::Keep, rest),
      },
      None => return resp::write_wrong_args(out, "hgetex"),
   };
   let fields = tri!(out, fields_block(rest));
   let values = tri!(out, store.hgetex(key, fields, action));
   write_values(out, &values);
}

/// `HSETEX key [FNX|FXX] [EX|PX|EXAT|PXAT|KEEPTTL] FIELDS n f v...` or short `HSETEX key f v [EX|PX n]`.
pub fn hsetex(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "hsetex");
   };
   let full_form = rest.iter().take(4).any(|a| eq(a, "FIELDS"));
   if !full_form {
      return hsetex_short(key, rest, store, out);
   }
   let mut cond = FieldCond::Any;
   let mut ttl = SetExTtl::Clear;
   let mut i = 0;
   while i < rest.len() && !eq(rest[i], "FIELDS") {
      let opt = rest[i];
      if eq(opt, "FNX") && cond == FieldCond::Any {
         cond = FieldCond::Fnx;
      } else if eq(opt, "FXX") && cond == FieldCond::Any {
         cond = FieldCond::Fxx;
      } else if eq(opt, "KEEPTTL") && ttl == SetExTtl::Clear {
         ttl = SetExTtl::KeepTtl;
      } else if let Some(unit) = TimeUnit::from_option(opt)
         && ttl == SetExTtl::Clear
      {
         i += 1;
         let Some(raw) = rest.get(i) else {
            return resp::write_err(out, "syntax error");
         };
         ttl = SetExTtl::At(tri!(out, unit.positive_deadline(raw)));
      } else {
         return resp::write_err(out, "syntax error");
      }
      i += 1;
   }
   let [_, n, kv @ ..] = &rest[i..] else {
      return resp::write_wrong_args(out, "hsetex");
   };
   let n = tri!(out, args::usize_arg(n));
   if n == 0 || kv.len() != n * 2 {
      return resp::write_err(out, "wrong number of arguments for FIELDS");
   }
   let pairs: Vec<(&str, &str)> = kv.as_chunks::<2>().0.iter().map(|&[f, v]| (f, v)).collect();
   let done = tri!(out, store.hsetex(key, cond, ttl, &pairs));
   resp::write_integer(out, done as i64);
}

fn hsetex_short(key: &str, rest: &[&str], store: &Store, out: &mut Vec<u8>) {
   let (pairs, ttl) = match rest {
      [f, v] => (vec![(*f, *v)], SetExTtl::Clear),
      [f, v, opt, raw] => match TimeUnit::from_option(opt) {
         Some(unit) => (
            vec![(*f, *v)],
            SetExTtl::At(tri!(out, unit.positive_deadline(raw))),
         ),
         None => return resp::write_err(out, "syntax error"),
      },
      _ => return resp::write_wrong_args(out, "hsetex"),
   };
   let done = tri!(out, store.hsetex(key, FieldCond::Any, ttl, &pairs));
   resp::write_integer(out, done as i64);
}

#[cfg(test)]
mod tests {
   use super::*;

   fn run(f: fn(&[&str], &Store, &mut Vec<u8>), parts: &[&str], store: &Store) -> String {
      let mut out = Vec::new();
      f(parts, store, &mut out);
      String::from_utf8(out).unwrap()
   }

   #[test]
   fn end_to_end_field_lifecycle() {
      let store = Store::new();
      store.hset("h", &[("a", "1"), ("b", "2")]).unwrap();
      assert_eq!(
         run(
            hexpire,
            &["HEXPIRE", "h", "100", "FIELDS", "2", "a", "z"],
            &store
         ),
         "*2\r\n:1\r\n:-2\r\n"
      );
      assert_eq!(
         run(httl, &["HTTL", "h", "FIELDS", "2", "a", "b"], &store),
         "*2\r\n:100\r\n:-1\r\n"
      );
      assert_eq!(
         run(hpersist, &["HPERSIST", "h", "FIELDS", "1", "a"], &store),
         "*1\r\n:1\r\n"
      );
      assert_eq!(
         run(hgetdel, &["HGETDEL", "h", "FIELDS", "1", "a"], &store),
         "*1\r\n$1\r\n1\r\n"
      );
      assert_eq!(
         run(
            hsetex,
            &["HSETEX", "h", "FNX", "EX", "10", "FIELDS", "1", "c", "3"],
            &store
         ),
         ":1\r\n"
      );
      assert_eq!(
         run(hsetex, &["HSETEX", "h", "d", "4", "PX", "5000"], &store),
         ":1\r\n"
      );
      assert_eq!(
         run(
            hgetex,
            &["HGETEX", "h", "PERSIST", "FIELDS", "1", "c"],
            &store
         ),
         "*1\r\n$1\r\n3\r\n"
      );
      assert!(run(hexpire, &["HEXPIRE", "h", "1", "FIELDS", "3", "a"], &store).starts_with('-'));
   }
}
