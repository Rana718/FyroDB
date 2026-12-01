#[cfg(feature = "expiration")]
use crate::storage::value::{expiry_from_ms, expiry_from_secs};
use crate::storage::{
   store::Store,
   value::{SmallStr, StoreValue},
};
use crate::utils::resp;
use crate::{parse_float, parse_int, store_ok, wt};

pub fn set(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, value, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "set");
   };

   #[cfg(feature = "expiration")]
   let mut expires_ms: u64 = 0;
   #[cfg(not(feature = "expiration"))]
   let expires_ms: u64 = 0;
   let mut nx = false;
   let mut xx = false;
   let mut get = false;

   let mut i = 0;
   while i < rest.len() {
      let opt = rest[i].as_bytes();
      if opt.eq_ignore_ascii_case(b"EX") {
         #[cfg(not(feature = "expiration"))]
         return resp::write_err(out, "expiration is disabled");
         #[cfg(feature = "expiration")]
         {
            i += 1;
            let s = parse_int!(out, rest.get(i).copied().unwrap_or(""), u64);
            if s == 0 {
               return resp::write_err(out, "invalid expire time in 'set' command");
            }
            let Some(exp) = expiry_from_secs(s) else {
               return resp::write_err(out, "invalid expire time in 'set' command");
            };
            expires_ms = exp;
         }
      } else if opt.eq_ignore_ascii_case(b"PX") {
         #[cfg(not(feature = "expiration"))]
         return resp::write_err(out, "expiration is disabled");
         #[cfg(feature = "expiration")]
         {
            i += 1;
            let ms = parse_int!(out, rest.get(i).copied().unwrap_or(""), u64);
            if ms == 0 {
               return resp::write_err(out, "invalid expire time in 'set' command");
            }
            let Some(exp) = expiry_from_ms(ms) else {
               return resp::write_err(out, "invalid expire time in 'set' command");
            };
            expires_ms = exp;
         }
      } else if opt.eq_ignore_ascii_case(b"NX") {
         nx = true;
      } else if opt.eq_ignore_ascii_case(b"XX") {
         xx = true;
      } else if opt.eq_ignore_ascii_case(b"GET") {
         get = true;
      } else {
         resp::write_err(out, "syntax error");
         return;
      }
      i += 1;
   }

   if nx || xx || get {
      // (did_set, old value). `update_with` itself returns None when the
      // key is absent, which falls to the insert path below.
      let result = store.data.update_with(key, |current| {
         let key_exists = !current.is_expired();
         if xx && !key_exists {
            return (false, None);
         }
         let old_val = if key_exists && get {
            current.value.as_string().cloned()
         } else {
            None
         };

         if nx && key_exists {
            return (false, if get { old_val } else { None });
         }

         current.value = crate::storage::value::FyroDB::String(SmallStr::new(value));
         current.set_expires_ms(expires_ms);
         (true, old_val)
      });

      match result {
         Some((did_set, old_val)) => {
            if get {
               match old_val {
                  Some(s) => s.write_resp(out),
                  None => resp::write_nil(out),
               }
            } else if did_set {
               resp::write_ok(out);
            } else {
               resp::write_nil(out);
            }
         }
         None => {
            if xx {
               return resp::write_nil(out);
            }
            store.data.insert_str(
               key,
               StoreValue::with_expiry(
                  crate::storage::value::FyroDB::String(SmallStr::new(value)),
                  expires_ms,
               ),
            );
            if get {
               resp::write_nil(out);
            } else {
               resp::write_ok(out);
            }
         }
      }
      return;
   }

   match store.try_set_string(key, value, expires_ms) {
      Ok(_) => resp::write_ok(out),
      Err(e) => resp::write_err(out, &e.to_string()),
   }
}

pub fn setnx(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, value] => resp::write_boolean(out, store.setnx(key, value)),
      _ => resp::write_wrong_args(out, "setnx"),
   }
}

#[cfg(feature = "expiration")]
#[inline]
fn set_with_expiry(
   store: &Store,
   out: &mut Vec<u8>,
   cmd: &'static str,
   key: &str,
   time_str: &str,
   value: &str,
   calc_expiry: fn(u64) -> Option<u64>,
) {
   let t = parse_int!(out, time_str, u64);
   let exp = if t != 0 { calc_expiry(t) } else { None };
   let Some(expires_ms) = exp else {
      let err_msg = if cmd == "setex" {
         "invalid expire time in 'setex' command"
      } else {
         "invalid expire time in 'psetex' command"
      };
      return resp::write_err(out, err_msg);
   };
   let sv = StoreValue::with_expiry(
      crate::storage::value::FyroDB::String(SmallStr::new(value)),
      expires_ms,
   );
   match store.try_set_value(key, sv) {
      Ok(_) => resp::write_ok(out),
      Err(e) => resp::write_err(out, &e.to_string()),
   }
}

pub fn setex(parts: &[&str], _store: &Store, out: &mut Vec<u8>) {
   #[cfg(not(feature = "expiration"))]
   match parts {
      [_, _, _, _] => resp::write_err(out, "expiration is disabled"),
      _ => resp::write_wrong_args(out, "setex"),
   }

   #[cfg(feature = "expiration")]
   match parts {
      [_, key, secs, value] => {
         set_with_expiry(_store, out, "setex", key, secs, value, expiry_from_secs)
      }
      _ => resp::write_wrong_args(out, "setex"),
   }
}

pub fn psetex(parts: &[&str], _store: &Store, out: &mut Vec<u8>) {
   #[cfg(not(feature = "expiration"))]
   match parts {
      [_, _, _, _] => resp::write_err(out, "expiration is disabled"),
      _ => resp::write_wrong_args(out, "psetex"),
   }

   #[cfg(feature = "expiration")]
   match parts {
      [_, key, ms, value] => set_with_expiry(_store, out, "psetex", key, ms, value, expiry_from_ms),
      _ => resp::write_wrong_args(out, "psetex"),
   }
}

pub fn get(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key] => {
         if !store.get_to_buf(key, out) {
            resp::write_nil(out);
         }
      }
      _ => resp::write_wrong_args(out, "get"),
   }
}

pub fn getdel(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key] => match store.getdel(key) {
         Some(s) => s.write_resp(out),
         None => resp::write_nil(out),
      },
      _ => resp::write_wrong_args(out, "getdel"),
   }
}

pub fn getset(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, value] => match store.getset(key, value) {
         Some(s) => s.write_resp(out),
         None => resp::write_nil(out),
      },
      _ => resp::write_wrong_args(out, "getset"),
   }
}

pub fn getex(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "getex");
   };
   if rest.is_empty() {
      if !store.get_to_buf(key, out) {
         resp::write_nil(out);
      }
      return;
   }
   let expires_ms: u64 = match rest {
      [opt] if opt.eq_ignore_ascii_case("PERSIST") => 0,
      [opt, secs] if opt.eq_ignore_ascii_case("EX") => {
         #[cfg(not(feature = "expiration"))]
         {
            let _ = secs;
            return resp::write_err(out, "expiration is disabled");
         }
         #[cfg(feature = "expiration")]
         {
            let s = parse_int!(out, secs, u64);
            if s == 0 {
               return resp::write_err(out, "invalid expire time in 'getex' command");
            }
            let Some(exp) = expiry_from_secs(s) else {
               return resp::write_err(out, "invalid expire time in 'getex' command");
            };
            exp
         }
      }
      [opt, ms] if opt.eq_ignore_ascii_case("PX") => {
         #[cfg(not(feature = "expiration"))]
         {
            let _ = ms;
            return resp::write_err(out, "expiration is disabled");
         }
         #[cfg(feature = "expiration")]
         {
            let m = parse_int!(out, ms, u64);
            if m == 0 {
               return resp::write_err(out, "invalid expire time in 'getex' command");
            }
            let Some(exp) = expiry_from_ms(m) else {
               return resp::write_err(out, "invalid expire time in 'getex' command");
            };
            exp
         }
      }
      _ => {
         resp::write_err(out, "syntax error");
         return;
      }
   };
   match store.getex_ms(key, expires_ms) {
      Some(s) => s.write_resp(out),
      None => resp::write_nil(out),
   }
}

pub fn mset(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, items @ ..] if !items.is_empty() && items.len() % 2 == 0 => {
         let pairs = items.as_chunks::<2>().0;
         for &[key, val] in pairs {
            store.set_string(key, val, 0);
         }
         resp::write_ok(out);
      }
      _ => resp::write_wrong_args(out, "mset"),
   }
}

pub fn msetnx(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, items @ ..] if !items.is_empty() && items.len() % 2 == 0 => {
         let pairs = items.as_chunks::<2>().0;
         let mut failed_idx = None;

         for (i, &[key, val]) in pairs.iter().enumerate() {
            let store_val =
               StoreValue::new(crate::storage::value::FyroDB::String(SmallStr::new(val)));
            if !store.data.insert_if_absent_str(key, store_val) {
               failed_idx = Some(i);
               break;
            }
         }

         if let Some(failed) = failed_idx {
            for &[key, _] in &pairs[..failed] {
               store.data.remove(key);
            }
            out.extend_from_slice(resp::ZERO);
         } else {
            out.extend_from_slice(resp::ONE);
         }
      }
      _ => resp::write_wrong_args(out, "msetnx"),
   }
}

pub fn mget(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, first, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "mget");
   };
   let _guard = store.command_guard(usize::MAX);
   resp::write_array_header(out, rest.len() + 1);
   if rest.iter().all(|key| key == first) {
      let start = out.len();
      if store
         .data
         .get_locked(first, |value| {
            write_mget_value(Some(value), crate::storage::value::approx_now_ms(), out);
         })
         .is_none()
      {
         resp::write_nil(out);
      }
      resp::repeat_reply(out, start, rest.len() + 1);
      return;
   }

   let view = store.data.read_view();
   let now = crate::storage::value::approx_now_ms();
   out.reserve((rest.len() + 1) * 16);
   for key in &parts[1..] {
      write_mget_value(view.get(key), now, out);
   }
}

fn write_mget_value(value: Option<&StoreValue>, now: u64, out: &mut Vec<u8>) {
   if let Some(value) = value
      && !value.is_expired_at(now)
      && let Some(string) = value.value.as_string()
   {
      string.write_resp(out);
   } else {
      resp::write_nil(out);
   }
}

pub fn incr(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key] => resp::write_integer(out, store_ok!(out, store.incr(key))),
      _ => resp::write_wrong_args(out, "incr"),
   }
}

pub fn decr(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key] => resp::write_integer(out, store_ok!(out, store.decr(key))),
      _ => resp::write_wrong_args(out, "decr"),
   }
}

pub fn incrby(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, by] = parts else {
      return resp::write_wrong_args(out, "incrby");
   };
   let n = parse_int!(out, by);
   resp::write_integer(out, store_ok!(out, store.incrby(key, n)));
}

pub fn decrby(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, by] = parts else {
      return resp::write_wrong_args(out, "decrby");
   };
   let n = parse_int!(out, by);
   resp::write_integer(out, store_ok!(out, store.decrby(key, n)));
}

pub fn incrbyfloat(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, by] = parts else {
      return resp::write_wrong_args(out, "incrbyfloat");
   };
   let n = parse_float!(out, by);
   resp::write_float(out, store_ok!(out, store.incrbyfloat(key, n)));
}

pub fn append(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, value] => resp::write_integer(out, wt!(out, store.append(key, value)) as i64),
      _ => resp::write_wrong_args(out, "append"),
   }
}

pub fn strlen(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key] => resp::write_integer(out, wt!(out, store.strlen(key)) as i64),
      _ => resp::write_wrong_args(out, "strlen"),
   }
}

pub fn getrange(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, start, end] = parts else {
      return resp::write_wrong_args(out, "getrange");
   };
   let s = parse_int!(out, start);
   let e = parse_int!(out, end);
   store.getrange_to_buf(key, s, e, out);
}

pub fn setrange(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, offset, value] = parts else {
      return resp::write_wrong_args(out, "setrange");
   };
   let o = parse_int!(out, offset);
   if o < 0 {
      return resp::write_err(out, "offset is out of range");
   }
   match store.setrange(key, o as usize, value) {
      Ok(n) => resp::write_integer(out, n as i64),
      Err(e) => resp::write_store_err(out, e),
   }
}

pub fn substr(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   getrange(parts, store, out);
}

pub fn lcs(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key1, key2, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "lcs");
   };
   let len_only = rest.iter().any(|r| r.eq_ignore_ascii_case("LEN"));
   if len_only {
      match store.lcs_len(key1, key2) {
         Ok(n) => resp::write_integer(out, n as i64),
         Err(e) => resp::write_store_err(out, e),
      }
   } else {
      match store.lcs_bytes(key1, key2) {
         Ok(s) => resp::write_bulk_bytes(out, &s),
         Err(e) => resp::write_store_err(out, e),
      }
   }
}

#[cfg(test)]
mod expiry_tests {
   use super::*;

   #[cfg(not(feature = "expiration"))]
   #[test]
   fn disabled_expiry_is_rejected_without_changing_values() {
      let store = Store::with_config(2, usize::MAX);
      store.set_string("key", "old", 0);
      let cases: &[(fn(&[&str], &Store, &mut Vec<u8>), &[&str])] = &[
         (set, &["SET", "key", "new", "EX", "1"]),
         (set, &["SET", "key", "new", "XX", "GET", "px", "1"]),
         (set, &["SET", "missing", "new", "NX", "EX", "1"]),
         (setex, &["SETEX", "key", "1", "new"]),
         (psetex, &["PSETEX", "missing", "1", "new"]),
         (getex, &["GETEX", "key", "EX", "1"]),
         (getex, &["GETEX", "missing", "PX", "1"]),
      ];
      for (command, parts) in cases {
         let mut out = Vec::new();
         command(parts, &store, &mut out);
         assert_eq!(out, b"-ERR expiration is disabled\r\n", "{parts:?}");
         assert_eq!(store.get("key").as_deref(), Some("old"));
         assert_eq!(store.get("missing"), None);
      }

      let mut out = Vec::new();
      getex(&["GETEX", "key", "PERSIST"], &store, &mut out);
      assert_eq!(out, b"$3\r\nold\r\n");
      out.clear();
      set(&["SET", "key", "new", "XX"], &store, &mut out);
      assert_eq!(out, b"+OK\r\n");
      assert_eq!(store.get("key").as_deref(), Some("new"));
   }

   #[cfg(feature = "expiration")]
   #[test]
   fn enabled_expiry_is_retained_and_plain_set_clears_it() {
      let store = Store::with_config(2, usize::MAX);
      let mut out = Vec::new();
      set(&["SET", "key", "value", "EX", "60", "NX"], &store, &mut out);
      assert_eq!(out, b"+OK\r\n");
      assert!(store.data.get_ref("key").unwrap().expires_ms().is_some());
      out.clear();
      set(&["SET", "key", "new", "XX"], &store, &mut out);
      assert_eq!(out, b"+OK\r\n");
      assert_eq!(store.data.get_ref("key").unwrap().expires_ms(), None);
   }
}
