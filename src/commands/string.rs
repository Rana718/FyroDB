use crate::commands::args;
use crate::storage::{
   store::Store,
   string::SetCond,
   value::{
      FyroDB, SmallStr, StoreValue, expiry_from_ms, expiry_from_secs, expiry_from_unix_ms,
      expiry_from_unix_secs,
   },
};
use crate::utils::resp;
use crate::{parse_float, parse_int, store_ok, wt};

#[derive(PartialEq, Clone, Copy)]
enum SetExpiry {
   None,
   Timed(args::TimeUnit),
   KeepTtl,
}

/// `SET key value [NX | XX | IFEQ v | IFNE v] [GET] [EX s | PX ms | EXAT ts | PXAT ms | KEEPTTL]`.
/// Of a repeated expiry option the last one counts.
pub fn set(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, value, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "set");
   };

   let mut expiry = SetExpiry::None;
   let mut expiry_arg = "";
   let mut cond = SetCond::Always;
   let mut get = false;

   let mut rest = rest.iter().copied();
   while let Some(option) = rest.next() {
      let is = |name: &str| option.eq_ignore_ascii_case(name);
      if is("NX") && matches!(cond, SetCond::Always | SetCond::Nx) {
         cond = SetCond::Nx;
      } else if is("XX") && matches!(cond, SetCond::Always | SetCond::Xx) {
         cond = SetCond::Xx;
      } else if (is("IFEQ") || is("IFNE"))
         && cond == SetCond::Always
         && let Some(operand) = rest.next()
      {
         let operand = operand.as_bytes();
         cond = if is("IFEQ") {
            SetCond::IfEq(operand)
         } else {
            SetCond::IfNe(operand)
         };
      } else if is("GET") {
         get = true;
      } else if is("KEEPTTL") && matches!(expiry, SetExpiry::None | SetExpiry::KeepTtl) {
         expiry = SetExpiry::KeepTtl;
      } else if let Some(unit) = args::TimeUnit::from_option(option)
         && (expiry == SetExpiry::None || expiry == SetExpiry::Timed(unit))
         && let Some(arg) = rest.next()
      {
         expiry = SetExpiry::Timed(unit);
         expiry_arg = arg;
      } else {
         return resp::write_err(out, "syntax error");
      }
   }

   let mut expires_ms = 0;
   if let SetExpiry::Timed(unit) = expiry {
      let n = parse_int!(out, expiry_arg, i64);
      let deadline = match u64::try_from(n) {
         Err(_) | Ok(0) => None,
         Ok(n) => match unit {
            args::TimeUnit::Seconds => expiry_from_secs(n),
            args::TimeUnit::Millis => expiry_from_ms(n),
            args::TimeUnit::UnixSeconds => expiry_from_unix_secs(n),
            args::TimeUnit::UnixMillis => expiry_from_unix_ms(n),
         },
      };
      let Some(deadline) = deadline.filter(|&ms| ms <= i64::MAX as u64) else {
         return resp::write_err(out, "invalid expire time in 'set' command");
      };
      expires_ms = deadline;
   }

   let keep_ttl = expiry == SetExpiry::KeepTtl;
   if cond != SetCond::Always || get || keep_ttl {
      let set = store.set_if(
         key.as_bytes(),
         value.as_bytes(),
         expires_ms,
         keep_ttl,
         get,
         cond,
      );
      write_set_if(out, get, set);
      return;
   }

   let fresh = StoreValue {
      value: FyroDB::String(SmallStr::new(value)),
      expires_ms,
   };
   match store.try_set_value(key, fresh) {
      Ok(_) => resp::write_ok(out),
      Err(e) => resp::write_err(out, &e.to_string()),
   }
}

/// Writes the reply to a `SET` with options: whether it was stored.
pub(crate) fn write_set_if(
   out: &mut Vec<u8>,
   get: bool,
   set: Result<(bool, Option<SmallStr>), &'static str>,
) -> bool {
   let Ok((stored, old)) = set else {
      resp::write_wrong_type(out);
      return false;
   };
   match (get, old) {
      (true, Some(old)) => old.write_resp(out),
      (false, _) if stored => resp::write_ok(out),
      _ => resp::write_nil(out),
   }
   stored
}

/// `DELIFEQ key value` (Valkey 9): deletes the key if it holds exactly this string.
pub fn delifeq(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, expect] = parts else {
      return resp::write_wrong_args(out, "delifeq");
   };
   let removed = wt!(out, store.delifeq(key.as_bytes(), expect.as_bytes()));
   resp::write_boolean(out, removed);
}

pub fn setnx(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, value] => resp::write_boolean(out, store.setnx(key, value.as_bytes())),
      _ => resp::write_wrong_args(out, "setnx"),
   }
}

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
   let sv = StoreValue {
      value: FyroDB::String(SmallStr::from_slice(value.as_bytes())),
      expires_ms,
   };
   match store.try_set_value(key, sv) {
      Ok(_) => resp::write_ok(out),
      Err(e) => resp::write_err(out, &e.to_string()),
   }
}

pub fn setex(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, secs, value] => {
         set_with_expiry(store, out, "setex", key, secs, value, expiry_from_secs)
      }
      _ => resp::write_wrong_args(out, "setex"),
   }
}

pub fn psetex(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, ms, value] => set_with_expiry(store, out, "psetex", key, ms, value, expiry_from_ms),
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
      [_, key] => match wt!(out, store.try_getdel(key)) {
         Some(s) => s.write_resp(out),
         None => resp::write_nil(out),
      },
      _ => resp::write_wrong_args(out, "getdel"),
   }
}

pub fn getset(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, value] => {
         let hash = store.data.locate_key(key).0;
         let (key, value) = (key.as_bytes(), value.as_bytes());
         wt!(
            out,
            store.getset_to_buf(key, hash, std::ptr::null(), value, out)
         );
      }
      _ => resp::write_wrong_args(out, "getset"),
   }
}

pub fn getex(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "getex");
   };
   let expires_ms = match rest {
      [] => None,
      [opt] if opt.eq_ignore_ascii_case("PERSIST") => Some(0),
      [opt, secs] if opt.eq_ignore_ascii_case("EX") => {
         let s = parse_int!(out, secs, u64);
         if s == 0 {
            return resp::write_err(out, "invalid expire time in 'getex' command");
         }
         let Some(exp) = expiry_from_secs(s) else {
            return resp::write_err(out, "invalid expire time in 'getex' command");
         };
         Some(exp)
      }
      [opt, ms] if opt.eq_ignore_ascii_case("PX") => {
         let m = parse_int!(out, ms, u64);
         if m == 0 {
            return resp::write_err(out, "invalid expire time in 'getex' command");
         }
         let Some(exp) = expiry_from_ms(m) else {
            return resp::write_err(out, "invalid expire time in 'getex' command");
         };
         Some(exp)
      }
      _ => {
         resp::write_err(out, "syntax error");
         return;
      }
   };
   if wt!(
      out,
      store.getex_with(key, expires_ms, |s| s.write_resp(out))
   )
   .is_none()
   {
      resp::write_nil(out);
   }
}

fn set_pairs(pairs: &[[&str; 2]], store: &Store) {
   for &[key, value] in pairs {
      store.set_string_auto_bytes(key.as_bytes(), None, std::ptr::null(), value.as_bytes(), 0);
   }
}

pub fn mset(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, items @ ..] if !items.is_empty() && items.len() % 2 == 0 => {
         set_pairs(items.as_chunks::<2>().0, store);
         resp::write_ok(out);
      }
      _ => resp::write_wrong_args(out, "mset"),
   }
}

/// Runs under the exclusive guard, so check-then-set can't race.
pub fn msetnx(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, items @ ..] if !items.is_empty() && items.len() % 2 == 0 => {
         let pairs = items.as_chunks::<2>().0;
         if pairs.iter().any(|[key, _]| store.exists(key)) {
            return out.extend_from_slice(resp::ZERO);
         }
         set_pairs(pairs, store);
         out.extend_from_slice(resp::ONE);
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
   let keys = &parts[1..];
   if keys.len() <= 3 {
      for key in keys {
         write_mget_value(view.get(key), now, out);
      }
      return;
   }
   let mut hashes = [0u64; customhash::PREFETCH_BATCH];
   let mut entries = [std::ptr::null(); customhash::PREFETCH_BATCH];
   for chunk in keys.chunks(customhash::PREFETCH_BATCH) {
      view.prefetch_batch(chunk, &mut hashes, &mut entries);
      for (i, key) in chunk.iter().enumerate() {
         write_mget_value(view.get_hinted(key, hashes[i], entries[i]), now, out);
      }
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
      [_, key, value] => {
         resp::write_integer(out, wt!(out, store.append(key, value.as_bytes())) as i64)
      }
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
   wt!(out, store.getrange_to_buf(key, s, e, out));
}

pub fn setrange(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, offset, value] = parts else {
      return resp::write_wrong_args(out, "setrange");
   };
   let o = parse_int!(out, offset);
   if o < 0 {
      return resp::write_err(out, "offset is out of range");
   }
   match store.setrange(key, o as usize, value.as_bytes()) {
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
   if !rest.iter().all(|r| r.eq_ignore_ascii_case("LEN")) {
      return resp::write_err(out, "syntax error");
   }
   if !rest.is_empty() {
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
