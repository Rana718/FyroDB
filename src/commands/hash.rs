use crate::commands::args::{ScanArgs, random_count, tri};
use crate::storage::store::Store;
use crate::utils::resp;
use crate::{parse_float, parse_int, store_ok, wt};

pub fn hset(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, f, v] => {
         resp::write_integer(out, wt!(out, store.hset(key, &[(*f, *v)])) as i64);
      }
      [_, key, pairs @ ..] if !pairs.is_empty() && pairs.len() % 2 == 0 => {
         resp::write_integer(out, wt!(out, store.hset_flat(key, pairs)) as i64);
      }
      _ => resp::write_wrong_args(out, "hset"),
   }
}

pub fn hsetnx(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, field, value] => resp::write_boolean(out, wt!(out, store.hsetnx(key, field, value))),
      _ => resp::write_wrong_args(out, "hsetnx"),
   }
}

pub fn hget(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, field] => match wt!(out, store.hget_to_buf(key, field, out)) {
         true => {}
         false => resp::write_nil(out),
      },
      _ => resp::write_wrong_args(out, "hget"),
   }
}

pub fn hstrlen(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, field] = parts else {
      return resp::write_wrong_args(out, "hstrlen");
   };
   let len = wt!(out, store.hstrlen(key, field));
   resp::write_integer(out, len as i64);
}

pub fn hmget(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, fields @ ..] if !fields.is_empty() => {
         wt!(out, store.hmget_to_buf(key, fields, out));
      }
      _ => resp::write_wrong_args(out, "hmget"),
   }
}

pub fn hmset(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, f, v] => {
         wt!(out, store.hset(key, &[(*f, *v)]));
         resp::write_ok(out);
      }
      [_, key, pairs @ ..] if !pairs.is_empty() && pairs.len() % 2 == 0 => {
         wt!(out, store.hset_flat(key, pairs));
         resp::write_ok(out);
      }
      _ => resp::write_wrong_args(out, "hmset"),
   }
}

pub fn hset_raw(conn_key: &str, raw_pairs: &[(&[u8], &[u8])], store: &Store, out: &mut Vec<u8>) {
   if raw_pairs.is_empty() {
      return resp::write_wrong_args(out, "hset");
   }
   match store.hset_bytes_raw(conn_key, raw_pairs) {
      Ok(added) => resp::write_integer(out, added as i64),
      Err(error) => resp::write_store_err(out, error),
   }
}

pub fn hgetall(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key] = parts else {
      return resp::write_wrong_args(out, "hgetall");
   };
   wt!(out, store.hgetall_to_buf(key, out));
}

pub fn hdel(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, fields @ ..] if !fields.is_empty() => {
         resp::write_integer(out, wt!(out, store.hdel(key, fields)) as i64)
      }
      _ => resp::write_wrong_args(out, "hdel"),
   }
}

pub fn hexists(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, field] => resp::write_boolean(out, wt!(out, store.hexists(key, field))),
      _ => resp::write_wrong_args(out, "hexists"),
   }
}

pub fn hlen(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key] => resp::write_integer(out, wt!(out, store.hlen(key)) as i64),
      _ => resp::write_wrong_args(out, "hlen"),
   }
}

pub fn hkeys(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key] => {
         wt!(out, store.hkeys_to_buf(key, out));
      }
      _ => resp::write_wrong_args(out, "hkeys"),
   }
}

pub fn hvals(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key] => {
         wt!(out, store.hvals_to_buf(key, out));
      }
      _ => resp::write_wrong_args(out, "hvals"),
   }
}

pub fn hincrby(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, field, by] = parts else {
      return resp::write_wrong_args(out, "hincrby");
   };
   let n = parse_int!(out, by);
   resp::write_integer(out, store_ok!(out, store.hincrby(key, field, n)));
}

pub fn hincrbyfloat(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, field, by] = parts else {
      return resp::write_wrong_args(out, "hincrbyfloat");
   };
   let n = parse_float!(out, by);
   resp::write_float(out, store_ok!(out, store.hincrbyfloat(key, field, n)));
}

pub fn hrandfield(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let (key, count, withvalues) = match parts {
      [_, key] => (*key, 1i64, false),
      [_, key, cnt] => {
         let c = tri!(out, random_count(cnt));
         (*key, c, false)
      }
      [_, key, cnt, wv] if wv.eq_ignore_ascii_case("WITHVALUES") => {
         let c = tri!(out, random_count(cnt));
         (*key, c, true)
      }
      _ => return resp::write_wrong_args(out, "hrandfield"),
   };

   let single = parts.len() == 2;
   let now = crate::storage::value::now_ms();
   let Some(e) = store.data.get_ref(key).filter(|e| !e.is_expired()) else {
      return match single {
         true => resp::write_nil(out),
         false => resp::write_array_header(out, 0),
      };
   };
   let Some(hash) = e.value.as_hash() else {
      return resp::write_wrong_type(out);
   };
   if single {
      return match hash.random_at(now) {
         Some((field, _)) => field.write_resp(out),
         None => resp::write_nil(out),
      };
   }
   let picked = if count >= 0 {
      hash.sample_at(now, count as usize)
   } else {
      let n = count.unsigned_abs();
      (0..n).map_while(|_| hash.random_at(now)).collect()
   };
   let per_field = if withvalues { 2 } else { 1 };
   resp::write_array_header(out, picked.len() * per_field);
   for (field, value) in picked {
      field.write_resp(out);
      if withvalues {
         value.write_resp(out);
      }
   }
}

pub fn hscan(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, cursor, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "hscan");
   };
   let cursor = tri!(out, crate::commands::args::uint(cursor));
   let Some(e) = store.data.get_ref(key).filter(|e| !e.is_expired()) else {
      return resp::write_scan_cursor_header(out, "0", 0);
   };
   let Some(hash) = e.value.as_hash() else {
      return resp::write_wrong_type(out);
   };
   let args = tri!(out, ScanArgs::parse_options(cursor, rest));
   ScanArgs::reply(out, |out| {
      let mut elements = 0;
      let now = crate::storage::value::now_ms();
      let next = hash.scan_at(now, args.cursor, args.count, |field, value| {
         if args.matches(field) {
            field.write_resp(out);
            value.write_resp(out);
            elements += 2;
         }
      });
      (next, elements)
   });
}
