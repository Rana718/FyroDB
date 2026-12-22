use crate::commands::args::{ScanArgs, random_count, tri};
use crate::storage::store::Store;
use crate::storage::zset::ZAggregate;
use crate::utils::resp;
use crate::{parse_int, parse_score, store_ok, wt};

pub fn zadd(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zadd");
   };
   if rest.is_empty() {
      return resp::write_wrong_args(out, "zadd");
   }

   let mut nx = false;
   let mut xx = false;
   let mut gt = false;
   let mut lt = false;
   let mut ch = false;
   let mut i = 0;

   loop {
      if i >= rest.len() {
         return resp::write_wrong_args(out, "zadd");
      }
      let opt = rest[i];
      if opt.eq_ignore_ascii_case("NX") {
         nx = true;
      } else if opt.eq_ignore_ascii_case("XX") {
         xx = true;
      } else if opt.eq_ignore_ascii_case("GT") {
         gt = true;
      } else if opt.eq_ignore_ascii_case("LT") {
         lt = true;
      } else if opt.eq_ignore_ascii_case("CH") {
         ch = true;
      } else {
         break;
      }
      i += 1;
   }

   if nx && xx {
      return resp::write_err(out, "XX and NX options at the same time are not compatible");
   }

   if (gt && lt) || (nx && (gt || lt)) {
      return resp::write_err(
         out,
         "GT, LT, and/or NX options at the same time are not compatible",
      );
   }

   let score_members = &rest[i..];
   if score_members.is_empty() || score_members.len() % 2 != 0 {
      return resp::write_wrong_args(out, "zadd");
   }

   let n = score_members.len() / 2;
   let opts = crate::storage::zset::ZAddOptions { nx, xx, gt, lt, ch };
   const STACK_MEMBERS: usize = 16;
   if n <= STACK_MEMBERS {
      let mut stack = [(0.0f64, ""); STACK_MEMBERS];
      for (j, &[s_str, m_str]) in score_members.as_chunks::<2>().0.iter().enumerate() {
         let score = parse_score!(out, s_str);
         stack[j] = (score, m_str);
      }
      resp::write_integer(
         out,
         store_ok!(out, store.zadd(key, &stack[..n], opts)) as i64,
      );
   } else {
      let mut members = Vec::with_capacity(n);
      for &[s_str, m_str] in score_members.as_chunks::<2>().0 {
         let score = parse_score!(out, s_str);
         members.push((score, m_str));
      }
      resp::write_integer(out, store_ok!(out, store.zadd(key, &members, opts)) as i64);
   }
}

pub fn zrem(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, members @ ..] if !members.is_empty() => {
         resp::write_integer(out, wt!(out, store.zrem(key, members)) as i64)
      }
      _ => resp::write_wrong_args(out, "zrem"),
   }
}

pub fn zremrangebyrank(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, start, stop] = parts else {
      return resp::write_wrong_args(out, "zremrangebyrank");
   };
   let start = parse_int!(out, start, i64);
   let stop = parse_int!(out, stop, i64);
   let removed = wt!(out, store.zremrangebyrank(key, start, stop));
   resp::write_integer(out, removed as i64);
}

pub fn zremrangebyscore(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, min, max] = parts else {
      return resp::write_wrong_args(out, "zremrangebyscore");
   };
   let Some((min, max)) = parse_score_range(min, max) else {
      return resp::write_err(out, "min or max is not a float");
   };
   let removed = wt!(out, store.zremrangebyscore(key, min, max));
   resp::write_integer(out, removed as i64);
}

pub fn zremrangebylex(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, min, max] = parts else {
      return resp::write_wrong_args(out, "zremrangebylex");
   };
   let removed = store_ok!(out, store.zremrangebylex(key, min, max));
   resp::write_integer(out, removed as i64);
}

pub fn zscore(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, member] => match wt!(out, store.zscore(key, member)) {
         Some(s) => resp::write_float(out, s),
         None => resp::write_nil(out),
      },
      _ => resp::write_wrong_args(out, "zscore"),
   }
}

pub fn zmscore(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, members @ ..] if !members.is_empty() => {
         wt!(out, store.zmscore_to_buf(key, members, out));
      }
      _ => resp::write_wrong_args(out, "zmscore"),
   }
}

pub fn zrank(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, member] => match wt!(out, store.zrank(key, member)) {
         Some(r) => resp::write_integer(out, r as i64),
         None => resp::write_nil(out),
      },
      _ => resp::write_wrong_args(out, "zrank"),
   }
}

pub fn zrevrank(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key, member] => match wt!(out, store.zrevrank(key, member)) {
         Some(r) => resp::write_integer(out, r as i64),
         None => resp::write_nil(out),
      },
      _ => resp::write_wrong_args(out, "zrevrank"),
   }
}

pub fn zcard(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   match parts {
      [_, key] => resp::write_integer(out, wt!(out, store.zcard(key)) as i64),
      _ => resp::write_wrong_args(out, "zcard"),
   }
}

pub fn zcount(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, min, max] = parts else {
      return resp::write_wrong_args(out, "zcount");
   };
   let Some((mn, mx)) = parse_score_range(min, max) else {
      return resp::write_err(out, "min or max is not a float");
   };
   resp::write_integer(out, wt!(out, store.zcount(key, mn, mx)) as i64);
}

pub fn zincrby(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, incr, member] = parts else {
      return resp::write_wrong_args(out, "zincrby");
   };
   let by = parse_score!(out, incr);
   resp::write_float(out, store_ok!(out, store.zincrby(key, by, member)));
}

enum RangeBy {
   Rank,
   Score,
   Lex,
}

/// The range of `ZRANGE` and `ZRANGESTORE`. `min` and `max` are in this order
/// for `REV` too, except for ranks.
struct Range<'a> {
   by: RangeBy,
   min: &'a str,
   max: &'a str,
   rev: bool,
   withscores: bool,
   offset: usize,
   count: usize,
}

impl<'a> Range<'a> {
   fn parse(
      start: &'a str,
      stop: &'a str,
      options: &[&str],
      takes_scores: bool,
   ) -> Result<Self, &'static str> {
      let mut range = Range {
         by: RangeBy::Rank,
         min: start,
         max: stop,
         rev: false,
         withscores: false,
         offset: 0,
         count: 0,
      };
      let mut limited = false;
      let mut i = 0;
      while i < options.len() {
         let is = |name: &str| options[i].eq_ignore_ascii_case(name);
         if is("BYSCORE") {
            range.by = RangeBy::Score;
         } else if is("BYLEX") {
            range.by = RangeBy::Lex;
         } else if is("REV") {
            range.rev = true;
         } else if takes_scores && is("WITHSCORES") {
            range.withscores = true;
         } else if is("LIMIT") && i + 2 < options.len() {
            (range.offset, range.count) = parse_limit(options[i + 1], options[i + 2])
               .ok_or("value is not an integer or out of range")?;
            limited = true;
            i += 2;
         } else {
            return Err("syntax error");
         }
         i += 1;
      }
      let by_rank = matches!(range.by, RangeBy::Rank);
      if limited && by_rank {
         return Err(
            "syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
         );
      }
      if range.withscores && matches!(range.by, RangeBy::Lex) {
         return Err("syntax error, WITHSCORES not supported in combination with BYLEX");
      }
      if range.rev && !by_rank {
         std::mem::swap(&mut range.min, &mut range.max);
      }
      Ok(range)
   }
}

pub fn zrange(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, start, stop, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zrange");
   };
   let range = match Range::parse(start, stop, rest, true) {
      Ok(range) => range,
      Err(e) => return resp::write_err(out, e),
   };
   let (offset, count, scores) = (range.offset, range.count, range.withscores);
   match range.by {
      RangeBy::Rank => {
         let s = parse_int!(out, start);
         let e = parse_int!(out, stop);
         if range.rev {
            wt!(out, store.zrevrange_to_buf(key, s, e, scores, out));
         } else {
            wt!(out, store.zrange_to_buf(key, s, e, scores, out));
         }
      }
      RangeBy::Score => {
         let Some((min, max)) = parse_score_range(range.min, range.max) else {
            return resp::write_err(out, "min or max is not a float");
         };
         if range.rev {
            let written = store.zrevrangebyscore_to_buf(key, max, min, offset, count, scores, out);
            wt!(out, written);
         } else {
            let written = store.zrangebyscore_to_buf(key, min, max, offset, count, scores, out);
            wt!(out, written);
         }
      }
      RangeBy::Lex => {
         let (min, max, rev) = (range.min, range.max, range.rev);
         store_ok!(
            out,
            store.zrangebylex_to_buf(key, min, max, rev, offset, count, out)
         );
      }
   }
}

pub fn zrevrange(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, start, stop, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zrevrange");
   };
   let s = parse_int!(out, start);
   let e = parse_int!(out, stop);
   if !rest.iter().all(|r| r.eq_ignore_ascii_case("WITHSCORES")) {
      return resp::write_err(out, "syntax error");
   }
   let withscores = !rest.is_empty();
   wt!(out, store.zrevrange_to_buf(key, s, e, withscores, out));
}

#[inline]
/// `LIMIT` as the store takes it, where a count of 0 has no limit. A client says
/// that with a negative count, and gets nothing for 0 or a negative offset.
fn parse_limit(offset: &str, count: &str) -> Option<(usize, usize)> {
   let (offset, count) = (offset.parse::<i64>().ok()?, count.parse::<i64>().ok()?);
   if offset < 0 || count == 0 {
      return Some((usize::MAX, 1));
   }
   Some((offset as usize, count.max(0) as usize))
}

fn parse_rangebyscore_options(
   rest: &[&str],
   withscores: &mut bool,
   offset: &mut usize,
   count: &mut usize,
   out: &mut Vec<u8>,
) -> bool {
   let mut i = 0;
   while i < rest.len() {
      if rest[i].eq_ignore_ascii_case("WITHSCORES") {
         *withscores = true;
      } else if rest[i].eq_ignore_ascii_case("LIMIT") {
         if i + 2 >= rest.len() {
            resp::write_err(out, "syntax error");
            return false;
         }
         let Some(limit) = parse_limit(rest[i + 1], rest[i + 2]) else {
            resp::write_err(out, "value is not an integer or out of range");
            return false;
         };
         (*offset, *count) = limit;
         i += 2;
      } else {
         resp::write_err(out, "syntax error");
         return false;
      }
      i += 1;
   }
   true
}

pub fn zrangebyscore(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, min, max, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zrangebyscore");
   };
   let Some((mn, mx)) = parse_score_range(min, max) else {
      return resp::write_err(out, "min or max is not a float");
   };
   let mut withscores = false;
   let mut offset = 0usize;
   let mut count = 0usize;
   if !parse_rangebyscore_options(rest, &mut withscores, &mut offset, &mut count, out) {
      return;
   }
   wt!(
      out,
      store.zrangebyscore_to_buf(key, mn, mx, offset, count, withscores, out)
   );
}

pub fn zrevrangebyscore(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, max, min, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zrevrangebyscore");
   };
   let Some((mn, mx)) = parse_score_range(min, max) else {
      return resp::write_err(out, "min or max is not a float");
   };
   let mut withscores = false;
   let mut offset = 0usize;
   let mut count = 0usize;
   if !parse_rangebyscore_options(rest, &mut withscores, &mut offset, &mut count, out) {
      return;
   }
   wt!(
      out,
      store.zrevrangebyscore_to_buf(key, mx, mn, offset, count, withscores, out)
   );
}

pub fn zpopmin(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let (key, count) = match parts {
      [_, key] => (*key, 1usize),
      [_, key, cnt] => {
         let c = parse_int!(out, cnt, usize);
         (*key, c)
      }
      _ => return resp::write_wrong_args(out, "zpopmin"),
   };
   wt!(out, store.zpopmin_to_buf(key, count, out));
}

pub fn zpopmax(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let (key, count) = match parts {
      [_, key] => (*key, 1usize),
      [_, key, cnt] => {
         let c = parse_int!(out, cnt, usize);
         (*key, c)
      }
      _ => return resp::write_wrong_args(out, "zpopmax"),
   };
   wt!(out, store.zpopmax_to_buf(key, count, out));
}

pub fn zunionstore(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, dst, numkeys_str, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zunionstore");
   };
   let numkeys = parse_int!(out, numkeys_str, usize);
   let (keys, weights, aggregate) = parse_store_args(rest, numkeys, false, out);
   if keys.is_empty() {
      return;
   }
   resp::write_integer(
      out,
      store_ok!(out, store.zunionstore(dst, &keys, &weights, aggregate)) as i64,
   );
}

pub fn zinterstore(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, dst, numkeys_str, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zinterstore");
   };
   let numkeys = parse_int!(out, numkeys_str, usize);
   let (keys, weights, aggregate) = parse_store_args(rest, numkeys, false, out);
   if keys.is_empty() {
      return;
   }
   resp::write_integer(
      out,
      store_ok!(out, store.zinterstore(dst, &keys, &weights, aggregate)) as i64,
   );
}

pub fn zrandmember(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let (key, count, withscores, single) = match parts {
      [_, key] => (*key, 1i64, false, true),
      [_, key, cnt] => {
         let c = tri!(out, random_count(cnt));
         (*key, c, false, false)
      }
      [_, key, cnt, ws] if ws.eq_ignore_ascii_case("WITHSCORES") => {
         let c = tri!(out, random_count(cnt));
         (*key, c, true, false)
      }
      _ => return resp::write_wrong_args(out, "zrandmember"),
   };
   wt!(
      out,
      store.zrandmember_to_buf(key, count, withscores, single, out)
   );
}

fn write_zset_result(out: &mut Vec<u8>, items: &[(String, f64)], withscores: bool) {
   if withscores {
      resp::write_array_header(out, items.len() * 2);
      for (member, score) in items {
         resp::write_bulk(out, member);
         resp::write_float(out, *score);
      }
   } else {
      resp::write_array_header(out, items.len());
      for (member, _) in items {
         resp::write_bulk(out, member);
      }
   }
}

/// `min` and `max` of a score range as inclusive bounds. An exclusive one moves
/// to the next float, whatever its size.
fn parse_score_range(min: &str, max: &str) -> Option<(f64, f64)> {
   let parse = |s: &str, next: fn(f64) -> f64| {
      let (digits, exclusive) = match s.strip_prefix('(') {
         Some(digits) => (digits, true),
         None => (s, false),
      };
      let score = digits.parse::<f64>().ok().filter(|score| !score.is_nan())?;
      let outermost = exclusive && next(score) == score;
      Some((if exclusive { next(score) } else { score }, outermost))
   };
   let (low, past_top) = parse(min, f64::next_up)?;
   let (high, past_bottom) = parse(max, f64::next_down)?;
   if past_top || past_bottom {
      // Above infinity or below its negative there is nothing.
      return Some((f64::INFINITY, f64::NEG_INFINITY));
   }
   Some((low, high))
}

fn parse_store_args<'a>(
   rest: &'a [&'a str],
   numkeys: usize,
   takes_scores: bool,
   out: &mut Vec<u8>,
) -> (Vec<&'a str>, Vec<f64>, ZAggregate) {
   if numkeys == 0 {
      resp::write_err(out, "at least 1 input key is needed");
      return (vec![], vec![], ZAggregate::Sum);
   }
   if rest.len() < numkeys {
      resp::write_wrong_args(out, "z*store");
      return (vec![], vec![], ZAggregate::Sum);
   }
   let keys: Vec<&str> = rest[..numkeys].to_vec();
   let mut weights = Vec::new();
   let mut aggregate = ZAggregate::Sum;
   let mut i = numkeys;
   while i < rest.len() {
      if rest[i].eq_ignore_ascii_case("WEIGHTS") {
         i += 1;
         for _ in 0..numkeys {
            if i >= rest.len() {
               resp::write_err(out, "syntax error");
               return (vec![], vec![], ZAggregate::Sum);
            }
            match rest[i].parse::<f64>() {
               Ok(w) => weights.push(w),
               Err(_) => {
                  resp::write_err(out, "weight is not a float");
                  return (vec![], vec![], ZAggregate::Sum);
               }
            }
            i += 1;
         }
      } else if rest[i].eq_ignore_ascii_case("AGGREGATE") {
         i += 1;
         if i >= rest.len() {
            resp::write_err(out, "syntax error");
            return (vec![], vec![], ZAggregate::Sum);
         }
         aggregate = match ZAggregate::parse_str(rest[i]) {
            Some(a) => a,
            None => {
               resp::write_err(out, "syntax error");
               return (vec![], vec![], ZAggregate::Sum);
            }
         };
         i += 1;
      } else if takes_scores && rest[i].eq_ignore_ascii_case("WITHSCORES") {
         i += 1;
      } else {
         resp::write_err(out, "syntax error");
         return (vec![], vec![], ZAggregate::Sum);
      }
   }
   (keys, weights, aggregate)
}

pub fn zlexcount(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, min, max] = parts else {
      return resp::write_wrong_args(out, "zlexcount");
   };
   resp::write_integer(out, store_ok!(out, store.zlexcount(key, min, max)) as i64);
}

pub fn zrangebylex(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, min, max, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zrangebylex");
   };
   range_by_lex(key, min, max, false, rest, store, out);
}

pub fn zrevrangebylex(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, max, min, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zrevrangebylex");
   };
   range_by_lex(key, min, max, true, rest, store, out);
}

fn range_by_lex(
   key: &str,
   min: &str,
   max: &str,
   rev: bool,
   rest: &[&str],
   store: &Store,
   out: &mut Vec<u8>,
) {
   let mut offset = 0usize;
   let mut count = 0usize;
   let mut i = 0;
   while i < rest.len() {
      if rest[i].eq_ignore_ascii_case("LIMIT") {
         if i + 2 >= rest.len() {
            return resp::write_err(out, "syntax error");
         }
         let Some(limit) = parse_limit(rest[i + 1], rest[i + 2]) else {
            return resp::write_err(out, "value is not an integer or out of range");
         };
         (offset, count) = limit;
         i += 2;
      } else {
         return resp::write_err(out, "syntax error");
      }
      i += 1;
   }
   store_ok!(
      out,
      store.zrangebylex_to_buf(key, min, max, rev, offset, count, out)
   );
}

pub fn zdiff(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, numkeys_str, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zdiff");
   };
   let numkeys = parse_int!(out, numkeys_str, usize);
   if rest.len() < numkeys {
      return resp::write_wrong_args(out, "zdiff");
   }
   let keys = &rest[..numkeys];
   let withscores = rest[numkeys..]
      .iter()
      .any(|r| r.eq_ignore_ascii_case("WITHSCORES"));
   let items = wt!(out, store.zdiff(keys));
   write_zset_result(out, &items, withscores);
}

pub fn zdiffstore(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, dst, numkeys_str, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zdiffstore");
   };
   let numkeys = parse_int!(out, numkeys_str, usize);
   if rest.len() < numkeys {
      return resp::write_wrong_args(out, "zdiffstore");
   }
   let keys = &rest[..numkeys];
   resp::write_integer(out, store_ok!(out, store.zdiffstore(dst, keys)) as i64);
}

pub fn zunion(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, numkeys_str, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zunion");
   };
   let numkeys = parse_int!(out, numkeys_str, usize);
   let (keys, weights, aggregate) = parse_store_args(rest, numkeys, true, out);
   if keys.is_empty() {
      return;
   }
   let remaining = &rest[numkeys..];
   let withscores = remaining
      .iter()
      .any(|r| r.eq_ignore_ascii_case("WITHSCORES"));
   let items = wt!(out, store.zunion(&keys, &weights, aggregate));
   write_zset_result(out, &items, withscores);
}

pub fn zinter(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, numkeys_str, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zinter");
   };
   let numkeys = parse_int!(out, numkeys_str, usize);
   let (keys, weights, aggregate) = parse_store_args(rest, numkeys, true, out);
   if keys.is_empty() {
      return;
   }
   let remaining = &rest[numkeys..];
   let withscores = remaining
      .iter()
      .any(|r| r.eq_ignore_ascii_case("WITHSCORES"));
   let items = wt!(out, store.zinter(&keys, &weights, aggregate));
   write_zset_result(out, &items, withscores);
}

pub fn zscan(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, key, cursor, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zscan");
   };
   let args = tri!(out, ScanArgs::parse(cursor, rest));
   let Some(e) = store.data.get_ref(key).filter(|e| !e.is_expired()) else {
      return resp::write_scan_cursor_header(out, "0", 0);
   };
   let Some(zset) = e.value.as_zset() else {
      return resp::write_wrong_type(out);
   };
   ScanArgs::reply(out, |out| {
      let mut elements = 0;
      let next = zset.scan(args.cursor, args.count, |member, score| {
         if args.matches(member) {
            member.write_resp(out);
            resp::write_float(out, score);
            elements += 2;
         }
      });
      (next, elements)
   });
}

pub fn zrangestore(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   let [_, dst, src, start, stop, rest @ ..] = parts else {
      return resp::write_wrong_args(out, "zrangestore");
   };
   let range = match Range::parse(start, stop, rest, false) {
      Ok(range) => range,
      Err(e) => return resp::write_err(out, e),
   };
   let (min, max, rev) = (range.min, range.max, range.rev);
   let (offset, count) = (range.offset, range.count);
   let items = match range.by {
      RangeBy::Rank => {
         let s = parse_int!(out, start);
         let e = parse_int!(out, stop);
         if rev {
            wt!(out, store.zrevrange(src, s, e))
         } else {
            wt!(out, store.zrange(src, s, e, false))
         }
      }
      RangeBy::Score => {
         let Some((min, max)) = parse_score_range(min, max) else {
            return resp::write_err(out, "min or max is not a float");
         };
         if rev {
            wt!(out, store.zrevrangebyscore(src, max, min, offset, count))
         } else {
            wt!(out, store.zrangebyscore(src, min, max, offset, count))
         }
      }
      RangeBy::Lex => {
         let found = store.with_lex_range(src, min, max, rev, offset, count, vec![], |entries| {
            entries
               .iter()
               .map(|entry| (entry.member.to_string(), entry.score))
               .collect::<Vec<_>>()
         });
         match found {
            Ok(items) => items,
            Err(e) => return resp::write_store_err(out, e),
         }
      }
   };
   let mut z = crate::storage::value::ZSetData::new();
   for (member, score) in &items {
      z.insert(*score, member.as_str());
   }
   let count = z.len();
   store.store_collection(dst, crate::storage::value::StoreValue::zset(z));
   resp::write_integer(out, count as i64);
}

pub fn bzpopmin(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   if parts.len() < 3 {
      return resp::write_wrong_args(out, "bzpopmin");
   }
   let keys = &parts[1..parts.len() - 1];
   for &k in keys {
      let items = match store.zpopmin(k, 1) {
         Ok(v) => v,
         Err(_) => continue,
      };
      if !items.is_empty() {
         resp::write_array_header(out, 3);
         resp::write_bulk(out, k);
         resp::write_bulk(out, &items[0].0);
         resp::write_float(out, items[0].1);
         return;
      }
   }
   resp::write_nil(out);
}

pub fn bzpopmax(parts: &[&str], store: &Store, out: &mut Vec<u8>) {
   if parts.len() < 3 {
      return resp::write_wrong_args(out, "bzpopmax");
   }
   let keys = &parts[1..parts.len() - 1];
   for &k in keys {
      let items = match store.zpopmax(k, 1) {
         Ok(v) => v,
         Err(_) => continue,
      };
      if !items.is_empty() {
         resp::write_array_header(out, 3);
         resp::write_bulk(out, k);
         resp::write_bulk(out, &items[0].0);
         resp::write_float(out, items[0].1);
         return;
      }
   }
   resp::write_nil(out);
}
