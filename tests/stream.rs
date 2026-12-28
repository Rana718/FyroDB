mod common;
mod wire;
use common::*;
use fyro_db::storage::stream::{Trim, TrimBy};

#[test]
fn xadd_creates_stream() {
   let s = store();
   let fields = vec![("name".to_string(), "rana".to_string())];
   let id = s.xadd("k", "*", &fields, None, false).unwrap().unwrap();
   assert!(id.contains('-'));
   assert_eq!(s.xlen("k"), Ok(1));
}

#[test]
fn xadd_multiple_entries() {
   let s = store();
   for i in 0..5 {
      let fields = vec![("i".to_string(), i.to_string())];
      s.xadd("k", "*", &fields, None, false).unwrap();
   }
   assert_eq!(s.xlen("k"), Ok(5));
}

#[test]
fn xadd_with_explicit_id() {
   let s = store();
   let fields = vec![("a".to_string(), "1".to_string())];
   let id = s.xadd("k", "100-0", &fields, None, false).unwrap().unwrap();
   assert_eq!(id, "100-0");
}

#[test]
fn xadd_nomkstream_on_missing_key() {
   let s = store();
   let fields = vec![("a".to_string(), "1".to_string())];
   let result = s.xadd("k", "*", &fields, None, true).unwrap();
   assert_eq!(result, None);
   assert_eq!(s.xlen("k"), Ok(0));
}

#[test]
fn xadd_with_maxlen() {
   let s = store();
   for i in 0..10 {
      let fields = vec![("i".to_string(), i.to_string())];
      s.xadd(
         "k",
         "*",
         &fields,
         Some(Trim {
            by: TrimBy::MaxLen(5),
            approx: false,
            limit: 0,
         }),
         false,
      )
      .unwrap();
   }
   assert_eq!(s.xlen("k"), Ok(5));
}

#[test]
fn xlen_missing_key() {
   let s = store();
   assert_eq!(s.xlen("k"), Ok(0));
}

#[test]
fn xrange_full() {
   let s = store();
   for i in 1..=3 {
      let fields = vec![("v".to_string(), i.to_string())];
      s.xadd("k", &format!("{i}-0"), &fields, None, false)
         .unwrap();
   }
   let entries = s.xrange("k", "-", "+", 0).unwrap();
   assert_eq!(entries.len(), 3);
   assert_eq!(entries[0].0, "1-0");
   assert_eq!(entries[2].0, "3-0");
}

#[test]
fn xrange_with_count() {
   let s = store();
   for i in 1..=5 {
      let fields = vec![("v".to_string(), i.to_string())];
      s.xadd("k", &format!("{i}-0"), &fields, None, false)
         .unwrap();
   }
   let entries = s.xrange("k", "-", "+", 2).unwrap();
   assert_eq!(entries.len(), 2);
}

#[test]
fn xrange_subset() {
   let s = store();
   for i in 1..=5 {
      let fields = vec![("v".to_string(), i.to_string())];
      s.xadd("k", &format!("{i}-0"), &fields, None, false)
         .unwrap();
   }
   let entries = s.xrange("k", "2-0", "4-0", 0).unwrap();
   assert_eq!(entries.len(), 3);
}

#[test]
fn xrevrange_full() {
   let s = store();
   for i in 1..=3 {
      let fields = vec![("v".to_string(), i.to_string())];
      s.xadd("k", &format!("{i}-0"), &fields, None, false)
         .unwrap();
   }
   let entries = s.xrevrange("k", "+", "-", 0).unwrap();
   assert_eq!(entries.len(), 3);
   assert_eq!(entries[0].0, "3-0");
   assert_eq!(entries[2].0, "1-0");
}

#[test]
fn xtrim_reduces_length() {
   let s = store();
   for i in 1..=10 {
      let fields = vec![("v".to_string(), i.to_string())];
      s.xadd("k", &format!("{i}-0"), &fields, None, false)
         .unwrap();
   }
   let removed = s
      .xtrim(
         "k",
         Trim {
            by: TrimBy::MaxLen(5),
            approx: false,
            limit: 0,
         },
      )
      .unwrap();
   assert_eq!(removed, 5);
   assert_eq!(s.xlen("k"), Ok(5));
}

#[test]
fn xdel_removes_entries() {
   let s = store();
   for i in 1..=3 {
      let fields = vec![("v".to_string(), i.to_string())];
      s.xadd("k", &format!("{i}-0"), &fields, None, false)
         .unwrap();
   }
   let removed = s.xdel("k", &["2-0"]).unwrap();
   assert_eq!(removed, 1);
   assert_eq!(s.xlen("k"), Ok(2));
}

#[test]
fn xdel_missing_id() {
   let s = store();
   let fields = vec![("v".to_string(), "1".to_string())];
   s.xadd("k", "1-0", &fields, None, false).unwrap();
   assert_eq!(s.xdel("k", &["99-0"]), Ok(0));
}

#[test]
fn xgroup_create_and_destroy() {
   let s = store();
   let fields = vec![("v".to_string(), "1".to_string())];
   s.xadd("k", "*", &fields, None, false).unwrap();
   assert_eq!(s.xgroup_create("k", "mygroup", "$", false), Ok(true));
   assert_eq!(s.xgroup_destroy("k", "mygroup"), Ok(true));
   assert_eq!(s.xgroup_destroy("k", "mygroup"), Ok(false));
}

#[test]
fn xgroup_create_mkstream() {
   let s = store();
   assert_eq!(s.xgroup_create("k", "g", "0", true), Ok(true));
   assert_eq!(s.xlen("k"), Ok(0));
}

#[test]
fn xgroup_create_missing_key_no_mkstream() {
   let s = store();
   assert_eq!(
      s.xgroup_create("k", "g", "0", false),
      Err(fyro_db::storage::stream::ERR_NO_KEY_GROUP)
   );
}

#[test]
fn xack_acknowledges_entries() {
   let s = store();
   let fields = vec![("v".to_string(), "1".to_string())];
   s.xadd("k", "1-0", &fields, None, false).unwrap();
   s.xgroup_create("k", "g", "0", false).unwrap();
   assert_eq!(s.xack("k", "g", &["1-0"]), Ok(0));
}

#[test]
fn xlen_wrong_type() {
   let s = store();
   set_str(&s, "k", "val");
   assert_eq!(s.xlen("k"), Err("WRONGTYPE"));
}

#[test]
fn xadd_wrong_type() {
   let s = store();
   set_str(&s, "k", "val");
   let fields = vec![("a".to_string(), "1".to_string())];
   assert_eq!(s.xadd("k", "*", &fields, None, false), Err("WRONGTYPE"));
}

// Streamed replies and trimming against a plain model

fn expected_reply(entries: &[(String, Vec<(String, String)>)]) -> String {
   let bulk = |s: &str| format!("${}\r\n{s}\r\n", s.len());
   let mut out = format!("*{}\r\n", entries.len());
   for (id, fields) in entries {
      out += &format!("*2\r\n{}*{}\r\n", bulk(id), fields.len() * 2);
      for (f, v) in fields {
         out += &bulk(f);
         out += &bulk(v);
      }
   }
   out
}

#[test]
fn streamed_ranges_and_exact_trims_match_the_owned_api_and_a_model() {
   let s = std::sync::Arc::new(store());
   let run = |parts: &[&str]| {
      let mut out = b"prior".to_vec();
      fyro_db::commands::execute(parts, &s, &mut out);
      assert!(out.starts_with(b"prior"));
      String::from_utf8(out[5..].to_vec()).unwrap()
   };
   let mut model: Vec<u64> = Vec::new();
   for n in 1..=700u64 {
      let (id, value) = (format!("{n}-0"), "v".repeat((n % 40) as usize));
      run(&["XADD", "x", &id, "f", &value, "n", &n.to_string()]);
      model.push(n);
      if n % 5 == 0 {
         run(&["XDEL", "x", &format!("{}-0", n - 2)]);
         model.retain(|&m| m != n - 2);
      }
   }
   for (by, limit) in [
      ("MAXLEN", 400usize),
      ("MAXLEN", 399),
      ("MINID", 333),
      ("MINID", 333),
      ("MAXLEN", 7),
   ] {
      let before = model.len();
      if by == "MAXLEN" {
         model.drain(..before.saturating_sub(limit));
      } else {
         model.retain(|&m| m >= limit as u64);
      }
      let removed = run(&["XTRIM", "x", by, &limit.to_string()]);
      assert_eq!(
         removed,
         format!(":{}\r\n", before - model.len()),
         "{by} {limit}"
      );
      assert_eq!(run(&["XLEN", "x"]), format!(":{}\r\n", model.len()));
      for (start, end, count) in [
         ("-", "+", 0),
         ("-", "+", 3),
         ("500", "600", 0),
         ("(400-0", "+", 10),
         ("900", "+", 0),
         ("700", "1", 0),
      ] {
         let owned = s.xrange("x", start, end, count).unwrap();
         let count_text = count.to_string();
         let mut parts = vec!["XRANGE", "x", start, end];
         let mut rev = vec!["XREVRANGE", "x", end, start];
         if count > 0 {
            parts.extend(["COUNT", &count_text]);
            rev.extend(["COUNT", &count_text]);
         }
         assert_eq!(run(&parts), expected_reply(&owned));
         assert_eq!(
            run(&rev),
            expected_reply(&s.xrevrange("x", end, start, count).unwrap())
         );
      }
      let first: Vec<u64> = s
         .xrange("x", "-", "+", 0)
         .unwrap()
         .iter()
         .map(|(id, _)| id.split('-').next().unwrap().parse().unwrap())
         .collect();
      assert_eq!(first, model);
   }
   let one = expected_reply(&s.xrevrange("x", "+", "-", 1).unwrap());
   assert_eq!(
      run(&["XREAD", "STREAMS", "x", "none", "+", "0"]),
      format!("*1\r\n*2\r\n$1\r\nx\r\n{one}")
   );
   assert_eq!(run(&["XREAD", "STREAMS", "none", "0"]), "*-1\r\n");
   run(&["SET", "str", "v"]);
   assert!(run(&["XREAD", "STREAMS", "x", "str", "0", "0"]).starts_with("-WRONGTYPE"));
   assert!(run(&["XRANGE", "str", "-", "+"]).starts_with("-WRONGTYPE"));
}

/// Outside MULTI these commands skip the general dispatcher; the replies must not show it.
#[test]
fn direct_and_queued_stream_commands_answer_alike() {
   use std::io::Write;
   let (mut direct, mut direct_replies) = wire::conn(wire::spawn_server(1_000));
   let (mut queued, mut queued_replies) = wire::conn(wire::spawn_server(1_000));
   let mut run = |parts: &[&[u8]]| {
      let command = wire::command(parts);
      direct.write_all(&command).unwrap();
      let want = wire::read_reply(&mut direct_replies);
      let batch = [wire::cmd(&["MULTI"]), command, wire::cmd(&["EXEC"])].concat();
      queued.write_all(&batch).unwrap();
      wire::read_reply(&mut queued_replies);
      let accepted = wire::read_reply(&mut queued_replies);
      let mut got = wire::read_reply(&mut queued_replies);
      if accepted == b"+QUEUED\r\n" {
         got.drain(..4);
      } else {
         got = accepted;
      }
      assert_eq!(
         String::from_utf8_lossy(&got),
         String::from_utf8_lossy(&want),
         "{}",
         String::from_utf8_lossy(&parts.join(&b' '))
      );
      want
   };
   for line in [
      "SET text v",
      "XADD s 1-1 a 1",
      "xadd s 1-1 a 1",
      "XADD s 0-0 a 1",
      "XADD s bad a 1",
      "XADD s 2-1 a",
      "XADD s",
      "XADD text 1-1 a 1",
      "XADD none NOMKSTREAM 1-1 a 1",
      "XADD s MAXLEN ~ 100 2-1 a 1 b 2",
      "XADD s MAXLEN = 2 3-1 a 1",
      "XADD s MAXLEN x 4-1 a 1",
      "XADD s MINID 2 4-1 a 1",
      "XRANGE s - +",
      "XRANGE s (2-1 + COUNT 1",
      "XRANGE s - + COUNT 0",
      "XRANGE s - + COUNT x",
      "XRANGE s x +",
      "XRANGE s -",
      "XRANGE text - +",
      "XRANGE none - +",
      "XREVRANGE s + - COUNT 2",
      "XREVRANGE text + -",
      "XREAD STREAMS s 0",
      "XREAD COUNT 1 STREAMS s none 0 0",
      "XREAD STREAMS s 4-1",
      "XREAD STREAMS s $",
      "XREAD STREAMS s +",
      "XREAD STREAMS s none 0",
      "XREAD STREAMS text 0",
      "XREAD COUNT x STREAMS s 0",
      "XREAD s 0",
      "XREAD BLOCK 1 STREAMS s $",
      "XREAD STREAMS s >",
      "XREADGROUP GROUP g c STREAMS s >",
      "XGROUP CREATE s g 0",
      "XREADGROUP GROUP g c COUNT 1 STREAMS s >",
      "XREADGROUP GROUP g c COUNT 1 STREAMS s none > >",
      "XREADGROUP GROUP g c STREAMS s 0",
      "XREADGROUP GROUP g c NOACK STREAMS s >",
      "XREADGROUP GROUP g c STREAMS s >",
      "XREADGROUP GROUP g c BLOCK 1 STREAMS s >",
      "XREADGROUP GROUP g c STREAMS s $",
      "XREADGROUP GROUP g c STREAMS text >",
      "XREADGROUP GROUP g STREAMS s >",
      "XPENDING s g",
      "XACK s g 2-1 2-1 9-9",
      "XACK s g bad",
      "XACK s g",
      "XACK s nogroup 1-1",
      "XACK none g 1-1",
      "XACK text g 1-1",
      "XPENDING s g",
      "SCAN 0 MATCH none* COUNT 100000000 TYPE stream",
      "SCAN x",
      "SCAN 0 COUNT 0",
      "SCAN 0 COUNT",
   ] {
      run(&line.split(' ').map(str::as_bytes).collect::<Vec<_>>());
   }
   run(&[b"XADD", b"bin", b"1-1", b"f", b"\xff\x00"]);
   run(&[b"XADD", b"\xff", b"1-1", b"f", b"v"]);
   run(&[b"XREAD", b"STREAMS", b"\xff", b"0"]);
   run(&[b"XACK", b"\xff", b"g", b"1-1"]);

   assert_eq!(run(&[b"PEXPIRE", b"s", b"1"]), b":1\r\n");
   std::thread::sleep(std::time::Duration::from_millis(20));
   for line in [
      "XRANGE s - +",
      "XREAD STREAMS s 0",
      "XREADGROUP GROUP g c STREAMS s >",
      "XACK s g 3-1",
      "XADD s 1-1 a 1",
      "XRANGE s - +",
   ] {
      run(&line.split(' ').map(str::as_bytes).collect::<Vec<_>>());
   }
}
