//! Property tests for the RESP encoders (utils/resp.rs, utils/resp3.rs) and
//! the fast f64 parser used by numeric command paths.

use fyro_db::utils::resp::{
   fast_parse_f64, fast_parse_f64_bytes, write_array, write_array_header, write_boolean,
   write_bulk_bytes, write_err, write_i64, write_integer, write_nil, write_ok, write_opt_array,
   write_opt_bulk, write_opt_bulk_ref, write_pong, write_simple, write_store_err, write_usize,
   write_wrong_args, write_wrong_type,
};
use fyro_db::utils::resp3::{
   write_attribute_header, write_big_number, write_boolean_r3, write_double, write_hello_resp3,
   write_map_header, write_null, write_push_header, write_set_header, write_verbatim_string,
};
use proptest::prelude::*;

/// Reference RESP2 bulk encoding.
fn ref_bulk(b: &[u8]) -> Vec<u8> {
   let mut out = Vec::new();
   out.push(b'$');
   out.extend_from_slice(b.len().to_string().as_bytes());
   out.extend_from_slice(b"\r\n");
   out.extend_from_slice(b);
   out.extend_from_slice(b"\r\n");
   out
}

proptest! {
   #![proptest_config(proptest::test_runner::Config::with_cases(512))]

   /// write_bulk_bytes must produce the canonical bulk string for all three
   /// length classes (<10, <100, >=100) with arbitrary binary payloads.
   #[test]
   fn bulk_writer_matches_reference(payload in proptest::collection::vec(proptest::num::u8::ANY, 0..=300)) {
      let mut got = Vec::new();
      write_bulk_bytes(&mut got, &payload);
      prop_assert_eq!(got, ref_bulk(&payload));
   }

   /// write_integer must match `:{n}\r\n` for every i64, including the cached
   /// 0..10 range, i64::MIN and i64::MAX.
   #[test]
   fn integer_writer_matches_reference(n in proptest::num::i64::ANY) {
      let mut got = Vec::new();
      write_integer(&mut got, n);
      prop_assert_eq!(got, format!(":{}\r\n", n).into_bytes());
   }

   /// write_i64 (bare digits, used for RESP3-ish inline numbers).
   #[test]
   fn write_i64_matches_reference(n in proptest::num::i64::ANY) {
      let mut got = Vec::new();
      write_i64(&mut got, n);
      prop_assert_eq!(got, format!("{}", n).into_bytes());
   }

   /// write_usize matches decimal digits for all sizes.
   #[test]
   fn write_usize_matches_reference(n in proptest::num::u64::ANY) {
      let mut got = Vec::new();
      write_usize(&mut got, n as usize);
      prop_assert_eq!(got, n.to_string().into_bytes());
   }

   /// Simple replies, errors and fixed constants.
   #[test]
   fn simple_and_error_writers(msg in ".*{0,80}", cmd in "[A-Za-z]{1,12}") {
      let mut out = Vec::new();
      write_ok(&mut out);
      prop_assert_eq!(out, b"+OK\r\n".to_vec());

      let mut out = Vec::new();
      write_pong(&mut out);
      prop_assert_eq!(out, b"+PONG\r\n".to_vec());

      let mut out = Vec::new();
      write_nil(&mut out);
      prop_assert_eq!(out, b"$-1\r\n".to_vec());

      let mut out = Vec::new();
      write_simple(&mut out, &msg);
      // Upstream v0.6.0 hardening: CR/LF inside reply payloads are sanitized
      // to spaces (response-splitting prevention).
      let sanitized = msg.replace('\r', " ").replace('\n', " ");
      prop_assert_eq!(out, format!("+{}\r\n", sanitized).into_bytes());

      let mut out = Vec::new();
      write_err(&mut out, &msg);
      prop_assert_eq!(out, format!("-ERR {}\r\n", sanitized).into_bytes());

      let mut out = Vec::new();
      write_wrong_args(&mut out, &cmd);
      prop_assert_eq!(out, format!("-ERR wrong number of arguments for '{}' command\r\n", cmd).into_bytes());

      let mut out = Vec::new();
      write_wrong_type(&mut out);
      prop_assert_eq!(out, b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec());
   }

   /// write_store_err maps error strings to RESP errors: WRONGTYPE passthrough,
   /// uppercase-coded errors keep their code, others become -ERR.
   #[test]
   fn store_err_classification(code in "[A-Z]{3,9}", suffix in ".*{0,40}") {
      let mut out = Vec::new();
      write_store_err(&mut out, "WRONGTYPE");
      prop_assert_eq!(out, b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n".to_vec());

      let err = format!("{} {}", code, suffix);
      let mut out = Vec::new();
      write_store_err(&mut out, &err);
      let sanitized = err.replace('\r', " ").replace('\n', " ");
      prop_assert_eq!(out, format!("-{}\r\n", sanitized).into_bytes());

      let mut out = Vec::new();
      write_store_err(&mut out, &suffix);
      let sanitized = suffix.replace('\r', " ").replace('\n', " ");
      prop_assert_eq!(out, format!("-ERR {}\r\n", sanitized).into_bytes());
   }

   /// Arrays and optional arrays.
   #[test]
   fn array_writers_match_reference(items in proptest::collection::vec(".*{0,40}", 0..=8)) {
      let mut got = Vec::new();
      write_array(&mut got, &items);
      let mut expected = format!("*{}\r\n", items.len()).into_bytes();
      for item in &items {
         expected.extend_from_slice(&ref_bulk(item.as_bytes()));
      }
      prop_assert_eq!(got, expected);

      let opt_items: Vec<Option<String>> = items
         .iter()
         .enumerate()
         .map(|(i, item)| if i % 2 == 0 { Some(item.clone()) } else { None })
         .collect();
      let mut got = Vec::new();
      write_opt_array(&mut got, &opt_items);
      let mut expected = format!("*{}\r\n", opt_items.len()).into_bytes();
      for item in &opt_items {
         match item {
            Some(s) => expected.extend_from_slice(&ref_bulk(s.as_bytes())),
            None => expected.extend_from_slice(b"$-1\r\n"),
         }
      }
      prop_assert_eq!(got, expected);

      let mut got = Vec::new();
      write_array_header(&mut got, items.len());
      prop_assert_eq!(got, format!("*{}\r\n", items.len()).into_bytes());

      let mut got = Vec::new();
      write_opt_bulk(&mut got, items.first().cloned());
      let mut got2 = Vec::new();
      write_opt_bulk_ref(&mut got2, items.first().map(|s| s.as_str()));
      prop_assert_eq!(got, got2);
   }

   /// RESP3 scalar writers produce the canonical prefixed forms.
   #[test]
   fn resp3_scalar_writers(
      n in proptest::num::u64::ANY,
      f in -1e300f64..1e300,
      bignum in "[0-9]{1,30}",
      encoding in "[A-Za-z]{1,6}",
      data in ".*{0,40}",
   ) {
      let mut out = Vec::new();
      write_null(&mut out);
      prop_assert_eq!(out, b"_\r\n".to_vec());

      let mut out = Vec::new();
      write_boolean_r3(&mut out, true);
      prop_assert_eq!(out, b"#t\r\n".to_vec());
      let mut out = Vec::new();
      write_boolean(&mut out, false);
      prop_assert_eq!(out, b":0\r\n".to_vec());

      let mut out = Vec::new();
      write_double(&mut out, f);
      // Upstream v0.6.0 formats doubles with ryu (shortest round-trip form).
      let mut buffer = ryu::Buffer::new();
      prop_assert_eq!(out, format!(",{}\r\n", buffer.format(f)).into_bytes());
      let mut out = Vec::new();
      write_double(&mut out, f64::INFINITY);
      prop_assert_eq!(out, b",inf\r\n".to_vec());
      let mut out = Vec::new();
      write_double(&mut out, f64::NEG_INFINITY);
      prop_assert_eq!(out, b",-inf\r\n".to_vec());

      let mut out = Vec::new();
      write_big_number(&mut out, &bignum);
      prop_assert_eq!(out, format!("({}\r\n", bignum).into_bytes());

      let total = encoding.len() + 1 + data.len();
      let mut out = Vec::new();
      write_verbatim_string(&mut out, &encoding, &data);
      prop_assert_eq!(
         out,
         format!("={}\r\n{}:{}\r\n", total, encoding, data).into_bytes()
      );

      for (writer, tag) in [
         (write_map_header as fn(&mut Vec<u8>, usize) -> (), b'%'),
         (write_set_header as fn(&mut Vec<u8>, usize) -> (), b'~'),
         (write_push_header as fn(&mut Vec<u8>, usize) -> (), b'>'),
         (write_attribute_header as fn(&mut Vec<u8>, usize) -> (), b'|'),
      ] {
         let mut out = Vec::new();
         writer(&mut out, n as usize);
         prop_assert_eq!(out, format!("{}{}\r\n", tag as char, n).into_bytes());
      }
   }

   /// HELLO RESP3 reply is a well-formed 7-entry map.
   #[test]
   fn hello_resp3_shape(_ignored in proptest::num::u8::ANY) {
      let mut out = Vec::new();
      write_hello_resp3(&mut out);
      let rendered = String::from_utf8(out).unwrap();
      prop_assert!(rendered.starts_with("%7\r\n"), "map header first: {:?}", rendered);
      for key in ["server", "version", "proto", "id", "mode", "role", "modules"] {
         prop_assert!(rendered.contains(&format!("${}\r\n{}\r\n", key.len(), key)), "missing key {key}");
      }
   }

   /// The fast f64 parser must agree with Rust's `str::parse::<f64>` on all
   /// inputs it accepts. This is the contract its fallback path implies.
   /// KNOWN FAILURES (reported, not fixed): integer strings >= 20 digits wrap
   /// via `wrapping_mul` and 15-digit fractions double-round.
   #[test]
   fn fast_parse_f64_matches_std_parse(
      int_digits in proptest::collection::vec(proptest::char::range('0', '9'), 1..=25),
      frac_digits in proptest::collection::vec(proptest::char::range('0', '9'), 0..=20),
      neg in prop::bool::ANY,
      with_dot in prop::bool::ANY,
   ) {
      let mut s = String::new();
      if neg {
         s.push('-');
      }
      s.extend(int_digits.iter().copied());
      if with_dot {
         s.push('.');
         s.extend(frac_digits.iter().copied());
      }
      let fast = fast_parse_f64(&s);
      let std = s.parse::<f64>().ok();
      match (fast, std) {
         (Some(f), Some(v)) => {
            if f.is_nan() && v.is_nan() {
               // NaN == NaN is false; both parsers agree on NaN.
            } else {
               prop_assert_eq!(f, v, "value for {:?}", s);
            }
         }
         (f, v) => prop_assert_eq!(f.is_some(), v.is_some(), "optionality for {:?}", s),
      }
   }

   /// Bytes-level parse agrees with the str-level wrapper.
   #[test]
   fn fast_parse_f64_bytes_agrees_with_str(bytes in proptest::collection::vec(proptest::num::u8::ANY, 0..=30)) {
      let from_bytes = fast_parse_f64_bytes(&bytes);
      let from_str = std::str::from_utf8(&bytes)
         .ok()
         .and_then(|s| fast_parse_f64(s));
      match (from_bytes, from_str) {
         (Some(a), Some(b)) => prop_assert!(a == b || (a.is_nan() && b.is_nan())),
         (a, b) => prop_assert_eq!(a.is_some(), b.is_some()),
      }
   }
}

/// The fast parser never panics on arbitrary bytes.
#[test]
fn fast_parse_f64_never_panics_on_arbitrary_bytes() {
   proptest::proptest!(|(bytes in proptest::collection::vec(proptest::num::u8::ANY, 0..=64))| {
      let _ = fast_parse_f64_bytes(&bytes);
   });
}

/// CHARACTERIZATION (current behavior, reported as a bug): integer strings
/// of 20+ digits wrap modulo 2^64 in the fast path instead of falling back
/// to `str::parse`. A score like 18446744073709551616 (2^64) becomes 0.0.
#[test]
fn characterization_huge_integer_wrap() {
   let got = fast_parse_f64("18446744073709551616").unwrap();
   assert_eq!(got, 0.0, "2^64 wraps to 0 in the fast path");
   let std = "18446744073709551616".parse::<f64>().unwrap();
   assert_eq!(std, 1.8446744073709552e19);
   assert_ne!(got, std);
}

/// CHARACTERIZATION (current behavior, minor): 15-digit fractions double-round
/// (int + frac/1e15) and can differ from `str::parse` by one ULP.
#[test]
fn characterization_fraction_double_rounding() {
   let fast = fast_parse_f64("1.999999999999999").unwrap();
   let std: f64 = "1.999999999999999".parse().unwrap();
   assert_ne!(fast, std);
   assert!((fast - std).abs() < 1e-15);
}
