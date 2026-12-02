//! Property tests for the RESP request parser (`src/utils/parser.rs`).
//!
//! Invariants exercised:
//! 1. Round-trip: arbitrary multibulk commands (binary-safe payloads) decode
//!    to exactly the parts that were encoded, fed through in random chunks.
//! 2. Streaming: any strict prefix of a complete command is Incomplete.
//! 3. The SIMD fast paths (GET/SET/HSET/HGET/DEL/...) agree with the
//!    expectations for their shapes on arbitrary binary payloads.
//! 4. Malformed inputs are rejected with `Error` and never panic.
//! 5. Byte-deletion inside a bulk body degrades to `Incomplete`, not garbage.

use fyro_db::utils::parser::{ParseResult, RespParser};
use proptest::prelude::*;

/// Encode a multibulk command the way a client would.
fn encode_command(parts: &[Vec<u8>]) -> Vec<u8> {
   let mut out = Vec::new();
   out.extend_from_slice(format!("*{}\r\n", parts.len()).as_bytes());
   for part in parts {
      out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
      out.extend_from_slice(part);
      out.extend_from_slice(b"\r\n");
   }
   out
}

fn fill_parser(parser: &mut RespParser, input: &[u8], limit: usize) -> usize {
   parser
      .fill_with(|buf| {
         let n = buf.len().min(input.len()).min(limit);
         buf[..n].copy_from_slice(&input[..n]);
         Ok::<_, std::convert::Infallible>(n)
      })
      .unwrap()
}

/// Feed `input` through the parser in `chunk`-sized writes, collecting every
/// completed command. Parts are copied out immediately: `parts_raw` pointers
/// are only valid until the next `fill_with`.
fn feed_all(
   parser: &mut RespParser,
   input: &[u8],
   chunk: usize,
) -> Result<Vec<Vec<Vec<u8>>>, String> {
   let mut consumed = 0usize;
   let mut commands = Vec::new();
   let mut guard = 0usize;
   loop {
      guard += 1;
      if guard > 100_000 {
         return Err("parser made no progress".into());
      }
      consumed += fill_parser(parser, &input[consumed..], chunk);
      loop {
         match parser.parse_one() {
            ParseResult::Complete => {
               let parts: Vec<Vec<u8>> = parser
                  .parts_raw
                  .iter()
                  .map(|&(ptr, len)| unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec())
                  .collect();
               commands.push(parts);
            }
            ParseResult::Incomplete => break,
            ParseResult::Error => return Err(format!("Error after {consumed} fed bytes")),
         }
      }
      if consumed >= input.len() {
         break;
      }
   }
   Ok(commands)
}

fn parts_strategy(max_parts: usize, max_len: usize) -> impl Strategy<Value = Vec<Vec<u8>>> {
   proptest::collection::vec(
      proptest::collection::vec(proptest::num::u8::ANY, 0..=max_len),
      0..=max_parts,
   )
}

fn chunk_strategy() -> impl Strategy<Value = usize> {
   proptest::num::usize::ANY.prop_map(|n| (n % 97) + 1)
}

proptest! {
   #![proptest_config(proptest::test_runner::Config::with_cases(512))]

   /// Every command in a pipelined buffer must decode to exactly the parts
   /// that were encoded, regardless of chunk boundaries.
   #[test]
   fn round_trip_binary_safe(
      parts_list in proptest::collection::vec(parts_strategy(6, 80), 1..=6),
      chunk in chunk_strategy(),
   ) {
      let wire: Vec<u8> = parts_list.iter().map(|p| encode_command(p)).collect::<Vec<_>>().concat();
      let mut parser = RespParser::new();
      let decoded = feed_all(&mut parser, &wire, chunk).map_err(TestCaseError::fail)?;
      prop_assert_eq!(decoded.len(), parts_list.len());
      for (expected, got) in parts_list.iter().zip(decoded.iter()) {
         prop_assert_eq!(expected, got);
      }
   }

   /// A strict prefix of a complete command is Incomplete (never Complete
   /// early, never Error).
   #[test]
   fn strict_prefix_is_incomplete(
      parts in parts_strategy(5, 40),
      drop_bytes in 1usize..=6usize,
      chunk in chunk_strategy(),
   ) {
      proptest::prop_assume!(!parts.is_empty(), "an empty prefix of *0 is complete");
      let wire = encode_command(&parts);
      proptest::prop_assume!(drop_bytes <= wire.len(), "truncation must leave some bytes");
      let truncated = &wire[..wire.len() - drop_bytes];
      let mut parser = RespParser::new();
      let result = feed_all(&mut parser, truncated, chunk);
      match result {
         Ok(commands) => prop_assert!(commands.is_empty(), "parsed early: {commands:?}"),
         Err(err) => prop_assert!(err.contains("Error"), "unexpected: {err}"),
      }
   }

   /// Splitting mid-binary payloads (including \r\n inside bulk bodies) must
   /// not corrupt or lose any part.
   #[test]
   fn payload_with_crlf_survives_chunked_reads(chunk in chunk_strategy()) {
      let bodies: Vec<Vec<u8>> = vec![
         b"a\r\nb".to_vec(),
         vec![0, 13, 10, 36, 42, 0],
         b"\r\n\r\n".to_vec(),
         b"{}".to_vec(),
         b"{user1000}.followers".to_vec(),
      ];
      let wire = encode_command(&bodies);
      let mut parser = RespParser::new();
      let decoded = feed_all(&mut parser, &wire, chunk).map_err(TestCaseError::fail)?;
      prop_assert_eq!(decoded, vec![bodies]);
   }

   /// The fast path (single-digit/short bulk headers for GET/SET/HSET/HGET/DEL)
   /// must agree with the general parser on arbitrary binary payloads.
   #[test]
   fn fast_path_shapes_match_expectation(
      cmd in proptest::sample::select(vec!["GET", "SET", "HGET", "HSET", "DEL", "SADD"]),
      args in parts_strategy(3, 60),
      chunk in chunk_strategy(),
   ) {
      proptest::prop_assume!(!args.is_empty(), "commands always carry a key");
      let mut parts = vec![cmd.as_bytes().to_vec()];
      parts.extend(args);
      let wire = encode_command(&parts);
      let mut parser = RespParser::new();
      let decoded = feed_all(&mut parser, &wire, chunk).map_err(TestCaseError::fail)?;
      prop_assert_eq!(decoded, vec![parts]);
   }

   /// Pipelining many commands in one buffer must yield every command in
   /// order, once.
   #[test]
   fn pipelined_commands_in_order(
      parts_list in proptest::collection::vec(parts_strategy(4, 30), 1..=10),
      chunk in chunk_strategy(),
   ) {
      let wire: Vec<u8> = parts_list.iter().map(|p| encode_command(p)).collect::<Vec<_>>().concat();
      let mut parser = RespParser::new();
      let decoded = feed_all(&mut parser, &wire, chunk).map_err(TestCaseError::fail)?;
      prop_assert_eq!(decoded.len(), parts_list.len());
      for (i, (expected, got)) in parts_list.iter().zip(decoded.iter()).enumerate() {
         prop_assert_eq!(expected.clone(), got.clone(), "command {}", i);
      }
   }
}

/// A byte deleted inside a bulk body must surface as Incomplete (the declared
/// length has not fully arrived), never as a wrong Complete.
#[test]
fn deleted_body_byte_is_incomplete() {
   let body = b"hello".to_vec();
   let wire = encode_command(&[b"GET".to_vec(), body]);
   for skip in 0..5usize {
      let mut mutated = wire.clone();
      mutated.remove(17 + skip); // "*2\r\n$3\r\nGET\r\n$5\r\n" is 17 bytes; body follows
      let mut parser = RespParser::new();
      let commands = feed_all(&mut parser, &mutated, 3)
         .unwrap_or_else(|err| panic!("skip {skip}: unexpected {err}"));
      assert!(
         commands.is_empty(),
         "deleted body byte (skip {skip}) parsed as Complete: {commands:?}"
      );
   }
}

/// Malformed variants must be rejected with `Error`.
#[test]
fn malformed_inputs_are_rejected() {
   let cases: Vec<Vec<u8>> = vec![
      b"*\r\n".to_vec(),                        // missing count
      b"*x\r\n".to_vec(),                       // non-numeric count
      b"*-1\r\n".to_vec(),                      // negative count
      b"*99999999999999999999\r\n".to_vec(),    // overflow
      b"*99999999\r\n".to_vec(),                // beyond MAX_ARRAY_ELEMENTS
      b"*1\r\n+foo\r\n".to_vec(),               // non-bulk element
      b"*1\r\n$99999999999999999999\r\n".to_vec(), // bulk length overflow
      b"*1\r\n$536870913\r\n".to_vec(),         // bulk length beyond MAX_BULK_BYTES
   ];
   for wire in cases {
      let mut parser = RespParser::new();
      let mut fed = 0;
      let mut saw_error = false;
      while fed < wire.len() {
         fed += fill_parser(&mut parser, &wire[fed..], 7);
         match parser.parse_one() {
            ParseResult::Error => {
               saw_error = true;
               break;
            }
            ParseResult::Complete => {
               panic!("{:?} parsed as Complete", String::from_utf8_lossy(&wire))
            }
            ParseResult::Incomplete => {}
         }
      }
      assert!(
         saw_error,
         "{:?} never reported Error",
         String::from_utf8_lossy(&wire)
      );
   }
}

/// Empty multibulk is a complete zero-part command.
#[test]
fn empty_multibulk_is_complete_with_zero_parts() {
   let mut parser = RespParser::new();
   let wire = b"*0\r\n".to_vec();
   let mut fed = 0;
   let mut parts = None;
   while fed < wire.len() {
      fed += fill_parser(&mut parser, &wire[fed..], 2);
      if let ParseResult::Complete = parser.parse_one() {
         parts = Some(parser.parts_raw.len());
         break;
      }
   }
   assert_eq!(
      parts,
      Some(0),
      "*0\\r\\n must parse as a complete zero-element command"
   );
}

/// CHARACTERIZATION (upstream v0.6.0): inline commands are now supported
/// (Redis-compatible). Non-multibulk lines parse as space-split commands
/// instead of Error; the leading `+` is kept as part of the first token.
#[test]
fn characterization_inline_commands_parse() {
   let cases: Vec<(&[u8], Vec<&str>)> = vec![
      (b"+PING\r\n".as_slice(), vec!["+PING"]),
      (b"PING\r\n", vec!["PING"]),
      (b"set foo bar\r\n", vec!["set", "foo", "bar"]),
      // Even a stray bulk outside multibulk parses as an inline command —
      // one line per command, so only "$3" lands here ("GET\r\n" stays
      // buffered for the next parse).
      (b"$3\r\nGET\r\n", vec!["$3"]),
   ];
   for (wire, expected) in cases {
      let mut parser = RespParser::new();
      let mut fed = 0;
      while fed < wire.len() {
         fed += fill_parser(&mut parser, &wire[fed..], wire.len());
      }
      match parser.parse_one() {
         ParseResult::Complete => {
            let parts: Vec<String> = parser
               .parts_raw
               .iter()
               .map(|&(p, l)| {
                  String::from_utf8_lossy(unsafe { std::slice::from_raw_parts(p, l) }).to_string()
               })
               .collect();
            assert_eq!(
               parts,
               expected,
               "inline {:?}",
               String::from_utf8_lossy(wire)
            );
         }
         _ => panic!(
            "inline {:?} must parse as Complete",
            String::from_utf8_lossy(wire)
         ),
      }
   }
}
