/// `name` in upper case as one little-endian word; `None` if it has more than 16 bytes.
#[inline]
pub fn upper_word(name: &[u8]) -> Option<u128> {
   let n = name.len();
   // Two overlapping loads: a copy to the stack would be read back before it is complete.
   let word = if let (Some(head), Some(tail)) = (name.first_chunk(), name.last_chunk()) {
      if n > 16 {
         return None;
      }
      u128::from(u64::from_le_bytes(*head)) | u128::from(u64::from_le_bytes(*tail)) << (8 * (n - 8))
   } else if let (Some(head), Some(tail)) = (name.first_chunk(), name.last_chunk()) {
      u128::from(
         u64::from(u32::from_le_bytes(*head))
            | u64::from(u32::from_le_bytes(*tail)) << (8 * (n - 4)),
      )
   } else {
      name
         .iter()
         .rfold(0, |word, &byte| word << 8 | u128::from(byte))
   };
   const ONES: u128 = u128::from_ne_bytes([1; 16]);
   // The top bit of each byte from `a` on, and of each past `z`.
   let low = word & (ONES * 0x7f);
   let from_a = low + ONES * (0x80 - b'a' as u128);
   let past_z = low + ONES * (0x7f - b'z' as u128);
   let lower = (from_a ^ past_z) & !word & (ONES * 0x80);
   Some(word ^ lower >> 2)
}

/// Whether `bytes` is UTF-8, quick for the short ASCII arguments most commands have.
#[inline(always)]
pub fn is_utf8(bytes: &[u8]) -> bool {
   const HIGH: u64 = 0x8080_8080_8080_8080;
   let ascii = if let (Some(head), Some(tail)) = (bytes.first_chunk(), bytes.last_chunk()) {
      bytes.len() <= 16 && (u64::from_ne_bytes(*head) | u64::from_ne_bytes(*tail)) & HIGH == 0
   } else if let (Some(head), Some(tail)) = (bytes.first_chunk(), bytes.last_chunk()) {
      (u32::from_ne_bytes(*head) | u32::from_ne_bytes(*tail)) & HIGH as u32 == 0
   } else {
      bytes.iter().fold(0, |all, byte| all | byte) < 0x80
   };
   ascii || std::str::from_utf8(bytes).is_ok()
}

pub fn glob_match(pattern: &str, input: &str) -> bool {
   glob_match_bytes(pattern.as_bytes(), input.as_bytes())
}

/// Matches one non-`*` glob atom at `p[pi]` against `ch`, returning the next pattern index.
#[inline]
fn match_atom(p: &[u8], pi: usize, ch: u8) -> Option<usize> {
   match p[pi] {
      b'?' => Some(pi + 1),
      b'\\' => {
         let (next_pi, pat_ch) = if pi + 1 < p.len() {
            (pi + 2, p[pi + 1])
         } else {
            (pi + 1, b'\\')
         };
         (pat_ch == ch).then_some(next_pi)
      }
      b'[' => {
         let mut i = pi + 1;
         let mut not = false;
         if i < p.len() && p[i] == b'^' {
            not = true;
            i += 1;
         }
         let mut matched = false;
         while i < p.len() {
            if p[i] == b'\\' && i + 1 < p.len() {
               i += 1;
               if p[i] == ch {
                  matched = true;
               }
               i += 1;
            } else if p[i] == b']' {
               i += 1;
               break;
            } else if i + 2 < p.len() && p[i + 1] == b'-' {
               let (mut start, mut end) = (p[i], p[i + 2]);
               if start > end {
                  std::mem::swap(&mut start, &mut end);
               }
               if ch >= start && ch <= end {
                  matched = true;
               }
               i += 3;
            } else {
               if p[i] == ch {
                  matched = true;
               }
               i += 1;
            }
         }
         if not {
            matched = !matched;
         }
         matched.then_some(i)
      }
      b => (b == ch).then_some(pi + 1),
   }
}

pub fn glob_match_bytes(p: &[u8], s: &[u8]) -> bool {
   let (mut pi, mut si) = (0, 0);
   let (mut star, mut retry_si) = (None, 0);
   while si < s.len() {
      if pi < p.len() && p[pi] == b'*' {
         while pi + 1 < p.len() && p[pi + 1] == b'*' {
            pi += 1;
         }
         star = Some(pi);
         pi += 1;
         retry_si = si;
      } else if pi < p.len()
         && let Some(next_pi) = match_atom(p, pi, s[si])
      {
         pi = next_pi;
         si += 1;
      } else if let Some(star_pi) = star {
         retry_si += 1;
         si = retry_si;
         pi = star_pi + 1;
      } else {
         return false;
      }
   }
   while pi < p.len() && p[pi] == b'*' {
      pi += 1;
   }
   pi == p.len()
}

/// A size as Redis writes it: `k`, `m` and `g` are powers of 1000, `kb`, `mb` and
/// `gb` of 1024, and `b` or no unit means bytes.
pub fn parse_memory_size(input: &str) -> Option<usize> {
   let s = input.trim();
   let digits = s.bytes().take_while(u8::is_ascii_digit).count();
   if digits == 0 {
      return None;
   }
   let (num, unit) = s.split_at(digits);
   let mult: usize = match unit.to_ascii_lowercase().as_str() {
      "" | "b" => 1,
      "k" => 1000,
      "kb" => 1024,
      "m" => 1000 * 1000,
      "mb" => 1024 * 1024,
      "g" => 1000 * 1000 * 1000,
      "gb" => 1024 * 1024 * 1024,
      _ => return None,
   };
   num.parse::<usize>().ok()?.checked_mul(mult)
}

#[cfg(test)]
mod memory_size_tests {
   use super::parse_memory_size;

   #[test]
   fn parses_redis_units() {
      assert_eq!(parse_memory_size("0"), Some(0));
      assert_eq!(parse_memory_size("100"), Some(100));
      assert_eq!(parse_memory_size("100b"), Some(100));
      assert_eq!(parse_memory_size("1k"), Some(1000));
      assert_eq!(parse_memory_size("1KB"), Some(1024));
      assert_eq!(parse_memory_size("100mb"), Some(100 * 1024 * 1024));
      assert_eq!(parse_memory_size("2M"), Some(2_000_000));
      assert_eq!(parse_memory_size("1gb"), Some(1 << 30));
      assert_eq!(parse_memory_size(" 5mb "), Some(5 * 1024 * 1024));
   }

   #[test]
   fn rejects_garbage_and_overflow() {
      for bad in [
         "",
         "mb",
         "-1",
         "1.5mb",
         "1tb",
         "1 mb",
         "0x10",
         "1mbb",
         "99999999999999999999",
      ] {
         assert_eq!(parse_memory_size(bad), None, "{bad:?}");
      }
      assert_eq!(parse_memory_size("18446744073709551615gb"), None);
   }
}

#[cfg(test)]
mod short_text_tests {
   use super::{is_utf8, upper_word};

   #[test]
   fn upper_word_matches_the_plain_conversion() {
      for n in 0..=17usize {
         for byte in 0..=255u8 {
            let mut name: Vec<u8> = (0..n).map(|i| b"get.Set_9"[i % 9]).collect();
            if let Some(last) = name.last_mut() {
               *last = byte;
            }
            let mut want = [0; 16];
            for (to, from) in want.iter_mut().zip(&name) {
               *to = from.to_ascii_uppercase();
            }
            let want = (n <= 16).then_some(u128::from_le_bytes(want));
            assert_eq!(upper_word(&name), want, "{name:?}");
         }
      }
   }

   #[test]
   fn is_utf8_matches_the_standard_library() {
      for text in [
         "",
         "a",
         "é",
         "日",
         "aé",
         "日本",
         "abcdefgé",
         "日本語日本",
         "日本語日本語a",
      ] {
         for cut in 0..=text.len() {
            let bytes = &text.as_bytes()[..cut];
            assert_eq!(
               is_utf8(bytes),
               std::str::from_utf8(bytes).is_ok(),
               "{bytes:?}"
            );
         }
      }
   }
}
