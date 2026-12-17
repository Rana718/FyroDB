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

/// Parses a memory size as Redis's `maxmemory` does: a non-negative integer with an
/// optional case-insensitive unit, where `k`/`m`/`g` are powers of 1000 and
/// `kb`/`mb`/`gb` powers of 1024 (`b` or no unit means bytes). `None` on anything else.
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
