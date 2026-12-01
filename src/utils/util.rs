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
