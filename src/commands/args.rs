//! Argument parsing shared by the extension commands. Every helper
//! returns a ready-to-send error string so handlers stay linear.

use crate::storage::value::now_ms;

macro_rules! tri {
   ($out:expr, $e:expr) => {
      match $e {
         Ok(v) => v,
         Err(e) => return $crate::utils::resp::write_store_err($out, &e),
      }
   };
}
pub(crate) use tri;

pub const ERR_SYNTAX: &str = "ERR syntax error";
pub const ERR_NOT_INT: &str = "ERR value is not an integer or out of range";
pub const ERR_NOT_FLOAT: &str = "ERR value is not a valid float";

#[inline]
pub fn eq(a: &str, b: &str) -> bool {
   a.eq_ignore_ascii_case(b)
}

pub fn int(s: &str) -> Result<i64, &'static str> {
   s.parse().map_err(|_| ERR_NOT_INT)
}

/// Arguments of `HSCAN`, `SSCAN` and `ZSCAN` after the key.
pub struct ScanArgs<'a> {
   pub cursor: u64,
   pub pattern: Option<&'a str>,
   pub count: usize,
}

impl<'a> ScanArgs<'a> {
   pub fn parse(cursor: &str, rest: &[&'a str]) -> Result<Self, &'static str> {
      Self::parse_options(uint(cursor)?, rest)
   }

   pub fn parse_options(cursor: u64, mut rest: &[&'a str]) -> Result<Self, &'static str> {
      let mut args = Self {
         cursor,
         pattern: None,
         count: 10,
      };
      while let [name, value, tail @ ..] = rest {
         if eq(name, "MATCH") {
            args.pattern = Some(value);
         } else if eq(name, "COUNT") {
            args.count = usize_arg(value)?;
         } else {
            return Err(ERR_SYNTAX);
         }
         rest = tail;
      }
      if rest.is_empty() {
         Ok(args)
      } else {
         Err(ERR_SYNTAX)
      }
   }

   pub fn matches(&self, name: &str) -> bool {
      self
         .pattern
         .is_none_or(|p| crate::utils::util::glob_match(p, name))
   }

   /// Runs `scan`, which writes elements and returns the next cursor with
   /// their number, and puts the reply header in front.
   pub fn reply(out: &mut Vec<u8>, scan: impl FnOnce(&mut Vec<u8>) -> (u64, usize)) {
      let at = out.len();
      let (next, elements) = scan(out);
      let body_end = out.len();
      let mut digits = [0u8; 20];
      let next = crate::utils::int_format::write_u64_to(&mut digits, next);
      crate::utils::resp::write_scan_cursor_header(out, next, elements);
      let header = out.len() - body_end;
      out[at..].rotate_right(header);
   }
}

/// Count of a `*RANDMEMBER`/`HRANDFIELD`; a negative one repeats members, so
/// it is bounded to keep the reply in memory.
pub fn random_count(s: &str) -> Result<i64, &'static str> {
   const MAX_REPEATS: i64 = 1 << 24;
   match int(s)? {
      n if n < -MAX_REPEATS => Err("ERR value is out of range"),
      n => Ok(n),
   }
}

pub fn uint(s: &str) -> Result<u64, &'static str> {
   s.parse().map_err(|_| ERR_NOT_INT)
}

pub fn usize_arg(s: &str) -> Result<usize, &'static str> {
   s.parse().map_err(|_| ERR_NOT_INT)
}

pub fn float(s: &str) -> Result<f64, &'static str> {
   match s.parse::<f64>() {
      Ok(f) if f.is_finite() => Ok(f),
      _ => Err(ERR_NOT_FLOAT),
   }
}

/// `FIELDS numfields f1 .. fn` → the field slice; the count must match.
pub fn fields_block<'a>(rest: &'a [&'a str]) -> Result<&'a [&'a str], &'static str> {
   let [kw, n, fields @ ..] = rest else {
      return Err("ERR mandatory argument FIELDS is missing or not at the right position");
   };
   if !eq(kw, "FIELDS") {
      return Err("ERR mandatory argument FIELDS is missing or not at the right position");
   }
   let n = usize_arg(n).map_err(|_| "ERR Parameter `numFields` should be greater than 0")?;
   if n == 0 {
      return Err("ERR Parameter `numFields` should be greater than 0");
   }
   if fields.len() != n {
      return Err("ERR The `numfields` parameter must match the number of arguments");
   }
   Ok(fields)
}

/// Relative or absolute expiry option → absolute unix ms.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeUnit {
   Seconds,
   Millis,
   UnixSeconds,
   UnixMillis,
}

impl TimeUnit {
   /// Recognizes `EX | PX | EXAT | PXAT`.
   pub fn from_option(s: &str) -> Option<Self> {
      if eq(s, "EX") {
         Some(Self::Seconds)
      } else if eq(s, "PX") {
         Some(Self::Millis)
      } else if eq(s, "EXAT") {
         Some(Self::UnixSeconds)
      } else if eq(s, "PXAT") {
         Some(Self::UnixMillis)
      } else {
         None
      }
   }

   /// Absolute deadline; negative or zero relative times land in the past.
   pub fn deadline(self, raw: &str) -> Result<u64, &'static str> {
      let n = int(raw)?;
      let now = now_ms() as i64;
      let at = match self {
         Self::Seconds => n.checked_mul(1000).and_then(|ms| now.checked_add(ms)),
         Self::Millis => now.checked_add(n),
         Self::UnixSeconds => n.checked_mul(1000),
         Self::UnixMillis => Some(n),
      }
      .ok_or("ERR invalid expire time")?;
      Ok(at.max(1) as u64)
   }

   /// Like `deadline`, but rejects non-positive values (`SET EX 0` rule).
   pub fn positive_deadline(self, raw: &str) -> Result<u64, &'static str> {
      if int(raw)? <= 0 {
         return Err("ERR invalid expire time");
      }
      self.deadline(raw)
   }
}

/// Seconds rounded the way `TTL` rounds them.
#[inline]
pub fn ms_to_secs_rounded(ms: u64) -> i64 {
   (ms.saturating_add(500) / 1000) as i64
}

/// Stand-ins for arguments that aren't UTF-8; told apart by address.
static MARKS: &str = "\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0";

thread_local! {
   static BLOBS: std::cell::RefCell<Vec<(*const u8, usize)>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Binary arguments of the command being dispatched on this thread.
pub struct Blobs(());

impl Blobs {
   pub fn begin() -> Self {
      BLOBS.with_borrow_mut(|b| b.clear());
      Self(())
   }

   /// A placeholder for `blob`, or `None` when the command has too many.
   /// `blob` must stay valid until `self` is dropped.
   pub fn add(&mut self, blob: &[u8]) -> Option<&'static str> {
      BLOBS.with_borrow_mut(|b| {
         let mark = MARKS.get(b.len()..b.len() + 1)?;
         b.push((blob.as_ptr(), blob.len()));
         Some(mark)
      })
   }
}

impl Drop for Blobs {
   fn drop(&mut self) {
      BLOBS.with_borrow_mut(|b| b.clear());
   }
}

/// The bytes of an argument that may be binary.
#[inline]
pub fn bytes(arg: &str) -> &[u8] {
   blob(arg).unwrap_or(arg.as_bytes())
}

#[inline]
pub(super) fn blob(arg: &str) -> Option<&[u8]> {
   let offset = (arg.as_ptr() as usize).wrapping_sub(MARKS.as_ptr() as usize);
   if arg.len() != 1 || offset >= MARKS.len() {
      return None;
   }
   let (ptr, len) = BLOBS.with_borrow(|b| b.get(offset).copied())?;
   // SAFETY: `Blobs` outlives the dispatch that `arg` belongs to.
   Some(unsafe { std::slice::from_raw_parts(ptr, len) })
}

/// Parses `VALUES n f1..fn`, `FP32 <blob>`, comma/space list, or JSON `[f1, ...]`.
/// Returns `(vector, args_consumed)`.
pub fn vector(args: &[&str]) -> Result<(Vec<f32>, usize), &'static str> {
   let Some(&first) = args.first() else {
      return Err("ERR missing vector");
   };
   if eq(first, "VALUES") {
      let n = args.get(1).ok_or("ERR VALUES requires a count")?;
      let n = usize_arg(n)?;
      if n == 0 {
         return Err("ERR VALUES count must be positive");
      }
      let vals = args
         .get(2..2 + n)
         .ok_or("ERR VALUES count exceeds arguments")?;
      let v = vals
         .iter()
         .map(|s| s.parse::<f32>().map_err(|_| "ERR invalid vector component"))
         .collect::<Result<Vec<f32>, _>>()?;
      return Ok((v, 2 + n));
   }
   if eq(first, "FP32") {
      let blob = args.get(1).ok_or("ERR FP32 requires a blob")?;
      return Ok((fp32_blob(bytes(blob))?, 2));
   }
   Ok((float_list(first)?, 1))
}

/// Little-endian float32 blob (what `struct.pack('<Nf')` produces).
pub fn fp32_blob(b: &[u8]) -> Result<Vec<f32>, &'static str> {
   if b.is_empty() || !b.len().is_multiple_of(4) {
      return Err("ERR FP32 blob length must be a positive multiple of 4");
   }
   Ok(b
      .as_chunks::<4>()
      .0
      .iter()
      .map(|&c| f32::from_le_bytes(c))
      .collect())
}

/// `"0.1,0.2 0.3"` or `"[0.1, 0.2, 0.3]"`.
pub fn float_list(s: &str) -> Result<Vec<f32>, &'static str> {
   let trimmed = s.trim().trim_start_matches('[').trim_end_matches(']');
   let v = trimmed
      .split(|c: char| c == ',' || c.is_whitespace())
      .filter(|t| !t.is_empty())
      .map(|t| t.parse::<f32>().map_err(|_| "ERR invalid vector component"))
      .collect::<Result<Vec<f32>, _>>()?;
   if v.is_empty() {
      return Err("ERR empty vector");
   }
   Ok(v)
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn parses_fields_blocks_and_vectors() {
      assert_eq!(
         fields_block(&["FIELDS", "2", "a", "b"]).unwrap(),
         &["a", "b"]
      );
      assert!(fields_block(&["FIELDS", "3", "a"]).is_err());
      assert!(fields_block(&["NOPE", "1", "a"]).is_err());
      assert_eq!(
         vector(&["VALUES", "2", "1", "2", "x"]).unwrap(),
         (vec![1.0, 2.0], 4)
      );
      assert_eq!(vector(&["[1, 2.5]"]).unwrap(), (vec![1.0, 2.5], 1));
      assert_eq!(vector(&["1,2,3"]).unwrap().0.len(), 3);
      let blob: Vec<u8> = [1.0f32, -1.0]
         .iter()
         .flat_map(|f| f.to_le_bytes())
         .collect();
      assert_eq!(fp32_blob(&blob).unwrap(), vec![1.0, -1.0]);
      assert!(TimeUnit::Seconds.positive_deadline("0").is_err());
   }
}
