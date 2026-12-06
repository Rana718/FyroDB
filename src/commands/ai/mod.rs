//! `AI.*` command family: agent and LLM infrastructure on the RESP port.

pub mod cache;
pub mod idempotency;
pub mod memory;
pub mod schema;
pub mod task;
pub mod throttle;

use crate::commands::args::tri;
use crate::utils::resp;
use smallvec::SmallVec;

/// `name value` option pairs after positional arguments; flags (options
/// without a value) are listed in `flags`.
pub(crate) struct Opts<'a> {
   pairs: SmallVec<[(&'static str, &'a str); 8]>,
   flags: SmallVec<[&'static str; 4]>,
}

impl<'a> Opts<'a> {
   pub fn parse(
      args: &[&'a str],
      valued: &[&'static str],
      flags: &[&'static str],
   ) -> Result<Self, String> {
      let mut pairs = SmallVec::new();
      let mut set = SmallVec::new();
      let mut i = 0;
      while i < args.len() {
         let arg = args[i];
         if let Some(&key) = valued.iter().find(|&&k| k.eq_ignore_ascii_case(arg)) {
            let v = args
               .get(i + 1)
               .ok_or_else(|| format!("ERR option {key} needs a value"))?;
            pairs.push((key, *v));
            i += 2;
         } else if let Some(&flag) = flags.iter().find(|&&f| f.eq_ignore_ascii_case(arg)) {
            set.push(flag);
            i += 1;
         } else {
            return Err(format!("ERR unknown option '{arg}'"));
         }
      }
      Ok(Self { pairs, flags: set })
   }

   pub fn get(&self, name: &str) -> Option<&'a str> {
      self
         .pairs
         .iter()
         .rev()
         .find(|&&(n, _)| n == name)
         .map(|(_, v)| *v)
   }

   pub fn flag(&self, name: &str) -> bool {
      self.flags.contains(&name)
   }

   pub fn uint(&self, name: &str) -> Result<Option<u64>, String> {
      self
         .get(name)
         .map(|v| {
            v.parse::<u64>()
               .map_err(|_| format!("ERR {name} must be a non-negative integer"))
         })
         .transpose()
   }

   pub fn int(&self, name: &str) -> Result<Option<i64>, String> {
      self
         .get(name)
         .map(|v| {
            v.parse::<i64>()
               .map_err(|_| format!("ERR {name} must be an integer"))
         })
         .transpose()
   }

   pub fn float(&self, name: &str) -> Result<Option<f64>, String> {
      self
         .get(name)
         .map(|v| match v.parse::<f64>() {
            Ok(f) if f.is_finite() => Ok(f),
            _ => Err(format!("ERR {name} must be a number")),
         })
         .transpose()
   }
}

/// Flat `name value` map reply with integer values.
pub(crate) fn write_int_map(out: &mut Vec<u8>, pairs: &[(&str, i64)]) {
   resp::write_array_header(out, pairs.len() * 2);
   for (k, v) in pairs {
      resp::write_bulk(out, k);
      resp::write_integer(out, *v);
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn options_parse_values_and_flags() {
      let args = ["rpm", "10", "DRYRUN", "TPM", "5"];
      let o = Opts::parse(&args, &["RPM", "TPM"], &["DRYRUN"]).unwrap();
      assert_eq!(o.uint("RPM").unwrap(), Some(10));
      assert_eq!(o.uint("TPM").unwrap(), Some(5));
      assert!(o.flag("DRYRUN"));
      assert!(Opts::parse(&["BOGUS"], &[], &[]).is_err());
      assert!(Opts::parse(&["RPM"], &["RPM"], &[]).is_err());
   }
}
