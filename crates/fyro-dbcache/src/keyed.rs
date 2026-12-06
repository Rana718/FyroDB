//! Per-process SipHash-1-3 keyed from OS RNG so clients cannot craft offline
//! query/session-context hash collisions (bus invalidates by table name).

use std::hash::{BuildHasher, DefaultHasher, Hasher, RandomState};
use std::sync::OnceLock;

/// Domain separators: each use hashes under its own prefix, so values from
/// different uses never coincide by construction.
#[derive(Clone, Copy)]
#[repr(u8)]
pub(crate) enum Domain {
   Fingerprint = 1,
   Params = 2,
   TableSeed = 3,
}

fn key() -> &'static RandomState {
   static KEY: OnceLock<RandomState> = OnceLock::new();
   // `RandomState::new` draws SipHash-1-3 keys from the OS RNG.
   KEY.get_or_init(RandomState::new)
}

/// A SipHash-1-3 hasher under the process key, for one domain.
#[inline]
pub(crate) fn hasher(domain: Domain) -> DefaultHasher {
   let mut hasher = key().build_hasher();
   hasher.write_u8(domain as u8);
   hasher
}

/// Keyed hash of `bytes`, whose first byte must be a `Domain`. One write of
/// a contiguous buffer is the cheapest way through the std SipHash.
#[inline]
pub(crate) fn hash_prefixed(bytes: &[u8]) -> u64 {
   debug_assert!(bytes.first().is_some_and(|&b| (1..=3).contains(&b)));
   let mut hasher = key().build_hasher();
   hasher.write(bytes);
   hasher.finish()
}

/// Per-process random seed preventing offline hash-flooding collisions on
/// client-chosen table/key strings.
pub(crate) fn table_seed() -> u64 {
   static SEED: OnceLock<u64> = OnceLock::new();
   *SEED.get_or_init(|| hasher(Domain::TableSeed).finish())
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn domains_separate_equal_inputs_and_values_are_stable_in_process() {
      let of = |domain| {
         let mut h = hasher(domain);
         h.write(b"select 1");
         h.finish()
      };
      assert_eq!(of(Domain::Fingerprint), of(Domain::Fingerprint));
      assert_ne!(of(Domain::Fingerprint), of(Domain::Params));
      assert_eq!(table_seed(), table_seed());
   }
}
