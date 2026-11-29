//! Shared helpers for the bbtree-vs-customhash benchmark suite.
//! Deterministic PRNG (xorshift64*) so every map sees the identical
//! key stream — fairness requirement, no external rand dependency.

pub mod hot_map;
pub mod slabmap;

pub const N_SINGLE: u64 = 100_000;
pub const MT_OPS: u64 = 200_000;
pub const MEM_ENTRIES: u64 = 1_000_000;

pub struct Rng(pub u64);

impl Rng {
   pub fn new(seed: u64) -> Self {
      Self(seed | 1)
   }
   pub fn next(&mut self) -> u64 {
      self.0 ^= self.0 >> 12;
      self.0 ^= self.0 << 25;
      self.0 ^= self.0 >> 27;
      self.0.wrapping_mul(0x2545F4914F6CDD1D)
   }
}

/// Fisher-Yates shuffle of 1..=n with a fixed seed.
pub fn shuffled(n: u64) -> Vec<u64> {
   let mut keys: Vec<u64> = (1..=n).collect();
   let mut rng = Rng::new(0xDEAD_BEEF);
   for i in (1..keys.len()).rev() {
      let j = (rng.next() as usize) % (i + 1);
      keys.swap(i, j);
   }
   keys
}

/// customhash is string-keyed by design (FyroDB keys are strings);
/// numeric strings stay within CompactKey's 15-byte inline bound.
pub fn key_string(k: u64) -> String {
   format!("k{k}")
}

/// Precomputed key strings for lookup benchmarks (isolates pure lookup
/// cost from key construction).
pub fn key_strings(n: u64) -> Vec<String> {
   (1..=n).map(key_string).collect()
}
