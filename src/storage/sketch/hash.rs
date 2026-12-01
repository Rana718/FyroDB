//! Deterministic non-randomized 64-bit hashes for persisted sketch filters across restarts.

const PRIME_1: u64 = 0x9E37_79B1_85EB_CA87;
const PRIME_2: u64 = 0xC2B2_AE3D_27D4_EB4F;
const PRIME_3: u64 = 0x1656_67B1_9E37_79F9;

#[inline(always)]
fn fmix64(mut k: u64) -> u64 {
   k ^= k >> 33;
   k = k.wrapping_mul(0xff51_afd7_ed55_8ccd);
   k ^= k >> 33;
   k = k.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
   k ^ (k >> 33)
}

/// Seeded 64-bit hash: 8-byte lanes mixed with multiply-rotate, tail
/// bytes folded in, finished with the murmur3 avalanche.
pub fn hash64(data: &[u8], seed: u64) -> u64 {
   let mut h = seed ^ PRIME_3 ^ (data.len() as u64).wrapping_mul(PRIME_1);
   let (chunks, rem) = data.as_chunks::<8>();
   for &c in chunks {
      let lane = u64::from_le_bytes(c);
      h ^= lane
         .wrapping_mul(PRIME_2)
         .rotate_left(31)
         .wrapping_mul(PRIME_1);
      h = h
         .rotate_left(27)
         .wrapping_mul(PRIME_1)
         .wrapping_add(PRIME_3);
   }
   let mut tail = 0u64;
   for (i, &b) in rem.iter().enumerate() {
      tail |= (b as u64) << (i * 8);
   }
   h ^= tail
      .wrapping_mul(PRIME_1)
      .rotate_left(23)
      .wrapping_mul(PRIME_2);
   fmix64(h)
}

/// The two base hashes for Kirsch–Mitzenmacher double hashing; the second
/// is odd so the probe sequence visits distinct slots.
#[inline]
pub fn double_hash(data: &[u8]) -> (u64, u64) {
   let a = hash64(data, 0);
   let b = hash64(data, 0x5bd1_e995) | 1;
   (a, b)
}

/// Deterministic xorshift generator for sketch decisions that must be
/// random-looking but reproducible (cuckoo victims, HeavyKeeper decay).
#[derive(Clone)]
pub struct Rng(u64);

impl Rng {
   pub fn new(seed: u64) -> Self {
      Self(seed | 1)
   }

   #[inline]
   pub fn next_u64(&mut self) -> u64 {
      let mut x = self.0;
      x ^= x << 13;
      x ^= x >> 7;
      x ^= x << 17;
      self.0 = x;
      x
   }

   /// Uniform in [0, 1).
   #[inline]
   pub fn next_f64(&mut self) -> f64 {
      (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
   }

   pub fn state(&self) -> u64 {
      self.0
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn stable_and_seed_sensitive() {
      assert_eq!(hash64(b"hello", 1), hash64(b"hello", 1));
      assert_ne!(hash64(b"hello", 1), hash64(b"hello", 2));
      assert_ne!(hash64(b"hello", 1), hash64(b"hellp", 1));
      assert_ne!(hash64(b"", 0), hash64(b"\0", 0));
      let (_, b) = double_hash(b"x");
      assert_eq!(b & 1, 1);
   }
}
