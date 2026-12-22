pub mod bitmap;
pub mod blocking;
pub mod capacity;
pub mod codec;
pub mod counter;
pub mod geo;
pub mod hash;
pub mod hash_ttl;
pub use fyro_vector::hnsw;
pub mod hll;
pub mod json;
pub mod keys;
pub mod list;
pub mod list_batch;
pub mod maintenance;

pub mod persistence;
pub use persistence::rdb;
pub mod scan;

pub use fyro_vector::kernels as simd;
pub mod server;
pub mod set;
pub mod set_card;
pub mod sketch;
pub mod store;
pub mod stream;
pub mod string;
pub mod value;
pub mod vset;
pub mod zset;

/// A key, or a member, field or element of a collection, as the `str` the
/// storage is typed by. Clients may use any bytes, so it may be compared, hashed,
/// copied, parsed as a number and sent, but its characters must not be decoded,
/// nor may it be sliced as a `str`.
#[inline(always)]
pub(crate) fn key_str(key: &[u8]) -> &str {
   // SAFETY: a `str` that is not UTF-8 is only a hazard to code that decodes it.
   unsafe { std::str::from_utf8_unchecked(key) }
}

#[cfg(test)]
mod mget_test;
