//! Native probabilistic data structures (Redis 8 core): Bloom and Cuckoo
//! filters, Count-Min Sketch and Top-K, stored as one key type.

pub mod bloom;
pub mod cms;
pub mod cuckoo;
mod hash;
mod ops;
pub use ops::{ERR_EXISTS, ERR_NOT_FOUND};
pub mod topk;

pub use bloom::ScalableBloom;
pub use cms::CountMinSketch;
pub use cuckoo::CuckooFilter;
pub use topk::TopK;

use crate::storage::codec::{ByteReader, ByteWriter};
use std::io;

const TAG_BLOOM: u8 = 1;
const TAG_CUCKOO: u8 = 2;
const TAG_CMS: u8 = 3;
const TAG_TOPK: u8 = 4;

#[derive(Clone)]
pub enum Sketch {
   Bloom(ScalableBloom),
   Cuckoo(CuckooFilter),
   Cms(CountMinSketch),
   TopK(TopK),
}

macro_rules! accessors {
   ($($variant:ident => $ty:ty, $get:ident, $get_mut:ident;)*) => {
      impl Sketch {
         $(
            pub fn $get(&self) -> Result<&$ty, &'static str> {
               match self {
                  Self::$variant(s) => Ok(s),
                  _ => Err("WRONGTYPE"),
               }
            }

            pub fn $get_mut(&mut self) -> Result<&mut $ty, &'static str> {
               match self {
                  Self::$variant(s) => Ok(s),
                  _ => Err("WRONGTYPE"),
               }
            }
         )*
      }
   };
}

accessors! {
   Bloom => ScalableBloom, bloom, bloom_mut;
   Cuckoo => CuckooFilter, cuckoo, cuckoo_mut;
   Cms => CountMinSketch, cms, cms_mut;
   TopK => TopK, topk, topk_mut;
}

impl Sketch {
   /// RedisBloom module type names, as `TYPE` reports them.
   pub fn type_name(&self) -> &'static str {
      match self {
         Self::Bloom(_) => "MBbloom--",
         Self::Cuckoo(_) => "MBbloomCF",
         Self::Cms(_) => "CMSk-TYPE",
         Self::TopK(_) => "TopK-TYPE",
      }
   }

   pub fn encoding(&self) -> &'static str {
      match self {
         Self::Bloom(_) => "bloom",
         Self::Cuckoo(_) => "cuckoo",
         Self::Cms(_) => "cms",
         Self::TopK(_) => "topk",
      }
   }

   pub fn memory_bytes(&self) -> usize {
      match self {
         Self::Bloom(s) => s.memory_bytes(),
         Self::Cuckoo(s) => s.memory_bytes(),
         Self::Cms(s) => s.memory_bytes(),
         Self::TopK(s) => s.memory_bytes(),
      }
   }

   pub fn shrink_to_fit(&mut self) {
      match self {
         Self::Bloom(s) => s.shrink_to_fit(),
         Self::Cuckoo(s) => s.shrink_to_fit(),
         Self::Cms(s) => s.shrink_to_fit(),
         Self::TopK(s) => s.shrink_to_fit(),
      }
   }

   pub fn encode(&self) -> Vec<u8> {
      let mut w = ByteWriter::with_capacity(self.memory_bytes() + 16);
      match self {
         Self::Bloom(s) => {
            w.u8(TAG_BLOOM);
            s.encode(&mut w);
         }
         Self::Cuckoo(s) => {
            w.u8(TAG_CUCKOO);
            s.encode(&mut w);
         }
         Self::Cms(s) => {
            w.u8(TAG_CMS);
            s.encode(&mut w);
         }
         Self::TopK(s) => {
            w.u8(TAG_TOPK);
            s.encode(&mut w);
         }
      }
      w.finish()
   }

   pub fn decode(bytes: &[u8]) -> io::Result<Self> {
      let mut r = ByteReader::new(bytes);
      let sketch = match r.u8()? {
         TAG_BLOOM => Self::Bloom(ScalableBloom::decode(&mut r)?),
         TAG_CUCKOO => Self::Cuckoo(CuckooFilter::decode(&mut r)?),
         TAG_CMS => Self::Cms(CountMinSketch::decode(&mut r)?),
         TAG_TOPK => Self::TopK(TopK::decode(&mut r)?),
         _ => {
            return Err(io::Error::new(
               io::ErrorKind::InvalidData,
               "unknown sketch tag",
            ));
         }
      };
      r.finish()?;
      Ok(sketch)
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn every_sketch_round_trips() {
      let mut bloom = ScalableBloom::new(0.01, 10, 2).unwrap();
      bloom.add(b"a").unwrap();
      let mut cuckoo = CuckooFilter::new(16, 2, 20, 1).unwrap();
      cuckoo.add(b"a").unwrap();
      let mut cms = CountMinSketch::new(10, 3).unwrap();
      cms.incr_by(b"a", 5);
      let mut topk = TopK::new(2, 8, 3, 0.9).unwrap();
      topk.incr_by("a", 3);
      for s in [
         Sketch::Bloom(bloom),
         Sketch::Cuckoo(cuckoo),
         Sketch::Cms(cms),
         Sketch::TopK(topk),
      ] {
         let bytes = s.encode();
         let back = Sketch::decode(&bytes).unwrap();
         assert_eq!(back.type_name(), s.type_name());
         assert!(Sketch::decode(&bytes[..bytes.len() - 1]).is_err());
      }
   }
}
