//! Snapshot / replication encoding of a vector set. The graph itself is
//! not persisted: it is rebuilt from the exact vectors on load.

use super::engine::{VsetCore, VsetParams};
use crate::storage::codec::{ByteReader, ByteWriter};
use fyro_vector::DistanceMetric;
use fyro_vector::hnsw::Quant;
use std::io;

const FORMAT: u8 = 1;

fn metric_code(m: DistanceMetric) -> u8 {
   match m {
      DistanceMetric::L2 => 0,
      DistanceMetric::Cosine => 1,
      DistanceMetric::Ip => 2,
   }
}

fn metric_from(code: u8) -> io::Result<DistanceMetric> {
   Ok(match code {
      0 => DistanceMetric::L2,
      1 => DistanceMetric::Cosine,
      2 => DistanceMetric::Ip,
      _ => {
         return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad vset metric",
         ));
      }
   })
}

fn quant_code(q: Quant) -> u8 {
   match q {
      Quant::None => 0,
      Quant::Int8 => 1,
      Quant::RaBitQ => 2,
   }
}

fn quant_from(code: u8) -> io::Result<Quant> {
   Ok(match code {
      0 => Quant::None,
      1 => Quant::Int8,
      2 => Quant::RaBitQ,
      _ => {
         return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "bad vset quantization",
         ));
      }
   })
}

pub(super) fn encode(core: &VsetCore) -> Vec<u8> {
   let p = core.params();
   let mut w = ByteWriter::with_capacity(32 + core.len() * (core.dims() * 4 + 32));
   w.u8(FORMAT)
      .u32(core.dims() as u32)
      .u8(metric_code(p.metric))
      .u8(quant_code(p.quant))
      .u32(p.m as u32)
      .u32(p.ef_construction as u32)
      .u32(core.len() as u32);
   for (name, attrs, vector) in core.elements() {
      w.bytes(name.as_bytes());
      match attrs {
         Some(a) => w.bytes(a.to_string().as_bytes()),
         None => w.u32(u32::MAX),
      };
      for f in vector {
         w.f32(f);
      }
   }
   w.finish()
}

pub(super) fn decode(bytes: &[u8]) -> io::Result<VsetCore> {
   let mut r = ByteReader::new(bytes);
   if r.u8()? != FORMAT {
      return Err(io::Error::new(
         io::ErrorKind::InvalidData,
         "unknown vset format",
      ));
   }
   let dims = r.len()?;
   if dims == 0 {
      return Err(io::Error::new(
         io::ErrorKind::InvalidData,
         "vset with zero dims",
      ));
   }
   let params = VsetParams {
      metric: metric_from(r.u8()?)?,
      quant: quant_from(r.u8()?)?,
      m: r.u32()? as usize,
      ef_construction: r.u32()? as usize,
   };
   let count = r.len()?;
   // Each element stores its whole vector; an emptied set keeps its dims.
   if count.min(1) * dims > r.remaining() / 4 || dims > 1 << 20 {
      return Err(io::Error::new(
         io::ErrorKind::InvalidData,
         "vset dims too large",
      ));
   }
   let mut core = VsetCore::new(dims, params);
   let mut vector = vec![0f32; dims];
   for _ in 0..count {
      let name = r.string()?;
      let attr_len = r.u32()?;
      let attrs = if attr_len == u32::MAX {
         None
      } else {
         let raw = r.raw(attr_len as usize)?;
         serde_json::from_slice(raw).ok()
      };
      for slot in vector.iter_mut() {
         *slot = r.f32()?;
      }
      core
         .add(&name, &vector, Some(attrs))
         .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "bad vset element"))?;
   }
   r.finish()?;
   Ok(core)
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn vector_sets_round_trip() {
      let mut core = VsetCore::new(2, VsetParams::default());
      core
         .add("a", &[1.0, 2.0], Some(Some(serde_json::json!({"k": 1}))))
         .unwrap();
      core.add("b", &[3.0, -1.0], None).unwrap();
      let bytes = encode(&core);
      let back = decode(&bytes).unwrap();
      assert_eq!(back.len(), 2);
      assert_eq!(back.vector("a").unwrap(), vec![1.0, 2.0]);
      assert_eq!(back.attrs("a").unwrap()["k"], 1);
      assert!(back.attrs("b").is_none());
      assert!(decode(&bytes[..bytes.len() - 1]).is_err());
   }
}
