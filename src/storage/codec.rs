//! Little-endian byte codec shared by the self-describing value payloads
//! (vector sets, probabilistic sketches) that persist as one opaque blob.

use std::io;

#[derive(Default)]
pub struct ByteWriter {
   buf: Vec<u8>,
}

impl ByteWriter {
   pub fn with_capacity(n: usize) -> Self {
      Self {
         buf: Vec::with_capacity(n),
      }
   }

   pub fn u8(&mut self, v: u8) -> &mut Self {
      self.buf.push(v);
      self
   }

   pub fn u32(&mut self, v: u32) -> &mut Self {
      self.buf.extend_from_slice(&v.to_le_bytes());
      self
   }

   pub fn u64(&mut self, v: u64) -> &mut Self {
      self.buf.extend_from_slice(&v.to_le_bytes());
      self
   }

   pub fn f32(&mut self, v: f32) -> &mut Self {
      self.u32(v.to_bits())
   }

   pub fn f64(&mut self, v: f64) -> &mut Self {
      self.u64(v.to_bits())
   }

   pub fn bytes(&mut self, b: &[u8]) -> &mut Self {
      self.u32(b.len() as u32);
      self.buf.extend_from_slice(b);
      self
   }

   pub fn raw(&mut self, b: &[u8]) -> &mut Self {
      self.buf.extend_from_slice(b);
      self
   }

   pub fn finish(self) -> Vec<u8> {
      self.buf
   }
}

pub struct ByteReader<'a> {
   buf: &'a [u8],
   pos: usize,
}

fn bad(msg: &'static str) -> io::Error {
   io::Error::new(io::ErrorKind::InvalidData, msg)
}

/// Upper bound on any single length field, guarding allocations against
/// corrupt input.
const MAX_LEN: usize = 1 << 30;

impl<'a> ByteReader<'a> {
   pub fn new(buf: &'a [u8]) -> Self {
      Self { buf, pos: 0 }
   }

   fn take(&mut self, n: usize) -> io::Result<&'a [u8]> {
      let end = self
         .pos
         .checked_add(n)
         .filter(|&e| e <= self.buf.len())
         .ok_or_else(|| bad("truncated value payload"))?;
      let out = &self.buf[self.pos..end];
      self.pos = end;
      Ok(out)
   }

   pub fn remaining(&self) -> usize {
      self.buf.len() - self.pos
   }

   pub fn u8(&mut self) -> io::Result<u8> {
      Ok(self.take(1)?[0])
   }

   pub fn u32(&mut self) -> io::Result<u32> {
      Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap()))
   }

   pub fn u64(&mut self) -> io::Result<u64> {
      Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap()))
   }

   pub fn f32(&mut self) -> io::Result<f32> {
      Ok(f32::from_bits(self.u32()?))
   }

   pub fn f64(&mut self) -> io::Result<f64> {
      Ok(f64::from_bits(self.u64()?))
   }

   /// A count that sizes an allocation; bounded against corrupt input.
   #[allow(clippy::len_without_is_empty)]
   pub fn len(&mut self) -> io::Result<usize> {
      let n = self.u32()? as usize;
      if n > MAX_LEN {
         return Err(bad("length field exceeds maximum"));
      }
      Ok(n)
   }

   pub fn bytes(&mut self) -> io::Result<&'a [u8]> {
      let n = self.len()?;
      self.take(n)
   }

   pub fn string(&mut self) -> io::Result<String> {
      String::from_utf8(self.bytes()?.to_vec()).map_err(|_| bad("invalid utf8 in value payload"))
   }

   pub fn raw(&mut self, n: usize) -> io::Result<&'a [u8]> {
      self.take(n)
   }

   pub fn finish(&self) -> io::Result<()> {
      if self.pos == self.buf.len() {
         Ok(())
      } else {
         Err(bad("trailing bytes in value payload"))
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn round_trips_and_rejects_truncation() {
      let mut w = ByteWriter::default();
      w.u8(7).u32(9).u64(11).f32(1.5).f64(-2.25).bytes(b"hey");
      let buf = w.finish();
      let mut r = ByteReader::new(&buf);
      assert_eq!(r.u8().unwrap(), 7);
      assert_eq!(r.u32().unwrap(), 9);
      assert_eq!(r.u64().unwrap(), 11);
      assert_eq!(r.f32().unwrap(), 1.5);
      assert_eq!(r.f64().unwrap(), -2.25);
      assert_eq!(r.bytes().unwrap(), b"hey");
      r.finish().unwrap();
      assert!(ByteReader::new(&buf[..3]).u32().is_err());
   }
}
