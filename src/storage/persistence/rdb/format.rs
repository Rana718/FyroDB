use super::*;

pub(super) const MAGIC: &[u8; 4] = b"FLDB";
/// v3: index params + vector graphs; v4: volatile hashes, vsets, sketches,
/// stream NACKs; v5: trailing file CRC-32.
pub(super) const VERSION: u8 = 5;
pub(super) const CRC_VERSION: u8 = 5;
pub(super) const TYPE_STRING: u8 = 0;
pub(super) const TYPE_HASH: u8 = 1;
pub(super) const TYPE_LIST: u8 = 2;
pub(super) const TYPE_SET: u8 = 3;
pub(super) const TYPE_ZSET: u8 = 4;
pub(super) const TYPE_JSON: u8 = 5;
pub(super) const TYPE_STREAM: u8 = 6;
pub(super) const TYPE_INDEX: u8 = 7;
pub(super) const TYPE_VECTOR_GRAPH: u8 = 8;
pub(super) const TYPE_STREAM2: u8 = 9;
pub(super) const TYPE_HASH_TTL: u8 = 10;
pub(super) const TYPE_VSET: u8 = 11;
pub(super) const TYPE_SKETCH: u8 = 12;
pub(super) const TYPE_STREAM3: u8 = 13;
pub(super) const TYPE_SEMCACHE: u8 = 14;
pub(super) const TYPE_EOF: u8 = 0xFF;
/// Optional v5 footer, after EOF and covered by the existing file CRC.
pub(super) const AOF_MARK: &[u8; 4] = b"AOF1";

/// Longer fields are read piecewise, so a damaged length cannot reserve memory.
const DIRECT_READ: usize = 1 << 20;
pub(super) const REPL_MAGIC: &[u8; 4] = b"FLRP";
pub(super) const REPL_VERSION: u8 = 1;
pub(super) const CLUSTER_MAGIC: &[u8; 4] = b"FLCL";
pub(super) const CLUSTER_VERSION: u8 = 1;

#[inline]
pub(super) fn fsync_file(f: &File) -> io::Result<()> {
   let ret = unsafe { libc::fsync(f.as_raw_fd()) };
   if ret == 0 {
      Ok(())
   } else {
      Err(io::Error::last_os_error())
   }
}

#[inline]
pub(super) fn write_u8(w: &mut impl Write, v: u8) -> io::Result<()> {
   w.write_all(&[v])
}
#[inline]
pub(super) fn write_u32(w: &mut impl Write, v: u32) -> io::Result<()> {
   w.write_all(&v.to_le_bytes())
}
#[inline]
pub(super) fn write_u64(w: &mut impl Write, v: u64) -> io::Result<()> {
   w.write_all(&v.to_le_bytes())
}
#[inline]
pub(super) fn write_bytes(w: &mut impl Write, b: &[u8]) -> io::Result<()> {
   let len = u32::try_from(b.len()).map_err(|_| io::Error::other("field exceeds 4 GiB"))?;
   write_u32(w, len)?;
   w.write_all(b)
}
#[inline]
pub(super) fn read_u8(r: &mut impl Read) -> io::Result<u8> {
   let mut b = [0u8];
   r.read_exact(&mut b)?;
   Ok(b[0])
}
#[inline]
pub(super) fn read_u32(r: &mut impl Read) -> io::Result<u32> {
   let mut b = [0u8; 4];
   r.read_exact(&mut b)?;
   Ok(u32::from_le_bytes(b))
}
#[inline]
pub(super) fn read_u64(r: &mut impl Read) -> io::Result<u64> {
   let mut b = [0u8; 8];
   r.read_exact(&mut b)?;
   Ok(u64::from_le_bytes(b))
}

pub(super) fn read_string_bounded(r: &mut impl Read) -> io::Result<String> {
   let bytes = read_bytes_bounded(r)?;
   String::from_utf8(bytes).map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid utf8"))
}

/// A member, field or element: any bytes, see `key_str`.
pub(super) fn read_member(r: &mut impl Read) -> io::Result<SmallStr> {
   read_bytes_bounded(r).map(SmallStr::from_bytes)
}

pub(super) fn read_bytes_bounded(r: &mut impl Read) -> io::Result<Vec<u8>> {
   let len = read_u32(r)? as usize;
   if len <= DIRECT_READ {
      let mut buf = vec![0u8; len];
      r.read_exact(&mut buf)?;
      return Ok(buf);
   }
   let mut buf = Vec::with_capacity(DIRECT_READ);
   r.take(len as u64).read_to_end(&mut buf)?;
   if buf.len() < len {
      return Err(io::ErrorKind::UnexpectedEof.into());
   }
   Ok(buf)
}

/// Element count; elements are read one by one, so it sizes no allocation.
#[inline]
pub(super) fn read_count_bounded(r: &mut impl Read) -> io::Result<u32> {
   read_u32(r)
}

pub(super) fn skip_string(r: &mut impl Read) -> io::Result<()> {
   let len = read_u32(r)? as u64;
   let mut remaining = len;
   let mut skip_buf = [0u8; 8192];
   while remaining > 0 {
      let chunk = remaining.min(8192) as usize;
      r.read_exact(&mut skip_buf[..chunk])?;
      remaining -= chunk as u64;
   }
   Ok(())
}

/// Hashes everything written through it.
pub(super) struct CrcFile {
   pub(super) file: File,
   pub(super) crc: crc32fast::Hasher,
}

impl Write for CrcFile {
   fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
      let n = self.file.write(buf)?;
      self.crc.update(&buf[..n]);
      Ok(n)
   }

   fn flush(&mut self) -> io::Result<()> {
      self.file.flush()
   }
}

/// Compares the trailing CRC with the rest of the file.
pub(super) fn check_crc(path: &str, file_len: u64) -> io::Result<()> {
   let bad = || io::Error::new(io::ErrorKind::InvalidData, "RDB checksum mismatch");
   let body = file_len.checked_sub(4).ok_or_else(bad)?;
   let mut file = File::open(path)?;
   let mut crc = crc32fast::Hasher::new();
   let mut chunk = vec![0u8; 1 << 18];
   let mut left = body;
   while left > 0 {
      let want = left.min(chunk.len() as u64) as usize;
      file.read_exact(&mut chunk[..want])?;
      crc.update(&chunk[..want]);
      left -= want as u64;
   }
   if read_u32(&mut file)? == crc.finalize() {
      Ok(())
   } else {
      Err(bad())
   }
}
