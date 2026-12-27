use super::*;

pub fn save_cluster_metadata(path: &str, node_id: &str, epoch: u64) -> io::Result<()> {
   if node_id.is_empty() || node_id.len() > u16::MAX as usize {
      return Err(io::Error::new(
         io::ErrorKind::InvalidInput,
         "invalid node id",
      ));
   }
   static NEXT_TMP_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
   let tmp_id = NEXT_TMP_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
   let tmp = format!("{path}.{}.{tmp_id}.tmp", std::process::id());
   let write_result = (|| -> io::Result<()> {
      let mut file = File::create(&tmp)?;
      let mut out = CLUSTER_MAGIC.to_vec();
      out.push(CLUSTER_VERSION);
      out.extend_from_slice(&(node_id.len() as u16).to_le_bytes());
      out.extend_from_slice(node_id.as_bytes());
      out.extend_from_slice(&epoch.to_le_bytes());
      file.write_all(&with_checksum(out))?;
      file.flush()?;
      fsync_file(&file)?;
      fs::rename(&tmp, path)?;
      sync_parent_dir(path)
   })();
   if write_result.is_err() {
      let _ = fs::remove_file(&tmp);
   }
   write_result
}

pub fn load_cluster_metadata(path: &str) -> io::Result<Option<(String, u64)>> {
   if !Path::new(path).exists() {
      return Ok(None);
   }
   let mut file = File::open(path)?;
   let mut header = [0u8; 7];
   file.read_exact(&mut header)?;
   if &header[..4] != CLUSTER_MAGIC || header[4] != CLUSTER_VERSION {
      return Err(io::Error::new(
         io::ErrorKind::InvalidData,
         "invalid cluster metadata",
      ));
   }
   let len = u16::from_le_bytes([header[5], header[6]]) as usize;
   let mut id = vec![0u8; len];
   file.read_exact(&mut id)?;
   let mut epoch = [0u8; 8];
   file.read_exact(&mut epoch)?;
   check_checksum(&mut file, &[&header, &id, &epoch])?;
   let id = String::from_utf8(id)
      .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid node id"))?;
   Ok(Some((id, u64::from_le_bytes(epoch))))
}

fn with_checksum(mut bytes: Vec<u8>) -> Vec<u8> {
   let checksum = crc32fast::hash(&bytes);
   bytes.extend_from_slice(&checksum.to_le_bytes());
   bytes
}

/// Checks what follows `parts` in `file`; older versions wrote nothing there.
fn check_checksum(file: &mut File, parts: &[&[u8]]) -> io::Result<()> {
   let mut stored = Vec::new();
   file.take(5).read_to_end(&mut stored)?;
   let mut hasher = crc32fast::Hasher::new();
   parts.iter().for_each(|part| hasher.update(part));
   if stored.is_empty() || stored == hasher.finalize().to_le_bytes() {
      return Ok(());
   }
   Err(io::Error::new(
      io::ErrorKind::InvalidData,
      "damaged metadata",
   ))
}

/// Tells one RDB file from another: its length and its own checksum. Zeros
/// stand for no file.
pub type RdbMark = [u8; 12];

pub fn rdb_mark(path: &str) -> io::Result<RdbMark> {
   let mut mark = [0; 12];
   let mut file = match File::open(path) {
      Ok(file) => file,
      Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(mark),
      Err(e) => return Err(e),
   };
   let len = io::Seek::seek(&mut file, io::SeekFrom::End(-4))? + 4;
   mark[..8].copy_from_slice(&len.to_le_bytes());
   file.read_exact(&mut mark[8..])?;
   Ok(mark)
}

/// Which records of a replication log an RDB file has.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct LogPosition {
   pub rdb: RdbMark,
   /// The journal the log is kept in.
   pub identity: [u8; 16],
   /// The last record that is in the file; later ones may be too.
   pub offset: u64,
}

impl LogPosition {
   pub fn snapshot_len(&self) -> u64 {
      u64::from_le_bytes(self.rdb[..8].try_into().unwrap())
   }
}

pub fn save_log_positions(path: &str, positions: &[LogPosition]) -> io::Result<()> {
   let mut out = Vec::new();
   for position in positions {
      out.extend_from_slice(&position.rdb);
      out.extend_from_slice(&position.identity);
      out.extend_from_slice(&position.offset.to_le_bytes());
   }
   write_synced(path, &with_checksum(out))
}

/// Replaces the file at `path`, for good once this returns.
pub(crate) fn write_synced(path: &str, bytes: &[u8]) -> io::Result<()> {
   let tmp = format!("{path}.tmp");
   let mut file = File::create(&tmp)?;
   file.write_all(bytes)?;
   fsync_file(&file)?;
   fs::rename(tmp, path)?;
   sync_parent_dir(path)
}

/// Nothing if there are none, or if they cannot be trusted.
pub fn load_log_positions(path: &str) -> Vec<LogPosition> {
   let bytes = fs::read(path).unwrap_or_default();
   let Some((positions, checksum)) = bytes.split_last_chunk::<4>() else {
      return Vec::new();
   };
   if crc32fast::hash(positions).to_le_bytes() != *checksum {
      return Vec::new();
   }
   let positions = positions.as_chunks::<36>().0.iter();
   let position = |bytes: &[u8; 36]| LogPosition {
      rdb: bytes[..12].try_into().unwrap(),
      identity: bytes[12..28].try_into().unwrap(),
      offset: u64::from_le_bytes(bytes[28..].try_into().unwrap()),
   };
   positions.map(position).collect()
}

pub fn save_replication_metadata(path: &str, epoch: u64, offset: u64) -> io::Result<()> {
   let mut out = REPL_MAGIC.to_vec();
   out.push(REPL_VERSION);
   out.extend_from_slice(&epoch.to_le_bytes());
   out.extend_from_slice(&offset.to_le_bytes());
   write_synced(path, &with_checksum(out))
}

fn sync_parent_dir(path: &str) -> io::Result<()> {
   let parent = match Path::new(path).parent() {
      Some(p) if !p.as_os_str().is_empty() => p,
      _ => Path::new("."),
   };
   let dir = File::open(parent)?;
   #[cfg(unix)]
   fsync_file(&dir)?;
   #[cfg(not(unix))]
   let _ = dir.sync_all();
   Ok(())
}

pub fn load_replication_metadata(path: &str) -> io::Result<Option<(u64, u64)>> {
   if !Path::new(path).exists() {
      return Ok(None);
   }
   let mut file = File::open(path)?;
   let mut bytes = [0u8; 21];
   file.read_exact(&mut bytes)?;
   check_checksum(&mut file, &[&bytes])?;
   if &bytes[..4] != REPL_MAGIC || bytes[4] != REPL_VERSION {
      return Err(io::Error::new(
         io::ErrorKind::InvalidData,
         "invalid replication metadata",
      ));
   }
   Ok(Some((
      u64::from_le_bytes(bytes[5..13].try_into().unwrap()),
      u64::from_le_bytes(bytes[13..21].try_into().unwrap()),
   )))
}
