use crate::storage::rdb::{decode_single_value, encode_single_value};

pub fn encode_live(v: &StoreValue) -> Option<Vec<u8>> {
   if v.is_expired() {
      None
   } else {
      encode_single_value(v).ok()
   }
}
use crate::storage::store::Store;
use crate::storage::value::StoreValue;
use parking_lot::Mutex;
use std::cell::RefCell;
use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

const KIND_SET: u8 = 0;
const KIND_DEL: u8 = 1;
const KIND_FLUSH: u8 = 2;
const FLUSH_BYTES: usize = 64 * 1024;
/// Bit 31 of the record length marks CRC'd records; old (uncrc'd) files
/// never set it, so both formats replay from the same directory.
const LEN_CRC_FLAG: u32 = 0x8000_0000;
const MAX_BODY_LEN: u32 = 512 << 20;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Fsync {
   Always,
   EverySec,
   No,
}

struct Writer {
   id: usize,
   epoch: u64,
   file: Option<File>,
   buf: Vec<u8>,
}

pub struct Aof {
   dir: PathBuf,
   fsync: Fsync,
   seq: AtomicU64,
   epoch: AtomicU64,
   next_id: AtomicUsize,
   writers: Mutex<Vec<Arc<Mutex<Writer>>>>,
   failed: AtomicBool,
}

static AOF: OnceLock<Aof> = OnceLock::new();

thread_local! {
    static LOCAL: RefCell<Option<Arc<Mutex<Writer>>>> = const { RefCell::new(None) };
}

#[inline(always)]
pub fn enabled() -> bool {
   AOF.get().is_some()
}

pub fn get() -> Option<&'static Aof> {
   AOF.get()
}

/// True once an AOF open or write has failed since startup; surfaced via
/// INFO so silent durability loss is visible to operators.
pub fn failed() -> bool {
   AOF.get().is_some_and(|a| a.failed())
}

fn file_name(epoch: u64, id: usize) -> String {
   format!("aof-{epoch:08}-{id:04}.log")
}

fn parse_name(name: &str) -> Option<(u64, String)> {
   let rest = name.strip_prefix("aof-")?.strip_suffix(".log")?;
   let (epoch, id) = rest.split_once('-')?;
   Some((epoch.parse().ok()?, id.to_string()))
}

#[cfg(test)]
fn encode(buf: &mut Vec<u8>, seq: u64, key: &str, value: Option<&[u8]>) {
   encode_bytes(buf, seq, key.as_bytes(), value)
}

fn encode_bytes(buf: &mut Vec<u8>, seq: u64, key: &[u8], value: Option<&[u8]>) {
   encode_kind(
      buf,
      seq,
      if value.is_some() { KIND_SET } else { KIND_DEL },
      key,
      value,
   );
}

fn encode_kind(buf: &mut Vec<u8>, seq: u64, kind: u8, key: &[u8], value: Option<&[u8]>) {
   let body = 8 + 1 + 4 + key.len() + value.map_or(0, <[u8]>::len);
   // The length field counts everything after it: body + trailing CRC.
   buf.extend_from_slice(&(((body + 4) as u32) | LEN_CRC_FLAG).to_le_bytes());
   let body_at = buf.len();
   buf.extend_from_slice(&seq.to_le_bytes());
   buf.push(kind);
   buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
   buf.extend_from_slice(key);
   if let Some(v) = value {
      buf.extend_from_slice(v);
   }
   let crc = crc32_ieee(&buf[body_at..]);
   buf.extend_from_slice(&crc.to_le_bytes());
}

/// Slice-by-8 accelerated CRC-32 (IEEE 802.3).
fn crc32_ieee(data: &[u8]) -> u32 {
   static TABLE: std::sync::LazyLock<[[u32; 256]; 8]> = std::sync::LazyLock::new(|| {
      let mut table = [[0u32; 256]; 8];
      let mut i = 0;
      while i < 256 {
         let mut c = i as u32;
         let mut k = 0;
         while k < 8 {
            c = if c & 1 != 0 {
               0xEDB8_8320 ^ (c >> 1)
            } else {
               c >> 1
            };
            k += 1;
         }
         table[0][i] = c;
         i += 1;
      }
      let mut j = 1;
      while j < 8 {
         let mut i = 0;
         while i < 256 {
            let prev = table[j - 1][i];
            table[j][i] = (prev >> 8) ^ table[0][(prev & 0xFF) as usize];
            i += 1;
         }
         j += 1;
      }
      table
   });
   let table = &*TABLE;
   let mut crc = 0xFFFF_FFFFu32;
   #[allow(clippy::chunks_exact_to_as_chunks)]
   let mut chunks = data.chunks_exact(8);
   for chunk in chunks.by_ref() {
      let w1 = u32::from_le_bytes(chunk[..4].try_into().unwrap()) ^ crc;
      let w2 = u32::from_le_bytes(chunk[4..8].try_into().unwrap());
      crc = table[7][(w1 & 0xFF) as usize]
         ^ table[6][((w1 >> 8) & 0xFF) as usize]
         ^ table[5][((w1 >> 16) & 0xFF) as usize]
         ^ table[4][(w1 >> 24) as usize]
         ^ table[3][(w2 & 0xFF) as usize]
         ^ table[2][((w2 >> 8) & 0xFF) as usize]
         ^ table[1][((w2 >> 16) & 0xFF) as usize]
         ^ table[0][(w2 >> 24) as usize];
   }
   for &b in chunks.remainder() {
      crc = table[0][((crc ^ b as u32) & 0xFF) as usize] ^ (crc >> 8);
   }
   crc ^ 0xFFFF_FFFF
}

struct Record {
   seq: u64,
   kind: u8,
   body: Vec<u8>,
   key_end: usize,
}

impl Record {
   fn key(&self) -> &str {
      std::str::from_utf8(&self.body[13..self.key_end]).expect("validated AOF key")
   }

   fn value(&self) -> Option<&[u8]> {
      (self.kind == KIND_SET).then(|| &self.body[self.key_end..])
   }
}

fn read_record(r: &mut impl Read) -> io::Result<Option<Record>> {
   let mut len = [0u8; 4];
   match r.read_exact(&mut len) {
      Ok(()) => {}
      Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
      Err(e) => return Err(e),
   }
   let raw_len = u32::from_le_bytes(len);
   let has_crc = raw_len & LEN_CRC_FLAG != 0;
   let len = (raw_len & !LEN_CRC_FLAG) as usize;
   let min_body = if has_crc { 13 + 4 } else { 13 };
   if !(min_body..=(MAX_BODY_LEN as usize)).contains(&len) {
      return Ok(None);
   }
   let mut body = vec![0u8; len];
   if let Err(error) = r.read_exact(&mut body) {
      return if error.kind() == io::ErrorKind::UnexpectedEof {
         Ok(None)
      } else {
         Err(error)
      };
   }
   let payload_len = if has_crc { len - 4 } else { len };
   if has_crc {
      let stored = u32::from_le_bytes(body[payload_len..].try_into().unwrap());
      if crc32_ieee(&body[..payload_len]) != stored {
         // Corruption mid-file: records after this point cannot be trusted.
         // Loudly stop here rather than silently truncating the rest.
         eprintln!(
            "[aof] record checksum mismatch at sequence {} — stopping replay of this file",
            u64::from_le_bytes(body[0..8].try_into().unwrap_or([0; 8]))
         );
         return Ok(None);
      }
   }
   body.truncate(payload_len);
   let seq = u64::from_le_bytes(body[0..8].try_into().unwrap());
   let kind = body[8];
   let klen = u32::from_le_bytes(body[9..13].try_into().unwrap()) as usize;
   if klen > payload_len - 13 || !matches!(kind, KIND_SET | KIND_DEL | KIND_FLUSH) {
      return Ok(None);
   }
   let key_end = 13 + klen;
   if std::str::from_utf8(&body[13..key_end]).is_err() {
      return Ok(None);
   }
   Ok(Some(Record {
      seq,
      kind,
      body,
      key_end,
   }))
}

struct Cursor {
   reader: BufReader<File>,
   head: Option<Record>,
}

fn open_all(dir: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
   let mut out = Vec::new();
   let Ok(rd) = fs::read_dir(dir) else {
      return Ok(out);
   };
   for e in rd.flatten() {
      let name = e.file_name();
      if let Some((epoch, _)) = name.to_str().and_then(parse_name) {
         out.push((epoch, e.path()));
      }
   }
   out.sort();
   Ok(out)
}

fn merged(paths: &[PathBuf], mut f: impl FnMut(Record) -> io::Result<()>) -> io::Result<u64> {
   let mut cursors = Vec::new();
   for p in paths {
      let mut reader = BufReader::with_capacity(1 << 16, File::open(p)?);
      let head = read_record(&mut reader)?;
      cursors.push(Cursor { reader, head });
   }
   let mut heap: BinaryHeap<Reverse<(u64, usize)>> = cursors
      .iter()
      .enumerate()
      .filter_map(|(i, c)| c.head.as_ref().map(|r| Reverse((r.seq, i))))
      .collect();
   let mut max_seq = 0;
   while let Some(Reverse((seq, i))) = heap.pop() {
      let c = &mut cursors[i];
      let rec = c.head.take().expect("head");
      max_seq = max_seq.max(seq);
      f(rec)?;
      c.head = read_record(&mut c.reader)?;
      if let Some(r) = &c.head {
         heap.push(Reverse((r.seq, i)));
      }
   }
   Ok(max_seq)
}

fn read_base(dir: &Path) -> u64 {
   fs::read(dir.join("aof-base"))
      .ok()
      .and_then(|b| {
         b.get(..8)
            .map(|b| u64::from_le_bytes(b.try_into().unwrap()))
      })
      .unwrap_or(0)
}

fn write_base(dir: &Path, base: u64) -> io::Result<()> {
   let tmp = dir.join("aof-base.tmp");
   let mut f = File::create(&tmp)?;
   f.write_all(&base.to_le_bytes())?;
   f.sync_data()?;
   fs::rename(tmp, dir.join("aof-base"))
}

pub fn replay(store: &Store, dir: &Path) -> io::Result<(u64, usize)> {
   let files: Vec<PathBuf> = open_all(dir)?.into_iter().map(|(_, p)| p).collect();
   let base = read_base(dir);
   let mut applied = 0usize;
   let max_seq = merged(&files, |rec| {
      if rec.seq < base {
         return Ok(());
      }
      if rec.kind == KIND_FLUSH {
         store.data.clear();
         applied += 1;
         return Ok(());
      }
      match rec.value() {
         Some(bytes) => match decode_single_value(bytes) {
            Ok(v) => {
               store.data.insert_str(rec.key(), v);
            }
            Err(err) if !cfg!(feature = "expiration") => return Err(err),
            Err(_) => {}
         },
         None => {
            store.data.remove(rec.key());
         }
      }
      applied += 1;
      Ok(())
   })?;
   Ok((max_seq, applied))
}

pub fn open(store: &Store, dir: &Path, fsync: Fsync) -> io::Result<usize> {
   fs::create_dir_all(dir)?;
   let (max_seq, applied) = replay(store, dir)?;
   let max_seq = max_seq.max(read_base(dir));
   let epoch = open_all(dir)?.last().map_or(0, |(g, _)| *g) + 1;
   let aof = Aof {
      dir: dir.to_path_buf(),
      fsync,
      seq: AtomicU64::new(max_seq + 1),
      epoch: AtomicU64::new(epoch),
      next_id: AtomicUsize::new(0),
      writers: Mutex::new(Vec::new()),
      failed: AtomicBool::new(false),
   };
   if AOF.set(aof).is_err() {
      return Err(io::Error::other("AOF already open"));
   }
   if fsync == Fsync::EverySec {
      std::thread::Builder::new()
         .name("fyrodb-aof".into())
         .spawn(|| {
            loop {
               std::thread::sleep(Duration::from_secs(1));
               if let Some(a) = get() {
                  a.sync_all();
               }
            }
         })?;
   }
   Ok(applied)
}

impl Aof {
   fn local(&self) -> Arc<Mutex<Writer>> {
      LOCAL.with(|l| {
         let mut l = l.borrow_mut();
         if let Some(w) = l.as_ref() {
            return Arc::clone(w);
         }
         let w = Arc::new(Mutex::new(Writer {
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
            epoch: 0,
            file: None,
            buf: Vec::with_capacity(FLUSH_BYTES),
         }));
         self.writers.lock().push(Arc::clone(&w));
         *l = Some(Arc::clone(&w));
         w
      })
   }

   fn write_out(&self, w: &mut Writer) {
      if w.buf.is_empty() {
         return;
      }
      let epoch = self.epoch.load(Ordering::Acquire);
      if w.file.is_none() || w.epoch != epoch {
         let path = self.dir.join(file_name(epoch, w.id));
         match OpenOptions::new().create(true).append(true).open(&path) {
            Ok(f) => {
               w.file = Some(f);
               w.epoch = epoch;
            }
            Err(e) => {
               if !self.failed.swap(true, Ordering::Relaxed) {
                  eprintln!("[aof] open {}: {e}", path.display());
               }
               // Buffer stays intact; the next flush retries the open.
               return;
            }
         }
      }
      let f = w.file.as_mut().expect("file");
      if let Err(e) = f.write_all(&w.buf) {
         if !self.failed.swap(true, Ordering::Relaxed) {
            eprintln!("[aof] write: {e} — records buffered for retry");
         }
         // Keep the buffer: the next write_out retries the full batch.
         return;
      }
      w.buf.clear();
      if self.fsync == Fsync::Always {
         self.sync_file(f);
      }
   }

   fn sync_file(&self, file: &File) {
      if let Err(error) = file.sync_data()
         && !self.failed.swap(true, Ordering::Relaxed)
      {
         eprintln!("[aof] sync failed: {error}");
      }
   }

   /// Run `f` on this thread's writer without cloning its `Arc`.
   #[inline]
   fn with_local<R>(&self, f: impl FnOnce(&mut Writer) -> R) -> R {
      let cached = LOCAL.with(|l| l.borrow().as_ref().map(Arc::as_ptr));
      match cached {
         // SAFETY: the thread-local keeps its `Arc` alive for the thread's
         // lifetime, and `writers` holds another strong reference.
         Some(ptr) => f(&mut unsafe { &*ptr }.lock()),
         None => f(&mut self.local().lock()),
      }
   }

   #[inline]
   fn finish_record(&self, w: &mut Writer) {
      if w.buf.len() >= FLUSH_BYTES || self.fsync == Fsync::Always {
         self.write_out(w);
      }
   }

   /// Record a captured value. The sequence number is taken here, so the
   /// caller must hold whatever keeps `encoded` current (the entry read
   /// guard) until this returns; see `Store::record_current_value_bytes`.
   pub fn record_encoded(&self, key: &str, encoded: Option<&[u8]>) {
      self.record_encoded_bytes(key.as_bytes(), encoded)
   }

   /// Bytes-key variant of `record_encoded`.
   pub fn record_encoded_bytes(&self, key: &[u8], encoded: Option<&[u8]>) {
      self.with_local(|w| {
         let seq = self.seq.fetch_add(1, Ordering::AcqRel);
         encode_bytes(&mut w.buf, seq, key, encoded);
         self.finish_record(w);
      });
   }

   /// Take a sequence number now and write its record later with
   /// `record_reserved_bytes` on the same thread. Unused numbers leave gaps,
   /// which replay tolerates (it merges by sequence).
   #[inline]
   pub fn reserve_seq(&self) -> u64 {
      self.seq.fetch_add(1, Ordering::AcqRel)
   }

   /// Write a record under a number from `reserve_seq`. No other record may be
   /// written on this thread in between, so each writer file stays sorted.
   pub fn record_reserved_bytes(&self, seq: u64, key: &[u8], encoded: Option<&[u8]>) {
      self.with_local(|w| {
         encode_bytes(&mut w.buf, seq, key, encoded);
         self.finish_record(w);
      });
   }

   pub fn record_flush(&self) {
      self.with_local(|w| {
         let seq = self.seq.fetch_add(1, Ordering::AcqRel);
         encode_kind(&mut w.buf, seq, KIND_FLUSH, b"", None);
         self.write_out(w);
      });
   }

   /// True once an AOF open or write has failed since startup; surfaced
   /// through INFO so silent durability loss is visible to operators.
   pub fn failed(&self) -> bool {
      self.failed.load(Ordering::Relaxed)
   }

   /// The configured fsync policy, for INFO.
   pub fn fsync_policy(&self) -> Fsync {
      self.fsync
   }

   pub fn flush_local(&self) {
      LOCAL.with(|l| {
         if let Some(w) = l.borrow().as_ref() {
            let mut w = w.lock();
            self.write_out(&mut w);
         }
      });
   }

   pub fn sync_all(&self) {
      let writers: Vec<_> = self.writers.lock().clone();
      for w in writers {
         let mut w = w.lock();
         self.write_out(&mut w);
         if let Some(f) = w.file.as_ref() {
            self.sync_file(f);
         }
      }
   }

   pub fn rotate(&self) -> (u64, u64) {
      let old = self.epoch.fetch_add(1, Ordering::AcqRel);
      (old, self.seq.load(Ordering::Acquire))
   }

   pub fn compact_before(&self, epoch: u64, keep_from: u64) -> io::Result<()> {
      write_base(&self.dir, keep_from)?;
      let writers: Vec<_> = self.writers.lock().clone();
      for w in &writers {
         let mut w = w.lock();
         self.write_out(&mut w);
      }
      let old: Vec<PathBuf> = open_all(&self.dir)?
         .into_iter()
         .filter(|(g, _)| *g <= epoch)
         .map(|(_, p)| p)
         .collect();
      if old.is_empty() {
         return Ok(());
      }
      let mut carry = Vec::new();
      merged(&old, |rec| {
         if rec.seq >= keep_from {
            encode_kind(
               &mut carry,
               rec.seq,
               rec.kind,
               rec.key().as_bytes(),
               rec.value(),
            );
         }
         Ok(())
      })?;
      if !carry.is_empty() {
         let path = self.dir.join(format!(
            "aof-{:08}-carry.log",
            self.epoch.load(Ordering::Acquire)
         ));
         let mut f = OpenOptions::new().create(true).append(true).open(&path)?;
         f.write_all(&carry)?;
         f.sync_data()?;
      }
      for p in old {
         fs::remove_file(p)?;
      }
      Ok(())
   }
}

pub fn flush_local() {
   if let Some(a) = get() {
      a.flush_local();
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[cfg(not(feature = "expiration"))]
   #[test]
   fn replay_rejects_deadlines_instead_of_retaining_stale_values() {
      let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
         .join("target")
         .join(format!("aof-expiration-feature-{}", std::process::id()));
      fs::create_dir(&dir).unwrap();
      let path = dir.join(file_name(1, 0));
      let mut records = Vec::new();
      encode(
         &mut records,
         1,
         "key",
         Some(&crate::storage::rdb::encode_string_value(b"old", 0)),
      );
      encode(
         &mut records,
         2,
         "key",
         Some(&crate::storage::rdb::encode_string_value(b"new", u64::MAX)),
      );
      fs::write(&path, records).unwrap();
      let store = Store::new();
      assert_eq!(
         replay(&store, &dir).unwrap_err().kind(),
         io::ErrorKind::InvalidData
      );
      fs::remove_file(path).unwrap();
      fs::remove_dir(dir).unwrap();
   }

   #[test]
   fn successive_writes_get_distinct_sequence_numbers() {
      let aof = Aof {
         dir: PathBuf::new(),
         fsync: Fsync::No,
         seq: AtomicU64::new(1),
         epoch: AtomicU64::new(1),
         next_id: AtomicUsize::new(0),
         writers: Mutex::new(Vec::new()),
         failed: AtomicBool::new(false),
      };
      std::thread::scope(|scope| {
         scope
            .spawn(|| {
               aof.record_encoded("key", Some(b"a"));
               aof.record_encoded("key", None);
               let writer = aof.local();
               let lock = writer.lock();
               let mut input = &lock.buf[..];
               assert_eq!(read_record(&mut input).unwrap().unwrap().seq, 1);
               assert_eq!(read_record(&mut input).unwrap().unwrap().seq, 2);
            })
            .join()
            .unwrap()
      });
   }

   #[test]
   fn records_round_trip_and_torn_tail_is_ignored() {
      let mut buf = Vec::new();
      encode(&mut buf, 7, "k", Some(b"abc"));
      encode(&mut buf, 9, "gone", None);
      encode(&mut buf, 11, "t", Some(b"xyz"));
      buf.truncate(buf.len() - 2);
      let mut r = io::Cursor::new(buf);
      let a = read_record(&mut r).unwrap().unwrap();
      assert_eq!((a.seq, a.key(), a.value()), (7, "k", Some(&b"abc"[..])));
      let b = read_record(&mut r).unwrap().unwrap();
      assert_eq!((b.seq, b.key(), b.value()), (9, "gone", None));
      assert!(read_record(&mut r).unwrap().is_none());
   }

   #[test]
   fn merge_orders_by_sequence_across_files() {
      let dir = std::env::temp_dir().join(format!("fyro-aof-merge-{}", std::process::id()));
      let _ = fs::remove_dir_all(&dir);
      fs::create_dir_all(&dir).unwrap();
      let mut a = Vec::new();
      encode(&mut a, 1, "x", Some(b"1"));
      encode(&mut a, 4, "x", Some(b"4"));
      let mut b = Vec::new();
      encode(&mut b, 2, "x", Some(b"2"));
      encode(&mut b, 3, "y", None);
      fs::write(dir.join(file_name(1, 0)), a).unwrap();
      fs::write(dir.join(file_name(1, 1)), b).unwrap();
      let files: Vec<PathBuf> = open_all(&dir)
         .unwrap()
         .into_iter()
         .map(|(_, p)| p)
         .collect();
      let mut seen = Vec::new();
      let max = merged(&files, |r| {
         seen.push(r.seq);
         Ok(())
      })
      .unwrap();
      assert_eq!(seen, vec![1, 2, 3, 4]);
      assert_eq!(max, 4);
      let _ = fs::remove_dir_all(&dir);
   }
}
