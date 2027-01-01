use crate::storage::rdb::{
   apply_indexes, decode_single_value, encode_indexes, restore, write_single_value,
};
use crate::storage::store::Store;
use crate::storage::value::StoreValue;
use parking_lot::Mutex;
use std::cell::{Cell, RefCell};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

mod changes;
mod edit;

const KIND_SET: u8 = 0;
const KIND_DEL: u8 = 1;
const KIND_FLUSH: u8 = 2;
/// All search index definitions after one changed.
const KIND_INDEXES: u8 = 3;
const FLUSH_BYTES: usize = 64 * 1024;
/// Bit 31 of the record length marks CRC'd records; old (uncrc'd) files
/// never set it, so both formats replay from the same directory.
const LEN_CRC_FLAG: u32 = 0x8000_0000;
const MAX_BODY_LEN: usize = (LEN_CRC_FLAG - 1) as usize;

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
   /// Bytes of `file` that hold whole records.
   written: u64,
   /// Every record in `file` has a lower sequence number.
   below: u64,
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
   /// How often a write found the disk full.
   refused: AtomicU64,
   /// Bytes written since the last snapshot made the log start over.
   logged: AtomicU64,
   /// The epoch of this start. Files of earlier ones are in memory as far as
   /// they could be read, and so in every snapshot.
   first_epoch: u64,
   closed: Mutex<Vec<Closed>>,
   sizes: Mutex<Sizes>,
   /// The last compaction failed, so the log did not start over.
   stuck: AtomicBool,
}

/// A file that is written no more.
#[derive(Clone)]
struct Closed {
   path: PathBuf,
   /// What `Writer::below` was.
   below: u64,
   /// Where its last whole record ends.
   written: u64,
}

const LIST: &str = "aof-sizes";
/// Seconds between syncs of a listed segment with the policy `no`.
const LAZY_SYNC_SECS: u64 = 30;

/// How much of each segment is on disk, kept in the file `LIST` so that a loss is
/// noticed. Names only synced bytes: a crash must never leave less than it says.
#[derive(Default)]
struct Sizes {
   /// `aof-base` when the list was written. With a later one on disk, a compaction
   /// went further (maybe by a version without a list), and the list says nothing.
   base: u64,
   files: BTreeMap<String, u64>,
   /// Segments up to this epoch are compacted and must not be listed again.
   dropped: u64,
   changed: bool,
   /// The directory must be synced before the file may say this.
   entries_changed: bool,
   reported: bool,
}

impl Sizes {
   fn set(&mut self, name: String, length: u64) {
      let before = self.files.insert(name, length);
      self.entries_changed |= before.is_none();
      self.changed |= before != Some(length);
   }

   fn encode(&self) -> String {
      let mut text = format!("{}\n", self.base);
      for (name, length) in &self.files {
         text += &format!("{name} {length}\n");
      }
      let checksum = crc32fast::hash(text.as_bytes());
      text + &format!("{checksum:08x}\n")
   }

   fn decode(bytes: &[u8]) -> Option<Self> {
      let text = std::str::from_utf8(bytes).ok()?.strip_suffix('\n')?;
      let (text, checksum) = text.split_at(text.rfind('\n')? + 1);
      if checksum != format!("{:08x}", crc32fast::hash(text.as_bytes())) {
         return None;
      }
      let mut lines = text.lines();
      let base = lines.next()?.parse().ok()?;
      let file = |line: &str| {
         let (name, length) = line.split_once(' ')?;
         Some((name.to_string(), length.parse().ok()?))
      };
      Some(Self {
         base,
         files: lines.map(file).collect::<Option<_>>()?,
         ..Self::default()
      })
   }
}

/// The disk is full: records wait in memory and no new writes are accepted.
static FULL: AtomicBool = AtomicBool::new(false);
/// A replica can go on in this server's place, so a full disk stops it.
static REPLACEABLE: AtomicBool = AtomicBool::new(false);
/// Records that may wait for room, per thread that writes.
const MOST_WAITING: usize = 64 * 1024 * 1024;

/// The answer to a write while `is_full`.
pub fn full_reply() -> &'static [u8] {
   if enabled() {
      b"-MISCONF The disk of the append-only file is full, so writes are disabled until it has room\r\n"
   } else {
      b"-MISCONF The replication journal cannot be saved, so writes are disabled until it can: see the server's log\r\n"
   }
}

/// For a server without an append-only file, whose journal plays its part.
pub(crate) fn set_journal_full(full: bool) {
   if !enabled() && is_full() != full {
      FULL.store(full, Ordering::SeqCst);
   }
}

/// What this thread did since `replies_dropped` must not be confirmed.
pub(crate) fn withhold_replies() {
   WITHHOLD.set(true);
}

#[inline(always)]
pub fn is_full() -> bool {
   FULL.load(Ordering::Relaxed)
}

pub fn set_replaceable(by_a_replica: bool) {
   REPLACEABLE.store(by_a_replica, Ordering::Relaxed);
}

/// Whether records of this thread could not be written, so that what it did
/// since `replies_dropped` must not be confirmed.
#[inline(always)]
pub fn withholds_replies() -> bool {
   WITHHOLD.get()
}

pub fn replies_dropped() {
   WITHHOLD.set(false);
}

static AOF: OnceLock<Aof> = OnceLock::new();

thread_local! {
    static LOCAL: RefCell<Option<Arc<Mutex<Writer>>>> = const { RefCell::new(None) };
    /// This thread calls `commit_before_reply`, so records may wait for it.
    static COMMITS: Cell<bool> = const { Cell::new(false) };
    static UNCOMMITTED: Cell<bool> = const { Cell::new(false) };
    static WITHHOLD: Cell<bool> = const { Cell::new(false) };
}

/// Lets `appendfsync always` group the records of one reply batch into one
/// fsync on this thread, which must call `commit_before_reply`.
pub fn commit_with_replies() {
   COMMITS.set(true);
}

#[inline(always)]
pub fn has_uncommitted() -> bool {
   UNCOMMITTED.get() || WITHHOLD.get()
}

/// Hands this thread's records to the OS, or to the disk if `always`, so a
/// killed process keeps every acknowledged write. Call before replies leave.
#[inline(always)]
pub fn commit_before_reply() {
   if UNCOMMITTED.get() {
      flush_local();
   }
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
   encode_bytes(buf, seq, key.as_bytes(), value).unwrap();
}

fn encode_bytes(buf: &mut Vec<u8>, seq: u64, key: &[u8], value: Option<&[u8]>) -> io::Result<()> {
   encode_kind(
      buf,
      seq,
      if value.is_some() { KIND_SET } else { KIND_DEL },
      key,
      value,
   )
}

fn encode_kind(
   buf: &mut Vec<u8>,
   seq: u64,
   kind: u8,
   key: &[u8],
   value: Option<&[u8]>,
) -> io::Result<()> {
   let start = begin_frame(buf, seq, kind, key);
   if let Some(value) = value {
      buf.extend_from_slice(value);
   }
   finish_frame(buf, start)
}

fn begin_frame(buf: &mut Vec<u8>, seq: u64, kind: u8, key: &[u8]) -> usize {
   let start = buf.len();
   buf.extend_from_slice(&[0; 4]);
   buf.extend_from_slice(&seq.to_le_bytes());
   buf.push(kind);
   buf.extend_from_slice(&(key.len() as u32).to_le_bytes());
   buf.extend_from_slice(key);
   start
}

fn frame_length(body_len: usize) -> io::Result<[u8; 4]> {
   if body_len > MAX_BODY_LEN - 4 {
      return Err(io::Error::new(
         io::ErrorKind::InvalidData,
         "AOF record exceeds the maximum size",
      ));
   }
   Ok((((body_len + 4) as u32) | LEN_CRC_FLAG).to_le_bytes())
}

fn finish_frame(buf: &mut Vec<u8>, start: usize) -> io::Result<()> {
   let body = &buf[start + 4..];
   let len = frame_length(body.len())?;
   let crc = crc32fast::hash(body);
   buf[start..start + 4].copy_from_slice(&len);
   buf.extend_from_slice(&crc.to_le_bytes());
   Ok(())
}

struct Record {
   seq: u64,
   kind: u8,
   body: Vec<u8>,
   key_end: usize,
}

impl Record {
   fn key(&self) -> &[u8] {
      &self.body[HEAD..self.key_end]
   }

   fn value(&self) -> Option<&[u8]> {
      matches!(self.kind, KIND_SET | KIND_INDEXES).then(|| &self.body[self.key_end..])
   }
}

fn name_of(path: &Path) -> String {
   path
      .file_name()
      .unwrap_or_default()
      .to_string_lossy()
      .into_owned()
}

/// A test looks at the directory here, as a crash would leave it.
#[cfg(not(test))]
#[inline(always)]
fn crash_point() {}
#[cfg(test)]
use tests::crash_point;

/// Outcome of reading one record.
enum Next {
   Record(Record),
   /// The file ends exactly here.
   End,
   /// The bytes at the reader's old position are no whole record.
   Broken,
}

/// Fixed part of a record body: sequence, kind and key length.
const HEAD: usize = 13;

fn parse_body(mut body: Vec<u8>, has_crc: bool) -> Option<Record> {
   if has_crc {
      let payload_len = body.len().checked_sub(4)?;
      let stored = u32::from_le_bytes(body[payload_len..].try_into().ok()?);
      if crc32fast::hash(&body[..payload_len]) != stored {
         return None;
      }
      body.truncate(payload_len);
   }
   let seq = u64::from_le_bytes(body.get(0..8)?.try_into().ok()?);
   let kind = *body.get(8)?;
   let klen = u32::from_le_bytes(body.get(9..HEAD)?.try_into().ok()?) as usize;
   let key_end = HEAD.checked_add(klen)?;
   if kind > KIND_INDEXES {
      return None;
   }
   body.get(HEAD..key_end)?;
   // Numbering starts at 1 and leaves room for the next: a zeroed or filled block.
   if seq == 0 || seq == u64::MAX {
      return None;
   }
   Some(Record {
      seq,
      kind,
      body,
      key_end,
   })
}

/// Reads the record at the reader, which has `left` bytes. Every record of a
/// file carries a checksum, or in files of old servers none does.
fn read_record(r: &mut impl Read, left: u64, checksums: bool) -> io::Result<Next> {
   if left == 0 {
      return Ok(Next::End);
   }
   if left < 4 {
      return Ok(Next::Broken);
   }
   let mut len = [0u8; 4];
   r.read_exact(&mut len)?;
   let raw_len = u32::from_le_bytes(len);
   let has_crc = raw_len & LEN_CRC_FLAG != 0;
   let len = (raw_len & !LEN_CRC_FLAG) as usize;
   if has_crc != checksums || len < HEAD || len as u64 > left - 4 {
      return Ok(Next::Broken);
   }
   let mut body = vec![0u8; len];
   r.read_exact(&mut body)?;
   Ok(parse_body(body, has_crc).map_or(Next::Broken, Next::Record))
}

/// Offset of the first whole checksummed record in `bytes`. Implausible heads
/// are ruled out first, so few candidates are hashed.
fn find_record(bytes: &[u8]) -> Option<usize> {
   const LONGEST_KEY: u32 = 1 << 20;
   let word = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().expect("4 bytes"));
   (0..bytes.len().saturating_sub(4 + HEAD + 3)).find(|&at| {
      let raw_len = word(at);
      let len = (raw_len & !LEN_CRC_FLAG) as usize;
      raw_len & LEN_CRC_FLAG != 0
         && bytes[at + 10..at + 12] == [0, 0]
         && bytes[at + 12] <= KIND_INDEXES
         && word(at + 13) <= LONGEST_KEY
         && len >= HEAD + 4
         && bytes[at + 4..].get(..len).is_some_and(|body| {
            let (payload, stored) = body.split_at(len - 4);
            crc32fast::hash(payload).to_le_bytes() == stored
         })
   })
}

struct Cursor {
   path: PathBuf,
   reader: BufReader<File>,
   pos: u64,
   len: u64,
   /// Whole records were on disk up to here.
   listed: u64,
   checksums: bool,
   head: Option<Record>,
}

impl Cursor {
   fn open(path: &Path, listed: u64) -> io::Result<Self> {
      let mut file = File::open(path)?;
      let len = file.metadata()?.len();
      let mut checksums = matches!(read_record(&mut file, len, true)?, Next::Record(_));
      if !checksums {
         file.rewind()?;
         let mut bytes = Vec::new();
         file.read_to_end(&mut bytes)?;
         checksums = find_record(&bytes).is_some();
      }
      file.rewind()?;
      Ok(Self {
         path: path.to_owned(),
         reader: BufReader::with_capacity(1 << 16, file),
         pos: 0,
         len,
         listed,
         checksums,
         head: None,
      })
   }

   /// Loads the next record. A write cut short ends the file; damage in what was on
   /// disk, or before whole records, is an error, or skipped when salvaging.
   fn advance(&mut self, salvage: bool) -> io::Result<()> {
      loop {
         match read_record(&mut self.reader, self.len - self.pos, self.checksums)? {
            Next::Record(record) => {
               self.pos = self.reader.stream_position()?;
               self.head = Some(record);
               return Ok(());
            }
            Next::End => return Ok(()),
            Next::Broken => {}
         }
         self.reader.seek(SeekFrom::Start(self.pos))?;
         let mut rest = Vec::new();
         self.reader.read_to_end(&mut rest)?;
         let (path, pos) = (self.path.display(), self.pos);
         let Some(skip) = find_record(&rest) else {
            if pos < self.listed && !salvage {
               return Err(damage(format!(
                  "{path} is damaged at offset {pos}, and {} bytes of it were on disk",
                  self.listed
               )));
            }
            eprintln!(
               "[aof] {path}: dropped {} bytes of an unfinished record at offset {pos}",
               rest.len()
            );
            self.len = self.pos;
            return Ok(());
         };
         if !salvage {
            return Err(damage(format!(
               "{path} is damaged at offset {pos}, with whole records after it"
            )));
         }
         eprintln!("[aof] {path}: skipped {skip} damaged bytes at offset {pos}");
         self.pos += skip as u64;
         self.reader.seek(SeekFrom::Start(self.pos))?;
      }
   }
}

fn damage(what: String) -> io::Error {
   io::Error::new(io::ErrorKind::InvalidData, what)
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

/// Reads the records of all files in order. Returns the last number, and where
/// the last whole record of each file ends.
fn merged(
   paths: &[PathBuf],
   listed: &BTreeMap<String, u64>,
   salvage: bool,
   mut f: impl FnMut(Record) -> io::Result<()>,
) -> io::Result<(u64, Vec<u64>)> {
   let mut cursors = Vec::new();
   for p in paths {
      let listed = listed.get(&name_of(p)).copied().unwrap_or(0);
      let mut cursor = Cursor::open(p, listed)?;
      cursor.advance(salvage)?;
      cursors.push(cursor);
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
      c.advance(salvage)?;
      if let Some(r) = &c.head {
         heap.push(Reverse((r.seq, i)));
      }
   }
   Ok((max_seq, cursors.iter().map(|c| c.len).collect()))
}

/// The first sequence number that no snapshot holds. A checksum follows it,
/// which files of older versions do not have.
fn read_base(dir: &Path, salvage: bool) -> io::Result<u64> {
   let path = dir.join("aof-base");
   let bytes = match fs::read(&path) {
      Ok(bytes) => bytes,
      Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
      Err(e) => return Err(e),
   };
   if let Some((base, checksum)) = bytes.split_first_chunk::<8>()
      && (checksum.is_empty() || checksum == crc32fast::hash(base).to_le_bytes())
   {
      let base = u64::from_le_bytes(*base);
      return Ok(if base == u64::MAX { 0 } else { base });
   }
   if !salvage {
      return Err(damage(format!("{} is damaged", path.display())));
   }
   eprintln!(
      "[aof] {} is damaged: every record is replayed",
      path.display()
   );
   Ok(0)
}

fn write_base(dir: &Path, base: u64) -> io::Result<()> {
   let base = base.to_le_bytes();
   let checksum = crc32fast::hash(&base).to_le_bytes();
   replace_file(dir, "aof-base", &[base.as_slice(), &checksum].concat())
}

/// Replaces a small file, so that a crash leaves the old or the new one.
fn replace_file(dir: &Path, name: &str, bytes: &[u8]) -> io::Result<()> {
   let tmp = dir.join(format!("{name}.tmp"));
   let write = || {
      let mut f = File::create(&tmp)?;
      crash_point();
      f.write_all(bytes)?;
      f.sync_data()?;
      crash_point();
      fs::rename(&tmp, dir.join(name))?;
      crash_point();
      Ok(())
   };
   // On a full disk, what was written would keep it full.
   write().inspect_err(|_| drop(fs::remove_file(&tmp)))
}

fn sync_dir(dir: &Path) -> io::Result<()> {
   File::open(dir)?.sync_all()
}

/// Compares the segments with the list, which older versions lack. A damaged list is
/// not taken for a missing one: what empties segments may well empty it too.
fn read_sizes(dir: &Path, base: u64, salvage: bool) -> io::Result<Sizes> {
   let none = Sizes {
      base,
      ..Sizes::default()
   };
   let path = dir.join(LIST);
   let bytes = match fs::read(&path) {
      Ok(bytes) => bytes,
      Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(none),
      Err(e) => return Err(e),
   };
   let noticed = |what: String| {
      if !salvage {
         return Err(damage(what));
      }
      eprintln!("[aof] {what}");
      Ok(())
   };
   let Some(mut sizes) = Sizes::decode(&bytes) else {
      noticed(format!("{} is damaged", path.display()))?;
      return Ok(none);
   };
   if base < sizes.base {
      noticed(format!(
         "{} is missing or older than the segments",
         dir.join("aof-base").display()
      ))?;
      sizes.base = base;
   }
   if base > sizes.base {
      return Ok(none);
   }
   for (name, &length) in &sizes.files {
      let path = dir.join(name);
      let found = match fs::metadata(&path) {
         Ok(meta) if meta.len() >= length => continue,
         Ok(meta) => format!("has only {} bytes", meta.len()),
         Err(e) if e.kind() == io::ErrorKind::NotFound => "is missing".to_string(),
         Err(e) => return Err(e),
      };
      let path = path.display();
      noticed(format!(
         "{path} {found}, and {length} bytes of it were on disk"
      ))?;
   }
   Ok(sizes)
}

pub fn replay(store: &Store, dir: &Path) -> io::Result<(u64, usize)> {
   let replayed = replay_files(store, dir, false)?;
   Ok((replayed.max_seq, replayed.applied))
}

struct Replayed {
   max_seq: u64,
   applied: usize,
   sizes: Sizes,
   files: Vec<Closed>,
}

fn replay_files(store: &Store, dir: &Path, salvage: bool) -> io::Result<Replayed> {
   let files: Vec<PathBuf> = open_all(dir)?.into_iter().map(|(_, p)| p).collect();
   let base = read_base(dir, salvage)?;
   let mut sizes = read_sizes(dir, base, salvage)?;
   let floor = base.max(store.snapshot_aof_floor.load(Ordering::Relaxed));
   let mut applied = 0usize;
   let (max_seq, ends) = merged(&files, &sizes.files, salvage, |rec| {
      if rec.seq < floor {
         return Ok(());
      }
      if rec.kind == KIND_FLUSH {
         store.data.clear();
         applied += 1;
         return Ok(());
      }
      if rec.kind == KIND_INDEXES {
         applied += 1;
         return apply_indexes(store, rec.value().unwrap_or_default());
      }
      if let Some(payload) = rec.value().and_then(|v| v.strip_prefix(edit::PREFIX)) {
         match edit::apply(store, rec.key(), payload) {
            Ok(()) => applied += 1,
            Err(e) if salvage => eprintln!("[aof] skipped an unreadable edit: {e}"),
            Err(e) => return Err(e),
         }
         return Ok(());
      }
      match rec.value().map(decode_single_value) {
         Some(Ok(v)) => restore(store, rec.key(), v),
         Some(Err(e)) if salvage => {
            eprintln!(
               "[aof] skipped an unreadable value of {:?}: {e}",
               String::from_utf8_lossy(rec.key())
            );
         }
         Some(Err(e)) => return Err(e),
         None => {
            store.data.remove_no_clone_bytes(rec.key());
         }
      }
      applied += 1;
      Ok(())
   })?;
   let closed = |(path, written)| Closed {
      path,
      below: 0,
      written,
   };
   let files: Vec<Closed> = files.into_iter().zip(ends).map(closed).collect();
   // Only what was salvaged can be less than what is listed.
   sizes.files.retain(|name, _| dir.join(name).exists());
   for file in &files {
      if let Some(length) = sizes.files.get_mut(&name_of(&file.path)) {
         *length = file.written.min(*length);
      }
   }
   Ok(Replayed {
      max_seq: max_seq.max(floor.saturating_sub(1)),
      applied,
      sizes,
      files,
   })
}

/// Replays `dir` and starts recording into it. `salvage` skips damage instead
/// of failing, after a copy of every file was kept.
pub fn open(store: &Store, dir: &Path, fsync: Fsync, salvage: bool) -> io::Result<usize> {
   let (aof, applied) = Aof::started(store, dir, fsync, salvage)?;
   if AOF.set(aof).is_err() {
      return Err(io::Error::other("AOF already open"));
   }
   std::thread::Builder::new()
      .name("fyrodb-aof".into())
      .spawn(|| {
         for second in 1..=u64::MAX {
            std::thread::sleep(Duration::from_secs(1));
            if let Some(a) = get() {
               a.write_waiting(second);
            }
         }
      })?;
   Ok(applied)
}

fn dir_bytes(dir: &Path) -> u64 {
   let files = open_all(dir).unwrap_or_default();
   let size = |(_, path): &(u64, PathBuf)| fs::metadata(path).map_or(0, |meta| meta.len());
   files.iter().map(size).sum()
}

impl Aof {
   fn new(dir: PathBuf, fsync: Fsync, seq: u64, epoch: u64) -> Self {
      Self {
         dir,
         fsync,
         seq: AtomicU64::new(seq),
         epoch: AtomicU64::new(epoch),
         next_id: AtomicUsize::new(0),
         writers: Mutex::new(Vec::new()),
         failed: AtomicBool::new(false),
         refused: AtomicU64::new(0),
         logged: AtomicU64::new(0),
         first_epoch: epoch,
         closed: Mutex::new(Vec::new()),
         sizes: Mutex::default(),
         stuck: AtomicBool::new(false),
      }
   }

   fn started(store: &Store, dir: &Path, fsync: Fsync, salvage: bool) -> io::Result<(Self, usize)> {
      fs::create_dir_all(dir)?;
      let replayed = replay_files(store, dir, salvage)?;
      let max_seq = replayed.max_seq.max(replayed.sizes.base);
      let epoch = open_all(dir)?
         .last()
         .map_or(0, |(g, _)| *g)
         .saturating_add(1);
      let mut aof = Aof::new(dir.to_path_buf(), fsync, max_seq + 1, epoch);
      *aof.logged.get_mut() = dir_bytes(dir);
      // Those that are not listed yet are synced and listed in the background.
      *aof.closed.get_mut() = replayed.files;
      *aof.sizes.get_mut() = replayed.sizes;
      if salvage {
         // What is lost must not stop the next start, nor may a new segment get
         // the name of a listed one that is gone.
         aof.replace_list(&mut aof.sizes.lock())?;
      }
      Ok((aof, replayed.applied))
   }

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
            written: 0,
            below: 0,
            buf: Vec::with_capacity(FLUSH_BYTES),
         }));
         self.writers.lock().push(Arc::clone(&w));
         *l = Some(Arc::clone(&w));
         w
      })
   }

   fn write_out(&self, w: &mut Writer) {
      let Err(e) = self.try_write_out(w) else {
         return;
      };
      let full = matches!(
         e.kind(),
         io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
      );
      if !full
         || self.fsync == Fsync::Always
         || w.buf.len() > MOST_WAITING
         || REPLACEABLE.load(Ordering::Relaxed)
      {
         self.stop_on_error("write", e);
      }
      WITHHOLD.set(true);
      self.refused.fetch_add(1, Ordering::SeqCst);
      if !FULL.swap(true, Ordering::SeqCst) {
         eprintln!(
            "[aof] {} has no room: writes are refused until it has",
            self.dir.display()
         );
      }
   }

   /// Writes what waits for room, and accepts writes again once all of it fits.
   fn write_waiting(&self, second: u64) {
      let refused = self.refused.load(Ordering::Acquire);
      self.sync_all(self.fsync != Fsync::No || second.is_multiple_of(LAZY_SYNC_SECS));
      if is_full() && self.refused.load(Ordering::Acquire) == refused {
         FULL.store(false, Ordering::SeqCst);
         if self.refused.load(Ordering::SeqCst) == refused {
            eprintln!("[aof] there is room again: writes are accepted");
         } else {
            // Another write was refused in between, and may have been undone.
            FULL.store(true, Ordering::SeqCst);
         }
      }
   }

   pub fn logged_bytes(&self) -> u64 {
      self.logged.load(Ordering::Relaxed)
   }

   fn try_write_out(&self, w: &mut Writer) -> io::Result<()> {
      if w.buf.is_empty() {
         return Ok(());
      }
      let epoch = self.epoch.load(Ordering::Acquire);
      let new_segment = w.file.is_none() || w.epoch != epoch;
      if new_segment {
         let path = self.dir.join(file_name(epoch, w.id));
         let file = OpenOptions::new().write(true).create_new(true).open(path)?;
         if w.file.is_some() {
            let before = self.dir.join(file_name(w.epoch, w.id));
            self.closed.lock().push(Closed {
               path: before,
               below: w.below,
               written: w.written,
            });
         }
         w.written = 0;
         w.file = Some(file);
         w.epoch = epoch;
      }
      // Read after the epoch, so that it exceeds the start of a snapshot only if
      // that began meanwhile.
      w.below = self.seq.load(Ordering::Acquire);
      let f = w.file.as_mut().expect("file");
      if let Err(e) = f.write_all(&w.buf) {
         // Or the next attempt would leave a hole in the file.
         let undone = f
            .set_len(w.written)
            .and_then(|()| f.seek(io::SeekFrom::Start(w.written)));
         // Not reported as a full disk, which would be tried again.
         return Err(match undone {
            Ok(_) => e,
            Err(undo) => io::Error::other(format!("{e}, and could not undo it: {undo}")),
         });
      }
      w.written += w.buf.len() as u64;
      self.logged.fetch_add(w.buf.len() as u64, Ordering::Relaxed);
      w.buf.clear();
      if self.fsync == Fsync::Always {
         f.sync_data()?;
         if new_segment {
            sync_dir(&self.dir)?;
         }
      }
      Ok(())
   }

   /// Whether the file is on disk now. Without the policy `no`, it has to be.
   fn sync_file(&self, file: &File) -> bool {
      match file.sync_data() {
         Err(error) if self.fsync != Fsync::No => self.stop_on_error("sync", error),
         result => result.is_ok(),
      }
   }

   pub(crate) fn stop_on_error(&self, operation: &str, error: io::Error) -> ! {
      self.failed.store(true, Ordering::Relaxed);
      eprintln!(
         "[aof] {operation} failed in {}: {error}; stopping",
         self.dir.display()
      );
      std::process::exit(1);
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
      // Other threads have no reply to wait for, only the everysec flush.
      let wait = COMMITS.get() || self.fsync == Fsync::EverySec;
      if w.buf.len() >= FLUSH_BYTES || !wait {
         self.write_out(w);
      } else {
         UNCOMMITTED.set(true);
      }
   }

   /// Records a value; caller must keep `encoded` valid (hold entry read guard)
   /// until this assigns the sequence number.
   pub fn record_encoded(&self, key: &str, encoded: Option<&[u8]>) {
      self.record_encoded_bytes(key.as_bytes(), encoded)
   }

   pub fn record_encoded_bytes(&self, key: &[u8], encoded: Option<&[u8]>) {
      self.with_local(|w| {
         let seq = self.seq.fetch_add(1, Ordering::AcqRel);
         encode_bytes(&mut w.buf, seq, key, encoded)
            .unwrap_or_else(|e| self.stop_on_error("encode", e));
         self.finish_record(w);
      });
   }

   pub(crate) fn record_value(&self, key: &[u8], value: &StoreValue) {
      self.with_local(|w| {
         let seq = self.seq.fetch_add(1, Ordering::AcqRel);
         let start = begin_frame(&mut w.buf, seq, KIND_SET, key);
         write_single_value(&mut w.buf, value)
            .and_then(|()| finish_frame(&mut w.buf, start))
            .unwrap_or_else(|e| self.stop_on_error("encode value", e));
         self.finish_record(w);
      });
   }

   /// Reserves a sequence number for `record_reserved_bytes` on this thread;
   /// unused gaps are tolerated by sequence-ordered replay.
   #[inline]
   pub fn reserve_seq(&self) -> u64 {
      self.seq.fetch_add(1, Ordering::AcqRel)
   }

   /// Write a record under a number from `reserve_seq`. No other record may be
   /// written on this thread in between, so each writer file stays sorted.
   pub fn record_reserved_bytes(&self, seq: u64, key: &[u8], encoded: Option<&[u8]>) {
      self.with_local(|w| {
         encode_bytes(&mut w.buf, seq, key, encoded)
            .unwrap_or_else(|e| self.stop_on_error("encode", e));
         self.finish_record(w);
      });
   }

   pub fn record_flush(&self) {
      self.with_local(|w| {
         let seq = self.seq.fetch_add(1, Ordering::AcqRel);
         encode_kind(&mut w.buf, seq, KIND_FLUSH, b"", None)
            .unwrap_or_else(|e| self.stop_on_error("encode flush", e));
         self.write_out(w);
      });
   }

   /// Records the search index definitions; call after changing one.
   pub fn record_indexes(&self, store: &Store) {
      static ORDER: Mutex<()> = Mutex::new(());
      let _order = ORDER.lock();
      let encoded = encode_indexes(store);
      self.with_local(|w| {
         let seq = self.seq.fetch_add(1, Ordering::AcqRel);
         encode_kind(&mut w.buf, seq, KIND_INDEXES, b"", Some(&encoded))
            .unwrap_or_else(|e| self.stop_on_error("encode indexes", e));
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
      UNCOMMITTED.set(false);
      LOCAL.with(|l| {
         if let Some(w) = l.borrow().as_ref() {
            let mut w = w.lock();
            self.write_out(&mut w);
         }
      });
   }

   /// Syncs what is not on disk yet, or else only the segments that are not
   /// listed, and lists how much of each is there.
   fn sync_all(&self, everything: bool) {
      let listed = self.sizes.lock().files.clone();
      let mut synced = Vec::new();
      let writers: Vec<_> = self.writers.lock().clone();
      for w in writers {
         let mut w = w.lock();
         if self.fsync == Fsync::EverySec || is_full() {
            self.write_out(&mut w);
         }
         let Some(file) = &w.file else {
            continue;
         };
         let (name, written) = (file_name(w.epoch, w.id), w.written);
         let known = listed.get(&name);
         if known == Some(&written) || (known.is_some() && !everything) {
            continue;
         }
         let on_disk = match file.try_clone() {
            // `try_write_out` did it.
            _ if self.fsync == Fsync::Always => true,
            Ok(file) => {
               // The fsync must not make the writer's thread wait.
               drop(w);
               self.sync_file(&file)
            }
            Err(_) => self.sync_file(file),
         };
         if on_disk {
            synced.push((name, written));
         }
      }
      // After the writers, which may have closed a file meanwhile.
      let closed = self.closed.lock().clone();
      for Closed { path, written, .. } in closed {
         let name = name_of(&path);
         if listed.get(&name) != Some(&written)
            && File::open(&path).is_ok_and(|file| self.sync_file(&file))
         {
            synced.push((name, written));
         }
      }
      self.list(synced);
   }

   /// Lists lengths that are on disk.
   fn list(&self, synced: Vec<(String, u64)>) {
      let mut sizes = self.sizes.lock();
      for (name, length) in synced {
         if parse_name(&name).is_some_and(|(epoch, _)| epoch > sizes.dropped) {
            sizes.set(name, length);
         }
      }
      if sizes.changed {
         // The old list still holds, and the next second tries again.
         let _ = self.write_list(&mut sizes);
      }
   }

   fn write_list(&self, sizes: &mut Sizes) -> io::Result<()> {
      let write = |sizes: &mut Sizes| {
         if sizes.entries_changed {
            sync_dir(&self.dir)?;
            sizes.entries_changed = false;
         }
         replace_file(&self.dir, LIST, sizes.encode().as_bytes())
      };
      let result = write(sizes);
      sizes.changed = result.is_err();
      if let Err(e) = &result
         && !sizes.reported
      {
         eprintln!("[aof] cannot list the segments, so losing one may go unnoticed: {e}");
      }
      sizes.reported = result.is_err();
      result
   }

   /// Makes sure that the list on disk names nothing but `sizes`. Without room
   /// for that there is none until the next second that has it.
   fn replace_list(&self, sizes: &mut Sizes) -> io::Result<()> {
      if self.write_list(sizes).is_err() {
         match fs::remove_file(self.dir.join(LIST)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => crash_point(),
         }
      }
      sync_dir(&self.dir)
   }

   pub fn rotate(&self) -> (u64, u64) {
      let old = self.epoch.fetch_add(1, Ordering::AcqRel);
      (old, self.seq.load(Ordering::Acquire))
   }

   /// The first `bytes` that were logged are in a snapshot now.
   pub fn forget_logged(&self, bytes: u64) {
      self.logged.fetch_sub(bytes, Ordering::Relaxed);
   }

   pub fn compact_before(&self, epoch: u64, keep_from: u64) -> io::Result<()> {
      let result = self.compact(epoch, keep_from);
      if result.is_err() {
         // On a full disk, what was written would keep it full.
         let _ = fs::remove_file(self.carry_path().with_extension("tmp"));
      }
      self.stuck.store(result.is_err(), Ordering::Relaxed);
      result
   }

   pub fn is_stuck(&self) -> bool {
      self.stuck.load(Ordering::Relaxed)
   }

   fn carry_path(&self) -> PathBuf {
      let generation = self.epoch.load(Ordering::Acquire);
      self.dir.join(format!("aof-{generation:08}-carry.log"))
   }

   fn compact(&self, epoch: u64, keep_from: u64) -> io::Result<()> {
      {
         let mut sizes = self.sizes.lock();
         write_base(&self.dir, keep_from)?;
         sizes.base = keep_from;
         sizes.changed = true;
         sizes.entries_changed = true;
      }
      let writers: Vec<_> = self.writers.lock().clone();
      let mut known = Vec::new();
      for w in &writers {
         let mut w = w.lock();
         self.write_out(&mut w);
         if w.file.is_some() {
            known.push((self.dir.join(file_name(w.epoch, w.id)), w.below));
         }
      }
      known.extend(self.closed.lock().iter().map(|f| (f.path.clone(), f.below)));
      let mut old = open_all(&self.dir)?;
      old.retain(|(g, _)| *g <= epoch);
      if old.is_empty() {
         return Ok(());
      }
      // Hardly ever is there one that the snapshot does not cover as a whole.
      let is_covered = |(g, path): &&(u64, PathBuf)| {
         *g < self.first_epoch
            || known
               .iter()
               .any(|(file, below)| file == path && *below <= keep_from)
      };
      let needed: Vec<PathBuf> = old
         .iter()
         .filter(|file| !is_covered(file))
         .map(|(_, path)| path.clone())
         .collect();
      let path = self.carry_path();
      let tmp = path.with_extension("tmp");
      let mut carry = None;
      let listed = self.sizes.lock().files.clone();
      merged(&needed, &listed, false, |rec| {
         if rec.seq >= keep_from {
            if carry.is_none() {
               carry = Some(BufWriter::with_capacity(FLUSH_BYTES, File::create(&tmp)?));
               crash_point();
            }
            let out = carry.as_mut().expect("carry writer");
            out.write_all(&frame_length(rec.body.len())?)?;
            out.write_all(&rec.body)?;
            out.write_all(&crc32fast::hash(&rec.body).to_le_bytes())?;
         }
         Ok(())
      })?;
      let mut carried = None;
      if let Some(mut carry) = carry {
         carry.flush()?;
         carry.get_ref().sync_data()?;
         crash_point();
         fs::rename(tmp, &path)?;
         crash_point();
         carried = Some((name_of(&path), fs::metadata(&path)?.len()));
      }
      {
         // From here the snapshot and the carry file replace the old ones. They
         // leave the list first, or a crash would make them look lost.
         let mut sizes = self.sizes.lock();
         sizes.dropped = epoch;
         sizes
            .files
            .retain(|name, _| parse_name(name).is_some_and(|(g, _)| g > epoch));
         if let Some((name, length)) = carried {
            sizes.set(name, length);
         }
         self.replace_list(&mut sizes)?;
      }
      for (_, path) in &old {
         fs::remove_file(path)?;
         crash_point();
      }
      self.closed.lock().retain(|file| file.path.exists());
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

   thread_local! {
       static AT_CRASH_POINT: RefCell<Option<Box<dyn FnMut()>>> = const { RefCell::new(None) };
   }

   pub(super) fn crash_point() {
      AT_CRASH_POINT.with_borrow_mut(|look| {
         if let Some(look) = look {
            look();
         }
      });
   }

   fn next(input: &mut io::Cursor<Vec<u8>>) -> Option<Record> {
      let left = input.get_ref().len() as u64 - input.position();
      match read_record(input, left, true).unwrap() {
         Next::Record(record) => Some(record),
         Next::End | Next::Broken => None,
      }
   }

   fn aof_in(dir: PathBuf) -> Aof {
      Aof::new(dir, Fsync::No, 1, 1)
   }

   #[test]
   fn a_failed_compaction_leaves_no_partial_file_behind() {
      let dir = std::env::temp_dir().join(format!("fyrodb-aof-tmp-{}", std::process::id()));
      let written = |name: &str| dir.join(name).exists();
      // A directory in the target's place: all is written, and cannot be moved there.
      let blocked = |name: &str| fs::create_dir_all(dir.join(name).join("occupied")).unwrap();
      let aof = aof_in(dir.clone());

      blocked("aof-base");
      assert!(aof.compact_before(0, 1).is_err());
      assert!(!written("aof-base.tmp"));
      fs::remove_dir_all(dir.join("aof-base")).unwrap();

      let mut log = Vec::new();
      encode(&mut log, 7, "k", Some(b"abc"));
      let segment = "aof-00000001-0000.log";
      fs::write(dir.join(segment), &log).unwrap();
      aof.epoch.store(2, Ordering::Release);
      blocked("aof-00000002-carry.log");
      assert!(aof.compact_before(1, 5).is_err());
      assert!(!written("aof-00000002-carry.tmp"));
      assert!(written(segment), "the log it was made from is still needed");
      fs::remove_dir_all(&dir).unwrap();
   }

   #[test]
   fn a_compaction_keeps_what_the_snapshot_does_not_cover() {
      let dir = test_dir("keep");
      let aof = aof_in(dir.clone());
      commit_with_replies();
      for key in ["a", "b", "c"] {
         aof.record_encoded(key, Some(b"1"));
         aof.flush_local();
      }
      // As if the snapshot had begun before the last of them was numbered.
      aof.epoch.store(2, Ordering::Release);
      aof.compact_before(1, 3).unwrap();
      assert_eq!(sequences(&dir, false).unwrap(), [3]);
      aof.record_encoded("d", Some(b"1"));
      aof.flush_local();
      let (epoch, keep_from) = aof.rotate();
      // Covered as a whole, so nothing in it is read.
      fs::write(dir.join(file_name(2, 0)), b"damaged").unwrap();
      aof.record_encoded("e", Some(b"1"));
      // The carry file is one that no writer wrote.
      aof.compact_before(epoch, keep_from).unwrap();
      assert_eq!(sequences(&dir, false).unwrap(), [5]);
      assert!(aof.closed.lock().is_empty());
      let _ = fs::remove_dir_all(&dir);
   }

   #[test]
   fn successive_writes_get_distinct_sequence_numbers() {
      let aof = aof_in(PathBuf::new());
      std::thread::scope(|scope| {
         scope
            .spawn(|| {
               commit_with_replies();
               aof.record_encoded("key", Some(b"a"));
               aof.record_encoded("key", None);
               let writer = aof.local();
               let lock = writer.lock();
               let mut input = io::Cursor::new(lock.buf.clone());
               assert_eq!(next(&mut input).expect("record").seq, 1);
               assert_eq!(next(&mut input).expect("record").seq, 2);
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
      let a = next(&mut r).expect("record");
      assert_eq!(
         (a.seq, a.key(), a.value()),
         (7, &b"k"[..], Some(&b"abc"[..]))
      );
      let b = next(&mut r).expect("record");
      assert_eq!((b.seq, b.key(), b.value()), (9, &b"gone"[..], None));
      assert!(next(&mut r).is_none());
   }

   #[test]
   fn merge_orders_by_sequence_across_files() {
      let dir = test_dir("merge");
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
      let (max, _) = merged(&files, &BTreeMap::new(), false, |r| {
         seen.push(r.seq);
         Ok(())
      })
      .unwrap();
      assert_eq!(seen, vec![1, 2, 3, 4]);
      assert_eq!(max, 4);
      let _ = fs::remove_dir_all(&dir);
   }

   fn sequences(dir: &Path, salvage: bool) -> io::Result<Vec<u64>> {
      let files: Vec<PathBuf> = open_all(dir)?.into_iter().map(|(_, p)| p).collect();
      let mut seen = Vec::new();
      merged(&files, &BTreeMap::new(), salvage, |r| {
         seen.push(r.seq);
         Ok(())
      })?;
      Ok(seen)
   }

   #[test]
   fn every_cut_and_every_flipped_bit_is_noticed() {
      let dir = test_dir("damage");
      let path = dir.join(file_name(1, 0));
      let (mut file, mut ends) = (Vec::new(), vec![0]);
      for seq in 1..=8u64 {
         encode(
            &mut file,
            seq,
            &format!("key{seq}"),
            (seq % 3 != 0).then_some(b"some value"),
         );
         ends.push(file.len());
      }
      let whole = |len: usize| ends.iter().filter(|&&e| e <= len).count() as u64 - 1;
      for cut in 0..=file.len() {
         fs::write(&path, &file[..cut]).unwrap();
         assert_eq!(
            sequences(&dir, false).unwrap(),
            (1..=whole(cut)).collect::<Vec<_>>()
         );
         // A crash may also leave a zeroed tail.
         let mut zeroed = file[..cut].to_vec();
         zeroed.resize(cut + 4096, 0);
         fs::write(&path, &zeroed).unwrap();
         assert_eq!(
            sequences(&dir, false).unwrap(),
            (1..=whole(cut)).collect::<Vec<_>>()
         );
      }
      for byte in 0..file.len() {
         for bit in 0..8 {
            let mut damaged = file.clone();
            damaged[byte] ^= 1 << bit;
            fs::write(&path, &damaged).unwrap();
            let hit = whole(byte) + 1;
            match sequences(&dir, false) {
               Err(e) => assert_eq!(e.kind(), io::ErrorKind::InvalidData),
               // Only the last record looks like a write cut short by a crash.
               Ok(seen) => assert_eq!((hit, seen), (8, (1..8).collect()), "byte {byte} bit {bit}"),
            }
            let saved = sequences(&dir, true).unwrap();
            assert_eq!(saved, (1..=8).filter(|&s| s != hit).collect::<Vec<_>>());
         }
      }
      fs::write(&path, b"").unwrap();
      assert!(sequences(&dir, false).unwrap().is_empty());
      let _ = fs::remove_dir_all(&dir);
   }

   #[test]
   fn a_damaged_base_is_noticed_and_one_without_a_checksum_is_read() {
      let dir = test_dir("base");
      assert_eq!(read_base(&dir, false).unwrap(), 0);
      write_base(&dir, 77).unwrap();
      assert_eq!(read_base(&dir, false).unwrap(), 77);
      let path = dir.join("aof-base");
      let whole = fs::read(&path).unwrap();
      for bit in 0..whole.len() * 8 {
         let mut damaged = whole.clone();
         damaged[bit / 8] ^= 1 << (bit % 8);
         fs::write(&path, &damaged).unwrap();
         assert!(read_base(&dir, false).is_err(), "bit {bit}");
         assert_eq!(read_base(&dir, true).unwrap(), 0);
      }
      for len in (0..whole.len()).filter(|&len| len != 8) {
         fs::write(&path, &whole[..len]).unwrap();
         assert!(read_base(&dir, false).is_err(), "{len} bytes");
      }
      fs::write(&path, &whole[..8]).unwrap();
      assert_eq!(read_base(&dir, false).unwrap(), 77);
      let _ = fs::remove_dir_all(&dir);
   }

   #[test]
   fn replay_keeps_acknowledged_records_when_a_failed_write_leaves_a_torn_tail() {
      let dir = test_dir("retry");
      let aof = Aof::new(dir.clone(), Fsync::No, 1, 1);
      commit_with_replies();
      aof.record_encoded("a", Some(b"1"));
      aof.flush_local();
      let path = dir.join(file_name(1, 0));
      aof.record_encoded("b", Some(b"2"));
      {
         // A handle that cannot write, as on a full disk, after a partial write.
         let writer = aof.local();
         let mut w = writer.lock();
         OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(b"torn")
            .unwrap();
         w.file = Some(File::open(&path).unwrap());
         assert!(aof.try_write_out(&mut w).is_err());
      }
      assert_eq!(sequences(&dir, false).unwrap(), [1]);
      let _ = fs::remove_dir_all(&dir);
   }

   fn test_dir(name: &str) -> PathBuf {
      let dir = std::env::temp_dir().join(format!("fyro-aof-{name}-{}", std::process::id()));
      let _ = fs::remove_dir_all(&dir);
      fs::create_dir_all(&dir).unwrap();
      dir
   }

   fn put(aof: &Aof, store: &Store, key: &str, value: &str) {
      store.set_string(key, value, 0);
      aof.record_encoded(
         key,
         Some(&crate::storage::rdb::encode_string_value(
            value.as_bytes(),
            0,
         )),
      );
      aof.flush_local();
   }

   fn new_store() -> Store {
      Store::with_shard_capacity(4, usize::MAX, 1, None, 0)
   }

   /// As the server starts, without the process-wide `AOF`.
   fn start(dir: &Path, salvage: bool) -> io::Result<(Aof, Store)> {
      let store = new_store();
      let aof = start_after(dir, salvage, &store)?;
      Ok((aof, store))
   }

   fn start_after(dir: &Path, salvage: bool, snapshot: &Store) -> io::Result<Aof> {
      let (aof, _) = Aof::started(snapshot, dir, Fsync::No, salvage)?;
      LOCAL.set(None);
      Ok(aof)
   }

   #[test]
   fn a_list_reads_back_and_every_cut_or_flipped_bit_is_noticed() {
      let mut sizes = Sizes {
         base: 77,
         ..Sizes::default()
      };
      sizes.set(file_name(3, 0), 1234);
      sizes.set("aof-00000003-carry.log".into(), 5);
      let whole = sizes.encode().into_bytes();
      let read = Sizes::decode(&whole).unwrap();
      assert_eq!((read.base, read.files), (77, sizes.files));
      for bit in 0..whole.len() * 8 {
         let mut damaged = whole.clone();
         damaged[bit / 8] ^= 1 << (bit % 8);
         assert!(Sizes::decode(&damaged).is_none(), "bit {bit}");
      }
      for len in 0..whole.len() {
         assert!(Sizes::decode(&whole[..len]).is_none(), "{len} bytes");
      }
   }

   #[test]
   fn a_segment_that_lost_what_was_on_disk_is_noticed() {
      let dir = test_dir("lost");
      let (aof, store) = start(&dir, false).unwrap();
      commit_with_replies();
      put(&aof, &store, "a", "1");
      put(&aof, &store, "b", "2");
      aof.sync_all(true);
      let path = dir.join(file_name(1, 0));
      let on_disk = fs::metadata(&path).unwrap().len();
      put(&aof, &store, "c", "3");
      let whole = fs::read(&path).unwrap();
      let list = fs::read(dir.join(LIST)).unwrap();
      let refused = |what: &str| {
         let error = start(&dir, false).err().expect(what);
         assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
      };

      for cut in 0..=whole.len() {
         fs::write(&path, &whole[..cut]).unwrap();
         if (cut as u64) < on_disk {
            refused("a cut");
         } else {
            // What came after the last sync may be cut short by a crash.
            let (_, store) = start(&dir, false).unwrap();
            assert_eq!(store.get("b").unwrap(), "2");
            assert_eq!(store.get("c").is_some(), cut == whole.len());
         }
         // The length survived, but not the bytes.
         let mut zeroed = whole[..cut].to_vec();
         zeroed.resize(whole.len(), 0);
         fs::write(&path, zeroed).unwrap();
         assert_eq!(start(&dir, false).is_err(), (cut as u64) < on_disk);
      }
      fs::remove_file(&path).unwrap();
      refused("a missing segment");
      fs::write(&path, &whole).unwrap();
      for damaged in [&list[..0], &list[..list.len() - 1]] {
         fs::write(dir.join(LIST), damaged).unwrap();
         refused("a damaged list");
      }

      // As in a directory of an older version.
      fs::remove_file(dir.join(LIST)).unwrap();
      let (aof, _) = start(&dir, false).unwrap();
      aof.sync_all(false);
      assert_eq!(
         fs::read_to_string(dir.join(LIST)).unwrap(),
         {
            let mut all = Sizes::default();
            all.set(file_name(1, 0), whole.len() as u64);
            all.encode()
         },
         "segments that were there are listed as well"
      );
      let _ = fs::remove_dir_all(&dir);
   }

   #[test]
   fn a_recovered_directory_starts_normally_afterwards() {
      let dir = test_dir("recovered");
      let path = dir.join(file_name(1, 0));
      for damage in 0..5 {
         let _ = fs::remove_dir_all(&dir);
         let (aof, store) = start(&dir, false).unwrap();
         commit_with_replies();
         put(&aof, &store, "a", "1");
         put(&aof, &store, "b", "2");
         aof.sync_all(true);
         let mut bytes = fs::read(&path).unwrap();
         let half = bytes.len() / 2;
         match damage {
            0 => fs::remove_file(&path).unwrap(),
            1 => fs::write(&path, b"").unwrap(),
            2 => fs::write(&path, &bytes[..half]).unwrap(),
            3 => {
               bytes[half..].fill(0);
               fs::write(&path, &bytes).unwrap();
            }
            _ => fs::write(dir.join(LIST), b"").unwrap(),
         }
         assert!(start(&dir, false).is_err());
         let (aof, store) = start(&dir, true).unwrap();
         assert_eq!(store.get("a").is_some(), damage > 1);
         assert_eq!(store.get("b").is_some(), damage > 3);
         // Killed before anything was synced; the name may be the lost one's.
         put(&aof, &store, "c", "3");
         let (_, store) = start(&dir, false).unwrap();
         assert_eq!(store.get("c").unwrap(), "3");
      }
      let _ = fs::remove_dir_all(&dir);
   }

   fn copy_dir(from: &Path, to: &Path) {
      let _ = fs::remove_dir_all(to);
      fs::create_dir_all(to).unwrap();
      for file in fs::read_dir(from).unwrap().map(Result::unwrap) {
         if file.file_type().unwrap().is_file() {
            fs::copy(file.path(), to.join(file.file_name())).unwrap();
         }
      }
   }

   /// A directory with files of two starts, listed, of which the last record
   /// was numbered after the snapshot began. Returns what to compact.
   fn before_compaction(dir: &Path) -> (Aof, Store, u64, u64) {
      let (aof, store) = start(dir, false).unwrap();
      commit_with_replies();
      put(&aof, &store, "old", "1");
      put(&aof, &store, "twice", "1");
      aof.sync_all(true);
      let aof = start_after(dir, false, &store).unwrap();
      put(&aof, &store, "twice", "2");
      aof.sync_all(true);
      let keep_from = aof.seq.load(Ordering::Acquire);
      put(&aof, &store, "late", "1");
      let epoch = aof.epoch.fetch_add(1, Ordering::AcqRel);
      put(&aof, &store, "next", "1");
      aof.sync_all(true);
      (aof, store, epoch, keep_from)
   }

   fn assert_whole(dir: &Path, step: &str) {
      // The snapshot was complete before the compaction began.
      let snapshot = new_store();
      snapshot.set_string("old", "1", 0);
      snapshot.set_string("twice", "2", 0);
      let aof = start_after(dir, false, &snapshot).unwrap_or_else(|e| panic!("{step}: {e}"));
      for (key, expected) in [("old", "1"), ("twice", "2"), ("late", "1"), ("next", "1")] {
         assert_eq!(
            snapshot.get(key).as_deref(),
            Some(expected),
            "{step}: {key}"
         );
      }
      // And it goes on from there, through one more crash and compaction.
      put(&aof, &snapshot, "after", "1");
      drop(start_after(dir, false, &snapshot).unwrap_or_else(|e| panic!("{step}, again: {e}")));
      aof.sync_all(true);
      let (epoch, keep_from) = aof.rotate();
      aof.compact_before(epoch, keep_from).unwrap();
      let left = start_after(dir, false, &snapshot).unwrap_or_else(|e| panic!("{step}, end: {e}"));
      assert!(left.closed.lock().is_empty(), "{step}");
   }

   /// Compacts, and keeps a numbered copy of the directory after every step.
   fn compact_step_by_step(aof: &Aof, epoch: u64, keep_from: u64, copies: &Path) -> usize {
      let steps = std::rc::Rc::new(Cell::new(0));
      AT_CRASH_POINT.set(Some(Box::new({
         let (dir, copies, steps) = (aof.dir.clone(), copies.to_owned(), steps.clone());
         move || {
            copy_dir(&dir, &copies.join(steps.get().to_string()));
            steps.set(steps.get() + 1);
         }
      })));
      aof.compact_before(epoch, keep_from).unwrap();
      AT_CRASH_POINT.set(None);
      copy_dir(&aof.dir, &copies.join(steps.get().to_string()));
      steps.get()
   }

   #[test]
   fn a_crash_in_a_compaction_that_does_not_move_the_base_loses_nothing() {
      let (dir, copies) = (test_dir("same-base"), test_dir("copies-same-base"));
      let (aof, store) = start(&dir, false).unwrap();
      commit_with_replies();
      put(&aof, &store, "k", "1");
      // Numbered before a snapshot, and written after it.
      let seq = aof.reserve_seq();
      let (epoch, keep_from) = aof.rotate();
      aof.compact_before(epoch, keep_from).unwrap();
      aof.record_reserved_bytes(seq, b"k", None);
      aof.flush_local();
      aof.sync_all(true);
      let (epoch, same) = aof.rotate();
      assert_eq!(keep_from, same);
      let steps = compact_step_by_step(&aof, epoch, same, &copies);
      assert_eq!(steps, 7);
      for step in 0..=steps {
         let started = start(&copies.join(step.to_string()), false);
         assert!(started.is_ok(), "step {step}: {}", started.err().unwrap());
      }
      let _ = fs::remove_dir_all(&dir);
      let _ = fs::remove_dir_all(&copies);
   }

   #[test]
   fn a_crash_after_any_step_of_a_compaction_loses_nothing() {
      for full in [false, true] {
         let dir = test_dir(if full { "steps-full" } else { "steps" });
         let copies = test_dir(if full { "copies-full" } else { "copies" });
         let (aof, _, epoch, keep_from) = before_compaction(&dir);
         if full {
            // The list cannot be written: as on a full disk, but only for it.
            fs::create_dir_all(dir.join("aof-sizes.tmp")).unwrap();
         }
         let steps = compact_step_by_step(&aof, epoch, keep_from, &copies);
         // Base 3, carry 3, list 3 or its removal, and two files deleted.
         assert_eq!(steps, if full { 9 } else { 11 });
         assert_eq!(dir.join(LIST).exists(), !full);
         for step in 0..=steps {
            let copy = copies.join(step.to_string());
            assert_whole(&copy, &format!("step {step}, full {full}"));
         }
         if full {
            fs::remove_dir(dir.join("aof-sizes.tmp")).unwrap();
            aof.sync_all(false);
            assert!(dir.join(LIST).exists(), "listed again once there is room");
         }
         assert_whole(&dir, "done");
         let _ = fs::remove_dir_all(&dir);
         let _ = fs::remove_dir_all(&copies);
      }
   }

   #[test]
   fn a_compaction_by_a_version_without_a_list_is_no_damage() {
      let dir = test_dir("older");
      let (aof, store, _, _) = before_compaction(&dir);
      // Version 0.7.0: a base without a checksum, and the files go.
      let base = aof.seq.load(Ordering::Acquire);
      fs::write(dir.join("aof-base"), base.to_le_bytes()).unwrap();
      for (_, path) in open_all(&dir).unwrap() {
         fs::remove_file(path).unwrap();
      }
      let aof = start_after(&dir, false, &store).unwrap();
      // The names start over, with less in them than the old list says.
      put(&aof, &store, "k", "v");
      drop(start_after(&dir, false, &store).unwrap());
      aof.sync_all(false);
      let path = dir.join(file_name(1, 0));
      assert!(
         fs::read_to_string(dir.join(LIST))
            .unwrap()
            .contains("aof-00000001-0000.log")
      );
      fs::write(path, b"").unwrap();
      assert!(start_after(&dir, false, &store).is_err());

      // A base that is older than the list says is one that was lost.
      let (epoch, keep_from) = aof.rotate();
      aof.compact_before(epoch, keep_from).unwrap();
      drop(start_after(&dir, false, &store).unwrap());
      fs::remove_file(dir.join("aof-base")).unwrap();
      assert!(start_after(&dir, false, &store).is_err());
      let _ = fs::remove_dir_all(&dir);
   }

   #[test]
   fn a_sync_that_ends_after_a_compaction_does_not_list_deleted_files() {
      let dir = test_dir("late-sync");
      let (aof, _, epoch, keep_from) = before_compaction(&dir);
      let synced = aof.sizes.lock().files.clone().into_iter().collect();
      aof.compact_before(epoch, keep_from).unwrap();
      aof.list(synced);
      start(&dir, false).unwrap();
      let _ = fs::remove_dir_all(&dir);
   }
}
