use super::Slot;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::io::{Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MutationKind {
   Set = 1,
   Delete = 2,
   Expire = 3,
   Replace = 4,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MutationRecord {
   pub offset: u64,
   pub slot: Slot,
   pub kind: MutationKind,
   pub key: Vec<u8>,
   pub value: Vec<u8>,
   pub expire_at_ms: Option<u64>,
}

impl MutationRecord {
   pub fn replace(slot: Slot, key: Vec<u8>, value: Vec<u8>, expire_at_ms: Option<u64>) -> Self {
      Self {
         offset: 0,
         slot,
         kind: MutationKind::Replace,
         key,
         value,
         expire_at_ms,
      }
   }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicationCodecError {
   Truncated,
   Invalid,
   TooLarge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogError {
   OffsetGap,
   OffsetRegression,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplyError {
   OffsetGap,
   InvalidKey,
   InvalidValue,
   WrongSlot,
}

pub struct ReplicaApplier {
   applied_offset: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplicationMessage {
   Begin {
      epoch: u64,
      from_offset: u64,
      identity: [u8; 16],
   },
   /// Shared with the mutation log so fan-out to a replica does not clone the
   /// key/value buffers of a retained entry.
   Entry(Arc<MutationRecord>),
   /// Batched entries reduce per-mutation request/ack CPU overhead (~2 µs/op).
   Entries(Vec<Arc<MutationRecord>>),
   Ack {
      applied_offset: u64,
   },
   Snapshot {
      epoch: u64,
      offset: u64,
      payload: Vec<u8>,
   },
   Finish {
      offset: u64,
   },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamError {
   NotStarted,
   WrongEpoch,
   OffsetGap,
   InvalidAck,
   AlreadyFinished,
}

pub struct ReplicationStream {
   epoch: u64,
   next_offset: u64,
   started: bool,
   finished: bool,
}

impl ReplicationStream {
   pub fn new() -> Self {
      Self {
         epoch: 0,
         next_offset: 1,
         started: false,
         finished: false,
      }
   }
   pub fn begin(&mut self, epoch: u64, from_offset: u64) -> Result<(), StreamError> {
      if self.started && !self.finished {
         return Err(StreamError::AlreadyFinished);
      }
      self.epoch = epoch;
      self.next_offset = from_offset.max(1);
      self.started = true;
      self.finished = false;
      Ok(())
   }
   pub fn entry(&mut self, record: &MutationRecord) -> Result<(), StreamError> {
      if !self.started || self.finished {
         return Err(StreamError::NotStarted);
      }
      if record.offset != self.next_offset {
         return Err(StreamError::OffsetGap);
      }
      self.next_offset = self.next_offset.saturating_add(1);
      Ok(())
   }
   pub fn ack(&self, offset: u64) -> Result<(), StreamError> {
      if !self.started || offset >= self.next_offset {
         return Err(StreamError::InvalidAck);
      }
      Ok(())
   }
   pub fn finish(&mut self, offset: u64) -> Result<(), StreamError> {
      if !self.started || self.finished || offset != self.next_offset.saturating_sub(1) {
         return Err(StreamError::InvalidAck);
      }
      self.finished = true;
      Ok(())
   }
   pub fn apply(&mut self, message: &ReplicationMessage) -> Result<(), StreamError> {
      match message {
         ReplicationMessage::Begin {
            epoch, from_offset, ..
         } => self.begin(*epoch, *from_offset),
         ReplicationMessage::Entry(record) => self.entry(record),
         ReplicationMessage::Entries(records) => {
            records.iter().try_for_each(|record| self.entry(record))
         }
         ReplicationMessage::Ack { applied_offset } => self.ack(*applied_offset),
         ReplicationMessage::Finish { offset } => self.finish(*offset),
         ReplicationMessage::Snapshot { epoch, offset, .. } => {
            if self.started && *epoch != self.epoch {
               return Err(StreamError::WrongEpoch);
            }
            self.epoch = *epoch;
            self.next_offset = offset.saturating_add(1);
            self.started = true;
            self.finished = false;
            Ok(())
         }
      }
   }
}

impl Default for ReplicationStream {
   fn default() -> Self {
      Self::new()
   }
}

const MAX_FIELD: usize = 16 * 1024 * 1024;

/// Set in `ReplicationBegin` reply when replica accepts `Entries` batches;
/// unknown flags are ignored by older nodes for mixed-version upgrades.
pub const FLAG_REPLICATION_BATCHES: u16 = 1 << 8;
/// Set in the reply of a node that cannot follow the sender yet: it has still
/// to learn that it should, or to save the data it held as a primary.
pub const FLAG_REPLICA_NOT_READY: u16 = 1 << 9;
/// Set in a `Pong` of a node that must not take over from a primary.
pub const FLAG_CANNOT_TAKE_OVER: u16 = 1 << 10;
/// Set in every `ReplicationBegin` of a primary that uses `FLAG_UP_TO_DATE`.
pub const FLAG_TELLS_UP_TO_DATE: u16 = 1 << 11;
/// Set in the frame with which a replica has all that its primary had.
pub const FLAG_UP_TO_DATE: u16 = 1 << 12;
/// Hard upper bound for retained encoded mutation payloads per node.
/// Caps RSS consumption when values are large, independent of Store capacity.
const MAX_LOG_BYTES: usize = 64 * 1024 * 1024;

/// What the log may take: less than `MAX_LOG_BYTES` where memory is short.
fn log_byte_limit() -> usize {
   const LEAST: usize = 8 * 1024 * 1024;
   static LIMIT: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
   *LIMIT.get_or_init(|| {
      crate::storage::store::memory_limit_bytes().map_or(MAX_LOG_BYTES, |memory| {
         (memory / 8).clamp(LEAST, MAX_LOG_BYTES)
      })
   })
}

pub fn encode_replication_message(
   message: &ReplicationMessage,
) -> Result<Vec<u8>, ReplicationCodecError> {
   let mut out = Vec::with_capacity(48);
   match message {
      ReplicationMessage::Begin {
         epoch,
         from_offset,
         identity,
      } => {
         out.push(1);
         out.extend_from_slice(&epoch.to_be_bytes());
         out.extend_from_slice(&from_offset.to_be_bytes());
         out.extend_from_slice(identity);
      }
      ReplicationMessage::Entry(record) => {
         out.push(2);
         encode_mutation_to_buf(record, &mut out)?;
      }
      ReplicationMessage::Entries(records) => {
         out.reserve(
            5 + records
               .iter()
               .map(|r| 4 + MUTATION_HEADER_LEN + r.key.len() + r.value.len())
               .sum::<usize>(),
         );
         out.push(6);
         out.extend_from_slice(&(records.len() as u32).to_be_bytes());
         for record in records {
            if record.key.len() > MAX_FIELD || record.value.len() > MAX_FIELD {
               return Err(ReplicationCodecError::TooLarge);
            }
            let record_len = MUTATION_HEADER_LEN + record.key.len() + record.value.len();
            out.extend_from_slice(&(record_len as u32).to_be_bytes());
            encode_mutation_to_buf(record, &mut out)?;
         }
      }
      ReplicationMessage::Ack { applied_offset } => {
         out.push(3);
         out.extend_from_slice(&applied_offset.to_be_bytes());
      }
      ReplicationMessage::Snapshot {
         epoch,
         offset,
         payload,
      } => {
         if payload.len() > MAX_FIELD {
            return Err(ReplicationCodecError::TooLarge);
         }
         out.push(4);
         out.extend_from_slice(&epoch.to_be_bytes());
         out.extend_from_slice(&offset.to_be_bytes());
         out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
         out.extend_from_slice(payload);
      }
      ReplicationMessage::Finish { offset } => {
         out.push(5);
         out.extend_from_slice(&offset.to_be_bytes());
      }
   }
   Ok(out)
}

pub fn decode_replication_message(
   input: &[u8],
) -> Result<ReplicationMessage, ReplicationCodecError> {
   if input.is_empty() {
      return Err(ReplicationCodecError::Truncated);
   }
   match input[0] {
      1 if input.len() == 33 => Ok(ReplicationMessage::Begin {
         epoch: u64::from_be_bytes(input[1..9].try_into().unwrap()),
         from_offset: u64::from_be_bytes(input[9..17].try_into().unwrap()),
         identity: input[17..33].try_into().unwrap(),
      }),
      2 => Ok(ReplicationMessage::Entry(Arc::new(decode_mutation(
         &input[1..],
      )?))),
      3 if input.len() == 9 => Ok(ReplicationMessage::Ack {
         applied_offset: u64::from_be_bytes(input[1..9].try_into().unwrap()),
      }),
      4 if input.len() >= 21 => {
         let length = u32::from_be_bytes(input[17..21].try_into().unwrap()) as usize;
         if length > MAX_FIELD || input.len() != 21 + length {
            return Err(ReplicationCodecError::Invalid);
         }
         Ok(ReplicationMessage::Snapshot {
            epoch: u64::from_be_bytes(input[1..9].try_into().unwrap()),
            offset: u64::from_be_bytes(input[9..17].try_into().unwrap()),
            payload: input[21..].to_vec(),
         })
      }
      5 if input.len() == 9 => Ok(ReplicationMessage::Finish {
         offset: u64::from_be_bytes(input[1..9].try_into().unwrap()),
      }),
      6 => Ok(ReplicationMessage::Entries(
         decode_mutation_batch(&input[1..])?
            .into_iter()
            .map(Arc::new)
            .collect(),
      )),
      _ => Err(ReplicationCodecError::Invalid),
   }
}

impl ReplicaApplier {
   pub fn new(applied_offset: u64) -> Self {
      Self { applied_offset }
   }
   pub fn applied_offset(&self) -> u64 {
      self.applied_offset
   }
   pub fn reset(&mut self, offset: u64) {
      self.applied_offset = offset;
   }
   pub fn apply<F>(&mut self, record: &MutationRecord, mut apply: F) -> Result<bool, ApplyError>
   where
      F: FnMut(&MutationRecord),
   {
      self.try_apply(record, |record| {
         apply(record);
         Ok(())
      })
   }

   pub fn try_apply<F>(&mut self, record: &MutationRecord, mut apply: F) -> Result<bool, ApplyError>
   where
      F: FnMut(&MutationRecord) -> Result<(), ApplyError>,
   {
      if record.offset <= self.applied_offset {
         return Ok(false);
      }
      if record.offset != self.applied_offset.saturating_add(1) {
         return Err(ApplyError::OffsetGap);
      }
      apply(record)?;
      self.applied_offset = record.offset;
      Ok(true)
   }
}

pub struct MutationLog {
   next_offset: u64,
   capacity: usize,
   bytes: usize,
   /// Shared records avoiding deep buffer copies on replication fan-out.
   records: VecDeque<Arc<MutationRecord>>,
}

/// Lightweight spinlock with yield fallback for uncontended per-thread logging.
pub struct SpinMutex<T> {
   state: AtomicU64,
   data: std::cell::UnsafeCell<T>,
}

unsafe impl<T: Send> Sync for SpinMutex<T> {}
unsafe impl<T: Send> Send for SpinMutex<T> {}

impl<T> SpinMutex<T> {
   pub fn new(data: T) -> Self {
      SpinMutex {
         state: AtomicU64::new(0),
         data: std::cell::UnsafeCell::new(data),
      }
   }
   #[inline]
   pub fn lock(&self) -> SpinGuard<'_, T> {
      let mut backoff = 1u32;
      loop {
         if self
            .state
            .compare_exchange_weak(0, 1, Ordering::Acquire, Ordering::Relaxed)
            .is_ok()
         {
            return SpinGuard { lock: self };
         }
         while self.state.load(Ordering::Relaxed) != 0 {
            for _ in 0..backoff {
               std::hint::spin_loop();
            }
            if backoff < 64 {
               backoff <<= 1;
            } else {
               std::thread::yield_now();
               backoff = 1;
            }
         }
      }
   }
}

pub struct SpinGuard<'a, T: 'a> {
   lock: &'a SpinMutex<T>,
}

impl<T> std::ops::Deref for SpinGuard<'_, T> {
   type Target = T;
   #[inline]
   fn deref(&self) -> &T {
      unsafe { &*self.lock.data.get() }
   }
}

impl<T> std::ops::DerefMut for SpinGuard<'_, T> {
   #[inline]
   fn deref_mut(&mut self) -> &mut T {
      unsafe { &mut *self.lock.data.get() }
   }
}

impl<T> Drop for SpinGuard<'_, T> {
   #[inline]
   fn drop(&mut self) {
      self.lock.state.store(0, Ordering::Release);
   }
}

#[derive(Clone)]
pub struct ReplicationCoordinator {
   state: Arc<Mutex<CoordinatorState>>,
   /// Set when the journal buffer holds entries; lets the per-loop flush
   /// skip the lock when nothing was appended.
   journal_dirty: Arc<std::sync::atomic::AtomicBool>,
}

struct CoordinatorState {
   log: MutationLog,
   journal: Option<ReplicationJournal>,
}

struct ReplicationJournal {
   file: std::fs::File,
   identity: [u8; 16],
   /// Buffered entries written in bulk before replica send (avoids per-write
   /// syscall under log lock while keeping journal ahead of replicas).
   pending: Vec<u8>,
   /// Highest offset whose entry is in `pending`.
   pending_through: u64,
   path: std::path::PathBuf,
   /// Bytes in `file`.
   written: u64,
}

/// Write the buffer out once it holds this much, regardless of readers.
const JOURNAL_BUFFER_BYTES: usize = 1 << 20;

impl ReplicationJournal {
   /// Opens the journal at `path` for appending, with a header if it is new.
   fn open(path: &std::path::Path, identity: [u8; 16]) -> std::io::Result<Self> {
      let mut file = std::fs::OpenOptions::new()
         .create(true)
         .append(true)
         .open(path)?;
      let mut written = file.metadata()?.len();
      if written == 0 {
         let mut header = Vec::with_capacity(JOURNAL_HEADER_LEN as usize);
         header.extend_from_slice(JOURNAL_MAGIC);
         header.push(JOURNAL_VERSION);
         header.extend_from_slice(&identity);
         file.write_all(&header)?;
         file.flush()?;
         written = JOURNAL_HEADER_LEN;
      }
      Ok(Self {
         file,
         identity,
         pending: Vec::new(),
         pending_through: 0,
         path: path.to_owned(),
         written,
      })
   }

   /// Starts a new file once this one alone covers all the log retains. The
   /// file before it is no longer needed then.
   fn rotate_if_full(&mut self) {
      if self.written < JOURNAL_SEGMENT_BYTES {
         return;
      }
      let next = std::fs::rename(&self.path, older_journal(&self.path))
         .and_then(|()| Self::open(&self.path, self.identity));
      match next {
         Ok(mut next) => {
            std::mem::swap(&mut self.file, &mut next.file);
            self.written = next.written;
         }
         // Goes on in the file that is open; tried again after as much more.
         Err(error) => {
            eprintln!("[cluster] cannot rotate the replication journal: {error}");
            self.written = 0;
         }
      }
   }

   fn write_pending(&mut self) {
      if self.pending.is_empty() {
         return;
      }
      let _ = self.file.write_all(&self.pending);
      self.written += self.pending.len() as u64;
      self.pending.clear();
      self.rotate_if_full();
      if self.pending.capacity() > 4 * JOURNAL_BUFFER_BYTES {
         self.pending.shrink_to(JOURNAL_BUFFER_BYTES);
      }
   }
}

impl Drop for ReplicationJournal {
   fn drop(&mut self) {
      self.write_pending();
   }
}

/// Wire length of [`encode_mutation`]'s fixed prefix.
const MUTATION_HEADER_LEN: usize = 27;

/// Expiry of a journaled delete that stands for a record too large to journal.
const PLACEHOLDER: u64 = u64::MAX;

/// A record no frame can carry; only a snapshot brings it to a replica.
pub(crate) fn is_oversized(record: &MutationRecord) -> bool {
   1 + mutation_wire_len(record) > crate::cluster::transport::codec::DEFAULT_MAX_PAYLOAD
}

/// Appends journal record as `u32 length || u32 crc || mutation || key || value`
/// to the journal's buffer; the length counts what the checksum covers.
fn write_journal_entry(journal: &mut ReplicationJournal, record: &MutationRecord) {
   let placeholder;
   let record = if is_oversized(record) {
      // Keeps restored offsets aligned; see `open_journal`.
      placeholder = MutationRecord {
         offset: record.offset,
         slot: record.slot,
         kind: MutationKind::Delete,
         key: record.key.get(..256).unwrap_or(&record.key).to_vec(),
         value: Vec::new(),
         expire_at_ms: Some(PLACEHOLDER),
      };
      &placeholder
   } else {
      record
   };
   let encoded_len = MUTATION_HEADER_LEN + record.key.len() + record.value.len();
   let out = &mut journal.pending;
   out.reserve(8 + encoded_len);
   out.extend_from_slice(&(encoded_len as u32).to_le_bytes());
   out.extend_from_slice(&[0; 4]);
   let start = out.len();
   out.extend_from_slice(&record.offset.to_be_bytes());
   out.extend_from_slice(&record.slot.value().to_be_bytes());
   out.push(record.kind as u8);
   out.extend_from_slice(&(record.key.len() as u32).to_be_bytes());
   out.extend_from_slice(&(record.value.len() as u32).to_be_bytes());
   out.extend_from_slice(&record.expire_at_ms.unwrap_or(0).to_be_bytes());
   out.extend_from_slice(&record.key);
   out.extend_from_slice(&record.value);
   let checksum = crc32fast::hash(&out[start..]);
   out[start - 4..start].copy_from_slice(&checksum.to_le_bytes());
   journal.pending_through = record.offset;
   if journal.pending.len() >= JOURNAL_BUFFER_BYTES {
      journal.write_pending();
   }
}

/// The replication log held for appending; offsets are assigned in append order.
pub struct AppendGuard<'a> {
   state: parking_lot::MutexGuard<'a, CoordinatorState>,
   journal_dirty: &'a std::sync::atomic::AtomicBool,
}

impl AppendGuard<'_> {
   pub fn append(&mut self, mut record: MutationRecord) -> Result<u64, LogError> {
      record.offset = self.state.log.next_offset();
      if let Some(journal) = self.state.journal.as_mut() {
         write_journal_entry(journal, &record);
         self.journal_dirty.store(true, Ordering::Release);
      }
      self.state.log.append(record)
   }
}

impl ReplicationCoordinator {
   pub fn new(capacity: usize) -> Self {
      Self {
         state: Arc::new(Mutex::new(CoordinatorState {
            log: MutationLog::new(capacity),
            journal: None,
         })),
         journal_dirty: Arc::new(std::sync::atomic::AtomicBool::new(false)),
      }
   }

   pub fn append(&self, record: MutationRecord) -> Result<u64, LogError> {
      self.lock_append().append(record)
   }

   /// Hold the log while the caller decides what to append, so the offset is
   /// assigned at a point where the caller's view of the key cannot change.
   pub fn lock_append(&self) -> AppendGuard<'_> {
      AppendGuard {
         state: self.state.lock(),
         journal_dirty: &self.journal_dirty,
      }
   }

   /// Forgets every record and the journal; offsets start over.
   pub fn restart(&self) {
      let mut state = self.state.lock();
      state.log = MutationLog::new(state.log.capacity);
      state.journal = None;
   }

   /// For a change that no record describes, such as `FLUSHALL`: replicas
   /// continue with a snapshot. Called with that change made.
   pub fn require_snapshot(&self) {
      let mut state = self.state.lock();
      let offset = state.log.next_offset();
      if let Some(journal) = state.journal.as_mut() {
         let placeholder = MutationRecord {
            offset,
            slot: Slot(0),
            kind: MutationKind::Delete,
            key: Vec::new(),
            value: Vec::new(),
            expire_at_ms: Some(PLACEHOLDER),
         };
         write_journal_entry(journal, &placeholder);
         self.journal_dirty.store(true, Ordering::Release);
      }
      state.log.skip_one();
   }

   pub fn replay_from(&self, offset: u64) -> Result<Vec<MutationRecord>, LogError> {
      let records: Vec<_> = {
         let mut state = self.state.lock();
         if let Some(journal) = state.journal.as_mut() {
            journal.write_pending();
         }
         let first = state.log.first_offset();
         if offset != 0 && offset < first {
            return Err(LogError::OffsetGap);
         }
         let skip = usize::try_from(offset.saturating_sub(first)).unwrap_or(usize::MAX);
         state.log.records.iter().skip(skip).cloned().collect()
      };
      Ok(records
         .into_iter()
         .map(|record| (*record).clone())
         .collect())
   }

   pub fn record_at(&self, offset: u64) -> Result<Option<Arc<MutationRecord>>, LogError> {
      let mut state = self.state.lock();
      // Journal write precedes replica send; the first read past the written prefix flushes the whole buffer in one syscall.
      if let Some(journal) = state.journal.as_mut()
         && offset <= journal.pending_through
         && !journal.pending.is_empty()
      {
         journal.write_pending();
      }
      if offset != 0 && offset < state.log.first_offset() {
         return Err(LogError::OffsetGap);
      }
      state.log.record_at(offset)
   }
   pub fn first_retained_offset(&self) -> u64 {
      self.state.lock().log.first_offset()
   }
   pub fn next_offset(&self) -> u64 {
      self.state.lock().log.next_offset()
   }
   pub fn len(&self) -> usize {
      self.state.lock().log.len()
   }
   pub fn is_empty(&self) -> bool {
      self.state.lock().log.is_empty()
   }
   pub fn appended_count(&self) -> u64 {
      self.next_offset() - 1
   }
   pub fn retained_capacity(&self) -> usize {
      self.state.lock().log.capacity
   }
   pub fn retained_bytes(&self) -> usize {
      self.state.lock().log.bytes()
   }
   pub fn retained_byte_limit(&self) -> usize {
      log_byte_limit()
   }

   /// Flushes buffered journal entries once per worker pass (before AOF writes)
   /// so the journal never lags the AOF with one syscall per batch.
   pub fn write_journal_buffer(&self) {
      if self.journal_dirty.swap(false, Ordering::AcqRel)
         && let Some(journal) = self.state.lock().journal.as_mut()
      {
         journal.write_pending();
      }
   }

   pub fn flush_journal(&self) {
      use std::os::unix::io::AsRawFd;
      if let Some(journal) = self.state.lock().journal.as_mut() {
         journal.write_pending();
         let _ = journal.file.flush();
         unsafe { libc::fsync(journal.file.as_raw_fd()) };
      }
   }

   pub fn identity(&self) -> Option<[u8; 16]> {
      self
         .state
         .lock()
         .journal
         .as_ref()
         .map(|journal| journal.identity)
   }

   /// Restores the log from the journal at `path` and goes on writing there.
   /// An existing journal keeps its own identity.
   pub fn open_journal(&self, path: &str, mut identity: [u8; 16]) -> std::io::Result<()> {
      let path = std::path::Path::new(path);
      // Every existing file, once all its records checked out, and whether offsets only rise.
      let mut existing_files = Vec::new();
      let (mut ordered, mut last) = (true, 0u64);
      for path in [older_journal(path), path.to_owned()] {
         if !path.exists() {
            continue;
         }
         let mut file = std::fs::File::open(path)?;
         let mut header = [0u8; JOURNAL_HEADER_LEN as usize];
         file.read_exact(&mut header)?;
         let existing: [u8; 16] = header[5..].try_into().unwrap();
         let known = identity == [0; 16]
            || if existing_files.is_empty() {
               same_journal_owner(&existing, &identity)
            } else {
               existing == identity
            };
         if &header[..4] != JOURNAL_MAGIC || header[4] != JOURNAL_VERSION || !known {
            return Err(std::io::Error::new(
               std::io::ErrorKind::InvalidData,
               "replication journal identity mismatch",
            ));
         }
         identity = existing;
         // Pass 1 checks every record and the offset order without keeping any.
         read_journal_records(&mut file, |record| {
            ordered &= record.offset >= last;
            last = record.offset;
         })?;
         existing_files.push(file);
      }
      let journal = ReplicationJournal::open(path, identity)?;
      let mut state = self.state.lock();
      let mut restore = |mut record: MutationRecord| {
         // The start of the log may be gone with an older file.
         state.log.advance_to(record.offset);
         record.offset = 0;
         if record.kind == MutationKind::Delete && record.expire_at_ms == Some(PLACEHOLDER) {
            // Stands for a change no record carries: older offsets need a snapshot.
            state.log.skip_one();
            return;
         }
         state
            .log
            .append(record)
            .expect("restore assigns fresh offsets");
      };
      if ordered {
         // Pass 2 feeds the log directly, so the files are never held whole.
         for mut file in existing_files {
            read_journal_records(&mut file, &mut restore)?;
         }
      } else {
         let mut restored = Vec::new();
         for mut file in existing_files {
            read_journal_records(&mut file, |record| restored.push(record))?;
         }
         restored.sort_by_key(|record| record.offset);
         restored.into_iter().for_each(&mut restore);
      }
      state.journal = Some(journal);
      Ok(())
   }
}

/// Whether the journal at `path` holds every change made since record `offset`,
/// so that the log can go on from it. `apply` gets each of those changes, up to
/// the first that is missing, damaged, or that no record describes.
pub(crate) fn replay_journal(
   path: &std::path::Path,
   identity: [u8; 16],
   offset: u64,
   mut apply: impl FnMut(&MutationRecord) -> bool,
) -> bool {
   let mut next = offset + 1;
   let (mut last, mut whole) = (0, true);
   for path in [older_journal(path), path.to_owned()] {
      let Ok(mut file) = std::fs::File::open(path) else {
         continue;
      };
      let mut header = [0u8; JOURNAL_HEADER_LEN as usize];
      whole &= file.read_exact(&mut header).is_ok()
         && &header[..4] == JOURNAL_MAGIC
         && header[4] == JOURNAL_VERSION
         && header[5..] == identity;
      if !whole {
         return false;
      }
      let read = read_journal_records(&mut file, |record| {
         last = record.offset;
         if !whole || record.offset < next {
            return;
         }
         let described =
            record.kind != MutationKind::Delete || record.expire_at_ms != Some(PLACEHOLDER);
         whole = record.offset == next && described && apply(&record);
         next += 1;
      });
      whole &= read.is_ok();
      if !whole {
         return false;
      }
   }
   last >= offset
}

const JOURNAL_HEADER_LEN: u64 = 21;
const JOURNAL_MAGIC: &[u8; 4] = b"FLRJ";
/// Version 1 had no checksums; its journals are not continued.
const JOURNAL_VERSION: u8 = 2;

/// A record takes more memory than journal space, so a file this long holds
/// everything the log retains.
const JOURNAL_SEGMENT_BYTES: u64 = if cfg!(test) {
   64 * 1024
} else {
   MAX_LOG_BYTES as u64
};

/// Where the journal file before the current one is kept.
pub(crate) fn older_journal(path: &std::path::Path) -> std::path::PathBuf {
   let mut name = path.as_os_str().to_owned();
   name.push(".1");
   name.into()
}

/// Whether a journal is one of the same node and epoch. Bytes 4 to 8 tell
/// apart journals the node started from nothing.
fn same_journal_owner(a: &[u8; 16], b: &[u8; 16]) -> bool {
   a[..4] == b[..4] && a[8..] == b[8..]
}

/// Largest record the journal reader accepts: a frame's payload bound, which every
/// record the writer journals fits in (larger ones are written as placeholders).
const JOURNAL_MAX_RECORD: usize = crate::cluster::transport::codec::DEFAULT_MAX_PAYLOAD;

/// Rejects oversized records before allocating; truncated payload fails with
/// `UnexpectedEof`, whereas a truncated length prefix ends the read cleanly.
fn read_journal_records(
   file: &mut std::fs::File,
   mut each: impl FnMut(MutationRecord),
) -> std::io::Result<()> {
   std::io::Seek::seek(file, std::io::SeekFrom::Start(JOURNAL_HEADER_LEN))?;
   let mut reader = std::io::BufReader::with_capacity(64 * 1024, file);
   let mut payload = Vec::new();
   loop {
      let mut length = [0u8; 4];
      match reader.read_exact(&mut length) {
         Ok(()) => {}
         Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(()),
         Err(error) => return Err(error),
      }
      let length = u32::from_le_bytes(length) as usize;
      if length > JOURNAL_MAX_RECORD {
         return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "oversized replication journal record",
         ));
      }
      let mut checksum = [0u8; 4];
      reader.read_exact(&mut checksum)?;
      // The buffer grows with the bytes actually present, not with the declared size.
      payload.clear();
      payload.reserve(length.min(64 * 1024));
      (&mut reader)
         .take(length as u64)
         .read_to_end(&mut payload)?;
      if payload.len() < length {
         return Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "failed to fill whole buffer",
         ));
      }
      if crc32fast::hash(&payload).to_le_bytes() != checksum {
         return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "damaged replication journal record",
         ));
      }
      each(decode_mutation(&payload).map_err(|_| {
         std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "invalid replication journal record",
         )
      })?);
   }
}

impl MutationLog {
   fn first_offset(&self) -> u64 {
      self
         .records
         .front()
         .map_or(self.next_offset, |record| record.offset)
   }
   pub fn new(capacity: usize) -> Self {
      let capacity = capacity.max(1);
      Self {
         next_offset: 1,
         capacity,
         bytes: 0,
         records: VecDeque::new(),
      }
   }
   pub fn append(&mut self, mut record: MutationRecord) -> Result<u64, LogError> {
      if record.offset != 0 && record.offset < self.next_offset {
         return Err(LogError::OffsetRegression);
      }
      record.offset = self.next_offset;
      self.next_offset = self.next_offset.saturating_add(1);
      self.bytes = self.bytes.saturating_add(record_memory_bytes(&record));
      self.records.push_back(Arc::new(record));
      while self.records.len() > self.capacity || self.bytes > log_byte_limit() {
         if let Some(old) = self.records.pop_front() {
            self.bytes = self.bytes.saturating_sub(record_memory_bytes(&old));
         } else {
            break;
         }
      }
      Ok(self.next_offset - 1)
   }
   /// Makes `offset` the next one, if it is ahead; older offsets are gone.
   fn advance_to(&mut self, offset: u64) {
      if offset > self.next_offset {
         self.records.clear();
         self.bytes = 0;
         self.next_offset = offset;
      }
   }
   /// Consumes one offset and drops everything up to it.
   fn skip_one(&mut self) {
      self.records.clear();
      self.bytes = 0;
      self.next_offset = self.next_offset.saturating_add(1);
   }
   pub fn replay_from(&self, offset: u64) -> Result<Vec<MutationRecord>, LogError> {
      let first = self
         .records
         .front()
         .map_or(self.next_offset, |record| record.offset);
      if offset != 0 && offset < first {
         return Err(LogError::OffsetGap);
      }
      Ok(self
         .records
         .iter()
         .filter(|record| record.offset >= offset.max(1))
         .map(|record| MutationRecord::clone(record))
         .collect())
   }
   pub fn record_at(&self, offset: u64) -> Result<Option<Arc<MutationRecord>>, LogError> {
      let Some(front) = self.records.front() else {
         return if offset != 0 && offset < self.next_offset {
            Err(LogError::OffsetGap)
         } else {
            Ok(None)
         };
      };
      let first = front.offset;
      if offset != 0 && offset < first {
         return Err(LogError::OffsetGap);
      }
      let offset = offset.max(1);
      if offset < first {
         return Ok(None);
      }
      // O(1) arithmetic offset lookup sharing retained record Arc.
      Ok(self.records.get((offset - first) as usize).map(Arc::clone))
   }
   pub fn next_offset(&self) -> u64 {
      self.next_offset
   }
   pub fn len(&self) -> usize {
      self.records.len()
   }
   pub fn bytes(&self) -> usize {
      self.bytes
   }
   pub fn is_empty(&self) -> bool {
      self.records.is_empty()
   }
}

#[inline]
fn record_memory_bytes(record: &MutationRecord) -> usize {
   record
      .key
      .capacity()
      .saturating_add(record.value.capacity())
      .saturating_add(std::mem::size_of::<MutationRecord>())
}

#[inline]
pub fn encode_mutation_to_buf(
   record: &MutationRecord,
   out: &mut Vec<u8>,
) -> Result<(), ReplicationCodecError> {
   if record.key.len() > MAX_FIELD || record.value.len() > MAX_FIELD {
      return Err(ReplicationCodecError::TooLarge);
   }
   out.reserve(MUTATION_HEADER_LEN + record.key.len() + record.value.len());
   out.extend_from_slice(&record.offset.to_be_bytes());
   out.extend_from_slice(&record.slot.value().to_be_bytes());
   out.push(record.kind as u8);
   out.extend_from_slice(&(record.key.len() as u32).to_be_bytes());
   out.extend_from_slice(&(record.value.len() as u32).to_be_bytes());
   out.extend_from_slice(&record.expire_at_ms.unwrap_or(0).to_be_bytes());
   out.extend_from_slice(&record.key);
   out.extend_from_slice(&record.value);
   Ok(())
}

/// Encoded size of one mutation, as carried in replication frames.
pub fn mutation_wire_len(record: &MutationRecord) -> usize {
   MUTATION_HEADER_LEN + record.key.len() + record.value.len()
}

pub fn encode_mutation(record: &MutationRecord) -> Result<Vec<u8>, ReplicationCodecError> {
   if record.key.len() > MAX_FIELD || record.value.len() > MAX_FIELD {
      return Err(ReplicationCodecError::TooLarge);
   }
   let mut out = Vec::with_capacity(MUTATION_HEADER_LEN + record.key.len() + record.value.len());
   encode_mutation_to_buf(record, &mut out)?;
   Ok(out)
}

/// Migration chunks carry a count followed by length-prefixed mutations, so a
/// whole batch costs one network round trip instead of one per key.
pub fn encode_mutation_batch(records: &[MutationRecord]) -> Result<Vec<u8>, ReplicationCodecError> {
   let total_len = records.iter().fold(4usize, |acc, r| {
      acc + 4 + MUTATION_HEADER_LEN + r.key.len() + r.value.len()
   });
   let mut out = Vec::with_capacity(total_len);
   out.extend_from_slice(&(records.len() as u32).to_be_bytes());
   for record in records {
      let record_len = MUTATION_HEADER_LEN + record.key.len() + record.value.len();
      out.extend_from_slice(&(record_len as u32).to_be_bytes());
      encode_mutation_to_buf(record, &mut out)?;
   }
   Ok(out)
}

pub fn decode_mutation_batch(input: &[u8]) -> Result<Vec<MutationRecord>, ReplicationCodecError> {
   if input.len() < 4 {
      return Err(ReplicationCodecError::Truncated);
   }
   let count = u32::from_be_bytes(input[..4].try_into().unwrap()) as usize;
   // Guard against corrupt or malicious batch length amplification.
   if count > (1 << 20) || count > (input.len() - 4) / (4 + MUTATION_HEADER_LEN) {
      return Err(ReplicationCodecError::Invalid);
   }
   let mut rest = &input[4..];
   let mut records = Vec::with_capacity(count);
   for _ in 0..count {
      let length = u32::from_be_bytes(take(&mut rest, 4)?.try_into().unwrap()) as usize;
      if length > MAX_FIELD.saturating_mul(2).saturating_add(64) {
         return Err(ReplicationCodecError::TooLarge);
      }
      records.push(decode_mutation(take(&mut rest, length)?)?);
   }
   if !rest.is_empty() {
      return Err(ReplicationCodecError::Invalid);
   }
   Ok(records)
}

/// Snapshot chunks are built directly into their wire form to avoid copying
/// the payload twice (message body, then frame).
pub fn encode_snapshot(
   epoch: u64,
   offset: u64,
   payload: &[u8],
) -> Result<Vec<u8>, ReplicationCodecError> {
   if payload.len() > MAX_FIELD {
      return Err(ReplicationCodecError::TooLarge);
   }
   let mut out = Vec::with_capacity(21 + payload.len());
   out.push(4);
   out.extend_from_slice(&epoch.to_be_bytes());
   out.extend_from_slice(&offset.to_be_bytes());
   out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
   out.extend_from_slice(payload);
   Ok(out)
}

pub fn decode_mutation(mut input: &[u8]) -> Result<MutationRecord, ReplicationCodecError> {
   let offset = u64::from_be_bytes(take(&mut input, 8)?.try_into().unwrap());
   let slot = Slot::new(u16::from_be_bytes(take(&mut input, 2)?.try_into().unwrap()))
      .ok_or(ReplicationCodecError::Invalid)?;
   let kind = match take(&mut input, 1)?[0] {
      1 => MutationKind::Set,
      2 => MutationKind::Delete,
      3 => MutationKind::Expire,
      4 => MutationKind::Replace,
      _ => return Err(ReplicationCodecError::Invalid),
   };
   let key_len = u32::from_be_bytes(take(&mut input, 4)?.try_into().unwrap()) as usize;
   let value_len = u32::from_be_bytes(take(&mut input, 4)?.try_into().unwrap()) as usize;
   let expire = u64::from_be_bytes(take(&mut input, 8)?.try_into().unwrap());
   if key_len > MAX_FIELD || value_len > MAX_FIELD {
      return Err(ReplicationCodecError::TooLarge);
   }
   let key = take(&mut input, key_len)?.to_vec();
   let value = take(&mut input, value_len)?.to_vec();
   if !input.is_empty()
      || (matches!(kind, MutationKind::Delete | MutationKind::Expire) && !value.is_empty())
   {
      return Err(ReplicationCodecError::Invalid);
   }
   Ok(MutationRecord {
      offset,
      slot,
      kind,
      key,
      value,
      expire_at_ms: (expire != 0).then_some(expire),
   })
}

fn take<'a>(input: &mut &'a [u8], size: usize) -> Result<&'a [u8], ReplicationCodecError> {
   if input.len() < size {
      return Err(ReplicationCodecError::Truncated);
   }
   let (part, rest) = input.split_at(size);
   *input = rest;
   Ok(part)
}

#[cfg(test)]
mod tests {
   use super::*;
   #[test]
   fn interleaved_writers_return_the_requested_offsets() {
      let log = ReplicationCoordinator::new(10);
      let append = |value| {
         log.append(MutationRecord::replace(Slot(0), vec![1], vec![value], None))
            .unwrap()
      };
      assert_eq!(append(1), 1);
      std::thread::scope(|s| assert_eq!(s.spawn(|| append(2)).join().unwrap(), 2));
      assert_eq!(append(3), 3);
      for i in 1..=3 {
         let record = log.record_at(i).unwrap().unwrap();
         assert_eq!((record.offset, record.value[0]), (i, i as u8));
      }
   }

   fn peak_rss_kib() -> u64 {
      let status = std::fs::read_to_string("/proc/self/status").unwrap();
      let line = status.lines().find(|l| l.starts_with("VmHWM:")).unwrap();
      line.split_whitespace().nth(1).unwrap().parse().unwrap()
   }

   /// `FYRO_JOURNAL_PEAK=<dir> cargo test -- --ignored journal_reopen_peak --nocapture`
   #[test]
   #[ignore]
   fn journal_reopen_peak() {
      let dir = std::env::var("FYRO_JOURNAL_PEAK").expect("set FYRO_JOURNAL_PEAK to a directory");
      let path = format!("{dir}/peak-{}.journal", std::process::id());
      let writer = ReplicationCoordinator::new(10_000_000);
      writer.open_journal(&path, [5; 16]).unwrap();
      for i in 0..300_000u32 {
         writer
            .append(MutationRecord::replace(
               Slot(1),
               i.to_be_bytes().to_vec(),
               vec![7; 1024],
               None,
            ))
            .unwrap();
      }
      writer.flush_journal();
      drop(writer);
      let file_mib = std::fs::metadata(&path).unwrap().len() >> 20;
      let before = peak_rss_kib();
      let reopened = ReplicationCoordinator::new(10_000_000);
      reopened.open_journal(&path, [5; 16]).unwrap();
      println!(
         "journal {file_mib} MiB, retained {} MiB, peak RSS before reopen {} MiB, after {} MiB",
         reopened.retained_bytes() >> 20,
         before >> 10,
         peak_rss_kib() >> 10
      );
      assert_eq!(reopened.next_offset(), 300_001);
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn journal_with_records_out_of_offset_order_still_restores_sorted() {
      let path =
         std::env::temp_dir().join(format!("fyrodb-journal-order-{}.log", std::process::id()));
      let path_str = path.to_str().unwrap().to_owned();
      let mut bytes = b"FLRJ\x02".to_vec();
      bytes.extend_from_slice(&[4; 16]);
      let mut journal = ReplicationJournal::open(&path, [4; 16]).unwrap();
      for offset in [3u64, 1, 2] {
         let mut record =
            MutationRecord::replace(Slot(1), vec![b'k', offset as u8], vec![offset as u8], None);
         record.offset = offset;
         write_journal_entry(&mut journal, &record);
      }
      bytes.extend_from_slice(&journal.pending);
      journal.pending.clear();
      std::fs::write(&path, &bytes).unwrap();
      let restored = ReplicationCoordinator::new(8);
      restored.open_journal(&path_str, [4; 16]).unwrap();
      let values: Vec<u8> = (1..=3)
         .map(|i| restored.record_at(i).unwrap().unwrap().value[0])
         .collect();
      assert_eq!(values, [1, 2, 3]);
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn a_long_journal_is_split_and_the_older_part_replaced() {
      let path =
         std::env::temp_dir().join(format!("fyrodb-journal-split-{}.log", std::process::id()));
      let older = older_journal(&path);
      let path_str = path.to_str().unwrap();
      let _ = std::fs::remove_file(&path);
      let _ = std::fs::remove_file(&older);
      let log = ReplicationCoordinator::new(16);
      log.open_journal(path_str, [2; 16]).unwrap();
      let count = 10 * JOURNAL_SEGMENT_BYTES / 1000;
      for i in 1..=count {
         let key = i.to_be_bytes().to_vec();
         log.append(MutationRecord::replace(Slot(1), key, vec![7; 1000], None))
            .unwrap();
         log.write_journal_buffer();
      }
      let size = |path: &std::path::Path| std::fs::metadata(path).unwrap().len();
      assert!(size(&path) + size(&older) < 3 * JOURNAL_SEGMENT_BYTES);
      drop(log);

      let restored = ReplicationCoordinator::new(16);
      // The part that tells apart two journals of one node may differ.
      let mut identity = [2; 16];
      identity[4..8].fill(9);
      restored.open_journal(path_str, identity).unwrap();
      assert_eq!(restored.identity(), Some([2; 16]));
      assert_eq!(restored.next_offset(), count + 1, "offsets go on");
      let last = restored.record_at(count).unwrap().unwrap();
      assert_eq!(last.key, count.to_be_bytes());
      assert_eq!(restored.record_at(1), Err(LogError::OffsetGap));
      let _ = std::fs::remove_file(&path);
      let _ = std::fs::remove_file(&older);
   }

   #[test]
   fn a_change_without_a_record_asks_every_replica_for_a_snapshot() {
      let path =
         std::env::temp_dir().join(format!("fyrodb-journal-flush-{}.log", std::process::id()));
      let path_str = path.to_str().unwrap();
      let _ = std::fs::remove_file(&path);
      let record = || MutationRecord::replace(Slot(1), b"k".to_vec(), b"v".to_vec(), None);
      let log = ReplicationCoordinator::new(16);
      log.open_journal(path_str, [2; 16]).unwrap();
      log.append(record()).unwrap();
      log.require_snapshot();
      assert_eq!(log.record_at(2), Err(LogError::OffsetGap));
      assert_eq!(log.record_at(3), Ok(None), "and is then up to date");
      assert_eq!(log.append(record()), Ok(3));
      drop(log);
      let restored = ReplicationCoordinator::new(16);
      restored.open_journal(path_str, [2; 16]).unwrap();
      assert_eq!(restored.record_at(2), Err(LogError::OffsetGap));
      assert_eq!(restored.record_at(3).unwrap().unwrap().key, b"k");
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn a_torn_journal_tail_is_not_truncated_and_a_torn_payload_fails_open() {
      let path =
         std::env::temp_dir().join(format!("fyrodb-journal-torn-{}.log", std::process::id()));
      let path_str = path.to_str().unwrap().to_owned();
      let record = |tag: u8| MutationRecord::replace(Slot(1), vec![b'k', tag], vec![tag; 8], None);
      // (bytes left behind by the crash, whether the journal still opens)
      let cases: [(&[u8], bool); 4] = [
         (&[0x2a], true),
         (&[0x2a, 0, 0], true),
         (b"\x2a\0\0\0\x01\x02", false),
         (b"\x2a\0\0\0", false),
      ];
      for (torn, opens) in cases {
         let _ = std::fs::remove_file(&path);
         let first = ReplicationCoordinator::new(16);
         first.open_journal(&path_str, [6; 16]).unwrap();
         first.append(record(1)).unwrap();
         first.flush_journal();
         drop(first);
         let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
         file.write_all(torn).unwrap();
         drop(file);
         let torn_len = std::fs::metadata(&path).unwrap().len();

         let second = ReplicationCoordinator::new(16);
         let result = second.open_journal(&path_str, [6; 16]);
         if opens {
            result.unwrap();
            assert_eq!(second.next_offset(), 2, "the torn bytes are not a record");
         } else {
            let error = result.unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::UnexpectedEof);
            assert_eq!(error.to_string(), "failed to fill whole buffer");
         }
         assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            torn_len,
            "the torn tail is left in place"
         );
      }
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn journal_is_written_in_bulk_before_any_entry_reaches_a_replica() {
      let path = std::env::temp_dir().join(format!(
         "fyrodb-journal-bulk-{}-{}.log",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let coordinator = ReplicationCoordinator::new(64);
      coordinator.open_journal(&path_str, [3; 16]).unwrap();
      let header = std::fs::metadata(&path).unwrap().len();
      for i in 0..10u8 {
         coordinator
            .append(MutationRecord::replace(
               Slot(1),
               vec![b'k', i],
               vec![i; 8],
               None,
            ))
            .unwrap();
      }
      assert_eq!(
         std::fs::metadata(&path).unwrap().len(),
         header,
         "appends are buffered, not one syscall each"
      );
      // The replication sender's first read writes every buffered entry.
      assert!(coordinator.record_at(1).unwrap().is_some());
      let entry = 8 + MUTATION_HEADER_LEN + 2 + 8;
      assert_eq!(
         std::fs::metadata(&path).unwrap().len(),
         header + 10 * entry as u64
      );
      drop(coordinator);
      let reopened = ReplicationCoordinator::new(64);
      reopened.open_journal(&path_str, [3; 16]).unwrap();
      assert_eq!(reopened.next_offset(), 11, "all ten entries replay");
      let _ = std::fs::remove_file(&path);
   }

   #[test]
   fn entry_batches_round_trip_in_order_and_reject_corruption() {
      let records: Vec<Arc<MutationRecord>> = (1..=300u64)
         .map(|offset| {
            let delete = offset % 3 == 0;
            Arc::new(MutationRecord {
               offset,
               slot: Slot((offset % 16384) as u16),
               kind: if delete {
                  MutationKind::Delete
               } else {
                  MutationKind::Set
               },
               key: format!("key:{offset}").into_bytes(),
               // Deletes carry no value on the wire.
               value: if delete {
                  Vec::new()
               } else {
                  vec![offset as u8; (offset % 7) as usize]
               },
               expire_at_ms: (!delete && offset % 5 == 0).then_some(offset * 1000),
            })
         })
         .collect();
      let bytes =
         encode_replication_message(&ReplicationMessage::Entries(records.clone())).unwrap();
      let Ok(ReplicationMessage::Entries(decoded)) = decode_replication_message(&bytes) else {
         panic!("batch did not decode");
      };
      assert_eq!(decoded, records);
      assert!(decode_replication_message(&bytes[..bytes.len() - 1]).is_err());
      // A count that claims more records than the frame can hold is refused
      // before anything is allocated.
      let mut lying = bytes.clone();
      lying[1..5].copy_from_slice(&u32::MAX.to_be_bytes());
      assert!(decode_replication_message(&lying).is_err());
   }

   #[test]
   fn mutation_round_trip_and_validation() {
      let record = MutationRecord {
         offset: 9,
         slot: Slot(42),
         kind: MutationKind::Set,
         key: b"key".to_vec(),
         value: b"value".to_vec(),
         expire_at_ms: Some(123),
      };
      let bytes = encode_mutation(&record).unwrap();
      assert_eq!(decode_mutation(&bytes).unwrap(), record);
      assert!(matches!(
         decode_mutation(&bytes[..bytes.len() - 1]),
         Err(ReplicationCodecError::Truncated)
      ));
   }

   #[test]
   fn mutation_batches_round_trip_and_reject_impossible_counts() {
      let records: Vec<MutationRecord> = (0..3)
         .map(|index| MutationRecord {
            offset: index + 1,
            slot: Slot(1),
            kind: MutationKind::Replace,
            key: format!("k{index}").into_bytes(),
            value: vec![index as u8; 64],
            expire_at_ms: None,
         })
         .collect();
      let batch = encode_mutation_batch(&records).unwrap();
      assert_eq!(decode_mutation_batch(&batch).unwrap(), records);

      // A count that cannot fit in the frame must be rejected before the
      // decoder reserves any memory for it.
      let mut bogus = 1_000_000u32.to_be_bytes().to_vec();
      assert!(matches!(
         decode_mutation_batch(&bogus),
         Err(ReplicationCodecError::Invalid)
      ));
      bogus.extend_from_slice(&batch[4..]);
      assert!(matches!(
         decode_mutation_batch(&bogus),
         Err(ReplicationCodecError::Invalid)
      ));
   }

   #[test]
   fn journal_entries_use_the_replication_wire_format_and_replay() {
      let path = std::env::temp_dir().join(format!(
         "fyrodb-journal-{}-{}.log",
         std::process::id(),
         std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
      ));
      let path_str = path.to_str().unwrap().to_owned();
      let record = MutationRecord {
         offset: 0,
         slot: Slot(42),
         kind: MutationKind::Replace,
         key: b"key".to_vec(),
         value: b"value".to_vec(),
         expire_at_ms: Some(123),
      };
      let expected = {
         let coordinator = ReplicationCoordinator::new(16);
         coordinator.open_journal(&path_str, [9; 16]).unwrap();
         assert_eq!(coordinator.append(record.clone()).unwrap(), 1);
         coordinator.flush_journal();
         let mut expected = record;
         expected.offset = 1;
         encode_mutation(&expected).unwrap()
      };
      // The journal is the 21-byte header followed by the length and checksum
      // of one mutation that must match the replication wire encoding byte for byte.
      let bytes = std::fs::read(&path).unwrap();
      let body = &bytes[21..];
      assert_eq!(
         u32::from_le_bytes(body[..4].try_into().unwrap()) as usize,
         expected.len()
      );
      assert_eq!(body[4..8], crc32fast::hash(&expected).to_le_bytes());
      assert_eq!(&body[8..], &expected[..]);

      let reopened = ReplicationCoordinator::new(16);
      reopened.open_journal(&path_str, [9; 16]).unwrap();
      assert_eq!(reopened.next_offset(), 2);
      let replayed = reopened.replay_from(1).unwrap();
      assert_eq!(replayed.len(), 1);
      assert_eq!(replayed[0].offset, 1);
      assert_eq!(replayed[0].slot, Slot(42));
      assert_eq!(replayed[0].key, b"key");
      assert_eq!(replayed[0].value, b"value");
      assert_eq!(replayed[0].expire_at_ms, Some(123));
      let _ = std::fs::remove_file(path);
   }

   #[test]
   fn log_assigns_offsets_and_reports_retention_gaps() {
      let mut log = MutationLog::new(2);
      let record = || MutationRecord {
         offset: 0,
         slot: Slot(1),
         kind: MutationKind::Delete,
         key: b"k".to_vec(),
         value: Vec::new(),
         expire_at_ms: None,
      };
      assert_eq!(log.append(record()).unwrap(), 1);
      assert_eq!(log.append(record()).unwrap(), 2);
      assert_eq!(log.append(record()).unwrap(), 3);
      assert_eq!(log.replay_from(2).unwrap().len(), 2);
      assert_eq!(log.replay_from(1), Err(LogError::OffsetGap));
      // Retained entries resolve by arithmetic; evicted and future ones do not.
      assert_eq!(log.record_at(2).unwrap().unwrap().offset, 2);
      assert_eq!(log.record_at(3).unwrap().unwrap().offset, 3);
      assert!(log.record_at(4).unwrap().is_none());
      // Offset 0 means "from the beginning"; the first retained entry is 2.
      assert!(log.record_at(0).unwrap().is_none());
      assert_eq!(log.record_at(1), Err(LogError::OffsetGap));
   }

   #[test]
   fn log_has_a_byte_bound_for_large_values() {
      let mut log = MutationLog::new(100);
      let record = MutationRecord {
         offset: 0,
         slot: Slot(1),
         kind: MutationKind::Set,
         key: b"k".to_vec(),
         value: vec![b'x'; 16 * 1024 * 1024],
         expire_at_ms: None,
      };
      for _ in 0..8 {
         log.append(record.clone()).unwrap();
      }
      assert!(log.len() < 8);
      assert!(log.replay_from(1).is_err());
   }

   #[test]
   fn replica_apply_is_idempotent_and_rejects_gaps() {
      let mut applier = ReplicaApplier::new(0);
      let record = |offset| MutationRecord {
         offset,
         slot: Slot(1),
         kind: MutationKind::Delete,
         key: b"k".to_vec(),
         value: Vec::new(),
         expire_at_ms: None,
      };
      let mut applied = 0;
      assert!(applier.apply(&record(1), |_| applied += 1).unwrap());
      assert!(!applier.apply(&record(1), |_| applied += 1).unwrap());
      assert_eq!(
         applier.apply(&record(3), |_| applied += 1),
         Err(ApplyError::OffsetGap)
      );
      assert_eq!(applied, 1);
   }

   #[test]
   fn stream_enforces_order_and_offsets() {
      let mut stream = ReplicationStream::new();
      assert_eq!(
         stream.apply(&ReplicationMessage::Entry(Arc::new(MutationRecord {
            offset: 1,
            slot: Slot(1),
            kind: MutationKind::Delete,
            key: b"k".to_vec(),
            value: Vec::new(),
            expire_at_ms: None
         }))),
         Err(StreamError::NotStarted)
      );
      stream.begin(3, 1).unwrap();
      let record = MutationRecord {
         offset: 1,
         slot: Slot(1),
         kind: MutationKind::Delete,
         key: b"k".to_vec(),
         value: Vec::new(),
         expire_at_ms: None,
      };
      stream.entry(&record).unwrap();
      assert!(stream.ack(1).is_ok());
      stream.finish(1).unwrap();
      assert_eq!(stream.finish(1), Err(StreamError::InvalidAck));
   }

   #[test]
   fn coordinator_shares_bounded_primary_log() {
      let coordinator = ReplicationCoordinator::new(2);
      let record = MutationRecord {
         offset: 0,
         slot: Slot(1),
         kind: MutationKind::Delete,
         key: b"k".to_vec(),
         value: Vec::new(),
         expire_at_ms: None,
      };
      assert_eq!(coordinator.append(record.clone()).unwrap(), 1);
      assert_eq!(coordinator.append(record).unwrap(), 2);
      assert_eq!(coordinator.len(), 2);
      assert_eq!(coordinator.replay_from(1).unwrap().len(), 2);
      assert_eq!(coordinator.appended_count(), 2);
      assert_eq!(coordinator.retained_capacity(), 2);
   }
}
