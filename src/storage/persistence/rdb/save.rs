use super::*;
use crate::cluster::SaveNeed;

fn write_record<W: Write>(w: &mut W, key: &str, val: &StoreValue) -> io::Result<()> {
   let ttl_ms = val.expires_ms;
   let write_head = |w: &mut W, ty: u8| -> io::Result<()> {
      let mut head_buf = [0u8; 13];
      head_buf[0] = ty;
      head_buf[1..9].copy_from_slice(&ttl_ms.to_le_bytes());
      head_buf[9..13].copy_from_slice(&(key.len() as u32).to_le_bytes());
      w.write_all(&head_buf)?;
      w.write_all(key.as_bytes())
   };
   if let Some(ty) = ext_record_type(&val.value) {
      write_head(w, ty)?;
      return write_ext_payload(w, &val.value);
   }
   match &val.value {
      FyroDB::String(s) => {
         write_head(w, TYPE_STRING)?;
         write_bytes(w, s.as_bytes())
      }
      FyroDB::Hash(h) => {
         write_head(w, TYPE_HASH)?;
         write_u32(w, h.len() as u32)?;
         for (f, v) in h.iter() {
            write_bytes(w, f.as_bytes())?;
            write_bytes(w, v.as_bytes())?;
         }
         Ok(())
      }
      FyroDB::List(l) => {
         write_head(w, TYPE_LIST)?;
         write_u32(w, l.len() as u32)?;
         for item in l.iter() {
            write_bytes(w, item.as_bytes())?;
         }
         Ok(())
      }
      FyroDB::Set(s) => {
         write_head(w, TYPE_SET)?;
         write_u32(w, s.len() as u32)?;
         let mut int_buf = [0u8; 20];
         for member in s.iter() {
            match member {
               crate::storage::value::SetMemberRef::String(sm) => write_bytes(w, sm.as_bytes())?,
               crate::storage::value::SetMemberRef::Integer(n) => {
                  let s = crate::utils::int_format::write_i64_to(&mut int_buf, n);
                  write_bytes(w, s.as_bytes())?;
               }
            }
         }
         Ok(())
      }
      FyroDB::ZSet(z) => {
         write_head(w, TYPE_ZSET)?;
         write_u32(w, z.len() as u32)?;
         for entry in z.iter() {
            write_bytes(w, entry.member.as_bytes())?;
            write_u64(w, entry.score.to_bits())?;
         }
         Ok(())
      }
      FyroDB::Json(j) => {
         write_head(w, TYPE_JSON)?;
         write_bytes(w, j.as_bytes())
      }
      FyroDB::Stream(s) => {
         write_head(w, TYPE_STREAM2)?;
         write_stream(w, s)
      }
      FyroDB::VectorSet(_) | FyroDB::Sketch(_) => {
         unreachable!("extension values are written by write_ext_payload")
      }
   }
}

static SAVE_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
/// Unix time of the last snapshot that succeeded; before any, of the start.
static LAST_SAVE: AtomicU64 = AtomicU64::new(0);
static LAST_SAVE_FAILED: AtomicBool = AtomicBool::new(false);

fn unix_seconds() -> u64 {
   let now = std::time::SystemTime::now();
   now.duration_since(std::time::UNIX_EPOCH)
      .map_or(0, |since| since.as_secs())
}

pub fn last_save() -> u64 {
   match LAST_SAVE.load(Ordering::Relaxed) {
      0 => {
         let _ =
            LAST_SAVE.compare_exchange(0, unix_seconds(), Ordering::Relaxed, Ordering::Relaxed);
         LAST_SAVE.load(Ordering::Relaxed)
      }
      at => at,
   }
}

pub fn last_save_failed() -> bool {
   LAST_SAVE_FAILED.load(Ordering::Relaxed)
}

pub fn note_save_result(ok: bool) {
   LAST_SAVE_FAILED.store(!ok, Ordering::Relaxed);
   if ok {
      LAST_SAVE.store(unix_seconds(), Ordering::Relaxed);
   }
}

struct SnapshotGuard<'a>(&'a Store);

impl Drop for SnapshotGuard<'_> {
   fn drop(&mut self) {
      self.0.data.end_snapshot();
   }
}

fn write_keyspace(
   w: &mut impl Write,
   store: &Store,
   boundary: crate::storage::store::CommandGuard<'_>,
   on_begin: impl FnOnce() -> Option<u64>,
) -> io::Result<Option<u64>> {
   let side: std::sync::Arc<parking_lot::Mutex<Vec<u8>>> = Default::default();
   let sink_buf = std::sync::Arc::clone(&side);
   let sink: customhash::SnapSink<StoreValue> =
      std::sync::Arc::new(move |k: &str, v: &StoreValue| {
         if !v.is_expired() {
            let _ = write_record(&mut *sink_buf.lock(), k, v);
         }
      });
   // A snapshot must not split a multi-key task operation.
   let boards = store.ai().lock_all_boards();
   // No writer may append to a list between taking the copy-on-write
   // snapshot and sampling the log sequence. Release before doing any I/O.
   let pause = crate::storage::persistence::aof::enabled().then(|| store.data.read_epoch());
   if !store.data.begin_snapshot(sink) {
      return Err(io::Error::other("snapshot already in progress"));
   }
   let guard = SnapshotGuard(store);
   let floor = on_begin();
   drop(pause);
   drop(boards);
   drop(boundary);
   for shard in 0..store.data.shard_count() {
      let mut result = Ok(());
      store.data.snapshot_shard(shard, |k, v| {
         if result.is_ok() && !v.is_expired() {
            result = write_record(w, k, v);
         }
      });
      result?;
      let pending = std::mem::take(&mut *side.lock());
      w.write_all(&pending)?;
   }
   drop(guard);
   let pending = std::mem::take(&mut *side.lock());
   w.write_all(&pending)?;
   Ok(floor)
}

pub fn save(store: &Store, path: &str) -> io::Result<()> {
   let result = save_snapshot(store, path);
   note_save_result(result.is_ok());
   result
}

fn save_snapshot(store: &Store, path: &str) -> io::Result<()> {
   let _serial = SAVE_LOCK.lock();
   let replica_mark = store.replica_save_mark();
   let (mut aof_mark, mut logged) = (None, 0);
   let boundary = store.command_guard(usize::MAX);
   // Read first, as for a snapshot that goes to a replica.
   let log_mark = store.replication_log_mark();
   let on_written = |tmp: &str| store.note_log_position(path, tmp, log_mark);
   write_file(store, path, boundary, on_written, || {
      aof_mark = crate::storage::persistence::aof::get().map(|aof| {
         logged = aof.logged_bytes();
         aof.rotate()
      });
      aof_mark.map(|(_, seq)| seq)
   })?;
   store.persist_replica_offset(path, replica_mark);
   store.note_log_position(path, path, log_mark);
   sync_parent(path)?;
   if let (Some(aof), Some((epoch, keep_from))) =
      (crate::storage::persistence::aof::get(), aof_mark)
   {
      match aof.compact_before(epoch, keep_from) {
         Ok(()) => aof.forget_logged(logged),
         Err(e) => eprintln!("[aof] rewrite after snapshot failed: {e}"),
      }
   }
   Ok(())
}

/// Writes a snapshot that a restart does not load, so the append-only file
/// keeps every record. Isolation already held is released once it has begun.
pub fn save_copy(
   store: &Store,
   path: &str,
   boundary: crate::storage::store::CommandGuard<'_>,
) -> io::Result<()> {
   let _serial = SAVE_LOCK.lock();
   write_file(store, path, boundary, |_| {}, || None)?;
   sync_parent(path)
}

fn sync_parent(path: &str) -> io::Result<()> {
   let parent = Path::new(path)
      .parent()
      .filter(|p| !p.as_os_str().is_empty())
      .unwrap_or(Path::new("."));
   fsync_file(&File::open(parent)?)
}

fn write_file(
   store: &Store,
   path: &str,
   boundary: crate::storage::store::CommandGuard<'_>,
   on_written: impl FnOnce(&str),
   on_begin: impl FnOnce() -> Option<u64>,
) -> io::Result<()> {
   let tmp = format!("{path}.tmp");
   write_whole(store, &tmp, boundary, on_begin)
      .and_then(|()| {
         on_written(&tmp);
         fs::rename(&tmp, path)
      })
      // On a full disk, what was written would keep it full.
      .inspect_err(|_| drop(fs::remove_file(&tmp)))
}

fn write_whole(
   store: &Store,
   tmp: &str,
   boundary: crate::storage::store::CommandGuard<'_>,
   on_begin: impl FnOnce() -> Option<u64>,
) -> io::Result<()> {
   {
      let f = File::create(tmp)?;
      let out = CrcFile {
         file: f,
         crc: crc32fast::Hasher::new(),
      };
      let mut w = BufWriter::with_capacity(1 << 20, out);
      w.write_all(MAGIC)?;
      w.write_all(&[VERSION])?;
      let floor = write_keyspace(&mut w, store, boundary, on_begin)?;
      write_search_indexes(&mut w, store)?;
      write_vector_graphs(&mut w, store)?;
      write_semcache_record(&mut w, store)?;
      write_u8(&mut w, TYPE_EOF)?;
      if let Some(seq) = floor {
         w.write_all(AOF_MARK)?;
         write_u64(&mut w, seq)?;
      }
      w.flush()?;
      let mut out = w.into_inner().map_err(|e| e.into_error())?;
      out.file.write_all(&out.crc.finalize().to_le_bytes())?;
      fsync_file(&out.file)
   }
}

pub fn encode_string_value(bytes: &[u8], expires_ms: u64) -> Vec<u8> {
   let mut out = Vec::with_capacity(13 + bytes.len());
   let _ = write_u64(&mut out, expires_ms);
   let _ = write_u8(&mut out, TYPE_STRING);
   let _ = write_bytes(&mut out, bytes);
   out
}

/// Encode/decode one StoreValue using the same bounded representation as RDB.
/// This is used by replication so all supported data types share one codec.
pub fn encode_single_value(value: &StoreValue) -> io::Result<Vec<u8>> {
   // Exact capacity for the common single-buffer payloads; other types grow
   // as before. This runs once per replicated write.
   let mut out = match &value.value {
      FyroDB::String(s) => Vec::with_capacity(13 + s.as_bytes().len()),
      FyroDB::Json(json) => Vec::with_capacity(13 + json.len()),
      _ => Vec::new(),
   };
   write_single_value(&mut out, value)?;
   Ok(out)
}

pub(crate) fn write_single_value(out: &mut Vec<u8>, value: &StoreValue) -> io::Result<()> {
   write_u64(out, value.expires_ms)?;
   if let Some(ty) = ext_record_type(&value.value) {
      write_u8(out, ty)?;
      write_ext_payload(out, &value.value)?;
      return Ok(());
   }
   match &value.value {
      FyroDB::String(s) => {
         write_u8(out, TYPE_STRING)?;
         write_bytes(out, s.as_bytes())?;
      }
      FyroDB::Hash(h) => {
         write_u8(out, TYPE_HASH)?;
         write_u32(out, h.len() as u32)?;
         for (field, val) in h.iter() {
            write_bytes(out, field.as_bytes())?;
            write_bytes(out, val.as_bytes())?;
         }
      }
      FyroDB::List(l) => {
         write_u8(out, TYPE_LIST)?;
         write_u32(out, l.len() as u32)?;
         for item in l.iter() {
            write_bytes(out, item.as_bytes())?;
         }
      }
      FyroDB::Set(s) => {
         write_u8(out, TYPE_SET)?;
         write_u32(out, s.len() as u32)?;
         for member in s.iter() {
            write_bytes(out, member.to_string().as_bytes())?;
         }
      }
      FyroDB::ZSet(z) => {
         write_u8(out, TYPE_ZSET)?;
         write_u32(out, z.len() as u32)?;
         for entry in z.iter() {
            write_bytes(out, entry.member.as_bytes())?;
            write_u64(out, entry.score.to_bits())?;
         }
      }
      FyroDB::Json(json) => {
         write_u8(out, TYPE_JSON)?;
         write_bytes(out, json.as_bytes())?;
      }
      FyroDB::Stream(stream) => {
         write_u8(out, TYPE_STREAM2)?;
         write_stream(out, stream)?;
      }
      FyroDB::VectorSet(_) | FyroDB::Sketch(_) => {
         unreachable!("extension values are written by write_ext_payload")
      }
   }
   Ok(())
}

/// Saves every `interval`, if not zero, and when the append-only file has grown by the
/// last snapshot's size, but at least by `aof_growth` bytes (0 for never).
pub fn background_save_loop(store: &Store, path: &str, interval: Duration, aof_growth: u64) {
   // Fast writers log hundreds of megabytes in a second.
   const CHECK: Duration = Duration::from_millis(100);
   const AFTER_FAILURE: Duration = Duration::from_secs(30);
   let aof = crate::storage::persistence::aof::get().filter(|_| aof_growth != 0);
   // Without an append-only file, the replication journal is what a crashed
   // primary gets its last writes from.
   let has_journal = store.cluster.enabled && crate::storage::persistence::aof::get().is_none();
   let by_growth = aof.is_some() || has_journal;
   if interval.is_zero() && !by_growth {
      return;
   }
   let mut waited = Duration::ZERO;
   let mut rest = Duration::ZERO;
   let mut failed = false;
   loop {
      let step = match by_growth {
         true if interval.is_zero() => CHECK,
         true => CHECK.min(interval - waited),
         false => interval,
      };
      std::thread::sleep(step);
      waited += step;
      rest = rest.saturating_sub(step);
      let need = match has_journal {
         true => store.log_save_need(),
         false => SaveNeed::None,
      };
      let grown = need == SaveNeed::Urgent && !failed
         || rest.is_zero()
            && (aof.is_some_and(|aof| {
               let snapshot = fs::metadata(path).map_or(0, |file| file.len());
               aof.logged_bytes() >= snapshot.max(aof_growth)
            }) || need != SaveNeed::None);
      if !grown && (interval.is_zero() || waited < interval) {
         continue;
      }
      waited = Duration::ZERO;
      let started = std::time::Instant::now();
      let saved = save(store, path);
      failed = saved.is_err();
      match saved {
         // Not more than a tenth of the time, however fast the file grows.
         Ok(()) => {
            rest = started.elapsed() * 9;
            if aof.is_some_and(|aof| aof.is_stuck()) {
               rest = rest.max(AFTER_FAILURE);
            }
         }
         Err(e) => {
            // Writes may be refused until it works.
            rest = match crate::storage::persistence::aof::is_full() {
               true => Duration::from_secs(5),
               false => AFTER_FAILURE,
            };
            if let Some(log) = store.replication_coordinator() {
               log.note_failed_save();
            }
            eprintln!("[rdb] background save error: {e}");
         }
      }
   }
}
