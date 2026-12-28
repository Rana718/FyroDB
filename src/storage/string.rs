use crate::storage::{
   store::Store,
   value::{FyroDB, SmallStr, StoreValue},
};
use customhash::{Full, Peeked};
use smallvec::SmallVec;

const MAX_STRING_BYTES: usize = 512 * 1024 * 1024;
/// Longer `MSET`s run under the exclusive guard.
const MSET_MAX_PAIRS: usize = 64;

/// The condition of `SET`; `IFEQ` and `IFNE` compare the bytes of the current value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetCond<'a> {
   Always,
   Nx,
   Xx,
   IfEq(&'a [u8]),
   IfNe(&'a [u8]),
}

impl SetCond<'_> {
   /// Whether a live key may be overwritten.
   fn admits(&self, current: &StoreValue) -> Result<bool, &'static str> {
      match self {
         Self::Always | Self::Xx => Ok(true),
         Self::Nx => Ok(false),
         Self::IfEq(expect) => current
            .value
            .as_string()
            .map(|s| s.as_bytes() == *expect)
            .ok_or("WRONGTYPE"),
         Self::IfNe(expect) => current
            .value
            .as_string()
            .map(|s| s.as_bytes() != *expect)
            .ok_or("WRONGTYPE"),
      }
   }

   /// A missing or expired key passes `IFNE`, but not `IFEQ`.
   fn admits_missing(&self) -> bool {
      matches!(self, Self::Always | Self::Nx | Self::IfNe(_))
   }
}

#[inline(always)]
pub(crate) fn parse_i64_bytes(bytes: &[u8]) -> Option<i64> {
   if bytes.is_empty() {
      return None;
   }
   let (neg, digits) = if bytes[0] == b'-' {
      (true, &bytes[1..])
   } else if bytes[0] == b'+' {
      (false, &bytes[1..])
   } else {
      (false, bytes)
   };
   if digits.is_empty() {
      return None;
   }
   let mut n: u64 = 0;
   for &b in digits {
      if !b.is_ascii_digit() {
         return None;
      }
      n = n.checked_mul(10)?.checked_add((b - b'0') as u64)?;
   }
   if neg {
      if n > (i64::MAX as u64 + 1) {
         return None;
      }
      Some((n as i64).wrapping_neg())
   } else {
      if n > i64::MAX as u64 {
         return None;
      }
      Some(n as i64)
   }
}

/// Kept out of line, or the divisions to format `delta` run for each increment.
#[cold]
#[inline(never)]
fn counter_from(delta: i64) -> StoreValue {
   StoreValue::string_small(SmallStr::from_int(delta))
}

/// The bytes `GETRANGE` answers with.
fn range_of(value: &StoreValue, start: i64, end: i64) -> Result<&[u8], &'static str> {
   if value.is_expired() {
      return Ok(&[]);
   }
   let bytes = value.value.as_string().ok_or("WRONGTYPE")?.as_bytes();
   if start < 0 && end < 0 && start > end {
      return Ok(&[]);
   }
   let len = bytes.len() as i64;
   let from_end = |at: i64| {
      if at < 0 {
         len.saturating_add(at).max(0)
      } else {
         at
      }
   };
   let (start, end) = (from_end(start), from_end(end).min(len - 1));
   if start > end {
      return Ok(&[]);
   }
   Ok(&bytes[start as usize..=end as usize])
}

fn lcs_last_row<'a>(
   a: impl Iterator<Item = &'a u8>,
   b: impl ExactSizeIterator<Item = &'a u8> + Clone,
) -> Vec<u32> {
   let mut row = vec![0u32; b.len() + 1];
   for ai in a {
      let mut diagonal = 0;
      let mut left = 0;
      for (above, bj) in row[1..].iter_mut().zip(b.clone()) {
         left = if ai == bj {
            diagonal + 1
         } else {
            left.max(*above)
         };
         diagonal = *above;
         *above = left;
      }
   }
   row
}

fn lcs_split(a: &[u8], b: &[u8], mid: usize) -> usize {
   let top = lcs_last_row(a[..mid].iter(), b.iter());
   let bottom = lcs_last_row(a[mid..].iter().rev(), b.iter().rev());
   (0..=b.len())
      .max_by_key(|&j| top[j] + bottom[b.len() - j])
      .unwrap_or(0)
}

fn hirschberg(a: &[u8], b: &[u8], out: &mut Vec<u8>) {
   if a.is_empty() || b.is_empty() {
      return;
   }
   if a == b {
      out.extend_from_slice(a);
      return;
   }
   if a.len() == 1 {
      if b.contains(&a[0]) {
         out.push(a[0]);
      }
      return;
   }
   let mid = a.len() / 2;
   let best_j = lcs_split(a, b, mid);
   hirschberg(&a[..mid], &b[..best_j], out);
   hirschberg(&a[mid..], &b[best_j..], out);
}

impl Store {
   pub fn set(&self, key: &str, value: StoreValue) {
      if value.expires_ms != 0 {
         self.add_ttl();
      }
      self.data.insert_str(key, value);
   }

   pub fn try_set_value(&self, key: &str, value: StoreValue) -> Result<(), Full> {
      if value.expires_ms != 0 {
         self.add_ttl();
      }
      self.data.try_set_str(key, value)?;
      Ok(())
   }

   #[inline(always)]
   pub fn set_string(&self, key: &str, value: &str, expires_ms: u64) {
      self.set_string_hinted(key, None, value, expires_ms);
   }

   #[inline(always)]
   pub fn set_string_hinted(&self, key: &str, hash: Option<u64>, value: &str, expires_ms: u64) {
      let (h, idx) = match hash {
         Some(h) => (h, self.data.shard_of(h)),
         None => self.data.locate_key(key),
      };
      let store_val = StoreValue {
         value: crate::storage::value::FyroDB::String(SmallStr::new(value)),
         expires_ms,
      };
      if self.data.insert_slot_fast_located(h, idx, key, store_val) {
         self.data.touched(key);
         if expires_ms != 0 {
            self.add_ttl();
         }
         return;
      }
      self.set_string_hinted_pinned(key, Some(h), value, expires_ms);
   }

   #[inline(always)]
   pub fn set_string_hinted_pinned(
      &self,
      key: &str,
      hash: Option<u64>,
      value: &str,
      expires_ms: u64,
   ) {
      let store_val = StoreValue {
         value: crate::storage::value::FyroDB::String(SmallStr::new(value)),
         expires_ms,
      };
      self.data.set_str_hinted(key, hash, store_val);
      if expires_ms != 0 {
         self.add_ttl();
      }
   }

   #[inline(always)]
   pub fn set_string_hinted_slot(
      &self,
      key: &str,
      hash: u64,
      _slot_hint: *const (),
      value: &str,
      expires_ms: u64,
   ) {
      let idx = self.data.shard_of(hash);
      let store_val = StoreValue {
         value: crate::storage::value::FyroDB::String(SmallStr::new(value)),
         expires_ms,
      };
      if self
         .data
         .insert_slot_fast_located(hash, idx, key, store_val)
      {
         self.data.touched(key);
         if expires_ms != 0 {
            self.add_ttl();
         }
         return;
      }
      self.set_string_hinted_pinned(key, Some(hash), value, expires_ms);
   }

   fn set_string_fallback_bytes(&self, key: &[u8], hash: u64, value: &[u8], expires_ms: u64) {
      let store_val = StoreValue {
         value: crate::storage::value::FyroDB::String(SmallStr::from_slice(value)),
         expires_ms,
      };
      self
         .data
         .set_bytes_hinted_pinned(key, Some(hash), store_val);
      if expires_ms != 0 {
         self.add_ttl();
      }
   }

   #[inline(always)]
   pub fn set_string_with_hint(
      &self,
      key: &str,
      hash: u64,
      entry_hint: *const (),
      value: &str,
      expires_ms: u64,
   ) {
      unsafe {
         self.set_string_fast_entry(key, hash, entry_hint.cast(), value, expires_ms);
      }
   }

   #[inline]
   pub fn try_set_string(&self, key: &str, value: &str, expires_ms: u64) -> Result<(), Full> {
      let store_val = StoreValue {
         value: crate::storage::value::FyroDB::String(SmallStr::new(value)),
         expires_ms,
      };
      self.data.try_set_str(key, store_val)?;
      if expires_ms != 0 {
         self.add_ttl();
      }
      Ok(())
   }

   pub fn get(&self, key: &str) -> Option<String> {
      let value = self.get_small_str(key)?;
      Some(String::from_utf8_lossy(value.as_bytes()).into_owned())
   }

   #[inline]
   pub fn get_small_str(&self, key: &str) -> Option<SmallStr> {
      let (h, idx) = self.data.locate_key(key);
      let _guard = customhash::pin();
      let p = self.data.probe_slot_entry(h, idx);
      if !p.is_null() {
         let e = unsafe { &*p };
         let expected = ((h as u32 as u64) << 32) | customhash::STATE_OCCUPIED;
         let state1 = e.state.load(std::sync::atomic::Ordering::Acquire);
         if (state1 & customhash::STATE_MATCH_MASK) == expected
            && e.key.eq_str(key)
            && let Some(val) = e.peek(state1)
            && (val.expires_ms == 0 || !val.is_expired())
            && let FyroDB::String(s) = &val.value
            && s.is_inline()
         {
            return Some(s.clone());
         }
         if state1 & (0xFFFF_FFFF_0000_0000 | customhash::STATE_OCCUPIED) == expected
            && e.key.eq_str(key)
            && let Some(read) = e.read()
         {
            if read.is_expired() {
               drop(read);
               if !self.data.read_epoch_active() {
                  self.data.remove_if(key, |value| value.is_expired());
               }
               return None;
            }
            if let crate::storage::value::FyroDB::String(s) = &read.value {
               return Some(s.clone());
            }
            return None;
         }
      }
      self
         .data
         .get_locked(key, |val| {
            if val.is_expired() {
               None
            } else if let crate::storage::value::FyroDB::String(s) = &val.value {
               Some(s.clone())
            } else {
               None
            }
         })
         .flatten()
   }

   /// Append one RESP GET reply per key, preserving key order and existing output.
   pub fn write_get_pipeline<K: AsRef<[u8]>>(&self, keys: &[K], out: &mut Vec<u8>) {
      const BATCH: usize = 64;
      let mut hashes = [0; BATCH];
      let mut slots = [std::ptr::null(); BATCH];
      let mut entries = [std::ptr::null(); BATCH];
      for batch in keys.chunks(BATCH) {
         let _command = self.command_guard(usize::MAX);
         if let Some(epoch) = self.data.try_read_epoch() {
            let pin = customhash::pin();
            let n = batch.len();
            let first = batch[0].as_ref();
            if n > 1 && batch[1..].iter().all(|key| key.as_ref() == first) {
               let read = self.data.read_pinned_bytes(first, &pin);
               if read.as_deref().is_none_or(|value| value.expires_ms == 0) {
                  let start = out.len();
                  match read.as_deref().map(|value| value.value.as_string()) {
                     Some(Some(value)) => value.write_resp(out),
                     Some(None) => crate::utils::resp::write_wrong_type(out),
                     None => crate::utils::resp::write_nil(out),
                  }
                  drop(read);
                  drop(pin);
                  drop(epoch);
                  crate::utils::resp::repeat_reply(out, start, n);
                  continue;
               }
            }
            self.prefetch_slots(batch, &mut hashes, &mut slots);
            self.probe_and_prefetch_entries(&slots[..n], &hashes[..n], &mut entries[..n]);
            for (i, key) in batch.iter().enumerate() {
               // Both guards cover the slot probe and the copy into the caller's reply buffer.
               if !unsafe {
                  self.get_to_buf_epoch_entry_bytes(
                     key.as_ref(),
                     hashes[i],
                     entries[i].cast(),
                     &epoch,
                     out,
                  )
               } {
                  crate::utils::resp::write_nil(out);
               }
            }
         } else {
            for key in batch {
               if !self.get_to_buf_hinted_bytes(key.as_ref(), None, out) {
                  crate::utils::resp::write_nil(out);
               }
            }
         }
      }
   }

   /// The live inline string at `key`, read without touching the entry's lock word.
   #[inline(always)]
   pub(crate) fn peek_inline(
      &self,
      key: &[u8],
      hash: u64,
      idx: usize,
      _pin: &customhash::Guard,
   ) -> Option<(std::mem::ManuallyDrop<StoreValue>, u64)> {
      let e = unsafe { self.data.probe_slot_entry(hash, idx).as_ref()? };
      let expected = ((hash as u32 as u64) << 32) | customhash::STATE_OCCUPIED;
      let state = e.state.load(std::sync::atomic::Ordering::Acquire);
      if (state & customhash::STATE_MATCH_MASK) != expected || !e.key.eq_bytes(key) {
         return None;
      }
      let value = e.peek(state)?;
      let inline =
         matches!(&value.value, FyroDB::String(s) if s.is_inline()) && !value.is_expired();
      inline.then(|| {
         let expires = value.expires_ms;
         (value, expires)
      })
   }

   /// Writes the `GET` reply: the string, or an error for another type. `false`
   /// when the key does not exist, with nothing written.
   #[inline]
   pub fn get_to_buf(&self, key: &str, out: &mut Vec<u8>) -> bool {
      self.get_to_buf_hinted(key, None, out)
   }

   #[inline(always)]
   pub fn get_to_buf_hinted(&self, key: &str, hash: Option<u64>, out: &mut Vec<u8>) -> bool {
      let _guard = customhash::pin();
      let (h, idx) = match hash {
         Some(h) => (h, self.data.shard_of(h)),
         None => self.data.locate_key(key),
      };
      let p = self.data.probe_slot_entry(h, idx);
      unsafe { self.get_to_buf_fast_entry_bytes(key.as_bytes(), h, p, out) }
   }

   #[inline(always)]
   pub fn get_to_buf_hinted_bytes(&self, key: &[u8], hash: Option<u64>, out: &mut Vec<u8>) -> bool {
      let _guard = customhash::pin();
      let (h, idx) = match hash {
         Some(h) => (h, self.data.shard_of(h)),
         None => self.data.locate_bytes(key),
      };
      let p = self.data.probe_slot_entry(h, idx);
      unsafe { self.get_to_buf_fast_entry_bytes(key, h, p, out) }
   }

   #[cold]
   #[inline(never)]
   fn get_to_buf_fallback(&self, key: &str, hash: u64, out: &mut Vec<u8>) -> bool {
      let (h, idx) = (hash, self.data.shard_of(hash));
      let mut expired = false;
      let matched = self.data.with_entry_pinned(key, h, idx, |val| {
         if val.expires_ms != 0 && val.is_expired() {
            expired = true;
            return false;
         }
         match &val.value {
            FyroDB::String(s) => s.write_resp(out),
            _ => crate::utils::resp::write_wrong_type(out),
         }
         true
      });
      if expired && !self.data.read_epoch_active() {
         self.data.remove_if(key, |value| value.is_expired());
         return false;
      }
      matched.unwrap_or(false)
   }

   /// # Safety
   /// `p` must be null or point to a valid `Entry<StoreValue>`.
   #[inline(always)]
   pub unsafe fn get_to_buf_fast_entry_bytes(
      &self,
      key: &[u8],
      hash: u64,
      p: *const customhash::Entry<StoreValue>,
      out: &mut Vec<u8>,
   ) -> bool {
      if !p.is_null() {
         let e = unsafe { &*p };
         let expected = ((hash as u32 as u64) << 32) | customhash::STATE_OCCUPIED;
         let state1 = e.state.load(std::sync::atomic::Ordering::Acquire);
         if (state1 & customhash::STATE_MATCH_MASK) == expected
            && e.key.eq_bytes(key)
            && let Some(val) = e.peek(state1)
            && (val.expires_ms == 0 || !val.is_expired())
            && let FyroDB::String(s) = &val.value
            && s.is_inline()
         {
            s.write_resp(out);
            return true;
         }
         if state1 & (0xFFFF_FFFF_0000_0000 | customhash::STATE_OCCUPIED) == expected
            && e.key.eq_bytes(key)
            && let Some(read) = e.read()
         {
            if read.is_expired() {
               drop(read);
               if !self.data.read_epoch_active() {
                  self.data.remove_if_bytes(key, |value| value.is_expired());
               }
               return false;
            }
            if let crate::storage::value::FyroDB::String(s) = &read.value {
               s.write_resp(out);
               return true;
            }
            crate::utils::resp::write_wrong_type(out);
            return true;
         }
      }
      self.get_to_buf_fallback_bytes(key, hash, out)
   }

   /// # Safety
   /// Pointer must be pinned/current; epoch must guard this store.
   #[inline(always)]
   pub(crate) unsafe fn string_payload_len_epoch(
      &self,
      hash: u64,
      pointer: *const (),
      _epoch: &customhash::ReadEpochGuard<'_>,
   ) -> usize {
      debug_assert!(self.data.read_epoch_active());
      let Some(entry) = (unsafe { pointer.cast::<customhash::Entry<StoreValue>>().as_ref() })
      else {
         return 0;
      };
      let expected = ((hash as u32 as u64) << 32) | customhash::STATE_OCCUPIED;
      if entry.state.load(std::sync::atomic::Ordering::Relaxed)
         & (customhash::STATE_MATCH_MASK & !customhash::STATE_LOCK)
         != expected
      {
         return 0;
      }
      unsafe { (*entry.value.get()).assume_init_ref() }
         .value
         .as_string()
         .map_or(0, SmallStr::len)
   }

   /// # Safety
   /// Pointer must be pinned/current (EBR guard covers the caller).
   #[inline(always)]
   pub(crate) unsafe fn string_payload_len_unguarded(
      &self,
      hash: u64,
      pointer: *const (),
   ) -> usize {
      let Some(entry) = (unsafe { pointer.cast::<customhash::Entry<StoreValue>>().as_ref() })
      else {
         return 0;
      };
      let expected = ((hash as u32 as u64) << 32) | customhash::STATE_OCCUPIED;
      if entry.state.load(std::sync::atomic::Ordering::Relaxed)
         & (customhash::STATE_MATCH_MASK & !customhash::STATE_LOCK)
         != expected
      {
         return 0;
      }
      let Some(read) = entry.read() else {
         return 0;
      };
      let val = &*read;
      if val.expires_ms != 0 && val.is_expired() {
         return 0;
      }
      val.value.as_string().map_or(0, SmallStr::len)
   }

   /// # Safety
   /// Pointer must be pinned/current; epoch must guard this store.
   #[inline(always)]
   pub(crate) unsafe fn prefetch_string_epoch(
      &self,
      pointer: *const (),
      _epoch: &customhash::ReadEpochGuard<'_>,
   ) {
      debug_assert!(self.data.read_epoch_active());
      let Some(entry) = (unsafe { pointer.cast::<customhash::Entry<StoreValue>>().as_ref() })
      else {
         return;
      };
      if entry.state.load(std::sync::atomic::Ordering::Relaxed) & customhash::STATE_OCCUPIED != 0
         && let Some(value) = unsafe { (*entry.value.get()).assume_init_ref() }
            .value
            .as_string()
         && (value.len() <= 256 || self.worker_capacity() == 1)
      {
         value.prefetch_payload();
      }
   }

   /// # Safety
   /// Non-null p must be pinned/current; epoch must guard this store.
   #[inline(always)]
   pub unsafe fn get_to_buf_epoch_entry_bytes(
      &self,
      key: &[u8],
      hash: u64,
      p: *const customhash::Entry<StoreValue>,
      _epoch: &customhash::ReadEpochGuard<'_>,
      out: &mut Vec<u8>,
   ) -> bool {
      debug_assert!(self.data.read_epoch_active());
      if !p.is_null() {
         let entry = unsafe { &*p };
         let state = entry.state.load(std::sync::atomic::Ordering::Acquire);
         let expected = ((hash as u32 as u64) << 32) | customhash::STATE_OCCUPIED;
         if state & (customhash::STATE_MATCH_MASK & !customhash::STATE_LOCK) == expected
            && entry.key.eq_bytes(key)
         {
            let value = unsafe { (*entry.value.get()).assume_init_ref() };
            if value.is_expired() {
               return false;
            }
            if let crate::storage::value::FyroDB::String(value) = &value.value {
               value.write_resp(out);
               return true;
            }
            crate::utils::resp::write_wrong_type(out);
            return true;
         }
      }
      unsafe { self.get_to_buf_fast_entry_bytes(key, hash, p, out) }
   }

   /// # Safety
   /// `p` must be null or point to a valid `Entry<StoreValue>`.
   #[inline(always)]
   pub unsafe fn get_to_buf_fast_entry(
      &self,
      key: &str,
      hash: u64,
      p: *const customhash::Entry<StoreValue>,
      out: &mut Vec<u8>,
   ) -> bool {
      unsafe { self.get_to_buf_fast_entry_bytes(key.as_bytes(), hash, p, out) }
   }

   /// # Safety
   /// `p` must be null or point to a valid `Entry<StoreValue>`.
   #[inline(always)]
   pub unsafe fn set_string_fast_entry(
      &self,
      key: &str,
      hash: u64,
      p: *const customhash::Entry<StoreValue>,
      value: &str,
      expires_ms: u64,
   ) {
      unsafe {
         self.set_string_fast_entry_bytes(key.as_bytes(), hash, p, value.as_bytes(), expires_ms)
      }
   }

   /// # Safety
   /// `p` must be null or point to a valid `Entry<StoreValue>`.
   #[inline(always)]
   pub unsafe fn set_string_fast_entry_bytes(
      &self,
      key: &[u8],
      hash: u64,
      p: *const customhash::Entry<StoreValue>,
      value: &[u8],
      expires_ms: u64,
   ) {
      let epoch = self.data.write_epoch();
      unsafe { self.overwrite_entry(key, hash, p, value, expires_ms, &epoch) };
   }

   #[inline(always)]
   unsafe fn overwrite_entry(
      &self,
      key: &[u8],
      hash: u64,
      p: *const customhash::Entry<StoreValue>,
      value: &[u8],
      expires_ms: u64,
      _epoch: &customhash::WriteEpochGuard<'_>,
   ) {
      if !p.is_null() {
         let e = unsafe { &*p };
         if e.key.eq_bytes(key) {
            let old_expires;
            let mut current = e.state.load(std::sync::atomic::Ordering::Relaxed);
            let mut backoff = 1u32;
            for _ in 0..512 {
               while current & customhash::STATE_LOCK != 0 {
                  for _ in 0..backoff {
                     std::hint::spin_loop();
                  }
                  if backoff < 128 {
                     backoff <<= 1;
                  }
                  current = e.state.load(std::sync::atomic::Ordering::Relaxed);
               }
               if (current & customhash::STATE_OCCUPIED) == 0 {
                  break;
               }
               let locked = customhash::bump_seq(current) | customhash::STATE_LOCK;
               match e.state.compare_exchange_weak(
                  current,
                  locked,
                  std::sync::atomic::Ordering::Acquire,
                  std::sync::atomic::Ordering::Relaxed,
               ) {
                  Ok(_) => {
                     std::sync::atomic::fence(std::sync::atomic::Ordering::Release);
                     self.data.snap_before_write(e);
                     let val = unsafe { (*e.value.get()).assume_init_mut() };
                     old_expires = val.expires_ms;
                     if val.expires_ms != expires_ms {
                        val.expires_ms = expires_ms;
                     }
                     if let crate::storage::value::FyroDB::String(ref mut s) = val.value {
                        s.overwrite_bytes(value);
                     } else {
                        val.value =
                           crate::storage::value::FyroDB::String(SmallStr::from_slice(value));
                     }
                     customhash::unlock_write(&e.state, locked, true);
                     self.data.touched_bytes(key);
                     if old_expires == 0 && expires_ms != 0 {
                        self.add_ttl();
                     } else if old_expires != 0 && expires_ms == 0 {
                        self.sub_ttl();
                     }
                     return;
                  }
                  Err(observed) => {
                     current = observed;
                     for _ in 0..backoff {
                        std::hint::spin_loop();
                     }
                     if backoff < 128 {
                        backoff <<= 1;
                     }
                  }
               }
            }
         }
      }
      self.set_string_fallback_bytes(key, hash, value, expires_ms);
   }

   /// `MSET` as one atomic step without stopping the other workers. The caller
   /// holds the shared guard of `worker`. `false` means nothing was changed.
   pub(crate) fn try_mset(&self, worker: usize, pairs: &[(&[u8], &[u8])]) -> bool {
      const ATTEMPTS: u32 = 4;
      if pairs.len() > MSET_MAX_PAIRS || self.data.capacity_limit() != usize::MAX {
         return false;
      }
      let Some(_batch) = self.try_batch_guard(worker) else {
         return false;
      };
      for attempt in 0..ATTEMPTS {
         if self.mset_attempt(pairs) {
            return true;
         }
         let repeats = |i: usize| pairs[..i].iter().any(|p| p.0 == pairs[i].0);
         if attempt == 0 && (1..pairs.len()).any(repeats) {
            return false;
         }
         for _ in 0..32 << attempt {
            std::hint::spin_loop();
         }
      }
      false
   }

   /// Locks every entry, then writes, then unlocks. It only tries for locks, so
   /// two of these, or one and a reader of many keys, cannot deadlock.
   fn mset_attempt(&self, pairs: &[(&[u8], &[u8])]) -> bool {
      use std::sync::atomic::Ordering;
      let n = pairs.len();
      let keys: SmallVec<[&[u8]; 16]> = pairs.iter().map(|pair| pair.0).collect();
      let mut hashes = SmallVec::<[u64; 16]>::from_elem(0, n);
      let mut tables = SmallVec::<[*const (); 16]>::from_elem(std::ptr::null(), n);
      let mut hints = tables.clone();
      let pin = customhash::pin();
      self
         .data
         .prefetch_slots_write(&keys, &mut hashes, &mut tables);
      (self.data).probe_and_prefetch_entries_write(&tables, &hashes, &mut hints);
      let epoch = self.data.write_epoch();
      let mut held: SmallVec<[(&customhash::Entry<StoreValue>, u64, usize); 16]> = SmallVec::new();
      let mut absent: SmallVec<[usize; 16]> = SmallVec::new();
      let mut added: SmallVec<[customhash::LockedInsert<StoreValue>; 16]> = SmallVec::new();
      let locked_all = (0..n).all(|i| {
         // SAFETY: `pin` keeps the entry alive.
         let hinted = unsafe { (hints[i].cast::<customhash::Entry<StoreValue>>()).as_ref() };
         let hinted = hinted.filter(|entry| entry.key.eq_bytes(keys[i]));
         let probe = || {
            let shard = self.data.shard_of(hashes[i]);
            let found = (self.data).probe_entry_matching_bytes(hashes[i], shard, keys[i]);
            unsafe { found.as_ref() }
         };
         let Some(entry) = hinted.or_else(probe) else {
            absent.push(i);
            return true;
         };
         for _ in 0..64 {
            let current = entry.state.load(Ordering::Relaxed);
            if current & customhash::STATE_LOCK != 0 {
               std::hint::spin_loop();
               continue;
            }
            if current & customhash::STATE_OCCUPIED == 0 {
               absent.push(i);
               return true;
            }
            let locked = customhash::bump_seq(current) | customhash::STATE_LOCK;
            if entry
               .state
               .compare_exchange(current, locked, Ordering::Acquire, Ordering::Relaxed)
               .is_ok()
            {
               held.push((entry, locked, i));
               return true;
            }
         }
         false
      }) && absent.iter().all(|&i| {
         let value = StoreValue {
            value: crate::storage::value::FyroDB::String(SmallStr::from_slice(pairs[i].1)),
            expires_ms: 0,
         };
         match self
            .data
            .insert_locked(hashes[i], keys[i], value, &pin, &epoch)
         {
            Some(new) => {
               added.push(new);
               true
            }
            None => false,
         }
      });
      if locked_all {
         // Optimistic readers must see the locks before any new byte.
         std::sync::atomic::fence(Ordering::Release);
         for &(entry, _, i) in &held {
            self.data.snap_before_write(entry);
            // SAFETY: this thread holds the lock of an occupied entry.
            let old = unsafe { (*entry.value.get()).assume_init_mut() };
            if old.expires_ms != 0 {
               old.expires_ms = 0;
               self.sub_ttl();
            }
            if let crate::storage::value::FyroDB::String(s) = &mut old.value {
               s.overwrite_bytes(pairs[i].1);
            } else {
               old.value = crate::storage::value::FyroDB::String(SmallStr::from_slice(pairs[i].1));
            }
         }
      }
      for &(entry, locked, _) in &held {
         customhash::unlock_write(&entry.state, locked, true);
      }
      for new in &added {
         // SAFETY: made above under `pin`, and settled only here.
         unsafe {
            if locked_all {
               self.data.publish_locked(new);
            } else {
               self.data.abort_locked(new);
            }
         }
      }
      for new in &added {
         self.data.finish_locked(new);
      }
      if locked_all {
         for key in &keys {
            self.data.touched_bytes(key);
         }
      }
      locked_all
   }

   #[inline(always)]
   pub fn set_string_auto(
      &self,
      key: &str,
      hash_hint: Option<u64>,
      entry_hint: *const (),
      value: &str,
      expires_ms: u64,
   ) {
      self.set_string_auto_bytes(
         key.as_bytes(),
         hash_hint,
         entry_hint,
         value.as_bytes(),
         expires_ms,
      )
   }

   #[inline(always)]
   pub fn set_string_auto_bytes(
      &self,
      key: &[u8],
      hash_hint: Option<u64>,
      entry_hint: *const (),
      value: &[u8],
      expires_ms: u64,
   ) {
      self.set_string_auto_bytes_pinned(
         key,
         hash_hint,
         entry_hint,
         value,
         expires_ms,
         &customhash::pin(),
      );
   }

   #[inline(always)]
   pub(crate) fn set_string_auto_bytes_pinned(
      &self,
      key: &[u8],
      hash_hint: Option<u64>,
      entry_hint: *const (),
      value: &[u8],
      expires_ms: u64,
      pin: &customhash::Guard,
   ) {
      if !entry_hint.is_null() {
         let hash = hash_hint.unwrap_or_else(|| self.data.locate_bytes(key).0);
         unsafe {
            self.set_string_fast_entry_bytes(key, hash, entry_hint.cast(), value, expires_ms);
         }
         return;
      }
      let hash = match hash_hint {
         Some(h) => h,
         None => self.data.locate_bytes(key).0,
      };
      self.set_string_in_epoch(key, hash, value, expires_ms, pin, &self.data.write_epoch());
   }

   #[inline(always)]
   pub(crate) fn set_string_in_epoch(
      &self,
      key: &[u8],
      hash: u64,
      value: &[u8],
      expires_ms: u64,
      pin: &customhash::Guard,
      epoch: &customhash::WriteEpochGuard<'_>,
   ) {
      match self
         .data
         .probe_or_insert_pinned_bytes(hash, key, pin, epoch, || StoreValue {
            value: crate::storage::value::FyroDB::String(SmallStr::from_slice(value)),
            expires_ms,
         }) {
         customhash::FastSet::Existing(entry) => unsafe {
            self.overwrite_entry(key, hash, entry, value, expires_ms, epoch);
         },
         customhash::FastSet::Inserted => {
            self.data.touched_bytes(key);
            if expires_ms != 0 {
               self.add_ttl();
            }
         }
         customhash::FastSet::Retry => self.set_string_fallback_bytes(key, hash, value, expires_ms),
      }
   }

   /// Bytes-key fast insert/overwrite (audit S-2).
   #[inline(always)]
   pub fn set_string_fast_bytes(&self, key: &[u8], hash: u64, val_bytes: &[u8]) {
      let idx = self.data.shard_of(hash);
      let store_val = StoreValue {
         value: crate::storage::value::FyroDB::String(SmallStr::from_slice(val_bytes)),
         expires_ms: 0,
      };
      if self
         .data
         .insert_slot_fast_located_bytes(hash, idx, key, store_val)
      {
         self.data.touched_bytes(key);
         return;
      }
      self.set_string_auto_bytes(key, Some(hash), std::ptr::null(), val_bytes, 0);
   }

   #[inline(always)]
   pub fn get_to_buf_auto(
      &self,
      key: &str,
      hash_hint: Option<u64>,
      entry_hint: *const (),
      out: &mut Vec<u8>,
   ) -> bool {
      self.get_to_buf_auto_pinned(key, hash_hint, entry_hint, out, &customhash::pin())
   }

   #[inline]
   pub(crate) fn get_to_buf_auto_pinned(
      &self,
      key: &str,
      hash_hint: Option<u64>,
      entry_hint: *const (),
      out: &mut Vec<u8>,
      _pin: &customhash::Guard,
   ) -> bool {
      if !entry_hint.is_null() {
         let hash = hash_hint.unwrap_or_else(|| self.data.locate_key(key).0);
         unsafe {
            if self.get_to_buf_fast_entry(key, hash, entry_hint.cast(), out) {
               return true;
            }
         }
      }
      let (hash, idx) = match hash_hint {
         Some(h) => (h, self.data.shard_of(h)),
         None => self.data.locate_key(key),
      };
      if let Some(entry) = self.data.probe_entry_fast(key, hash, idx) {
         unsafe {
            if self.get_to_buf_fast_entry(key, hash, entry, out) {
               return true;
            }
         }
         std::hint::spin_loop();
         unsafe {
            if self.get_to_buf_fast_entry(key, hash, entry, out) {
               return true;
            }
         }
      }
      self.get_to_buf_fallback(key, hash, out)
   }

   pub fn get_to_buf_auto_bytes(
      &self,
      key: &[u8],
      hash_hint: Option<u64>,
      entry_hint: *const (),
      out: &mut Vec<u8>,
   ) -> bool {
      let _guard = customhash::pin();
      if !entry_hint.is_null() {
         let hash = hash_hint.unwrap_or_else(|| self.data.locate_bytes(key).0);
         unsafe {
            if self.get_to_buf_fast_entry_bytes(key, hash, entry_hint.cast(), out) {
               return true;
            }
         }
      }
      let (hash, idx) = match hash_hint {
         Some(h) => (h, self.data.shard_of(h)),
         None => {
            let (h, i) = self.data.locate_bytes(key);
            (h, i)
         }
      };
      if let Some(entry) = self.data.probe_entry_fast_bytes(key, hash, idx) {
         unsafe {
            if self.get_to_buf_fast_entry_bytes(key, hash, entry.cast(), out) {
               return true;
            }
         }
         std::hint::spin_loop();
         unsafe {
            if self.get_to_buf_fast_entry_bytes(key, hash, entry.cast(), out) {
               return true;
            }
         }
      }
      self.get_to_buf_fallback_bytes(key, hash, out)
   }

   fn get_to_buf_fallback_bytes(&self, key: &[u8], hash: u64, out: &mut Vec<u8>) -> bool {
      let idx = self.data.shard_of(hash);
      let mut expired = false;
      let matched = self.data.with_entry_pinned_bytes(key, hash, idx, |val| {
         if val.expires_ms != 0 && val.is_expired() {
            expired = true;
            return false;
         }
         match &val.value {
            FyroDB::String(s) => s.write_resp(out),
            _ => crate::utils::resp::write_wrong_type(out),
         }
         true
      });
      if expired && !self.data.read_epoch_active() {
         self.data.remove_if_bytes(key, |value| value.is_expired());
         return false;
      }
      matched.unwrap_or(false)
   }

   #[inline(always)]
   pub fn get_to_buf_with_hint(
      &self,
      key: &str,
      hash: u64,
      entry_hint: *const (),
      out: &mut Vec<u8>,
   ) -> bool {
      unsafe { self.get_to_buf_fast_entry(key, hash, entry_hint.cast(), out) }
   }

   #[inline(always)]
   pub fn get_to_buf_with_hint_bytes(
      &self,
      key: &[u8],
      hash: u64,
      entry_hint: *const (),
      out: &mut Vec<u8>,
   ) -> bool {
      unsafe { self.get_to_buf_fast_entry_bytes(key, hash, entry_hint.cast(), out) }
   }

   pub fn getdel(&self, key: &str) -> Option<SmallStr> {
      self.try_getdel(key).ok().flatten()
   }

   pub fn try_getdel(&self, key: &str) -> Result<Option<SmallStr>, &'static str> {
      let mut found = Ok(None);
      self.data.remove_if(key, |v| {
         if v.is_expired() {
            return true;
         }
         found = v.value.as_string().cloned().map(Some).ok_or("WRONGTYPE");
         found.is_ok()
      });
      found
   }

   pub fn getset(&self, key: &str, new_value: impl AsRef<[u8]>) -> Option<SmallStr> {
      let outcome = self.set_if(key, new_value.as_ref(), 0, false, true, SetCond::Always);
      outcome.ok()?.1
   }

   /// `GETSET`, whose reply goes to `out` unless it fails. `hash` is the key's; `entry` is
   /// null or was probed for it under the caller's pin, as in the other `_at` methods.
   pub(crate) fn getset_to_buf(
      &self,
      key: &[u8],
      hash: u64,
      entry: *const (),
      new_value: &[u8],
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      loop {
         let mut had_ttl = false;
         let result = self.data.update_at(key, hash, entry, |val| {
            let live = !val.is_expired();
            match &mut val.value {
               FyroDB::String(s) => {
                  if live {
                     s.write_resp(out);
                  } else {
                     crate::utils::resp::write_nil(out);
                  }
                  s.overwrite_bytes(new_value);
               }
               _ if live => return Err("WRONGTYPE"),
               other => {
                  crate::utils::resp::write_nil(out);
                  *other = FyroDB::String(SmallStr::from_slice(new_value));
               }
            }
            had_ttl = std::mem::take(&mut val.expires_ms) != 0;
            Ok(())
         });
         if let Some(result) = result {
            if had_ttl {
               self.sub_ttl();
            }
            return result;
         }
         let fresh = StoreValue::string_small(SmallStr::from_slice(new_value));
         if (self.data).insert_if_absent_bytes_hinted(key, Some(hash), fresh) {
            crate::utils::resp::write_nil(out);
            return Ok(());
         }
      }
   }

   pub fn getex_ms(&self, key: &str, expires_ms: u64) -> Option<SmallStr> {
      self
         .getex_with(key, Some(expires_ms), SmallStr::clone)
         .ok()
         .flatten()
   }

   pub(crate) fn getex_with<R>(
      &self,
      key: &str,
      expires_ms: Option<u64>,
      mut read: impl FnMut(&SmallStr) -> R,
   ) -> Result<Option<R>, &'static str> {
      let Some(expires_ms) = expires_ms else {
         return match self.data.get_ref(key) {
            Some(val) if !val.is_expired() => {
               val.value.as_string().map(read).map(Some).ok_or("WRONGTYPE")
            }
            _ => Ok(None),
         };
      };
      self
         .data
         .update_with(key, |val| {
            if val.is_expired() {
               return Ok(None);
            }
            let s = val.value.as_string().ok_or("WRONGTYPE")?;
            match (val.expires_ms == 0, expires_ms == 0) {
               (true, false) => self.add_ttl(),
               (false, true) => self.sub_ttl(),
               _ => {}
            }
            val.expires_ms = expires_ms;
            Ok(Some(read(s)))
         })
         .unwrap_or(Ok(None))
   }

   /// `SET` when `cond` agrees: whether it was stored and, with `get`, the previous
   /// string. With `keep_ttl` a key that exists keeps its deadline.
   pub fn set_if(
      &self,
      key: impl AsRef<[u8]>,
      value: &[u8],
      expires_ms: u64,
      keep_ttl: bool,
      get: bool,
      cond: SetCond<'_>,
   ) -> Result<(bool, Option<SmallStr>), &'static str> {
      let key = key.as_ref();
      let hash = self.data.locate_bytes(key).0;
      let entry = std::ptr::null();
      self.set_if_at(key, hash, entry, value, expires_ms, keep_ttl, get, cond)
   }

   /// See `getset_to_buf` for `hash` and `entry`.
   #[allow(clippy::too_many_arguments)]
   pub(crate) fn set_if_at(
      &self,
      key: &[u8],
      hash: u64,
      entry: *const (),
      value: &[u8],
      expires_ms: u64,
      keep_ttl: bool,
      get: bool,
      cond: SetCond<'_>,
   ) -> Result<(bool, Option<SmallStr>), &'static str> {
      let fresh = |expires_ms| StoreValue {
         value: FyroDB::String(SmallStr::from_slice(value)),
         expires_ms,
      };
      loop {
         // Stays `None` for a key that is not in the map at all.
         let mut seen = None;
         let admits = |current: &StoreValue| {
            let exists = !current.is_expired();
            let admitted = if exists {
               cond.admits(current)
            } else {
               Ok(cond.admits_missing())
            };
            let old = match current.value.as_string() {
               _ if !(exists && get) => Ok(None),
               Some(old) => Ok(Some(old.clone())),
               None => Err("WRONGTYPE"),
            };
            let outcome = old.and_then(|old| Ok((admitted?, old)));
            let stored = matches!(outcome, Ok((true, _)));
            seen = Some(outcome);
            stored
         };
         let ttls = self.data.update_if_at(key, hash, entry, admits, |current| {
            let kept = keep_ttl && !current.is_expired();
            let deadline = if kept { current.expires_ms } else { expires_ms };
            let before = std::mem::replace(&mut current.expires_ms, deadline);
            match &mut current.value {
               FyroDB::String(s) => s.overwrite_bytes(value),
               other => *other = FyroDB::String(SmallStr::from_slice(value)),
            }
            (before != 0, deadline != 0)
         });
         match ttls {
            Some((false, true)) => self.add_ttl(),
            Some((true, false)) => self.sub_ttl(),
            _ => {}
         }
         if let Some(outcome) = seen {
            return outcome;
         }
         if !cond.admits_missing() {
            return Ok((false, None));
         }
         if self
            .data
            .insert_if_absent_bytes_hinted(key, Some(hash), fresh(expires_ms))
         {
            if expires_ms != 0 {
               self.add_ttl();
            }
            return Ok((true, None));
         }
      }
   }

   /// Deletes the key if it holds exactly the string `expect`.
   pub fn delifeq(&self, key: &[u8], expect: &[u8]) -> Result<bool, &'static str> {
      let mut wrong_type = false;
      let mut had_ttl = false;
      let removed = self.data.remove_if_bytes(key, |val| {
         if val.is_expired() || val.value.is_drained_collection() {
            return false;
         }
         let current = val.value.as_string();
         wrong_type = current.is_none();
         had_ttl = val.expires_ms != 0;
         current.is_some_and(|s| s.as_bytes() == expect)
      });
      if removed {
         if had_ttl {
            self.sub_ttl();
         }
         self.record_removal(key);
      }
      if wrong_type {
         Err("WRONGTYPE")
      } else {
         Ok(removed)
      }
   }

   pub fn setnx(&self, key: &str, value: impl AsRef<[u8]>) -> bool {
      let outcome = self.set_if(key, value.as_ref(), 0, false, false, SetCond::Nx);
      outcome.is_ok_and(|(stored, _)| stored)
   }

   /// `SET key value NX`: whether it was stored. See `getset_to_buf` for `hash` and `entry`.
   pub(crate) fn set_nx_at(
      &self,
      key: &[u8],
      hash: u64,
      entry: *const (),
      value: &[u8],
      expires_ms: u64,
      pin: &customhash::Guard,
   ) -> bool {
      let live = |v: &StoreValue| Some(!v.is_expired());
      // SAFETY: probed under `pin`; the deadline is in the value's own bytes.
      let peeked = unsafe { self.data.peek_entry(key, hash, entry, pin, live) };
      if peeked == Some(true) {
         return false;
      }
      if peeked.is_none() {
         let fresh = StoreValue {
            value: FyroDB::String(SmallStr::from_slice(value)),
            expires_ms,
         };
         if (self.data).insert_if_absent_bytes_hinted(key, Some(hash), fresh) {
            if expires_ms != 0 {
               self.add_ttl();
            }
            return true;
         }
      }
      let nx = SetCond::Nx;
      let outcome = self.set_if_at(key, hash, entry, value, expires_ms, false, false, nx);
      outcome.is_ok_and(|(stored, _)| stored)
   }

   pub fn append(&self, key: &str, suffix: impl AsRef<[u8]>) -> Result<usize, &'static str> {
      let hash = self.data.locate_key(key).0;
      self.append_at(key.as_bytes(), hash, std::ptr::null(), suffix.as_ref())
   }

   pub(crate) fn append_at(
      &self,
      key: &[u8],
      hash: u64,
      entry: *const (),
      suffix: &[u8],
   ) -> Result<usize, &'static str> {
      loop {
         let mut had_ttl = false;
         let result = self.data.update_at(key, hash, entry, |val| {
            if val.is_expired() {
               had_ttl = val.expires_ms != 0;
               *val = StoreValue::string_small(SmallStr::from_slice(suffix));
               return Ok(suffix.len());
            }
            match val.value.as_string_mut() {
               Some(s) => {
                  s.push_bytes(suffix);
                  Ok(s.len())
               }
               None => Err("WRONGTYPE"),
            }
         });
         if let Some(result) = result {
            if had_ttl {
               self.sub_ttl();
            }
            return result;
         }
         let fresh = StoreValue::string_small(SmallStr::from_slice(suffix));
         if (self.data).insert_if_absent_bytes_hinted(key, Some(hash), fresh) {
            return Ok(suffix.len());
         }
      }
   }

   pub fn strlen(&self, key: &str) -> Result<usize, &'static str> {
      match unsafe { self.data.peek_with(key, |e| Some(e.strlen())) } {
         Peeked::Missing => Ok(0),
         Peeked::Answer(reply) => reply,
         Peeked::Unknown => self.data.get_ref(key).map_or(Ok(0), |e| e.strlen()),
      }
   }

   pub fn getrange_to_buf(
      &self,
      key: &str,
      start: i64,
      end: i64,
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      let entry = self.data.get_ref(key);
      let range = entry
         .as_deref()
         .map_or(Ok(&[][..]), |v| range_of(v, start, end))?;
      crate::utils::resp::write_bulk_bytes(out, range);
      Ok(())
   }

   #[allow(clippy::too_many_arguments)]
   pub(crate) fn getrange_at(
      &self,
      key: &[u8],
      hash: u64,
      entry: *const (),
      start: i64,
      end: i64,
      pin: &customhash::Guard,
      out: &mut Vec<u8>,
   ) -> Result<(), &'static str> {
      // SAFETY: the caller probed the entry under `pin`.
      let read = unsafe { self.data.read_entry(key, hash, entry, pin) }
         .or_else(|| (self.data).read_pinned_hashed(key, hash, self.data.shard_of(hash), pin));
      let range = read
         .as_deref()
         .map_or(Ok(&[][..]), |v| range_of(v, start, end))?;
      crate::utils::resp::write_bulk_bytes(out, range);
      Ok(())
   }

   pub fn getrange(&self, key: &str, start: i64, end: i64) -> String {
      let entry = self.data.get_ref(key);
      let range = entry.as_deref().map(|v| range_of(v, start, end));
      String::from_utf8_lossy(range.and_then(Result::ok).unwrap_or_default()).into_owned()
   }

   pub fn setrange(
      &self,
      key: &str,
      offset: usize,
      value: impl AsRef<[u8]>,
   ) -> Result<usize, &'static str> {
      let hash = self.data.locate_key(key).0;
      let entry = std::ptr::null();
      self.setrange_at(key.as_bytes(), hash, entry, offset, value.as_ref())
   }

   pub(crate) fn setrange_at(
      &self,
      key: &[u8],
      hash: u64,
      entry: *const (),
      offset: usize,
      value: &[u8],
   ) -> Result<usize, &'static str> {
      let Some(needed) = offset.checked_add(value.len()) else {
         return Err("offset is out of range");
      };
      if needed > MAX_STRING_BYTES {
         return Err("string exceeds maximum allowed size");
      }
      if value.is_empty() {
         return self.strlen(crate::storage::key_str(key));
      }
      let overwrite = |s: &mut SmallStr| {
         s.ensure_len(needed);
         s.as_bytes_mut()[offset..needed].copy_from_slice(value);
         s.len()
      };
      loop {
         let mut had_ttl = false;
         let result = self.data.update_at(key, hash, entry, |val| {
            if val.is_expired() {
               had_ttl = val.expires_ms != 0;
               *val = StoreValue::string_small(SmallStr::from_slice(&[]));
            }
            val.value.as_string_mut().map(overwrite).ok_or("WRONGTYPE")
         });
         if let Some(result) = result {
            if had_ttl {
               self.sub_ttl();
            }
            return result;
         }
         let mut fresh = SmallStr::from_slice(&[]);
         let len = overwrite(&mut fresh);
         let fresh = StoreValue::string_small(fresh);
         if (self.data).insert_if_absent_bytes_hinted(key, Some(hash), fresh) {
            return Ok(len);
         }
      }
   }

   fn int_op(&self, key: &[u8], delta: i64) -> Result<i64, &'static str> {
      self.add_at(key, self.data.locate_bytes(key).0, std::ptr::null(), delta)
   }

   pub fn incr_bytes(&self, key: &[u8]) -> Result<i64, &'static str> {
      self.int_op(key, 1)
   }

   pub(crate) fn add_at(
      &self,
      key: &[u8],
      hash: u64,
      entry: *const (),
      delta: i64,
   ) -> Result<i64, &'static str> {
      loop {
         let mut had_ttl = false;
         let result = self.data.update_at(key, hash, entry, |val| {
            if val.is_expired() {
               had_ttl = true;
               *val = counter_from(delta);
               return Ok(delta);
            }
            let FyroDB::String(s) = &mut val.value else {
               return Err("WRONGTYPE");
            };
            let n =
               parse_i64_bytes(s.as_bytes()).ok_or("value is not an integer or out of range")?;
            let new = (n.checked_add(delta)).ok_or("increment or decrement would overflow")?;
            *s = SmallStr::from_int(new);
            Ok(new)
         });
         if let Some(result) = result {
            if had_ttl {
               self.sub_ttl();
            }
            return result;
         }
         if (self.data).insert_if_absent_bytes_hinted(key, Some(hash), counter_from(delta)) {
            return Ok(delta);
         }
      }
   }

   #[inline]
   pub fn incr(&self, key: &str) -> Result<i64, &'static str> {
      self.int_op(key.as_bytes(), 1)
   }
   pub fn decr(&self, key: &str) -> Result<i64, &'static str> {
      self.int_op(key.as_bytes(), -1)
   }
   pub fn incrby(&self, key: &str, by: i64) -> Result<i64, &'static str> {
      self.int_op(key.as_bytes(), by)
   }
   pub fn decrby(&self, key: &str, by: i64) -> Result<i64, &'static str> {
      let delta = by
         .checked_neg()
         .ok_or("increment or decrement would overflow")?;
      self.int_op(key.as_bytes(), delta)
   }

   pub fn incrbyfloat(&self, key: &str, by: f64) -> Result<f64, &'static str> {
      const NOT_FINITE: &str = "increment would produce NaN or Infinity";
      if !by.is_finite() {
         return Err(NOT_FINITE);
      }
      // `+ 0.0` turns a negative zero into "0", as Redis prints it.
      let first = by + 0.0;
      loop {
         let mut had_ttl = false;
         let result = self.data.update_with(key, |val| {
            if val.is_expired() {
               had_ttl = val.expires_ms != 0;
               *val = StoreValue::string_small(SmallStr::from_float(first));
               return Ok(first);
            }
            let s = val.value.as_string().ok_or("WRONGTYPE")?;
            let current = match s.try_as_str().ok().and_then(|s| s.parse::<f64>().ok()) {
               Some(n) if n.is_finite() => n,
               _ => return Err("value is not a valid float"),
            };
            let next = current + by + 0.0;
            if !next.is_finite() {
               return Err(NOT_FINITE);
            }
            val.value = FyroDB::String(SmallStr::from_float(next));
            Ok(next)
         });
         if let Some(result) = result {
            if had_ttl {
               self.sub_ttl();
            }
            return result;
         }
         let fresh = StoreValue::string_small(SmallStr::from_float(first));
         if self.data.insert_if_absent_str(key, fresh) {
            return Ok(first);
         }
      }
   }
}

#[inline]
fn extract_lcs_bytes(entry: Option<&StoreValue>) -> Result<&[u8], &'static str> {
   match entry {
      None => Ok(&[][..]),
      Some(e) if e.is_expired() => Ok(&[][..]),
      Some(e) => match e.value.as_string() {
         Some(s) => Ok(s.as_bytes()),
         None => Err("WRONGTYPE"),
      },
   }
}

impl Store {
   pub fn lcs(&self, key1: &str, key2: &str) -> Result<String, &'static str> {
      String::from_utf8(self.lcs_bytes(key1, key2)?).map_err(|_| "LCS result is not UTF-8")
   }

   pub fn lcs_bytes(&self, key1: &str, key2: &str) -> Result<Vec<u8>, &'static str> {
      let ref1 = self.data.get_ref(key1);
      let ref2 = self.data.get_ref(key2);

      let s1 = extract_lcs_bytes(ref1.as_deref())?;
      let s2 = extract_lcs_bytes(ref2.as_deref())?;

      let mut result = Vec::new();
      hirschberg(s1, s2, &mut result);
      Ok(result)
   }

   pub fn lcs_len(&self, key1: &str, key2: &str) -> Result<usize, &'static str> {
      let ref1 = self.data.get_ref(key1);
      let ref2 = self.data.get_ref(key2);

      let s1 = extract_lcs_bytes(ref1.as_deref())?;
      let s2 = extract_lcs_bytes(ref2.as_deref())?;

      if s1 == s2 {
         return Ok(s1.len());
      }
      let (long, short) = if s1.len() >= s2.len() {
         (s1, s2)
      } else {
         (s2, s1)
      };
      if short.is_empty() {
         return Ok(0);
      }
      Ok(lcs_last_row(long.iter(), short.iter())[short.len()] as usize)
   }
}

#[cfg(test)]
mod auto_set_tests {
   use super::*;

   #[test]
   fn heap_updates_without_hints_reuse_storage_and_reset_expiry() {
      let store = Store::with_config(2, usize::MAX);
      let first = "a".repeat(64);
      let second = "b".repeat(64);
      store.set_string_auto("key", None, std::ptr::null(), &first, u64::MAX);
      let allocation = {
         let value = store.data.get_ref("key").unwrap();
         value.value.as_string().unwrap().as_bytes().as_ptr() as usize
      };
      store.set_string_auto("key", None, std::ptr::null(), &second, 0);
      {
         let value = store.data.get_ref("key").unwrap();
         let bytes = value.value.as_string().unwrap().as_bytes();
         assert_eq!(bytes, second.as_bytes());
         assert_eq!(bytes.as_ptr() as usize, allocation);
      }
      assert_eq!(store.ttl_value_ms("key"), -1);
      let snapshot = store.get("key").unwrap();
      store.set_string_auto("key", None, std::ptr::null(), &"c".repeat(24), 0);
      assert_eq!(snapshot, second);
      assert_eq!(store.get("key").unwrap(), "c".repeat(24));
      store.hset("hash", &[("field", "value")]).unwrap();
      store.set_string_auto("hash", None, std::ptr::null(), &first, 0);
      assert_eq!(store.get("hash").unwrap(), first);
   }
}
