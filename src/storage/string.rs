use crate::storage::{
   store::Store,
   value::{FyroDB, SmallStr, StoreValue},
};
use customhash::{Full, Peeked};

const MAX_STRING_BYTES: usize = 512 * 1024 * 1024;

/// The existence/value condition of `SET`, including exact byte comparisons
/// with `IFEQ` and `IFNE`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetCond<'a> {
   Always,
   Nx,
   Xx,
   IfEq(&'a [u8]),
   IfNe(&'a [u8]),
}

impl SetCond<'_> {
   /// Whether a live key may be overwritten. A value comparison on a
   /// non-string is `WRONGTYPE`.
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

fn lcs_last_row(a: &[u8], b: &[u8]) -> Vec<u16> {
   let n = b.len();
   let mut prev = vec![0u16; n + 1];
   let mut curr = vec![0u16; n + 1];
   for &ai in a {
      for j in 1..=n {
         curr[j] = if ai == b[j - 1] {
            prev[j - 1] + 1
         } else {
            prev[j].max(curr[j - 1])
         };
      }
      std::mem::swap(&mut prev, &mut curr);
      curr.fill(0);
   }
   prev
}

fn hirschberg(a: &[u8], b: &[u8], out: &mut Vec<u8>) {
   if a.is_empty() || b.is_empty() {
      return;
   }
   if a.len() == 1 {
      if b.contains(&a[0]) {
         out.push(a[0]);
      }
      return;
   }
   let mid = a.len() / 2;
   let row_top = lcs_last_row(&a[..mid], b);
   let a_bot: Vec<u8> = a[mid..].iter().copied().rev().collect();
   let b_rev: Vec<u8> = b.iter().copied().rev().collect();
   let row_bot = lcs_last_row(&a_bot, &b_rev);
   let n = b.len();
   let mut best_j = 0;
   let mut best_score = 0u16;
   for j in 0..=n {
      let score = row_top[j] + row_bot[n - j];
      if score >= best_score {
         best_score = score;
         best_j = j;
      }
   }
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
            return Some(String::from_utf8_lossy(s.as_bytes()).into_owned());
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
               return Some(String::from_utf8_lossy(s.as_bytes()).into_owned());
            }
            return None;
         }
      }
      let result = self.data.get_locked(key, |val| {
         if val.is_expired() {
            return Err(());
         }
         Ok(val.value.as_string().map(|s| s.to_string()))
      })?;
      match result {
         Err(()) => {
            self.data.remove_if(key, |value| value.is_expired());
            None
         }
         Ok(v) => v,
      }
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
                  match read.as_deref().and_then(|value| value.value.as_string()) {
                     Some(value) => value.write_resp(out),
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
         if let crate::storage::value::FyroDB::String(s) = &val.value {
            s.write_resp(out);
            return true;
         }
         false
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
               if !self.data.read_epoch_active()
                  && let Ok(key) = std::str::from_utf8(key)
               {
                  self.data.remove_if(key, |value| value.is_expired());
               }
               return false;
            }
            if let crate::storage::value::FyroDB::String(s) = &read.value {
               s.write_resp(out);
               return true;
            }
            return false;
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
            return false;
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
      let epoch = self.data.write_epoch();
      match self
         .data
         .probe_or_insert_pinned_bytes(hash, key, pin, &epoch, || StoreValue {
            value: crate::storage::value::FyroDB::String(SmallStr::from_slice(value)),
            expires_ms,
         }) {
         customhash::FastSet::Existing(entry) => unsafe {
            self.overwrite_entry(key, hash, entry, value, expires_ms, &epoch);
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

   /// Bytes-key fallback (get_to_buf_fallback twin).
   fn get_to_buf_fallback_bytes(&self, key: &[u8], hash: u64, out: &mut Vec<u8>) -> bool {
      let idx = self.data.shard_of(hash);
      let mut expired = false;
      let matched = self.data.with_entry_pinned_bytes(key, hash, idx, |val| {
         if val.expires_ms != 0 && val.is_expired() {
            expired = true;
            return false;
         }
         if let crate::storage::value::FyroDB::String(s) = &val.value {
            s.write_resp(out);
            return true;
         }
         false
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
      self.try_getset(key, new_value).ok().flatten()
   }

   pub fn try_getset(
      &self,
      key: &str,
      new_value: impl AsRef<[u8]>,
   ) -> Result<Option<SmallStr>, &'static str> {
      let new_value = new_value.as_ref();
      loop {
         let mut had_ttl = false;
         let result = self.data.update_with(key, |val| {
            let old = if val.is_expired() {
               None
            } else {
               Some(val.value.as_string().cloned().ok_or("WRONGTYPE")?)
            };
            had_ttl = val.expires_ms != 0;
            *val = StoreValue::string_small(SmallStr::from_slice(new_value));
            Ok(old)
         });
         if let Some(old) = result {
            if had_ttl {
               self.sub_ttl();
            }
            return old;
         }
         let fresh = StoreValue::string_small(SmallStr::from_slice(new_value));
         if self.data.insert_if_absent_str(key, fresh) {
            return Ok(None);
         }
      }
   }

   pub fn getex_ms(&self, key: &str, expires_ms: u64) -> Option<SmallStr> {
      let (result, ttl_change) = self.data.update_with(key, |val| {
         if val.is_expired() {
            return (None, 0i8);
         }
         let Some(s) = val.value.as_string().cloned() else {
            return (None, 0);
         };
         let ttl_change = match (val.expires_ms == 0, expires_ms == 0) {
            (true, false) => 1,
            (false, true) => -1,
            _ => 0,
         };
         val.expires_ms = expires_ms;
         (Some(s), ttl_change)
      })?;
      match ttl_change {
         1 => self.add_ttl(),
         -1 => self.sub_ttl(),
         _ => {}
      }
      result
   }

   /// Conditional `SET`: stores `value` when `cond` admits the key's current state.
   /// Returns whether it was stored and, with `get`, the previous string. With
   /// `keep_ttl` an existing key keeps its deadline instead of taking `expires_ms`.
   /// A value comparison or `get` against a live non-string key is `WRONGTYPE`.
   pub fn set_if(
      &self,
      key: &str,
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
         // A rejected write must not touch the entry (including WATCH and snapshot
         // tracking). Distinguish a rejected update from a physically missing key.
         let mut rejected = None;
         let result = self.data.try_update(key, |current| {
            let exists = !current.is_expired();
            let old = if exists && get {
               let Some(old) = current.value.as_string().cloned() else {
                  rejected = Some(Err("WRONGTYPE"));
                  return None;
               };
               Some(old)
            } else {
               None
            };
            let admitted = if exists {
               cond.admits(current)
            } else {
               Ok(cond.admits_missing())
            };
            match admitted {
               Ok(true) => {}
               Ok(false) => {
                  rejected = Some(Ok((false, old)));
                  return None;
               }
               Err(error) => {
                  rejected = Some(Err(error));
                  return None;
               }
            }
            let new_expires_ms = if keep_ttl && exists {
               current.expires_ms
            } else {
               expires_ms
            };
            Some((
               fresh(new_expires_ms),
               (old, current.expires_ms != 0, new_expires_ms != 0),
            ))
         });
         if let Some((old, had_ttl, has_ttl)) = result {
            match (had_ttl, has_ttl) {
               (false, true) => self.add_ttl(),
               (true, false) => self.sub_ttl(),
               _ => {}
            }
            return Ok((true, old));
         }
         if let Some(outcome) = rejected {
            return outcome;
         }
         if !cond.admits_missing() {
            return Ok((false, None));
         }
         if self.data.insert_if_absent_str(key, fresh(expires_ms)) {
            if expires_ms != 0 {
               self.add_ttl();
            }
            return Ok((true, None));
         }
      }
   }

   /// `DELIFEQ key value`: deletes the key when it holds exactly the string `expect`.
   /// A missing or expired key and a different value are `Ok(false)`; a non-string key
   /// is `WRONGTYPE`. Compare and delete happen under one entry guard.
   pub fn delifeq(&self, key: &str, expect: &[u8]) -> Result<bool, &'static str> {
      let mut wrong_type = false;
      let mut had_ttl = false;
      let removed = self.data.remove_if(key, |val| {
         if val.is_expired() || val.value.is_drained_collection() {
            return false;
         }
         match val.value.as_string() {
            None => {
               wrong_type = true;
               false
            }
            Some(s) if s.as_bytes() == expect => {
               had_ttl = val.expires_ms != 0;
               true
            }
            Some(_) => false,
         }
      });
      if wrong_type {
         return Err("WRONGTYPE");
      }
      if removed {
         if had_ttl {
            self.sub_ttl();
         }
         self.record_current_value(key);
      }
      Ok(removed)
   }

   pub fn setnx(&self, key: &str, value: impl AsRef<[u8]>) -> bool {
      let outcome = self.set_if(key, value.as_ref(), 0, false, false, SetCond::Nx);
      outcome.is_ok_and(|(stored, _)| stored)
   }

   pub fn append(&self, key: &str, suffix: impl AsRef<[u8]>) -> Result<usize, &'static str> {
      let suffix = suffix.as_ref();
      loop {
         let mut had_ttl = false;
         let result = self.data.update_with(key, |val| {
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
         if self.data.insert_if_absent_str(key, fresh) {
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
      let entry = match self.data.get_ref(key) {
         Some(e) if !e.is_expired() => e,
         _ => {
            crate::utils::resp::write_bulk(out, "");
            return Ok(());
         }
      };
      let s = match entry.value.as_string() {
         Some(s) => s,
         None => return Err("WRONGTYPE"),
      };

      let len = s.len() as i64;
      if len == 0 || (start < 0 && end < 0 && start > end) {
         crate::utils::resp::write_bulk(out, "");
         return Ok(());
      }

      let start = if start < 0 {
         (len + start).max(0)
      } else {
         start.min(len)
      } as usize;
      let mut end = if end < 0 {
         (len + end).max(0)
      } else {
         end.min(len - 1)
      } as usize;

      if start > end {
         crate::utils::resp::write_bulk(out, "");
         return Ok(());
      }

      end += 1;
      crate::utils::resp::write_bulk_bytes(out, &s.as_bytes()[start..end]);
      Ok(())
   }

   pub fn getrange(&self, key: &str, start: i64, end: i64) -> String {
      let entry = match self.data.get_ref(key) {
         Some(e) if !e.is_expired() => e,
         _ => return String::new(),
      };
      let s = match entry.value.as_string() {
         Some(s) => s,
         None => return String::new(),
      };

      let len = s.len() as i64;
      if len == 0 || (start < 0 && end < 0 && start > end) {
         return String::new();
      }

      let start = if start < 0 {
         (len + start).max(0)
      } else {
         start.min(len)
      } as usize;
      let mut end = if end < 0 {
         (len + end).max(0)
      } else {
         end.min(len - 1)
      } as usize;

      if start > end {
         return String::new();
      }

      end += 1;
      String::from_utf8_lossy(&s.as_bytes()[start..end]).into_owned()
   }

   pub fn setrange(
      &self,
      key: &str,
      offset: usize,
      value: impl AsRef<[u8]>,
   ) -> Result<usize, &'static str> {
      let value = value.as_ref();
      let Some(needed) = offset.checked_add(value.len()) else {
         return Err("offset is out of range");
      };
      if needed > MAX_STRING_BYTES {
         return Err("string exceeds maximum allowed size");
      }
      if value.is_empty() {
         return self.strlen(key);
      }
      let overwrite = |s: &mut SmallStr| {
         s.ensure_len(needed);
         s.as_bytes_mut()[offset..needed].copy_from_slice(value);
         s.len()
      };
      loop {
         let mut had_ttl = false;
         let result = self.data.update_with(key, |val| {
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
         if self
            .data
            .insert_if_absent_str(key, StoreValue::string_small(fresh))
         {
            return Ok(len);
         }
      }
   }

   #[inline]
   fn int_op(&self, key: &str, delta: i64) -> Result<i64, &'static str> {
      self.int_op_hinted(key, None, delta)
   }

   pub fn incr_bytes(&self, key: &[u8]) -> Result<i64, &'static str> {
      self.int_op_hinted_bytes(key, None, 1)
   }

   #[inline(always)]
   fn parse_i64_bytes(bytes: &[u8]) -> Option<i64> {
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

   fn int_op_hinted(&self, key: &str, hash: Option<u64>, delta: i64) -> Result<i64, &'static str> {
      self.int_op_hinted_bytes(key.as_bytes(), hash, delta)
   }

   /// Bytes-key twin of the integer ops (audit S-2).
   fn int_op_hinted_bytes(
      &self,
      key: &[u8],
      hash: Option<u64>,
      delta: i64,
   ) -> Result<i64, &'static str> {
      loop {
         let result =
            self
               .data
               .update_with_hinted_bytes(key, hash, |val| match val.value.as_string() {
                  Some(s) => {
                     let bytes = s.as_bytes();
                     let n = match Self::parse_i64_bytes(bytes) {
                        Some(n) => n,
                        None => return Err("value is not an integer or out of range"),
                     };
                     let Some(new) = n.checked_add(delta) else {
                        return Err("increment or decrement would overflow");
                     };
                     val.value = crate::storage::value::FyroDB::String(SmallStr::from_int(new));
                     Ok(new)
                  }
                  None => Err("WRONGTYPE"),
               });
         if let Some(r) = result {
            return r;
         }
         if self.data.insert_if_absent_bytes_hinted(
            key,
            hash,
            StoreValue::string_small(SmallStr::from_int(delta)),
         ) {
            return Ok(delta);
         }
      }
   }

   #[inline]
   pub fn incr(&self, key: &str) -> Result<i64, &'static str> {
      self.int_op_hinted(key, None, 1)
   }
   pub fn decr(&self, key: &str) -> Result<i64, &'static str> {
      self.int_op(key, -1)
   }
   pub fn incrby(&self, key: &str, by: i64) -> Result<i64, &'static str> {
      self.int_op(key, by)
   }
   pub fn decrby(&self, key: &str, by: i64) -> Result<i64, &'static str> {
      let delta = by
         .checked_neg()
         .ok_or("increment or decrement would overflow")?;
      self.int_op(key, delta)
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

      let b1 = s1;
      let b2 = s2;
      let m = b1.len();
      let n = b2.len();

      if m == 0 || n == 0 {
         return Ok(0);
      }

      let mut prev = vec![0u16; n + 1];
      let mut curr = vec![0u16; n + 1];
      for i in 1..=m {
         for j in 1..=n {
            curr[j] = if b1[i - 1] == b2[j - 1] {
               prev[j - 1] + 1
            } else {
               prev[j].max(curr[j - 1])
            };
         }
         std::mem::swap(&mut prev, &mut curr);
         curr.fill(0);
      }
      Ok(prev[n] as usize)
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
