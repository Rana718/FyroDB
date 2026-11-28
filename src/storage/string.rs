use crate::storage::{
   store::Store,
   value::{SmallStr, StoreValue},
};
use customhash::Full;

const MAX_STRING_BYTES: usize = 512 * 1024 * 1024;

#[inline(always)]
fn validate_expiry(expiry: u64) {
   if expiry != 0 {
      StoreValue::with_expiry(
         crate::storage::value::FyroDB::String(SmallStr::new("")),
         expiry,
      );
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
      if value.expires_ms().is_some() {
         self.add_ttl();
      }
      self.data.insert_str(key, value);
   }

   pub fn try_set_value(&self, key: &str, value: StoreValue) -> Result<(), Full> {
      if value.expires_ms().is_some() {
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
      let store_val = StoreValue::with_expiry(
         crate::storage::value::FyroDB::String(SmallStr::new(value)),
         expires_ms,
      );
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
      let store_val = StoreValue::with_expiry(
         crate::storage::value::FyroDB::String(SmallStr::new(value)),
         expires_ms,
      );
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
      let store_val = StoreValue::with_expiry(
         crate::storage::value::FyroDB::String(SmallStr::new(value)),
         expires_ms,
      );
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
      let store_val = StoreValue::with_expiry(
         crate::storage::value::FyroDB::String(SmallStr::from_slice(value)),
         expires_ms,
      );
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
      let store_val = StoreValue::with_expiry(
         crate::storage::value::FyroDB::String(SmallStr::new(value)),
         expires_ms,
      );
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
         if (state1 & customhash::STATE_MATCH_MASK) == expected && e.key.eq_str(key) {
            let val = unsafe { (*e.value.get()).assume_init_ref() };
            if (val.expires_ms().is_none() || !val.is_expired())
               && let crate::storage::value::FyroDB::String(s) = &val.value
               && s.is_inline()
            {
               let s_copy = s.clone();
               std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
               let state2 = e.state.load(std::sync::atomic::Ordering::Acquire);
               if state1 == state2 {
                  return Some(s_copy.as_str().to_string());
               }
            }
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
               return Some(s.as_str().to_string());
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
         if (state1 & customhash::STATE_MATCH_MASK) == expected && e.key.eq_str(key) {
            let val = unsafe { (*e.value.get()).assume_init_ref() };
            if (val.expires_ms().is_none() || !val.is_expired())
               && let crate::storage::value::FyroDB::String(s) = &val.value
               && s.is_inline()
            {
               let s_copy = s.clone();
               std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
               let state2 = e.state.load(std::sync::atomic::Ordering::Acquire);
               if state1 == state2 {
                  return Some(s_copy);
               }
            }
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
               if read
                  .as_deref()
                  .is_none_or(|value| value.expires_ms().is_none())
               {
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
         if val.is_expired() {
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
         if (state1 & customhash::STATE_MATCH_MASK) == expected && e.key.eq_bytes(key) {
            let val = unsafe { (*e.value.get()).assume_init_ref() };
            if (val.expires_ms().is_none() || !val.is_expired())
               && let crate::storage::value::FyroDB::String(s) = &val.value
               && s.is_inline()
            {
               let s_copy = s.clone();
               std::sync::atomic::fence(std::sync::atomic::Ordering::Acquire);
               let state2 = e.state.load(std::sync::atomic::Ordering::Acquire);
               if state1 == state2 {
                  s_copy.write_resp(out);
                  return true;
               }
            }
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
      if val.is_expired() {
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
      validate_expiry(expires_ms);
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
                     self.data.snap_before_write(e);
                     let val = unsafe { (*e.value.get()).assume_init_mut() };
                     old_expires = val.expires_ms();
                     if old_expires.unwrap_or(0) != expires_ms {
                        val.set_expires_ms(expires_ms);
                     }
                     if let crate::storage::value::FyroDB::String(ref mut s) = val.value {
                        s.overwrite_bytes(value);
                     } else {
                        val.value =
                           crate::storage::value::FyroDB::String(SmallStr::from_slice(value));
                     }
                     customhash::unlock_write(&e.state, locked, true);
                     self.data.touched_bytes(key);
                     if old_expires.is_none() && expires_ms != 0 {
                        self.add_ttl();
                     } else if old_expires.is_some() && expires_ms == 0 {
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
      validate_expiry(expires_ms);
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
         .probe_or_insert_pinned_bytes(hash, key, pin, &epoch, || {
            StoreValue::with_expiry(
               crate::storage::value::FyroDB::String(SmallStr::from_slice(value)),
               expires_ms,
            )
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
      let store_val = StoreValue::new(crate::storage::value::FyroDB::String(SmallStr::from_slice(
         val_bytes,
      )));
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
         if val.is_expired() {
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

   #[inline(always)]
   pub fn get_to_buf_hinted_pinned(&self, key: &str, hash: Option<u64>, out: &mut Vec<u8>) -> bool {
      let (h, idx) = match hash {
         Some(h) => (h, self.data.shard_of(h)),
         None => self.data.locate_key(key),
      };
      let mut expired = false;
      let matched = self.data.with_entry_pinned(key, h, idx, |val| {
         if val.is_expired() {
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

   pub fn getdel(&self, key: &str) -> Option<SmallStr> {
      let entry = self.data.remove(key)?;
      if entry.is_expired() {
         return None;
      }
      match entry.value {
         crate::storage::value::FyroDB::String(s) => Some(s),
         _ => None,
      }
   }

   pub fn getset(&self, key: &str, new_value: &str) -> Option<SmallStr> {
      let result = self.data.update_with(key, |val| {
         let old = if val.is_expired() {
            None
         } else {
            val.value.as_string().cloned()
         };
         *val = StoreValue::new(crate::storage::value::FyroDB::String(SmallStr::new(
            new_value,
         )));
         old
      });
      match result {
         Some(old) => old,
         None => {
            self
               .data
               .insert_str(key, StoreValue::string_small(SmallStr::new(new_value)));
            None
         }
      }
   }

   pub fn getex_ms(&self, key: &str, expires_ms: u64) -> Option<SmallStr> {
      validate_expiry(expires_ms);
      let (result, ttl_change) = self.data.update_with(key, |val| {
         if val.is_expired() {
            return (None, 0i8);
         }
         let Some(s) = val.value.as_string().cloned() else {
            return (None, 0);
         };
         let ttl_change = match (val.expires_ms().is_none(), expires_ms == 0) {
            (true, false) => 1,
            (false, true) => -1,
            _ => 0,
         };
         val.set_expires_ms(expires_ms);
         (Some(s), ttl_change)
      })?;
      match ttl_change {
         1 => self.add_ttl(),
         -1 => self.sub_ttl(),
         _ => {}
      }
      result
   }

   pub fn setnx(&self, key: &str, value: &str) -> bool {
      let result = self.data.update_with(key, |current| {
         if current.is_expired() {
            *current = StoreValue::new(crate::storage::value::FyroDB::String(SmallStr::new(value)));
            true
         } else {
            false
         }
      });
      match result {
         Some(did_set) => did_set,
         None => {
            self.data.insert_str(
               key,
               StoreValue::new(crate::storage::value::FyroDB::String(SmallStr::new(value))),
            );
            true
         }
      }
   }

   pub fn append(&self, key: &str, suffix: &str) -> Result<usize, &'static str> {
      let result = self.data.update_with(key, |val| {
         if val.is_expired() {
            *val = StoreValue::new(crate::storage::value::FyroDB::String(SmallStr::new(suffix)));
            return Ok(suffix.len());
         }
         match val.value.as_string_mut() {
            Some(s) => {
               s.push_str(suffix);
               Ok(s.len())
            }
            None => Err("WRONGTYPE"),
         }
      });

      match result {
         Some(r) => r,
         None => {
            let len = suffix.len();
            self.data.insert_str(
               key,
               StoreValue::new(crate::storage::value::FyroDB::String(SmallStr::new(suffix))),
            );
            Ok(len)
         }
      }
   }

   pub fn strlen(&self, key: &str) -> Result<usize, &'static str> {
      match self.data.get_ref(key) {
         None => Ok(0),
         Some(e) if e.is_expired() => Ok(0),
         Some(e) => match e.value.as_string() {
            Some(s) => Ok(s.len()),
            None => Err("WRONGTYPE"),
         },
      }
   }

   pub fn getrange_to_buf(&self, key: &str, start: i64, end: i64, out: &mut Vec<u8>) -> bool {
      let entry = match self.data.get_ref(key) {
         Some(e) if !e.is_expired() => e,
         _ => {
            crate::utils::resp::write_bulk(out, "");
            return true;
         }
      };
      let s = match entry.value.as_string() {
         Some(s) => s,
         None => {
            crate::utils::resp::write_bulk(out, "");
            return true;
         }
      };

      let len = s.len() as i64;
      if len == 0 {
         crate::utils::resp::write_bulk(out, "");
         return true;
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
         return true;
      }

      end += 1;
      crate::utils::resp::write_bulk_bytes(out, &s.as_bytes()[start..end]);
      true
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
      if len == 0 {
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

   pub fn setrange(&self, key: &str, offset: usize, value: &str) -> Result<usize, &'static str> {
      let Some(needed) = offset.checked_add(value.len()) else {
         return Err("offset is out of range");
      };
      if needed > MAX_STRING_BYTES {
         return Err("string exceeds maximum allowed size");
      }

      let result = self
         .data
         .update_with(key, |val| match val.value.as_string_mut() {
            Some(s) => {
               let mut bytes = std::mem::take(s).into_bytes();
               if bytes.len() < needed {
                  bytes.resize(needed, 0u8);
               }
               bytes[offset..offset + value.len()].copy_from_slice(value.as_bytes());
               if std::str::from_utf8(&bytes).is_err() {
                  *s = SmallStr::from_bytes(bytes);
                  return Err("result would not be valid UTF-8");
               }
               let len = bytes.len();
               *s = SmallStr::from_bytes(bytes);
               Ok(len)
            }
            None => Err("WRONGTYPE"),
         });

      match result {
         Some(r) => r,
         None => {
            let mut bytes = vec![0u8; needed];
            bytes[offset..].copy_from_slice(value.as_bytes());
            if std::str::from_utf8(&bytes).is_err() {
               return Err("result would not be valid UTF-8");
            }
            let len = bytes.len();
            let new_str = SmallStr::from_bytes(bytes);
            if self
               .data
               .insert_if_absent_str(key, StoreValue::string_small(new_str))
            {
               Ok(len)
            } else {
               self.setrange(key, offset, value)
            }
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
   #[inline]
   pub fn incr_hinted(&self, key: &str, hash: Option<u64>) -> Result<i64, &'static str> {
      self.int_op_hinted(key, hash, 1)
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
      let result = self
         .data
         .update_with(key, |val| match val.value.as_string() {
            Some(s) => {
               let n = match s
                  .try_as_str()
                  .ok()
                  .and_then(|s| s.parse::<f64>().ok())
                  .ok_or(())
               {
                  Ok(n) => n,
                  Err(_) => return Err("value is not a valid float"),
               };
               let new = n + by;
               val.value = crate::storage::value::FyroDB::String(SmallStr::from_float(new));
               Ok(new)
            }
            None => Err("WRONGTYPE"),
         });

      match result {
         Some(r) => r,
         None => {
            self
               .data
               .insert_str(key, StoreValue::string_small(SmallStr::from_float(by)));
            Ok(by)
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
      let expiry = if cfg!(feature = "expiration") {
         u64::MAX
      } else {
         0
      };
      store.set_string_auto("key", None, std::ptr::null(), &first, expiry);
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
