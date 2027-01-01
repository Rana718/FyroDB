use super::*;
use crate::utils::resp::ReplyCap;

impl<'a> Conn<'a> {
   /// Dispatch buffered pipelines at this size. Incomplete frames can grow past it.
   const MAX_READ_AHEAD: usize = 128 * 1024;
   /// Bytes taken from one connection before the worker's others get a turn.
   const READ_TURN: usize = 512 * 1024;
   /// Milliseconds of commands from one connection before the others get a turn.
   const RUN_TURN_MS: u64 = 10;
   /// Dispatches between two looks at the clock.
   const CLOCK_DISPATCHES: u32 = 8;
   /// Dispatches per hold of the shared command guard.
   const GUARD_DISPATCHES: u32 = 64;

   #[inline]
   fn recv_raw(&self, ptr: *mut u8, len: usize) -> io::Result<usize> {
      use std::os::fd::AsRawFd;
      loop {
         let n = unsafe { libc::recv(self.stream.as_raw_fd(), ptr.cast(), len, 0) };
         if n >= 0 {
            return Ok(n as usize);
         }
         let err = io::Error::last_os_error();
         if err.kind() != io::ErrorKind::Interrupted {
            return Err(err);
         }
      }
   }

   const READ_EARLY_MAX: usize = 256;

   /// One read into the parser: the bytes taken and the room there was.
   #[inline]
   fn receive(&mut self) -> io::Result<(usize, usize)> {
      let (ptr, cap) = self.parser.read_spare();
      let n = self.recv_raw(ptr, cap)?;
      self.parser.did_fill(n);
      self.last_read = n;
      Ok((n, cap))
   }

   /// Reads before the connection's turn, so that the keys of all that are ready can be
   /// loaded together. The next `do_read_with` goes on from here. A client that sends more
   /// at once is left out: its pipeline loads its own keys.
   #[inline]
   pub(crate) fn read_early(&mut self) {
      if self.early.is_none()
         && self.last_read <= Self::READ_EARLY_MAX
         && self.parser.pending() == 0
         && self.park.is_none()
      {
         self.early = Some(self.receive());
      }
   }

   /// The key of the first command that waits in the buffer.
   #[inline]
   pub(crate) fn next_key(&self) -> Option<&[u8]> {
      let waiting = &self.parser.rbuf[self.parser.pos..self.parser.filled];
      prefetch::peek_cmd_key(waiting)
         .filter(|(cmd, _)| prefetch::names_key(cmd))
         .map(|(_, key)| key)
   }

   pub fn do_read(&mut self) -> bool {
      self.do_read_with::<false>()
   }

   pub(crate) fn do_read_with<const BATCH_SEND: bool>(&mut self) -> bool {
      #[cfg(feature = "bench-tools")]
      let raw_only = is_raw_arrival_only();
      #[cfg(not(feature = "bench-tools"))]
      let raw_only = false;

      let mut taken = 0;
      // Commands left from the last turn come before anything new is read, or
      // a slow pipeline would pile up in memory instead of in the socket.
      if std::mem::take(&mut self.read_again) && self.parser.pending() != 0 {
         if !self.run_buffered::<true>() {
            return false;
         }
         if self.read_again {
            return BATCH_SEND || self.store.has_unsettled_records() || self.do_write();
         }
      }
      loop {
         let got = self.early.take().unwrap_or_else(|| self.receive());
         let (n, cap) = match got {
            // What came before the close is still to be answered.
            Ok((0, _)) => {
               self.peer_closed = true;
               break;
            }
            Ok(got) => got,
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break,
            Err(_) => return false,
         };
         if !raw_only
            && self.parser.pending() >= Self::MAX_READ_AHEAD
            && self.parser.filled >= self.parser.min_needed
            && !self.run_buffered::<true>()
         {
            return false;
         }
         if self.read_again {
            return BATCH_SEND || self.store.has_unsettled_records() || self.do_write();
         }
         if n < cap {
            break;
         }
         taken += n;
         if taken >= Self::READ_TURN {
            // Readiness is edge-triggered: the worker has to come back by itself.
            self.read_again = true;
            break;
         }
      }

      #[cfg(feature = "bench-tools")]
      if is_raw_arrival_only() {
         let unparsed = self.parser.filled - self.parser.pos;
         record_raw_arrival(unparsed);
         self.parser.pos = self.parser.filled;
         return true;
      }

      if !self.run_buffered::<true>() {
         return false;
      }
      // Records owed to the AOF are settled once per loop pass, then replies go out.
      BATCH_SEND || self.store.has_unsettled_records() || self.do_write()
   }

   /// Parse and execute commands in read buffer, pausing if parked and
   /// preserving unparsed bytes. Returns false on protocol error.
   pub fn process_buffered(&mut self) -> bool {
      let open = self.process_buffered_inner::<false, false>();
      self.reply_from = usize::MAX;
      open
   }

   pub(crate) fn set_resp3(&mut self, on: bool) {
      self.resp3 = on;
      self.reply_from = usize::MAX;
   }

   /// Turns the replies of the last command into RESP3.
   #[cold]
   pub(super) fn settle_resp3(&mut self) {
      if self.reply_from < self.parser.wbuf.len() {
         crate::utils::resp3::convert(&mut self.parser.wbuf, self.reply_from, self.reply_shape);
      }
      self.reply_from = self.parser.wbuf.len();
   }

   #[cold]
   pub(super) fn expect_reply_to(&mut self, raw: &[(*const u8, usize)]) {
      let args: smallvec::SmallVec<[&[u8]; 16]> = raw
         .iter()
         .map(|&part| unsafe { part_bytes(part) })
         .collect();
      self.reply_shape = crate::utils::resp3::shape_of(&args);
   }

   /// `process_buffered` for a live socket: after a bad frame, replies to the commands before it go out before the close.
   /// Sets `read_again` when it stopped early to let other connections go on.
   pub(super) fn run_buffered<const STREAM_IO: bool>(&mut self) -> bool {
      let open = if self.resp3 {
         self.process_buffered_inner::<false, true>()
      } else {
         self.process_buffered_inner::<STREAM_IO, true>()
      };
      self.reply_from = usize::MAX;
      if open {
         return true;
      }
      if !self.over_limit {
         let error = b"-ERR Protocol error\r\n";
         self.parser.wbuf.extend_from_slice(error);
         self.do_write();
      }
      false
   }

   fn process_buffered_inner<const STREAM_IO: bool, const TURNS: bool>(&mut self) -> bool {
      let _cap = (self.output_limit != usize::MAX).then(ReplyCap::new);
      let pin = customhash::pin();
      let store = self.store;
      let mut turn_ends = None;
      let mut batch_guard = Some(store.command_guard(self.worker));
      // Kept over a run of multi-key commands, so a pipeline of them pays once.
      let mut multi_key: Option<crate::storage::store::MultiKeyGuard<'_>> = None;
      let mut prefetched = 0usize;
      let mut read_only = true;
      let mut dispatches = 0u32;
      loop {
         if self.resp3 {
            self.settle_resp3();
         }
         // Re-take the shared guard every few dispatches so exclusive EVAL/EXEC/WATCH waits stay bounded.
         dispatches += 1;
         if dispatches.is_multiple_of(Self::GUARD_DISPATCHES) {
            drop(multi_key.take());
            drop(batch_guard.take());
         }
         if TURNS && dispatches.is_multiple_of(Self::CLOCK_DISPATCHES) {
            let now = crate::cluster::lease::mono_ms();
            if now >= *turn_ends.get_or_insert(now + Self::RUN_TURN_MS)
               && self.parser.pending() != 0
            {
               self.read_again = true;
               return true;
            }
         }
         if batch_guard.is_none() {
            batch_guard = Some(store.command_guard(self.worker));
         }
         if self.park.is_some() {
            drop(batch_guard.take());
            return true;
         }
         if self.output_limit != usize::MAX {
            if self.over_limit || self.unsent() > self.output_limit || ReplyCap::overflowed() {
               drop(multi_key.take());
               drop(batch_guard.take());
               if !self.do_write() {
                  return false;
               }
               continue;
            }
            self.cap_replies();
         }
         if self.parser.pos >= prefetched && !self.parser.in_partial() {
            prefetched = self.prefetch_ahead();
         }
         match self.parser.parse_one() {
            ParseResult::Complete => {
               let raw_ptr = self.parser.parts_raw.as_ptr();
               let raw_len = self.parser.parts_raw.len();
               let raw = unsafe { std::slice::from_raw_parts(raw_ptr, raw_len) };
               let cmd = if raw.is_empty() {
                  &[][..]
               } else {
                  unsafe { part_bytes(raw[0]) }
               };
               let id = cmd_id(cmd);
               if self.resp3 {
                  self.expect_reply_to(raw);
               }
               let after = self.parser.pos;
               read_only &= matches!(id, CmdId::Get | CmdId::JsonGet | CmdId::Ping)
                  || id.fits_read_run(raw.len());
               if self.authenticated
                  && (matches!(id, CmdId::Other | CmdId::Quit | CmdId::Mset)
                     || self.mode.in_transaction())
                  && (self.resp3 || !matches!(self.mode, ConnMode::Subscribed { .. }))
                  && !raw.is_empty()
               {
                  if cmd.eq_ignore_ascii_case(b"RESET") || cmd.eq_ignore_ascii_case(b"QUIT") {
                     self.mode.clear_transaction();
                  }
                  // An MSET would find its own worker's guard in the way.
                  if multi_key.is_some() && transaction::is_atomic(cmd) {
                     drop(multi_key.take());
                  }
                  if matches!(self.mode, ConnMode::Normal)
                     && (id == CmdId::Mset && try_mset_shared(self, raw)
                        || cmd.eq_ignore_ascii_case(b"MSETNX") && msetnx_refused(self, raw))
                  {
                     continue;
                  }
                  if self.mode.in_transaction() || transaction::is_control(cmd) {
                     if transaction::is_atomic(cmd) {
                        drop(batch_guard.take());
                     }
                     transaction::handle(self, raw);
                     self.forget_hints();
                     continue;
                  }
                  if transaction::is_atomic(cmd) {
                     drop(batch_guard.take());
                     dispatch_raw(self, raw);
                     self.forget_hints();
                     continue;
                  }
               }
               if !is_multi_key(id, cmd, raw.len()) {
                  drop(multi_key.take());
               } else if multi_key.is_none() {
                  multi_key = Some(store.multi_key_guard(self.worker));
               }
               // It frees memory, so that only a full disk can refuse it.
               if id == CmdId::Del
                  && raw.len() == 2
                  && self.authenticated
                  && !matches!(self.mode, ConnMode::Subscribed { .. })
                  && !self.store.cluster.enabled
                  && !crate::storage::persistence::aof::is_full()
                  && !is_null_store()
               {
                  dispatch_del_run::<false>(self, raw[1], &pin);
                  if self.parser.pos != after {
                     prefetched = self.parser.pos;
                  }
                  continue;
               }
               if self.authenticated
                  && !matches!(self.mode, ConnMode::Subscribed { .. })
                  && !self.store.cluster.enabled
                  && (id == CmdId::Get || !self.store.at_key_capacity())
               {
                  if id == CmdId::Get && raw.len() == 2 {
                     if next_is(self, b"*3\r\n", b"$3\r\nset\r")
                        && dispatch_mixed_run(self, raw, &pin)
                     {
                        read_only = false;
                        prefetched = self.parser.pos;
                        continue;
                     }
                     dispatch_get_run::<STREAM_IO, false>(self, raw[1], read_only, &pin);
                     // What was read ahead still helps after a run of one.
                     if self.parser.pos != after {
                        prefetched = self.parser.pos;
                     }
                     continue;
                  }
                  if id == CmdId::Set && raw.len() == 3 {
                     if next_is(self, b"*2\r\n", b"$3\r\nget\r")
                        && dispatch_mixed_run(self, raw, &pin)
                     {
                        prefetched = self.parser.pos;
                        continue;
                     }
                     if is_set_expire_pair(self, raw) {
                        match dispatch_set_expire_pair(self, raw) {
                           PairOutcome::Done => continue,
                           PairOutcome::FallThrough => {}
                           PairOutcome::ConnError => return false,
                        }
                     }
                     dispatch_set_run::<false>(self, raw[1], raw[2], &pin);
                     if self.parser.pos != after {
                        prefetched = self.parser.pos;
                     }
                     continue;
                  }
                  // All replies of a run have one RESP3 shape: that of its first command.
                  let tracks_use = self.store.tracks_use();
                  if id.is_string_op()
                     && !(id == CmdId::Incr && self.next_is_same_write(raw))
                     && !is_null_store()
                     && dispatch_string_run::<false>(self, id, raw, &pin)
                  {
                     continue;
                  }
                  // The other runs do not note the use of keys.
                  if tracks_use && !id.is_noted_run(raw.len()) {
                     dispatch_raw_id(self, raw, id);
                     continue;
                  }
                  if id == CmdId::JsonSet && dispatch_json_set_run(self, raw, &pin) {
                     prefetched = self.parser.pos;
                     continue;
                  }
                  if id == CmdId::JsonGet && dispatch_json_get_run(self, raw, read_only) {
                     prefetched = self.parser.pos;
                     continue;
                  }
                  if !self.resp3
                     && read_run::starts_mixed(
                        id,
                        raw.len(),
                        &self.parser.rbuf[self.parser.pos..self.parser.filled],
                     )
                     && !is_null_store()
                     && !tracks_use
                     && !store.limits_memory()
                     && store.data.capacity_limit() == usize::MAX
                     && !store.has_replication()
                  {
                     read_run::dispatch_mixed(self, id, raw, &mut read_only, &pin, true);
                     prefetched = self.parser.pos;
                     continue;
                  }
                  if id.fits_read_run(raw.len()) && !is_null_store() {
                     dispatch_read_run::<false>(self, id, raw, read_only, &pin);
                     continue;
                  }

                  if id == CmdId::Setbit && raw.len() == 4 {
                     dispatch_setbit_run(self, raw);
                     prefetched = self.parser.pos;
                     continue;
                  }
                  if matches!(id, CmdId::Bitcount | CmdId::Pfcount | CmdId::Geodist)
                     && raw.len() <= 8
                  {
                     dispatch_repeated_read_run(self, raw);
                     continue;
                  }

                  if id.is_queue() && is_coalescible_queue(raw, id) && self.next_is_same_write(raw)
                  {
                     note_run_key(self, raw);
                     dispatch_queue_run(self, raw);
                     continue;
                  }
                  if id == CmdId::Publish && is_publish_run(raw) {
                     dispatch_publish_run(self, raw);
                     continue;
                  }
                  if id.is_write_run_candidate()
                     && is_write_run(raw)
                     && self.next_is_same_write(raw)
                  {
                     note_run_key(self, raw);
                     dispatch_write_run::<QUEUE_RUN_MAX>(self, raw);
                     continue;
                  }
                  if id.is_collection_write(raw.len()) && !is_null_store() {
                     dispatch_collection_run::<false>(self, id, raw);
                     continue;
                  }
               }
               if self.store.cluster.enabled
                  && self.authenticated
                  && matches!(self.mode, ConnMode::Normal)
                  && !is_null_store()
               {
                  if !self.resp3
                     && !self.asking
                     && (self.parser.pending() >= read_run::MIXED_MIN_BYTES
                        || matches!(id, CmdId::Get | CmdId::Set) && self.parser.pending() >= 12)
                     && dispatch_cluster_mixed(self, id, raw, &mut read_only, &pin)
                  {
                     prefetched = self.parser.pos;
                     continue;
                  }
                  if id == CmdId::Get && raw.len() == 2 {
                     dispatch_cluster_strings::<false, STREAM_IO>(self, raw, read_only, &pin);
                     prefetched = self.parser.pos;
                     continue;
                  }
                  if id == CmdId::Set && raw.len() == 3 {
                     dispatch_cluster_strings::<true, STREAM_IO>(self, raw, read_only, &pin);
                     prefetched = self.parser.pos;
                     continue;
                  }
                  if id == CmdId::Del && raw.len() == 2 {
                     dispatch_cluster_del(self, raw, &pin);
                     prefetched = self.parser.pos;
                     continue;
                  }
                  if self.parser.pos < self.parser.filled
                     && starts_cluster_run(self, id, raw)
                     && dispatch_cluster_run(self, id, raw, read_only, &pin)
                  {
                     continue;
                  }
               }
               dispatch_raw_id(self, raw, id);
            }
            ParseResult::Incomplete => break,
            ParseResult::Error => {
               drop(batch_guard.take());
               return false;
            }
         }
      }
      drop(batch_guard.take());

      self.parser.release_read_buffer();

      true
   }

   fn retained_write_capacity(&self) -> usize {
      if self.parser.rbuf.capacity() <= 32 * 1024 {
         RETAINED_WRITE_BUFFER * 2
      } else {
         RETAINED_WRITE_BUFFER
      }
   }

   #[inline]
   fn unsent(&self) -> usize {
      self.parser.wbuf.len() - self.write_offset
   }

   /// Holds the replies of the next command to the output limit.
   fn cap_replies(&self) {
      let most = self.write_offset.saturating_add(self.output_limit);
      ReplyCap::set(&self.parser.wbuf, most);
   }

   pub fn do_write(&mut self) -> bool {
      if self.reply_from == usize::MAX {
         return self.write_replies();
      }
      self.settle_resp3();
      let open = self.write_replies();
      self.reply_from = self.parser.wbuf.len();
      open
   }

   /// Takes published messages from the queue of a subscriber.
   fn take_messages(&mut self) {
      if let ConnMode::Subscribed { slot, .. } = &self.mode {
         slot.drain_into_limit(&mut self.parser.wbuf, SUB_WRITE_BATCH_BYTES, self.resp3);
      }
   }

   fn write_replies(&mut self) -> bool {
      self.over_limit |= ReplyCap::overflowed();
      if self.over_limit {
         return false;
      }
      if let ConnMode::Subscribed { slot, .. } = &self.mode
         && slot.limit_exceeded(self.parser.wbuf.len().saturating_sub(self.write_offset))
      {
         return false;
      }
      if self.parser.wbuf.len() < SUB_WRITE_BATCH_BYTES {
         self.take_messages();
      }

      if self.write_offset >= self.parser.wbuf.len() {
         self.parser.wbuf.clear();
         self.write_offset = 0;
         return true;
      }

      self.store.settle_records();
      if crate::storage::persistence::aof::withholds_replies() {
         return false;
      }
      loop {
         match self.stream.write(&self.parser.wbuf[self.write_offset..]) {
            Ok(0) => return false,
            Ok(n) => {
               self.write_offset += n;
               if self.write_offset >= self.parser.wbuf.len() {
                  self.parser.wbuf.clear();
                  self.write_offset = 0;
                  if let ConnMode::Subscribed { ref slot, .. } = self.mode
                     && slot.has_pending()
                  {
                     self.take_messages();
                     continue;
                  }
                  let retained = match self.mode {
                     ConnMode::Subscribed { .. } => SUB_WRITE_BATCH_BYTES,
                     ConnMode::Normal | ConnMode::Transaction(_) => self.retained_write_capacity(),
                  };
                  if self.parser.wbuf.capacity() > retained {
                     self.parser.wbuf.shrink_to(retained);
                  }
                  return true;
               }
            }
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
               // Avoid memmove compaction thrashing on large partial buffers.
               let remaining = self.parser.wbuf.len().saturating_sub(self.write_offset);
               if self.write_offset > 512 * 1024
                  && (remaining <= 64 * 1024
                     || self.write_offset > (self.parser.wbuf.len() * 3) / 4)
               {
                  self.parser.wbuf.drain(..self.write_offset);
                  self.write_offset = 0;
               }
               self.over_limit = self.unsent() > self.output_limit;
               if ReplyCap::is_set() {
                  self.cap_replies();
               }
               return !self.over_limit;
            }
            Err(_) => return false,
         }
      }
   }

   #[cfg(feature = "io-uring")]
   pub fn prepare_send(&mut self) -> Option<(std::os::fd::RawFd, *const u8, usize)> {
      if let ConnMode::Subscribed { slot, .. } = &self.mode
         && slot.limit_exceeded(self.parser.wbuf.len().saturating_sub(self.write_offset))
      {
         return None;
      }
      use std::os::fd::AsRawFd;
      if self.parser.wbuf.len() < SUB_WRITE_BATCH_BYTES {
         self.take_messages();
      }
      let pending = &self.parser.wbuf[self.write_offset..];
      if pending.is_empty() {
         return None;
      }
      Some((self.stream.as_raw_fd(), pending.as_ptr(), pending.len()))
   }

   #[cfg(feature = "io-uring")]
   pub fn finish_send(&mut self, res: i32) -> bool {
      if res == -libc::EAGAIN || res == -libc::EINTR {
         return true;
      }
      if res <= 0 {
         return false;
      }
      self.write_offset += res as usize;
      if self.write_offset >= self.parser.wbuf.len() {
         self.parser.wbuf.clear();
         self.write_offset = 0;
         let retained = match self.mode {
            ConnMode::Subscribed { .. } => SUB_WRITE_BATCH_BYTES,
            ConnMode::Normal | ConnMode::Transaction(_) => self.retained_write_capacity(),
         };
         if self.parser.wbuf.capacity() > retained {
            self.parser.wbuf.shrink_to(retained);
         }
      } else if self.write_offset > 512 * 1024 && self.write_offset > self.parser.wbuf.len() / 2 {
         self.parser.wbuf.drain(..self.write_offset);
         self.write_offset = 0;
      }
      self.over_limit = self.unsent() > self.output_limit;
      !self.over_limit
   }

   /// False once the client has closed its side and has no reply coming.
   pub fn in_use(&self) -> bool {
      !self.peer_closed
         || self.read_again
         || matches!(self.park, Some(park::Parked::Job))
         || self.write_offset < self.parser.wbuf.len()
   }

   pub fn has_pending_write(&self) -> bool {
      self.write_offset < self.parser.wbuf.len()
         || matches!(&self.mode, ConnMode::Subscribed { slot, .. } if slot.has_pending())
   }
}

#[cfg(test)]
pub(super) mod tests {
   use super::*;

   fn with_conn<T>(
      store: &Arc<Store>,
      f: impl FnOnce(&mut Conn<'_>, std::net::TcpStream) -> T,
   ) -> T {
      let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
      let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
      let (peer, _) = listener.accept().unwrap();
      client.set_nonblocking(true).unwrap();
      let poll = mio::Poll::new().unwrap();
      let waker = Arc::new(mio::Waker::new(poll.registry(), mio::Token(1)).unwrap());
      let notifier = WorkerNotifier::new(waker, 0);
      let pubsub = PubSub::new();
      let mut conn = Conn::new(
         Stream::Tcp(mio::net::TcpStream::from_std(client)),
         store,
         &pubsub,
         1,
         &notifier,
         None,
         0,
      );
      f(&mut conn, peer)
   }

   fn process(store: &Arc<Store>, wire: Vec<u8>) -> bool {
      run(store, wire).0
   }

   fn deep_writes() -> Vec<u8> {
      b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n".repeat(4096)
   }

   #[test]
   fn incomplete_and_invalid_packets_release_write_admission() {
      for incomplete in [false, true] {
         let store = Arc::new(Store::with_config_workers(2, usize::MAX, 6));
         let mut wire = deep_writes();
         wire.extend_from_slice(if incomplete {
            b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nval"
         } else {
            b"*2\r\n$-2\r\n"
         });
         assert_eq!(process(&store, wire), incomplete);
         assert!(store.data.try_read_epoch().is_some());
         assert_eq!(store.get("key").as_deref(), Some("value"));
      }
   }

   #[test]
   fn buffered_set_admission_preserves_an_existing_writer_scope() {
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 6));
      let writer = store.data.write_epoch();
      assert!(process(&store, deep_writes()));
      assert!(store.data.try_read_epoch().is_none());
      drop(writer);
      assert!(store.data.try_read_epoch().is_some());
   }

   pub(in crate::handler::conn) fn frame(parts: &[&[u8]]) -> Vec<u8> {
      let mut out = format!("*{}\r\n", parts.len()).into_bytes();
      for part in parts {
         out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
         out.extend_from_slice(part);
         out.extend_from_slice(b"\r\n");
      }
      out
   }

   pub(in crate::handler::conn) fn run(store: &Arc<Store>, wire: Vec<u8>) -> (bool, Vec<u8>) {
      with_conn(store, |conn, _peer| {
         conn.parser.filled = wire.len();
         conn.parser.rbuf = wire;
         let ok = conn.process_buffered();
         (ok, std::mem::take(&mut conn.parser.wbuf))
      })
   }

   #[test]
   fn mixed_collections_follow_wire_order_without_retaining_hints() {
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      let commands = [
         "HSET h f 1",
         "HGET h f",
         "HINCRBY h f 1",
         "HEXISTS h f",
         "HGET h f",
         "HDEL h f",
         "HGET h f",
         "HSETNX h g 3",
         "HGET h g",
         "HLEN h",
         "SADD s m",
         "SISMEMBER s m",
         "SREM s m",
         "SCARD s",
         "TTL h",
         "TYPE h",
      ];
      let mut wire: Vec<_> = commands
         .iter()
         .flat_map(|s| frame(&s.split(' ').map(str::as_bytes).collect::<Vec<_>>()))
         .collect();
      // Enough data to batch, followed by a different dispatch path.
      wire.extend(frame(&[b"SET", b"end", &[0; 1024]]));
      let replies = b":1\r\n$1\r\n1\r\n:2\r\n:1\r\n$1\r\n2\r\n:1\r\n$-1\r\n:1\r\n$1\r\n3\r\n:1\r\n\
                      :1\r\n:1\r\n:1\r\n:0\r\n:-1\r\n+hash\r\n+OK\r\n";
      with_conn(&store, |conn, _| {
         conn.parser.rbuf = wire;
         conn.parser.filled = conn.parser.rbuf.len();
         assert!(conn.process_buffered());
         assert_eq!(conn.parser.wbuf, replies);
         assert!(conn.prefetch.is_none());
         assert!(store.data.try_read_epoch().is_some());
      });
   }

   #[test]
   fn mixed_collection_batches_match_single_commands_at_every_split() {
      let commands = [
         "HGET h f",
         "HSET h f 3",
         "HLEN h",
         "HINCRBY h f 2",
         "HGET h f",
         "SADD h wrong",
         "HDEL h f",
         "HGET h f",
         "LLEN l",
         "LINDEX l 0",
         "LSET l 0 x",
         "LINDEX l bad",
         "ZRANK z m",
         "ZSCORE z m",
         "TTL h",
         "TYPE h",
         "HGET h",
         "ZADD z 4 m",
         "ZSCORE z m",
         "ZRANK z m",
         "HSET h x 1 y 2",
         "PING",
      ];
      let mut frames: Vec<_> = commands
         .iter()
         .map(|s| frame(&s.split(' ').map(str::as_bytes).collect::<Vec<_>>()))
         .collect();
      frames.insert(3, frame(&[b"HSET", b"h", b"large", &[0; 1024]]));
      let wire = frames.concat();
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      let expected: Vec<_> = frames.into_iter().flat_map(|f| run(&store, f).1).collect();
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      for cut in 0..=wire.len() {
         run(&store, frame(&[b"DEL", b"h", b"z"]));
         with_conn(&store, |conn, _| {
            for part in [&wire[..cut], &wire[cut..]] {
               conn.parser.rbuf.truncate(conn.parser.filled);
               conn.parser.rbuf.extend_from_slice(part);
               conn.parser.filled = conn.parser.rbuf.len();
               assert!(conn.process_buffered(), "split {cut}");
            }
            assert_eq!(conn.parser.wbuf, expected, "split {cut}");
         });
      }
   }

   #[test]
   fn mixed_collection_reads_release_the_epoch_and_respect_output_limits() {
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      let field = [b'f'; 48];
      let wire = [
         frame(&[b"HGET", b"h", &field]),
         frame(&[b"HEXISTS", b"h", &field]),
      ]
      .concat()
      .repeat(32);
      let (ok, out) = run(&store, wire.clone());
      assert!(ok);
      assert_eq!(out, b"$-1\r\n:0\r\n".repeat(32));
      let set = frame(&[b"HSET", b"h", &field, &[1; 512]]);
      assert_eq!(run(&store, set).1, b":1\r\n");
      with_conn(&store, |conn, _| {
         conn.output_limit = 256;
         conn.parser.rbuf = wire;
         conn.parser.rbuf.extend(frame(&[b"HDEL", b"h", &field]));
         conn.parser.filled = conn.parser.rbuf.len();
         assert!(!conn.process_buffered());
         assert!(conn.parser.pending() > 0);
         assert_eq!(store.hlen("h").unwrap(), 1);
         assert!(store.data.try_read_epoch().is_some());
      });
   }

   #[test]
   fn mixed_get_set_reads_earlier_writes_and_stops_at_options() {
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      let key = b"k\0\xff";
      let get = frame(&[b"gEt", key]);
      let set = frame(&[b"SeT", key, b"\xff\r\n"]);
      let empty = frame(&[b"SET", key, b""]);
      let nx = frame(&[b"SET", key, b"v", b"NX"]);
      let batch = [&get, &set, &get, &empty, &get].map(Vec::as_slice).concat();
      let wire = [batch.as_slice(), &nx, &get].concat();
      with_conn(&store, |conn, _| {
         conn.parser.filled = wire.len();
         conn.parser.rbuf = wire;
         assert!(matches!(conn.parser.parse_one(), ParseResult::Complete));
         let first = conn.parser.parts_raw.to_vec();
         assert!(dispatch_mixed_run(conn, &first, &customhash::pin()));
         assert_eq!(conn.parser.pos, batch.len());
         assert!(conn.process_buffered());
         assert_eq!(
            conn.parser.wbuf,
            b"$-1\r\n+OK\r\n$3\r\n\xff\r\n\r\n+OK\r\n$0\r\n\r\n$-1\r\n$0\r\n\r\n"
         );
      });
   }

   #[test]
   fn mixed_get_set_resumes_at_every_split_and_across_batches() {
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      let pair = [frame(&[b"SET", b"a", b"xyz"]), frame(&[b"GET", b"a"])].concat();
      let wire = pair.repeat(35);
      for split in pair.len()..=2 * pair.len() {
         with_conn(&store, |conn, _| {
            conn.set_resp3(true);
            conn.parser.rbuf = wire.clone();
            conn.parser.filled = split;
            assert!(conn.process_buffered());
            let pos = conn.parser.filled;
            conn.parser.rbuf.truncate(pos);
            conn.parser.rbuf.extend_from_slice(&wire[split..]);
            conn.parser.filled = conn.parser.rbuf.len();
            assert!(conn.process_buffered(), "split {split}");
            assert_eq!(
               conn.parser.wbuf,
               b"+OK\r\n$3\r\nxyz\r\n".repeat(35),
               "split {split}"
            );
         });
      }
   }

   #[test]
   fn mixed_run_rewinds_before_writes_after_a_large_reply() {
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      let set = frame(&[b"SET", b"a", &[b'x'; 128]]);
      let get = frame(&[b"GET", b"a"]);
      let last = frame(&[b"SET", b"b", b"v"]);
      with_conn(&store, |conn, _| {
         conn.output_limit = 256;
         conn.parser.rbuf = [set.as_slice(), &get, &last].concat();
         conn.parser.filled = conn.parser.rbuf.len();
         assert!(matches!(conn.parser.parse_one(), ParseResult::Complete));
         let first = conn.parser.parts_raw.to_vec();
         assert!(dispatch_mixed_run(conn, &first, &customhash::pin()));
         assert_eq!(conn.parser.pos, set.len() + get.len());
         assert!(!store.exists("b"));
         assert!(conn.process_buffered());
         assert_eq!(store.get("b").as_deref(), Some("v"));
      });
   }

   #[test]
   fn a_second_write_to_the_same_key_is_seen_for_every_key_length() {
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      for len in [1, 2, 9, 10, 11, 42, 99, 100, 130] {
         let key = vec![b'k'; len];
         let other = [&key[1..], b"x"].concat();
         let same = frame(&[b"SADD", &key, b"m"]);
         let raw: Vec<_> = [&b"SADD"[..], &key, b"m"]
            .iter()
            .map(|part| (part.as_ptr(), part.len()))
            .collect();
         let sees = |wire: &[u8]| {
            with_conn(&store, |conn, _peer| {
               conn.parser.filled = wire.len();
               conn.parser.rbuf = wire.to_vec();
               conn.next_is_same_write(&raw)
            })
         };
         assert!(sees(&same), "{len}");
         assert!(!sees(&frame(&[b"SADD", &other, b"m"])), "{len}");
         let key_ends = same.len() - b"$1\r\nm\r\n".len();
         assert!(!sees(&same[..key_ends - 1]), "{len}");
      }
   }

   #[test]
   fn streamed_get_releases_epoch_for_an_unrelated_writer() {
      use std::io::Read;
      use std::time::{Duration, Instant};
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      store.set_string("a", "one", 0);
      store.set_string("b", "two", 0);
      with_conn(&store, |conn, mut peer| {
         let _pin = customhash::pin();
         let keys: [&[u8]; 3] = [b"a", b"b", b"a"];
         let mut hashes = [0; 3];
         let mut tables = [std::ptr::null(); 3];
         let mut entries = [std::ptr::null(); 3];
         store.prefetch_slots(&keys, &mut hashes, &mut tables);
         store.probe_and_prefetch_entries(&tables, &hashes, &mut entries);
         std::thread::scope(|scope| {
            let mut epoch = Some(store.data.read_epoch());
            scope.spawn(|| store.set_string("other", "written", 0));
            let deadline = Instant::now() + Duration::from_secs(5);
            while !epoch.as_ref().unwrap().writer_waiting() {
               assert!(Instant::now() < deadline);
               std::thread::yield_now();
            }
            assert!(unsafe {
               super::super::bulk::try_stream_get_run(conn, &keys, &hashes, &entries, &mut epoch)
            });
            assert!(epoch.is_none());
         });
         assert_eq!(store.get("other").as_deref(), Some("written"));
         let expected = b"$3\r\none\r\n$3\r\ntwo\r\n$3\r\none\r\n";
         let mut reply = [0; 27];
         peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
         peer.read_exact(&mut reply).unwrap();
         assert_eq!(&reply, expected);
      });
   }

   /// SET+EXPIRE pairs are binary-safe: a non-UTF-8 key or value used to
   /// close the connection.
   #[test]
   fn binary_set_expire_pairs_keep_the_connection_and_apply_ttls() {
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      let mut wire = Vec::new();
      let keys: Vec<Vec<u8>> = (0..300u32)
         .map(|i| {
            let mut key = vec![0xff, 0x00];
            key.extend_from_slice(&i.to_le_bytes());
            key
         })
         .collect();
      for key in &keys {
         wire.extend(frame(&[b"SET", key, &[0xfe, b'\r', b'\n', 0x80]]));
         wire.extend(frame(&[b"EXPIRE", key, b"100"]));
      }
      // The first pair takes the entry path, the rest the batch loop.
      wire.extend(frame(&[b"GET", &keys[0]]));
      wire.extend(frame(&[b"GET", &keys[299]]));
      let (ok, out) = run(&store, wire);
      assert!(ok, "connection closed on binary SET+EXPIRE");
      let mut expected = b"+OK\r\n:1\r\n".repeat(300);
      expected.extend_from_slice(&b"$4\r\n\xfe\r\n\x80\r\n".repeat(2));
      assert_eq!(out, expected);
      for key in &keys {
         let value = store.data.get_ref_bytes(key).expect("key stored");
         assert!(value.expires_ms != 0, "TTL applied");
      }
   }

   /// A TTL the pair path cannot express exactly (sign, overflow) is left to
   /// the generic EXPIRE, which owns the error replies.
   #[test]
   fn unusual_expire_arguments_fall_back_to_the_generic_command() {
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      let mut wire = Vec::new();
      wire.extend(frame(&[b"SET", b"a", b"1"]));
      wire.extend(frame(&[b"EXPIRE", b"a", b"99999999999999999999"]));
      wire.extend(frame(&[b"SET", b"b", b"2"]));
      wire.extend(frame(&[b"EXPIRE", b"b", b"60"]));
      let (ok, out) = run(&store, wire);
      assert!(ok);
      assert!(
         out.starts_with(b"+OK\r\n-ERR"),
         "{}",
         String::from_utf8_lossy(&out)
      );
      assert!(out.ends_with(b"+OK\r\n:1\r\n"));
      assert_eq!(store.get("a").as_deref(), Some("1"));
      assert_eq!(store.get("b").as_deref(), Some("2"));
      assert!(store.pttl("b").is_some());
   }

   #[test]
   fn an_early_read_loses_no_input_and_no_close() {
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      let big = vec![b'v'; 100_000];
      let last = frame(&[b"INCR", b"n"]);
      let wire = [frame(&[b"SET", b"k", &big]), last.clone()].concat();
      with_conn(&store, |conn, mut peer| {
         conn.read_early();
         assert!(conn.next_key().is_none());
         assert!(conn.do_read() && !conn.peer_closed, "nothing to read yet");

         peer.write_all(&wire[..30]).unwrap();
         conn.read_early();
         conn.read_early();
         assert_eq!(conn.parser.pending(), 30);
         assert_eq!(
            conn.next_key(),
            Some(&b"k"[..]),
            "its value is not here yet"
         );
         assert!(conn.do_read());

         // More than one read's worth, and then the close.
         peer.write_all(&wire[30..]).unwrap();
         assert!(conn.do_read());

         peer.write_all(&last.repeat(20)).unwrap();
         assert!(conn.do_read());
         peer.write_all(&last).unwrap();
         conn.read_early();
         assert!(conn.next_key().is_none(), "it sent a pipeline before");
         assert!(conn.do_read());
         peer.write_all(&last).unwrap();
         conn.read_early();
         assert_eq!(conn.next_key(), Some(&b"n"[..]));
         peer.shutdown(std::net::Shutdown::Write).unwrap();
         assert!(conn.do_read());
         conn.read_early();
         assert!(conn.do_read() && conn.peer_closed && !conn.in_use());
      });
      assert_eq!(store.get("k").unwrap().len(), big.len());
      assert_eq!(store.get("n").as_deref(), Some("23"));
   }

   #[test]
   fn a_client_that_never_stops_sending_leaves_turns_for_the_others() {
      const COMMANDS: usize = 200_000;
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      let one = frame(&[b"INCR", b"n"]);
      with_conn(&store, |conn, mut peer| {
         let mut writer = peer.try_clone().unwrap();
         let wire = one.repeat(COMMANDS);
         std::thread::scope(|scope| {
            scope.spawn(move || {
               writer.write_all(&wire).unwrap();
               writer.shutdown(std::net::Shutdown::Write).unwrap();
            });
            scope.spawn(move || std::io::copy(&mut peer, &mut io::sink()).unwrap());
            let done = |store: &Store| store.get("n").map_or(0, |n| n.parse::<usize>().unwrap());
            // One buffer may still be filled when the budget runs out.
            let most = (Conn::MAX_READ_AHEAD * 2 + Conn::READ_TURN) / one.len();
            while done(&store) < COMMANDS {
               let before = done(&store);
               assert!(conn.do_read() && conn.do_write());
               assert!(done(&store) - before <= most);
               assert!(!conn.read_again || conn.in_use());
            }
            while conn.has_pending_write() {
               assert!(conn.do_write());
            }
            #[allow(irrefutable_let_patterns)]
            let Stream::Tcp(stream) = &conn.stream else {
               unreachable!()
            };
            stream.shutdown(std::net::Shutdown::Write).unwrap();
         });
      });
   }

   #[test]
   fn commands_that_exactly_fill_the_buffer_before_a_close_are_answered() {
      use std::io::Read;
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      with_conn(&store, |conn, mut peer| {
         let room = conn.parser.read_spare().1;
         let head = frame(&[b"SET", b"k", &vec![b'v'; room - 100]]).len();
         let wire = frame(&[b"SET", b"k", &vec![b'v'; room - 100 + room - head]]);
         assert_eq!(wire.len(), room);
         peer.write_all(&wire).unwrap();
         peer.shutdown(std::net::Shutdown::Write).unwrap();
         std::thread::sleep(std::time::Duration::from_millis(50));
         assert!(conn.do_read());
         assert!(!conn.in_use(), "closed once everything is answered");
         let mut reply = [0; 5];
         peer
            .set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .unwrap();
         peer.read_exact(&mut reply).unwrap();
         assert_eq!(&reply, b"+OK\r\n");
      });
   }

   #[test]
   fn commands_before_a_bad_frame_are_answered_before_the_close() {
      use std::io::Read;
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      with_conn(&store, |conn, mut peer| {
         let mut wire = frame(&[b"SET", b"k", b"v"]).repeat(3);
         wire.extend_from_slice(b"*2\r\n$-2\r\n");
         conn.parser.filled = wire.len();
         conn.parser.rbuf = wire;
         assert!(!conn.run_buffered::<false>());
         let expected = b"+OK\r\n+OK\r\n+OK\r\n-ERR Protocol error\r\n";
         let mut reply = [0; 36];
         peer
            .set_read_timeout(Some(std::time::Duration::from_secs(2)))
            .unwrap();
         peer.read_exact(&mut reply).unwrap();
         assert_eq!(&reply[..], &expected[..]);
      });
   }

   #[test]
   fn every_route_reports_a_key_of_another_type() {
      const WRONG: &[u8] =
         b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      store.rpush("list", &["x"]).unwrap();
      store.set_string("text", "abc", 0);
      store.set_string("large", &"v".repeat(3000), 0);
      let get = |key: &str| frame(&[b"GET", key.as_bytes()]);
      let large = [b"$3000\r\n".as_slice(), &[b'v'; 3000], b"\r\n"].concat();
      let text = b"$3\r\nabc\r\n".as_slice();
      let script = frame(&[b"EVAL", b"return redis.pcall('GET','list')", b"0"]);
      let cases: Vec<(Vec<u8>, Vec<u8>)> = vec![
         (get("list"), WRONG.to_vec()),
         (get("list").repeat(300), WRONG.repeat(300)),
         ([get("list"), get("text")].concat(), [WRONG, text].concat()),
         (
            [get("text"), get("list"), get("none")].concat().repeat(20),
            [text, WRONG, b"$-1\r\n"].concat().repeat(20),
         ),
         (
            [get("large"), get("list")].concat().repeat(3),
            [&large, WRONG].concat().repeat(3),
         ),
         (frame(&[b"INCR", b"list"]), WRONG.to_vec()),
         (frame(&[b"INCR", b"list"]).repeat(8), WRONG.repeat(8)),
         (frame(&[b"SADD", b"text", b"m"]).repeat(8), WRONG.repeat(8)),
         (
            frame(&[b"HSET", b"text", b"f", b"v"]).repeat(8),
            WRONG.repeat(8),
         ),
         (script, WRONG.to_vec()),
      ];
      for (wire, expected) in cases {
         let name = String::from_utf8_lossy(&wire[..wire.len().min(40)]).into_owned();
         let (ok, out) = run(&store, wire);
         assert!(ok);
         assert!(
            out == expected,
            "{name:?}: {}",
            String::from_utf8_lossy(&out)
         );
      }
   }

   #[test]
   fn the_output_limit_drops_only_a_client_that_does_not_read() {
      use std::io::Read;
      const LIMIT: usize = 1024 * 1024;
      const VALUE: usize = 100_000;
      const GETS: usize = 1000;
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      store.set_string("a", &"a".repeat(VALUE), 0);
      store.set_string("b", &"b".repeat(VALUE), 0);
      let reply = |v: u8| [b"$100000\r\n".as_slice(), &[v; VALUE], b"\r\n"].concat();
      let same = (
         frame(&[b"GET", b"a"]).repeat(GETS),
         reply(b'a').repeat(GETS),
      );
      let mixed = (
         [frame(&[b"GET", b"a"]), frame(&[b"GET", b"b"])]
            .concat()
            .repeat(GETS / 2),
         [reply(b'a'), reply(b'b')].concat().repeat(GETS / 2),
      );
      for (wire, expected) in [same, mixed] {
         with_conn(&store, |conn, mut peer| {
            conn.output_limit = LIMIT;
            conn.parser.filled = wire.len();
            conn.parser.rbuf = wire.clone();
            assert!(!conn.run_buffered::<true>());
            assert!(conn.unsent() <= LIMIT, "{}", conn.unsent());
            assert!(!conn.do_write(), "it stays refused");
            let mut got = vec![0; 1 << 20];
            peer
               .set_read_timeout(Some(std::time::Duration::from_secs(2)))
               .unwrap();
            peer.read_exact(&mut got).unwrap();
            assert!(got == expected[..got.len()], "what was sent is intact");
         });
         with_conn(&store, |conn, mut peer| {
            conn.output_limit = expected.len();
            conn.parser.filled = wire.len();
            conn.parser.rbuf = wire;
            std::thread::scope(|scope| {
               let reader = scope.spawn(|| {
                  let mut got = vec![0; expected.len()];
                  peer.read_exact(&mut got).unwrap();
                  got
               });
               assert!(conn.run_buffered::<true>());
               while conn.has_pending_write() {
                  assert!(conn.do_write());
               }
               assert!(reader.join().unwrap() == expected);
            });
         });
      }
   }

   #[test]
   fn slow_commands_are_answered_in_turns() {
      const COMMANDS: usize = 400;
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      for i in 0..3000 {
         store.set_string(&format!("key:{i}"), "v", 0);
      }
      let mut wire = Vec::new();
      for i in 0..COMMANDS {
         wire.extend_from_slice(&frame(&[b"KEYS", b"none*"]));
         wire.extend_from_slice(&frame(&[b"ECHO", format!("{i:04}").as_bytes()]));
      }
      for leaves in [false, true] {
         with_conn(&store, |conn, mut peer| {
            peer.write_all(&wire).unwrap();
            if leaves {
               peer.shutdown(std::net::Shutdown::Write).unwrap();
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
            let (mut turns, mut longest) = (0, std::time::Duration::ZERO);
            loop {
               let start = std::time::Instant::now();
               assert!(conn.do_read());
               longest = longest.max(start.elapsed());
               turns += 1;
               if !conn.read_again {
                  break;
               }
               assert!(conn.in_use(), "left with commands unanswered");
            }
            assert!(turns > 1, "all in one turn of {longest:?}");
            let mut expected = Vec::new();
            for i in 0..COMMANDS {
               expected.extend_from_slice(format!("*0\r\n$4\r\n{i:04}\r\n").as_bytes());
            }
            let mut got = vec![0; expected.len()];
            std::io::Read::read_exact(&mut peer, &mut got).unwrap();
            assert!(got == expected, "replies lost or out of order");
         });
      }
   }

   #[test]
   fn one_command_cannot_answer_past_the_output_limit() {
      const LIMIT: usize = 1024 * 1024;
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      let value = "x".repeat(100_000);
      store.set_string("big", &value, 0);
      store.set_string("big2", &value, 0);
      store.set_string("tiny", "t", 0);
      store.hset("hash", &[("f", value.as_str())]).unwrap();
      store.sadd("set", &[value.as_str()]).unwrap();
      store.sadd("small", &["member"]).unwrap();
      store.rpush("list", &["g"]).unwrap();
      let many = |head: &[&[u8]], item: &[&[u8]], tail: &[&[u8]]| {
         frame(&[head, &item.repeat(200), tail].concat())
      };
      let script: &[u8] = b"redis.call('INCR','n') local v=redis.call('GET','big') \
         assert(#v==100000) local t={} for i=1,200 do t[i]=v end return t";
      let transaction = [
         frame(&[b"MULTI"]),
         frame(&[b"GET", b"big"]).repeat(200),
         frame(&[b"INCR", b"n"]),
         frame(&[b"EXEC"]),
      ];
      let cases = [
         many(&[b"MGET"], &[b"big"], &[]),
         many(&[b"MGET"], &[b"big", b"big2"], &[]),
         many(&[b"HMGET", b"hash"], &[b"f"], &[]),
         many(
            &[b"SORT", b"list", b"BY", b"nosort"],
            &[b"GET", b"bi*"],
            &[],
         ),
         frame(&[b"SRANDMEMBER", b"set", b"-200"]),
         frame(&[b"SRANDMEMBER", b"small", b"-1000000"]),
         frame(&[b"HRANDFIELD", b"hash", b"-200", b"WITHVALUES"]),
         transaction.concat(),
         frame(&[b"EVAL", script, b"0"]),
      ];
      let count = cases.len();
      for (i, wire) in cases.into_iter().enumerate() {
         with_conn(&store, |conn, _peer| {
            conn.output_limit = LIMIT;
            conn.parser.filled = wire.len();
            conn.parser.rbuf = wire;
            assert!(!conn.run_buffered::<true>(), "case {i}");
            assert!(!conn.do_write(), "case {i}");
            let held = conn.parser.wbuf.capacity();
            assert!(held <= LIMIT + 4096, "case {i} of {count}: {held}");
         });
         // Other clients of this thread are not affected.
         let get = [b"tiny".as_slice(), b"big"].map(|key| frame(&[b"GET", key]));
         let mut expected = b"$1\r\nt\r\n$100000\r\n".to_vec();
         expected.extend_from_slice(value.as_bytes());
         expected.extend_from_slice(b"\r\n");
         assert!(run(&store, get.concat()) == (true, expected), "case {i}");
      }
      assert_eq!(store.get("n").as_deref(), Some("2"), "both ran in full");

      // The last small reply that does not fit is not remembered as the answer.
      with_conn(&store, |conn, _peer| {
         conn.output_limit = 16;
         for _ in 0..4 {
            let wire = frame(&[b"GET", b"tiny"]);
            conn.parser.wbuf = Vec::new();
            conn.parser.wbuf.extend_from_slice(&[b'.'; 12]);
            conn.parser.wbuf.shrink_to_fit();
            conn.write_offset = 0;
            conn.over_limit = false;
            conn.parser.pos = 0;
            conn.parser.filled = wire.len();
            conn.parser.rbuf = wire;
            assert!(!conn.run_buffered::<true>());
         }
      });
      let (_, out) = run(&store, frame(&[b"GET", b"tiny"]));
      assert_eq!(out, b"$1\r\nt\r\n");
   }

   /// Makes the store a cluster node with the slots up to `last`; another one has the rest.
   pub(in crate::handler::conn) fn join_cluster(store: &mut Store, last: u16) {
      use crate::cluster::{NodeInfo, Slot, SlotRange, Topology};
      let node = |id: &str, from, to| {
         let slots = SlotRange::new(Slot::new(from)?, Slot::new(to)?)?;
         let (client, bus) = (format!("{id}:8000"), format!("{id}:18000"));
         Some(NodeInfo::primary(id, client, bus, 1, vec![slots]))
      };
      let nodes = [node("a", 0, last), node("b", last + 1, 16383)];
      let topology = Topology::new(1, nodes.into_iter().flatten().collect());
      store.cluster.enabled = true;
      store.cluster.local_id = "a".into();
      store.cluster.topology = topology.clone();
      assert!(store.cluster_state().replace_topology(topology));
   }

   #[test]
   fn mixed_cluster_runs_stop_before_redirects_and_preserve_reply_order() {
      let mut store = Store::with_config_workers(2, usize::MAX, 2);
      join_cluster(&mut store, 8191);
      let store = Arc::new(store);
      let command = |s: &str| frame(&s.split(' ').map(str::as_bytes).collect::<Vec<_>>());
      for (first_id, local, remote, expected) in [
         (CmdId::Set, "SET s{bar} x", "SET s{foo} bad", "+OK $1 x "),
         (
            CmdId::Hset,
            "HSET h{bar} f x",
            "HSET h{foo} f bad",
            ":1 $1 x ",
         ),
         (CmdId::Hget, "HGET h{bar} f", "HEXISTS h{foo} f", "$1 x :1 "),
      ] {
         let next = match first_id {
            CmdId::Set => "GET s{bar}",
            CmdId::Hset => "HGET h{bar} f",
            _ => "HEXISTS h{bar} f",
         };
         let mut wire = [command(local), command(next)].concat();
         let end = wire.len();
         wire.extend(command(remote));
         wire.extend(frame(&[b"SET", b"pad{bar}", &[0; 1024]]));
         with_conn(&store, |conn, _| {
            conn.parser.filled = wire.len();
            conn.parser.rbuf = wire;
            assert!(matches!(conn.parser.parse_one(), ParseResult::Complete));
            let first = conn.parser.parts_raw.to_vec();
            let mut reads = first_id == CmdId::Hget;
            assert!(dispatch_cluster_mixed(
               conn,
               first_id,
               &first,
               &mut reads,
               &customhash::pin()
            ));
            assert_eq!(conn.parser.pos, end);
            assert_eq!(reads, first_id == CmdId::Hget);
            assert!(conn.process_buffered());
            assert_eq!(
               String::from_utf8_lossy(&conn.parser.wbuf).replace("\r\n", " "),
               format!("{expected}-MOVED 12182 b:8000 +OK ")
            );
         });
      }
      assert!(!store.exists("h{foo}") && !store.exists("s{foo}"));
   }

   #[test]
   fn repeated_cluster_writes_preserve_partial_overflow_and_wrong_type() {
      let mut store = Store::with_config_workers(2, usize::MAX, 2);
      join_cluster(&mut store, 8191);
      let store = Arc::new(store);
      let mut wire = frame(&[b"SET", b"n{bar}", b"9223372036854775806"]);
      wire.extend(frame(&[b"INCR", b"n{bar}"]).repeat(3));
      wire.extend(frame(&[b"SADD", b"n{bar}", b"m"]).repeat(3));
      wire.extend(frame(&[b"INCR", b"n{foo}"]));
      wire.extend(frame(&[b"SADD", b"s{bar}", b"m"]).repeat(65));
      let (ok, replies) = run(&store, wire);
      assert!(ok);
      assert!(replies.starts_with(b"+OK\r\n:9223372036854775807\r\n"));
      let text = String::from_utf8(replies).unwrap();
      assert_eq!(text.matches("overflow").count(), 2);
      assert_eq!(text.matches("-WRONGTYPE").count(), 3);
      assert!(text.contains("-MOVED 12182 b:8000\r\n:1\r\n"));
      assert!(text.ends_with(&":0\r\n".repeat(64)));
      assert!(!store.exists("n{foo}"));
   }

   #[test]
   fn replicated_overwrites_require_a_current_base_and_a_capable_replica() {
      use crate::cluster::{
         MutationKind, ReplicationCoordinator, decode_mutation, encode_mutation,
      };
      let mut store = Store::with_config_workers(2, usize::MAX, 2);
      join_cluster(&mut store, 16383);
      let log = ReplicationCoordinator::new(128);
      store.replication = log.clone().into();
      let store = Arc::new(store);
      let replica = Store::with_config(2, usize::MAX);
      let fields = (0..32).map(|i| i.to_string()).collect::<Vec<_>>();
      let args = fields.iter().map(String::as_str).collect::<Vec<_>>();
      store.rpush("l", &args).unwrap();
      for field in args {
         store.hset("h", &[(field, "old")]).unwrap();
         store
            .zadd("z", &[(1.0, field)], Default::default())
            .unwrap();
      }
      let write = |s: &str| {
         let (ok, reply) = run(
            &store,
            frame(&s.split(' ').map(str::as_bytes).collect::<Vec<_>>()),
         );
         assert!(ok && matches!(&reply[..], b":0\r\n" | b"+OK\r\n"));
         log.record_at(log.next_offset() - 1).unwrap().unwrap()
      };
      log.note_edit_support(true);
      for (key, text) in [
         ("h", "HSET h 0 new"),
         ("l", "LSET l -1 last"),
         ("z", "ZADD z 42 0"),
      ] {
         store.record_current_value(key);
         let base = log.record_at(log.next_offset() - 1).unwrap().unwrap();
         assert_eq!(base.kind, MutationKind::Replace);
         let record = write(text);
         assert_eq!(record.kind, MutationKind::Edit);
         assert!(record.value.len() < base.value.len());
         let mut edit = decode_mutation(&encode_mutation(&record).unwrap()).unwrap();
         assert!(replica.apply_replica_mutation(&edit).is_err());
         replica.apply_replica_mutation(&base).unwrap();
         edit.value.push(1);
         assert!(replica.apply_replica_mutation(&edit).is_err());
         edit.value.pop();
         for _ in 0..2 {
            replica.apply_replica_mutation(&edit).unwrap();
         }
         log.snapshot_offset();
         assert_eq!(write(text).kind, MutationKind::Replace);
      }
      assert_eq!(replica.hget("h", "0").unwrap().as_deref(), Some("new"));
      assert_eq!(replica.lindex("l", -1).unwrap().as_deref(), Some("last"));
      assert_eq!(replica.zscore("z", "0").unwrap(), Some(42.0));
      store.hset("h", &[("0", "other")]).unwrap();
      assert_eq!(write("ZADD z 5 0").kind, MutationKind::Replace);
      log.note_edit_support(false);
      log.note_edit_support(true);
      assert_eq!(write("ZADD z 6 0").kind, MutationKind::Replace);
   }

   #[test]
   fn a_run_in_a_cluster_ends_before_the_key_of_another_node() {
      let mut store = Store::with_config_workers(2, usize::MAX, 2);
      join_cluster(&mut store, 8191);
      let store = Arc::new(store);
      let command = |text: &str| frame(&text.split(' ').map(str::as_bytes).collect::<Vec<_>>());
      let runs: [(CmdId, &[&str], &[&str], &str); 4] = [
         (
            CmdId::Setex,
            &[
               "SETEX n{bar} 100 5",
               "INCR n{bar}",
               "INCR n{bar}",
               "INCR n{bar}",
               "APPEND n{bar} 0",
               "GETRANGE n{bar} 0 -1",
               "EXPIRE none{bar} 10",
            ],
            &["INCR n{foo}", "DECR n{bar}", "DECR n{bar}"],
            "+OK :6 :7 :8 :2 $2 80 :0 -MOVED 12182 b:8000 :79 :78 ",
         ),
         (
            CmdId::Getrange,
            &["GETRANGE n{bar} 0 0", "GETRANGE n{bar} 1 1"],
            &["APPEND n{bar} x", "GETRANGE n{bar} 0 -1"],
            "$1 7 $1 8 :3 $3 78x ",
         ),
         (
            CmdId::Hset,
            &["HSET h{bar} f 1", "HSET h{bar} g 2", "HSET h{bar} f 3"],
            &["HSET h{foo} f 1", "HSET h{bar} h 1", "HLEN h{bar}"],
            ":1 :1 :0 -MOVED 12182 b:8000 :1 :3 ",
         ),
         (
            CmdId::Hget,
            &["HGET h{bar} f", "HGET n{bar} f", "HGET none{bar} f"],
            &["HGET h{foo} f", "HGET h{bar} g"],
            "$1 3 -WRONGTYPE Operation against a key holding the wrong kind of value \
             $-1 -MOVED 12182 b:8000 $1 2 ",
         ),
      ];
      for (id, here, rest, expected) in runs {
         let here: Vec<u8> = here.iter().flat_map(|text| command(text)).collect();
         let mut wire = here.clone();
         wire.extend(rest.iter().flat_map(|text| command(text)));
         with_conn(&store, |conn, _peer| {
            conn.parser.filled = wire.len();
            conn.parser.rbuf = wire;
            assert!(matches!(conn.parser.parse_one(), ParseResult::Complete));
            let first = conn.parser.parts_raw.to_vec();
            let pin = customhash::pin();
            let run = super::super::fast_path::dispatch_cluster_run;
            assert!(run(conn, id, &first, false, &pin));
            assert_eq!(
               conn.parser.pos,
               here.len(),
               "{id:?}: all of them in one run"
            );
            assert!(conn.process_buffered());
            let replies = String::from_utf8_lossy(&conn.parser.wbuf).replace("\r\n", " ");
            assert_eq!(replies, expected);
         });
      }
   }

   #[test]
   fn test_repro_parking_issue() {
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 6));
      let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
      let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
      let (_peer, _) = listener.accept().unwrap();
      client.set_nonblocking(true).unwrap();
      let poll = mio::Poll::new().unwrap();
      let waker = Arc::new(mio::Waker::new(poll.registry(), mio::Token(1)).unwrap());
      let notifier = WorkerNotifier::new(waker, 0);
      let pubsub = PubSub::new();
      let mut conn = Conn::new(
         Stream::Tcp(mio::net::TcpStream::from_std(client)),
         &store,
         &pubsub,
         1,
         &notifier,
         None,
         0,
      );

      let blpop = b"*3\r\n$5\r\nBLPOP\r\n$3\r\nkey\r\n$1\r\n0\r\n";
      let eval = b"*3\r\n$4\r\nEVAL\r\n$8\r\nreturn 1\r\n$1\r\n0\r\n";

      let mut wire = Vec::new();
      wire.extend_from_slice(blpop);
      wire.extend_from_slice(eval);

      conn.parser.filled = wire.len();
      conn.parser.rbuf = wire;
      conn.authenticated = true;

      let result = conn.process_buffered();

      assert!(result, "process_buffered failed");

      assert!(conn.is_parked(), "Connection should be parked");

      assert!(
         conn.parser.pos < blpop.len() + eval.len(),
         "Parser pos advanced too far"
      );

      store.lpush("key", &["value"]).unwrap();
      conn.on_completion(crate::pubsub::Completion::Retry {
         token: conn.token,
         uid: conn.uid,
      });

      assert!(
         conn.parser.wbuf.windows(4).any(|w| w == b":1\r\n"),
         "EVAL result not found in wbuf: {:?}",
         conn.parser.wbuf
      );
   }
}
