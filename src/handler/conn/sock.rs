use super::*;

impl<'a> Conn<'a> {
   /// Dispatch buffered pipelines at this size. Incomplete frames can grow past it.
   const MAX_READ_AHEAD: usize = 128 * 1024;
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

   pub fn do_read(&mut self) -> bool {
      self.do_read_with::<false>()
   }

   pub(crate) fn do_read_with<const BATCH_SEND: bool>(&mut self) -> bool {
      #[cfg(feature = "bench-tools")]
      let raw_only = is_raw_arrival_only();
      #[cfg(not(feature = "bench-tools"))]
      let raw_only = false;

      loop {
         let (ptr, cap) = self.parser.read_spare();
         let n = match self.recv_raw(ptr, cap) {
            Ok(0) => return false,
            Ok(n) => n,
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break,
            Err(_) => return false,
         };
         self.parser.did_fill(n);
         if !raw_only
            && self.parser.pending() >= Self::MAX_READ_AHEAD
            && self.parser.filled >= self.parser.min_needed
            && !self.process_buffered_inner::<true>()
         {
            return false;
         }
         // For large frames or pipelined bursts, continue draining non-blockingly.
         if (self.parser.min_needed > 0 && self.parser.filled < self.parser.min_needed)
            || (n >= 8192 && self.parser.pending() < Self::MAX_READ_AHEAD)
         {
            continue;
         }
         if n < cap {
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

      if !self.process_buffered_inner::<true>() {
         return false;
      }
      BATCH_SEND || self.do_write()
   }

   /// Parse and execute commands in read buffer, pausing if parked and
   /// preserving unparsed bytes. Returns false on protocol error.
   pub fn process_buffered(&mut self) -> bool {
      self.process_buffered_inner::<false>()
   }

   fn process_buffered_inner<const STREAM_IO: bool>(&mut self) -> bool {
      let pin = customhash::pin();
      let store = self.store;
      let mut batch_guard = Some(store.command_guard(self.worker));
      let mut prefetched = 0usize;
      let mut read_only = true;
      let mut dispatches = 0u32;
      loop {
         // Re-take the shared guard every few dispatches: an exclusive command
         // (EVAL/EXEC/WATCH) on another worker waits for this guard, and
         // holding it for a whole read buffer made that wait unbounded.
         dispatches += 1;
         if dispatches.is_multiple_of(Self::GUARD_DISPATCHES) {
            drop(batch_guard.take());
         }
         if batch_guard.is_none() {
            batch_guard = Some(store.command_guard(self.worker));
         }
         if self.park.is_some() {
            drop(batch_guard.take());
            return true;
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
               read_only &= matches!(id, CmdId::Get | CmdId::JsonGet | CmdId::Hget | CmdId::Ping);
               if self.authenticated
                  && (id == CmdId::Other || id == CmdId::Quit || self.mode.in_transaction())
                  && !matches!(self.mode, ConnMode::Subscribed { .. })
                  && !raw.is_empty()
               {
                  if cmd.eq_ignore_ascii_case(b"RESET") || cmd.eq_ignore_ascii_case(b"QUIT") {
                     self.mode.clear_transaction();
                  }
                  if self.mode.in_transaction() || transaction::is_control(cmd) {
                     if transaction::is_atomic(cmd) {
                        drop(batch_guard.take());
                     }
                     transaction::handle(self, raw);
                     prefetched = self.parser.pos;
                     continue;
                  }
                  if transaction::is_atomic(cmd) {
                     drop(batch_guard.take());
                     dispatch_raw(self, raw);
                     prefetched = self.parser.pos;
                     continue;
                  }
               }
               if self.authenticated
                  && !matches!(self.mode, ConnMode::Subscribed { .. })
                  && !self.store.cluster.enabled
                  && !self.store.at_key_capacity()
               {
                  if id == CmdId::Get && raw.len() == 2 {
                     dispatch_get_run::<STREAM_IO>(self, raw[1], read_only, &pin);
                     prefetched = self.parser.pos;
                     continue;
                  }
                  if id == CmdId::Set && raw.len() == 3 {
                     if is_set_expire_pair(self, raw) {
                        match dispatch_set_expire_pair(self, raw) {
                           PairOutcome::Done => continue,
                           PairOutcome::FallThrough => {}
                           PairOutcome::ConnError => return false,
                        }
                     }
                     dispatch_set_run(self, raw[1], raw[2], &pin);
                     prefetched = self.parser.pos;
                     continue;
                  }
                  if id == CmdId::JsonSet && dispatch_json_set_run(self, raw, &pin) {
                     prefetched = self.parser.pos;
                     continue;
                  }
                  if id == CmdId::Hget && raw.len() == 3 {
                     dispatch_hget_run(self, raw);
                     prefetched = self.parser.pos;
                     continue;
                  }
                  if id == CmdId::JsonGet && dispatch_json_get_run(self, raw, read_only) {
                     prefetched = self.parser.pos;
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
                     prefetched = self.parser.pos;
                     continue;
                  }

                  if id.is_queue() && is_coalescible_queue(raw, id) {
                     match dispatch_queue_run(self, raw) {
                        QueueRunOutcome::Done => continue,
                        QueueRunOutcome::ConnError => return false,
                     }
                  }
                  if id == CmdId::Publish && is_publish_run(raw) {
                     match dispatch_publish_run(self, raw) {
                        QueueRunOutcome::Done => continue,
                        QueueRunOutcome::ConnError => return false,
                     }
                  }
                  if id.is_write_run_candidate()
                     && is_write_run(raw)
                     && self.next_is_same_write(raw)
                  {
                     match dispatch_write_run(self, raw) {
                        QueueRunOutcome::Done => continue,
                        QueueRunOutcome::ConnError => return false,
                     }
                  }
               }
               if self.store.cluster.enabled
                  && self.authenticated
                  && matches!(self.mode, ConnMode::Normal)
                  && !is_null_store()
               {
                  if id == CmdId::Get && raw.len() == 2 {
                     dispatch_cluster_strings::<false, STREAM_IO>(self, raw, &pin);
                     prefetched = self.parser.pos;
                     continue;
                  }
                  if id == CmdId::Set && raw.len() == 3 {
                     dispatch_cluster_strings::<true, STREAM_IO>(self, raw, &pin);
                     prefetched = self.parser.pos;
                     continue;
                  }
               }
               dispatch_raw(self, raw);
            }
            ParseResult::Incomplete => break,
            ParseResult::Error => return false,
         }
      }

      self.parser.release_read_buffer();

      true
   }

   fn retained_write_capacity(&self) -> usize {
      if self.parser.rbuf.capacity() <= RETAINED_WRITE_BUFFER {
         RETAINED_WRITE_BUFFER * 2
      } else {
         RETAINED_WRITE_BUFFER
      }
   }

   pub fn do_write(&mut self) -> bool {
      if let ConnMode::Subscribed { slot, .. } = &self.mode
         && slot.limit_exceeded(self.parser.wbuf.len().saturating_sub(self.write_offset))
      {
         return false;
      }
      if let ConnMode::Subscribed { ref slot, .. } = self.mode
         && self.parser.wbuf.len() < SUB_WRITE_BATCH_BYTES
      {
         slot.drain_into_limit(&mut self.parser.wbuf, SUB_WRITE_BATCH_BYTES);
      }

      if self.write_offset >= self.parser.wbuf.len() {
         self.parser.wbuf.clear();
         self.write_offset = 0;
         return true;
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
                     slot.drain_into_limit(&mut self.parser.wbuf, SUB_WRITE_BATCH_BYTES);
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
               return true;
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
      if let ConnMode::Subscribed { ref slot, .. } = self.mode
         && self.parser.wbuf.len() < SUB_WRITE_BATCH_BYTES
      {
         slot.drain_into_limit(&mut self.parser.wbuf, SUB_WRITE_BATCH_BYTES);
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
      true
   }

   pub fn has_pending_write(&self) -> bool {
      self.write_offset < self.parser.wbuf.len()
         || matches!(&self.mode, ConnMode::Subscribed { slot, .. } if slot.has_pending())
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   fn process(store: &Arc<Store>, wire: Vec<u8>) -> bool {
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
         store,
         &pubsub,
         1,
         &notifier,
         None,
         0,
      );
      conn.parser.filled = wire.len();
      conn.parser.rbuf = wire;
      conn.process_buffered()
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

   #[cfg(feature = "expiration")]
   fn frame(parts: &[&[u8]]) -> Vec<u8> {
      let mut out = format!("*{}\r\n", parts.len()).into_bytes();
      for part in parts {
         out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
         out.extend_from_slice(part);
         out.extend_from_slice(b"\r\n");
      }
      out
   }

   #[cfg(feature = "expiration")]
   fn run(store: &Arc<Store>, wire: Vec<u8>) -> (bool, Vec<u8>) {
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
         store,
         &pubsub,
         1,
         &notifier,
         None,
         0,
      );
      conn.parser.filled = wire.len();
      conn.parser.rbuf = wire;
      let ok = conn.process_buffered();
      (ok, std::mem::take(&mut conn.parser.wbuf))
   }

   /// SET+EXPIRE pairs are binary-safe: a non-UTF-8 key or value used to
   /// close the connection.
   #[cfg(feature = "expiration")]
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
         assert!(value.expires_ms().is_some(), "TTL applied");
      }
   }

   /// A TTL the pair path cannot express exactly (sign, overflow) is left to
   /// the generic EXPIRE, which owns the error replies.
   #[cfg(feature = "expiration")]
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

      // 1. Prepare pipeline: BLPOP key 0 + EVAL "return 1" 0
      let blpop = b"*3\r\n$5\r\nBLPOP\r\n$3\r\nkey\r\n$1\r\n0\r\n";
      let eval = b"*3\r\n$4\r\nEVAL\r\n$8\r\nreturn 1\r\n$1\r\n0\r\n";

      let mut wire = Vec::new();
      wire.extend_from_slice(blpop);
      wire.extend_from_slice(eval);

      conn.parser.filled = wire.len();
      conn.parser.rbuf = wire;
      conn.authenticated = true;

      // 2. Process: BLPOP should park
      let result = conn.process_buffered();

      // Should be true (successful processing, even though it parked)
      assert!(result, "process_buffered failed");

      // Verify it is parked
      assert!(conn.is_parked(), "Connection should be parked");

      // 3. Verify that EVAL was not processed
      // Parser position should NOT have advanced past the BLPOP command.
      assert!(
         conn.parser.pos < blpop.len() + eval.len(),
         "Parser pos advanced too far"
      );

      // 4. Simulate wakeup and verify EVAL is processed
      store.lpush("key", &["value"]).unwrap();
      conn.on_completion(crate::pubsub::Completion::Retry {
         token: conn.token,
         uid: conn.uid,
      });

      // Check if EVAL was processed.
      assert!(
         conn.parser.wbuf.windows(4).any(|w| w == b":1\r\n"),
         "EVAL result not found in wbuf: {:?}",
         conn.parser.wbuf
      );
   }
}
