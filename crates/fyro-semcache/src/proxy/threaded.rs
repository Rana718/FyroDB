//! Thread-per-connection HTTP fallback server (`FYRODB_SEMCACHE_IO=threads`).

use super::router;
use super::sink::{WriterSink, send_response};
use crate::cache::SemanticCache;
use crate::config::SemCacheConfig;
use crate::http::Response;
use crate::http::message::read_request;
use std::io::{self, BufReader};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const IDLE_TIMEOUT: Duration = Duration::from_secs(300);

struct ThreadSlot(Arc<AtomicUsize>);

impl Drop for ThreadSlot {
   fn drop(&mut self) {
      self.0.fetch_sub(1, Ordering::AcqRel);
   }
}

pub fn start(
   listener: TcpListener,
   config: Arc<SemCacheConfig>,
   cache: Arc<SemanticCache>,
) -> io::Result<()> {
   let max_threads = (config.upstream_workers * 8).clamp(64, 4096);
   let active = Arc::new(AtomicUsize::new(0));
   std::thread::Builder::new()
      .name("fyrodb-semcache-accept".into())
      .spawn(move || {
         for stream in listener.incoming() {
            let Ok(mut stream) = stream else { continue };
            if active.load(Ordering::Acquire) >= max_threads {
               let mut sink = WriterSink::new(&mut stream, false);
               let _ = send_response(&mut sink, &Response::error(503, "too many connections"));
               continue;
            }
            active.fetch_add(1, Ordering::AcqRel);
            let slot = ThreadSlot(Arc::clone(&active));
            let (config, cache) = (Arc::clone(&config), Arc::clone(&cache));
            if std::thread::Builder::new()
               .name("fyrodb-semcache-conn".into())
               .stack_size(512 * 1024)
               .spawn(move || {
                  let _guard = slot;
                  let _ = serve_connection(stream, &config, &cache);
               })
               .is_err()
            {
               // `slot` drops here if spawn fails and decrements `active`.
            }
         }
      })?;
   Ok(())
}

fn serve_connection(
   stream: TcpStream,
   cfg: &SemCacheConfig,
   cache: &SemanticCache,
) -> io::Result<()> {
   stream.set_read_timeout(Some(IDLE_TIMEOUT))?;
   let _ = stream.set_nodelay(true);
   let mut reader = BufReader::with_capacity(16 * 1024, stream.try_clone()?);
   let mut writer = stream;
   loop {
      let req = match read_request(&mut reader, &mut writer, cfg.max_body_bytes) {
         Ok(Some(r)) => r,
         Ok(None) => return Ok(()),
         Err(e) => {
            let status = if e.to_string().contains("too large") {
               413
            } else {
               400
            };
            let mut sink = WriterSink::new(&mut writer, false);
            let _ = send_response(&mut sink, &Response::error(status, &e.to_string()));
            return Ok(());
         }
      };
      let keep = req.keep_alive();
      let mut sink = WriterSink::new(&mut writer, keep);
      router::serve(&req, cfg, cache, &mut sink)?;
      if !keep {
         return Ok(());
      }
   }
}
