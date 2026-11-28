//! Event-driven mio proxy server (`FYRODB_SEMCACHE_IO=mio|uring`); hits run inline.
//! Upstream calls run on bounded `upstream_workers` blocking threads.

mod client;
mod event_loop;
pub mod framing;
mod pool;
mod reply;
#[cfg(feature = "io-uring")]
mod uring;

use crate::cache::SemanticCache;
use crate::config::SemCacheConfig;
use event_loop::{EventLoop, Shared};
use pool::UpstreamPool;
use std::io;
use std::net::TcpListener;
use std::sync::Arc;

pub fn start(
   listener: TcpListener,
   cfg: Arc<SemCacheConfig>,
   cache: Arc<SemanticCache>,
   use_uring: bool,
) -> io::Result<()> {
   let pool = Arc::new(UpstreamPool::new(cfg.upstream_workers)?);
   let shared = Shared {
      cfg: Arc::clone(&cfg),
      cache,
      pool,
   };
   // Build loops first so setup errors propagate; each clones and registers listener.
   let loops = (0..cfg.event_loops.max(1))
      .map(|_| EventLoop::new(listener.try_clone()?, shared.clone(), use_uring))
      .collect::<io::Result<Vec<_>>>()?;
   for (i, el) in loops.into_iter().enumerate() {
      std::thread::Builder::new()
         .name(format!("fyrodb-semcache-loop{i}"))
         .stack_size(1 << 20)
         .spawn(move || {
            if let Err(e) = el.run() {
               eprintln!("fyrodb: semcache event loop {i} stopped: {e}");
            }
         })?;
   }
   Ok(())
}
