//! Tenant-isolated HNSW semantic cache and OpenAI-compatible HTTP proxy (`/v1/chat/completions`),
//! shared with RESP `AI.CACHE.*`; supports negative blocking and `x-fyro-cache: bypass`.

pub mod cache;
pub mod config;
pub mod embed;
pub mod http;
pub mod openai;
pub mod proxy;
pub mod stats;

pub use cache::{CacheHit, CachedEntrySnapshot, Lookup, SemanticCache};
pub use config::SemCacheConfig;
pub use embed::{Embedder, HashEmbedder};
pub use stats::StatsSnapshot;

use std::sync::Arc;

/// Builds the cache and, when enabled, starts the HTTP proxy listener. The
/// handle is shared with the RESP side, whose maintenance thread sweeps it.
pub fn start(config: SemCacheConfig) -> std::io::Result<Arc<SemanticCache>> {
   let cache = Arc::new(SemanticCache::new(config.clone()));
   if config.enabled {
      proxy::start_listener(config, Arc::clone(&cache))?;
   }
   Ok(cache)
}
