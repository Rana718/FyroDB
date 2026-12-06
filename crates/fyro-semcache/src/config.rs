//! Environment-driven configuration (`FYRODB_SEMCACHE_*`).

use crate::http::url::UpstreamUrl;
use std::env;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EmbedderKind {
   /// Built-in hashed n-gram embedder: no model, no network, sub-ms.
   Local,
   /// The upstream's OpenAI-compatible `/v1/embeddings` endpoint.
   Upstream,
}

/// How the proxy does client I/O.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoMode {
   /// Non-blocking mio event loops plus an upstream worker pool.
   Mio,
   /// The mio loops with io_uring sends (needs the `io-uring` feature).
   Uring,
   /// One blocking thread per connection.
   Threads,
}

#[derive(Clone, Debug)]
pub struct SemCacheConfig {
   /// Run the HTTP proxy listener.
   pub enabled: bool,
   pub listen_addr: String,
   pub upstream: UpstreamUrl,
   /// API key injected upstream when the client sends no Authorization.
   pub upstream_api_key: Option<String>,
   /// Minimum similarity (cosine, 0..1) for a semantic hit.
   pub threshold: f32,
   pub ttl: Duration,
   /// Entries kept per tenant/scope partition before eviction.
   pub max_entries: usize,
   /// Bytes all partitions may hold together (0 = unlimited).
   pub max_bytes: usize,
   pub embedder: EmbedderKind,
   pub embed_model: String,
   /// Dimension of the local embedder.
   pub embed_dims: usize,
   /// Header carrying the tenant id; falls back to the request `user`
   /// field, then to the API key fingerprint, then to `default`.
   pub tenant_header: String,
   /// Requests sampling above this temperature are never cached.
   pub max_temperature: f64,
   pub cache_streaming: bool,
   pub max_body_bytes: usize,
   pub upstream_timeout: Duration,
   pub io_mode: IoMode,
   /// Event-loop threads (mio / uring modes).
   pub event_loops: usize,
   /// Threads making blocking upstream calls (mio / uring modes); also the
   /// cap on concurrent upstream requests.
   pub upstream_workers: usize,
}

impl Default for SemCacheConfig {
   fn default() -> Self {
      Self {
         enabled: false,
         listen_addr: "127.0.0.1:8080".into(),
         upstream: UpstreamUrl::parse("http://127.0.0.1:8000").expect("valid default upstream"),
         upstream_api_key: None,
         threshold: 0.92,
         ttl: Duration::from_secs(3600),
         max_entries: 100_000,
         max_bytes: 1 << 30,
         embedder: EmbedderKind::Local,
         embed_model: "text-embedding-3-small".into(),
         embed_dims: 384,
         tenant_header: "x-fyro-tenant".into(),
         max_temperature: 1.0,
         cache_streaming: true,
         max_body_bytes: 8 << 20,
         upstream_timeout: Duration::from_secs(120),
         io_mode: IoMode::Mio,
         event_loops: 1,
         upstream_workers: 64,
      }
   }
}

impl SemCacheConfig {
   pub fn from_env() -> Self {
      Self::from_lookup(|name| env::var(name).ok())
   }

   pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Self {
      let var = |name: &str| get(name).filter(|v| !v.is_empty());
      let flag = |name: &str| {
         var(name)
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("yes"))
      };
      let num = |name: &str| var(name).and_then(|v| v.parse::<f64>().ok());
      let mut c = Self::default();
      let upstream = var("FYRODB_SEMCACHE_UPSTREAM").and_then(|u| match UpstreamUrl::parse(&u) {
         Ok(url) => Some(url),
         Err(e) => {
            eprintln!("fyrodb: ignoring FYRODB_SEMCACHE_UPSTREAM: {e}");
            None
         }
      });
      c.enabled = flag("FYRODB_SEMCACHE").unwrap_or(false) || upstream.is_some();
      if let Some(u) = upstream {
         c.upstream = u;
      }
      if let Some(v) = var("FYRODB_SEMCACHE_LISTEN") {
         c.listen_addr = v;
      }
      c.upstream_api_key = var("FYRODB_SEMCACHE_UPSTREAM_KEY");
      if let Some(v) = num("FYRODB_SEMCACHE_THRESHOLD") {
         c.threshold = (v as f32).clamp(0.0, 1.0);
      }
      if let Some(v) = num("FYRODB_SEMCACHE_TTL_SECS") {
         c.ttl = Duration::from_secs_f64(v.max(1.0));
      }
      if let Some(v) = num("FYRODB_SEMCACHE_MAX_ENTRIES") {
         c.max_entries = (v as usize).max(1);
      }
      if let Some(v) = num("FYRODB_SEMCACHE_MAX_BYTES") {
         c.max_bytes = v as usize;
      }
      if let Some(v) = var("FYRODB_SEMCACHE_EMBEDDER") {
         c.embedder = if v.eq_ignore_ascii_case("upstream") || v.eq_ignore_ascii_case("remote") {
            EmbedderKind::Upstream
         } else {
            EmbedderKind::Local
         };
      }
      if let Some(v) = var("FYRODB_SEMCACHE_EMBED_MODEL") {
         c.embed_model = v;
      }
      if let Some(v) = num("FYRODB_SEMCACHE_EMBED_DIMS") {
         c.embed_dims = (v as usize).clamp(16, 4096);
      }
      if let Some(v) = var("FYRODB_SEMCACHE_TENANT_HEADER") {
         c.tenant_header = v.to_ascii_lowercase();
      }
      if let Some(v) = num("FYRODB_SEMCACHE_MAX_TEMPERATURE") {
         c.max_temperature = v;
      }
      if let Some(v) = flag("FYRODB_SEMCACHE_CACHE_STREAMING") {
         c.cache_streaming = v;
      }
      if let Some(v) = num("FYRODB_SEMCACHE_MAX_BODY") {
         c.max_body_bytes = (v as usize).max(1024);
      }
      if let Some(v) = num("FYRODB_SEMCACHE_TIMEOUT_MS") {
         c.upstream_timeout = Duration::from_millis(v.max(100.0) as u64);
      }
      if let Some(v) = var("FYRODB_SEMCACHE_IO") {
         c.io_mode = match v.to_ascii_lowercase().as_str() {
            "threads" | "thread" | "blocking" => IoMode::Threads,
            "uring" | "io_uring" | "io-uring" => IoMode::Uring,
            _ => IoMode::Mio,
         };
      }
      if let Some(v) = num("FYRODB_SEMCACHE_LOOPS") {
         c.event_loops = (v as usize).clamp(1, 64);
      }
      if let Some(v) = num("FYRODB_SEMCACHE_UPSTREAM_WORKERS") {
         c.upstream_workers = (v as usize).clamp(1, 4096);
      }
      c
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn reads_env_style_lookup() {
      let c = SemCacheConfig::from_lookup(|k| match k {
         "FYRODB_SEMCACHE_UPSTREAM" => Some("https://api.openai.com".into()),
         "FYRODB_SEMCACHE_THRESHOLD" => Some("0.95".into()),
         "FYRODB_SEMCACHE_EMBEDDER" => Some("upstream".into()),
         "FYRODB_SEMCACHE_IO" => Some("threads".into()),
         "FYRODB_SEMCACHE_LOOPS" => Some("4".into()),
         _ => None,
      });
      assert_eq!(c.io_mode, IoMode::Threads);
      assert_eq!(c.event_loops, 4);
      assert!(c.enabled);
      assert!(c.upstream.tls);
      assert_eq!(c.threshold, 0.95);
      assert_eq!(c.embedder, EmbedderKind::Upstream);
      assert!(!SemCacheConfig::from_lookup(|_| None).enabled);
   }
}
