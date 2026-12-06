//! Lock-free counters for the cache and proxy.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Default)]
pub struct Stats {
   pub exact_hits: AtomicU64,
   pub semantic_hits: AtomicU64,
   pub misses: AtomicU64,
   pub bypassed: AtomicU64,
   pub negative_blocks: AtomicU64,
   pub stored: AtomicU64,
   pub evicted: AtomicU64,
   pub expired: AtomicU64,
   pub invalidated: AtomicU64,
   pub upstream_errors: AtomicU64,
   pub embed_errors: AtomicU64,
   /// Sum of upstream latencies for misses, to estimate time saved.
   pub upstream_ms_total: AtomicU64,
   pub upstream_calls: AtomicU64,
}

#[derive(Clone, Debug, Default)]
pub struct StatsSnapshot {
   pub exact_hits: u64,
   pub semantic_hits: u64,
   pub misses: u64,
   pub bypassed: u64,
   pub negative_blocks: u64,
   pub stored: u64,
   pub evicted: u64,
   pub expired: u64,
   pub invalidated: u64,
   pub upstream_errors: u64,
   pub embed_errors: u64,
   pub avg_upstream_ms: u64,
   pub entries: u64,
   pub partitions: u64,
}

impl StatsSnapshot {
   pub fn hit_rate(&self) -> f64 {
      let hits = self.exact_hits + self.semantic_hits;
      let total = hits + self.misses;
      if total == 0 {
         0.0
      } else {
         hits as f64 / total as f64
      }
   }

   /// Upstream time avoided, assuming hits would have cost the average miss.
   pub fn est_ms_saved(&self) -> u64 {
      (self.exact_hits + self.semantic_hits) * self.avg_upstream_ms
   }

   pub fn to_json(&self) -> serde_json::Value {
      serde_json::json!({
         "exact_hits": self.exact_hits,
         "semantic_hits": self.semantic_hits,
         "misses": self.misses,
         "bypassed": self.bypassed,
         "negative_blocks": self.negative_blocks,
         "stored": self.stored,
         "evicted": self.evicted,
         "expired": self.expired,
         "invalidated": self.invalidated,
         "upstream_errors": self.upstream_errors,
         "embed_errors": self.embed_errors,
         "avg_upstream_ms": self.avg_upstream_ms,
         "est_ms_saved": self.est_ms_saved(),
         "hit_rate": self.hit_rate(),
         "entries": self.entries,
         "partitions": self.partitions,
      })
   }

   /// `(name, value)` pairs for RESP replies.
   pub fn pairs(&self) -> Vec<(&'static str, u64)> {
      vec![
         ("exact_hits", self.exact_hits),
         ("semantic_hits", self.semantic_hits),
         ("misses", self.misses),
         ("bypassed", self.bypassed),
         ("negative_blocks", self.negative_blocks),
         ("stored", self.stored),
         ("evicted", self.evicted),
         ("expired", self.expired),
         ("invalidated", self.invalidated),
         ("upstream_errors", self.upstream_errors),
         ("embed_errors", self.embed_errors),
         ("avg_upstream_ms", self.avg_upstream_ms),
         ("est_ms_saved", self.est_ms_saved()),
         ("entries", self.entries),
         ("partitions", self.partitions),
      ]
   }
}

impl Stats {
   #[inline]
   pub fn bump(counter: &AtomicU64) {
      counter.fetch_add(1, Relaxed);
   }

   pub fn record_upstream(&self, ms: u64) {
      self.upstream_ms_total.fetch_add(ms, Relaxed);
      self.upstream_calls.fetch_add(1, Relaxed);
   }

   pub fn snapshot(&self, entries: u64, partitions: u64) -> StatsSnapshot {
      let calls = self.upstream_calls.load(Relaxed);
      StatsSnapshot {
         exact_hits: self.exact_hits.load(Relaxed),
         semantic_hits: self.semantic_hits.load(Relaxed),
         misses: self.misses.load(Relaxed),
         bypassed: self.bypassed.load(Relaxed),
         negative_blocks: self.negative_blocks.load(Relaxed),
         stored: self.stored.load(Relaxed),
         evicted: self.evicted.load(Relaxed),
         expired: self.expired.load(Relaxed),
         invalidated: self.invalidated.load(Relaxed),
         upstream_errors: self.upstream_errors.load(Relaxed),
         embed_errors: self.embed_errors.load(Relaxed),
         avg_upstream_ms: self
            .upstream_ms_total
            .load(Relaxed)
            .checked_div(calls)
            .unwrap_or(0),
         entries,
         partitions,
      }
   }
}
