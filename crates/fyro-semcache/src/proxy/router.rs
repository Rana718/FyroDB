//! Request routing and cache planning, independent of the HTTP I/O model.
//! With the local embedder, `plan` runs synchronously without network blocking.

use super::sink::{ResponseSink, send_response};
use crate::cache::{Lookup, SemanticCache};
use crate::config::{EmbedderKind, SemCacheConfig};
use crate::http::client::{self, UpstreamResponse};
use crate::http::{Headers, Request, Response};
use crate::openai::{self, CacheKey, SseCollector, hash_str};
use crate::stats::Stats;
use serde_json::{Value, json};
use std::io;
use std::sync::Arc;
use std::time::Instant;

/// Where a miss stores its answer.
pub struct StoreCtx {
   pub tenant: String,
   pub scope: u64,
   pub prompt: String,
   pub vector: Vec<f32>,
}

pub enum Plan {
   Respond(Response),
   Forward {
      store: Option<StoreCtx>,
      label: &'static str,
   },
}

/// True when `plan` never touches the network for this configuration.
pub fn plan_is_nonblocking(cfg: &SemCacheConfig) -> bool {
   cfg.embedder == EmbedderKind::Local
}

pub fn plan(req: &Request, cfg: &SemCacheConfig, cache: &SemanticCache) -> Plan {
   match (req.method.as_str(), req.route()) {
      ("GET", "/fyro/health") => Plan::Respond(Response::json(200, &json!({"status": "ok"}))),
      ("GET", "/fyro/cache/stats") => {
         let mut body = cache.stats().to_json();
         body["embedder"] = json!(cache.embedder_name());
         body["threshold"] = json!(cfg.threshold);
         Plan::Respond(Response::json(200, &body))
      }
      ("POST", "/fyro/cache/invalidate") => Plan::Respond(admin_invalidate(req, cache)),
      ("POST", "/fyro/cache/flush") => {
         let body: Value = serde_json::from_slice(&req.body).unwrap_or(Value::Null);
         let removed = cache.flush(body.get("tenant").and_then(Value::as_str));
         Plan::Respond(Response::json(200, &json!({"removed": removed})))
      }
      ("POST", "/v1/chat/completions") => plan_completion(req, cfg, cache, true),
      ("POST", "/v1/completions") => plan_completion(req, cfg, cache, false),
      _ => Plan::Forward {
         store: None,
         label: "PASS",
      },
   }
}

/// Plans and executes in one go (thread-per-connection and pool jobs).
pub fn serve(
   req: &Request,
   cfg: &SemCacheConfig,
   cache: &SemanticCache,
   sink: &mut dyn ResponseSink,
) -> io::Result<()> {
   match plan(req, cfg, cache) {
      Plan::Respond(resp) => send_response(sink, &resp),
      Plan::Forward { store, label } => forward(req, cfg, cache, sink, store, label),
   }
}

fn admin_invalidate(req: &Request, cache: &SemanticCache) -> Response {
   let Ok(body) = serde_json::from_slice::<Value>(&req.body) else {
      return Response::error(400, "body must be JSON");
   };
   if let Some(id) = body.get("id").and_then(Value::as_u64) {
      return Response::json(200, &json!({"invalidated": cache.invalidate(id) as u8}));
   }
   let (Some(tenant), Some(prompt)) = (
      body.get("tenant").and_then(Value::as_str),
      body.get("prompt").and_then(Value::as_str),
   ) else {
      return Response::error(400, "expected {\"id\"} or {\"tenant\", \"prompt\"}");
   };
   let scope = body
      .get("scope")
      .and_then(Value::as_str)
      .map(hash_str)
      .unwrap_or(0);
   match cache.invalidate_prompt(tenant, scope, prompt) {
      Ok(n) => Response::json(200, &json!({"invalidated": n, "blocked": true})),
      Err(e) => Response::error(500, &e),
   }
}

/// Tenant: explicit header, then the request `user`, then a fingerprint
/// of the API key (different keys never share answers), then `default`.
fn tenant_of(req: &Request, cfg: &SemCacheConfig, key: &CacheKey) -> String {
   if let Some(t) = req
      .headers
      .get(&cfg.tenant_header)
      .filter(|t| !t.is_empty())
   {
      return format!("h:{t}");
   }
   if let Some(u) = key.user.as_deref().filter(|u| !u.is_empty()) {
      return format!("u:{u}");
   }
   if let Some(auth) = req.headers.get("authorization").filter(|a| !a.is_empty()) {
      return format!("k:{:016x}", hash_str(auth));
   }
   "default".into()
}

fn client_bypass(req: &Request) -> bool {
   let h = &req.headers;
   h.get("x-fyro-cache").is_some_and(|v| {
      v.eq_ignore_ascii_case("bypass")
         || v.eq_ignore_ascii_case("no-store")
         || v.eq_ignore_ascii_case("off")
   }) || h.has_token("cache-control", "no-store")
      || h.has_token("cache-control", "no-cache")
}

fn bypass(cache: &SemanticCache) -> Plan {
   Stats::bump(&cache.stats.bypassed);
   Plan::Forward {
      store: None,
      label: "BYPASS",
   }
}

fn plan_completion(req: &Request, cfg: &SemCacheConfig, cache: &SemanticCache, chat: bool) -> Plan {
   let Ok(body) = serde_json::from_slice::<Value>(&req.body) else {
      return Plan::Respond(Response::error(400, "request body must be JSON"));
   };
   let key = if chat {
      openai::chat_key(&body, cfg.max_temperature)
   } else {
      openai::completion_key(&body, cfg.max_temperature)
   };
   let key = match key {
      Ok(k) => k,
      Err(e) => return Plan::Respond(Response::error(400, &e)),
   };
   let legacy_stream = !chat && key.stream;
   if key.bypass.is_some() || client_bypass(req) || legacy_stream || key.prompt.is_empty() {
      return bypass(cache);
   }
   let tenant = tenant_of(req, cfg, &key);
   let lookup = if let Some(hit) = cache.lookup_exact(&tenant, key.scope, &key.prompt) {
      (hit, Vec::new())
   } else {
      let Ok(vector) = cache.embed(&key.prompt) else {
         return bypass(cache);
      };
      let res = cache.lookup_vector(&tenant, key.scope, &key.prompt, &vector, None);
      (res, vector)
   };
   let (res, vector) = lookup;
   match res {
      Lookup::Hit(hit) => {
         let mut headers = Headers::default();
         headers.set("x-fyro-cache", "HIT");
         headers.set("x-fyro-cache-id", hit.id.to_string());
         headers.set("x-fyro-cache-similarity", format!("{:.4}", hit.similarity));
         headers.set("x-fyro-cache-age-ms", hit.age_ms.to_string());
         headers.set(
            "x-fyro-cache-match",
            if hit.exact { "exact" } else { "semantic" },
         );
         let body: Arc<[u8]> = if key.stream {
            headers.set("content-type", "text/event-stream");
            headers.set("cache-control", "no-cache");
            let parsed: Option<Value> = serde_json::from_slice(&hit.response).ok();
            let sse = match parsed.as_ref() {
               Some(v) if v.get("choices").is_some_and(Value::is_array) => {
                  openai::completion_to_sse(v)
               }
               _ => {
                  // Wrap non-OpenAI values from AI.CACHE.STORE as one SSE assistant message.
                  let text = String::from_utf8_lossy(&hit.response);
                  let wrapped = json!({
                     "id": format!("chatcmpl-fyro-{}", hit.id),
                     "model": key.model,
                     "created": 0,
                     "choices": [{"index": 0, "message": {"role": "assistant", "content": text}, "finish_reason": "stop"}]
                  });
                  openai::completion_to_sse(&wrapped)
               }
            };
            Arc::from(sse)
         } else {
            headers.set("content-type", "application/json");
            Arc::clone(&hit.response)
         };
         Plan::Respond(Response {
            status: 200,
            headers,
            body,
         })
      }
      Lookup::Blocked => Plan::Forward {
         store: None,
         label: "BLOCKED",
      },
      Lookup::Miss => Plan::Forward {
         store: Some(StoreCtx {
            tenant,
            scope: key.scope,
            prompt: key.prompt,
            vector,
         }),
         label: "MISS",
      },
   }
}

fn upstream_headers(req: &Request, cfg: &SemCacheConfig) -> Headers {
   let mut h = req.headers.end_to_end();
   h.remove("x-fyro-cache");
   h.remove(&cfg.tenant_header);
   if h.get("authorization").is_none()
      && let Some(key) = &cfg.upstream_api_key
   {
      h.set("authorization", format!("Bearer {key}"));
   }
   h
}

/// Calls the upstream (blocking) and relays its answer into `sink`.
pub fn forward(
   req: &Request,
   cfg: &SemCacheConfig,
   cache: &SemanticCache,
   sink: &mut dyn ResponseSink,
   store: Option<StoreCtx>,
   label: &str,
) -> io::Result<()> {
   let started = Instant::now();
   let upstream = client::send(
      &cfg.upstream,
      &req.method,
      &req.path,
      &upstream_headers(req, cfg),
      &req.body,
      cfg.upstream_timeout,
   );
   let resp = match upstream {
      Ok(r) => r,
      Err(e) => {
         Stats::bump(&cache.stats.upstream_errors);
         return send_response(
            sink,
            &Response::error(502, &format!("upstream unavailable: {e}")),
         );
      }
   };
   if resp.is_event_stream() {
      relay_stream(resp, cfg, cache, sink, store, label, started)
   } else {
      relay_buffered(resp, cfg, cache, sink, store, label, started)
   }
}

fn relay_buffered(
   resp: UpstreamResponse,
   cfg: &SemCacheConfig,
   cache: &SemanticCache,
   sink: &mut dyn ResponseSink,
   store: Option<StoreCtx>,
   label: &str,
   started: Instant,
) -> io::Result<()> {
   if sink.is_cancelled() {
      return Err(io::Error::new(
         io::ErrorKind::BrokenPipe,
         "client went away",
      ));
   }
   let status = resp.status;
   let mut headers = resp.headers.end_to_end();
   let body = match resp.read_all(cfg.max_body_bytes) {
      Ok(b) => b,
      Err(e) => {
         Stats::bump(&cache.stats.upstream_errors);
         return send_response(
            sink,
            &Response::error(502, &format!("upstream response failed: {e}")),
         );
      }
   };
   if sink.is_cancelled() {
      return Err(io::Error::new(
         io::ErrorKind::BrokenPipe,
         "client went away",
      ));
   }
   cache
      .stats
      .record_upstream(started.elapsed().as_millis() as u64);
   headers.set("x-fyro-cache", label);
   let body: Arc<[u8]> = Arc::from(body);
   if let Some(ctx) = store
      && status == 200
      && openai::is_cacheable_completion_bytes(&body)
      && let Some(id) = cache.store_vector(
         &ctx.tenant,
         ctx.scope,
         &ctx.prompt,
         &ctx.vector,
         Arc::clone(&body),
         None,
      )
   {
      headers.set("x-fyro-cache-id", id.to_string());
   }
   send_response(
      sink,
      &Response {
         status,
         headers,
         body,
      },
   )
}

fn relay_stream(
   mut resp: UpstreamResponse,
   cfg: &SemCacheConfig,
   cache: &SemanticCache,
   sink: &mut dyn ResponseSink,
   store: Option<StoreCtx>,
   label: &str,
   started: Instant,
) -> io::Result<()> {
   let status = resp.status;
   let mut headers = resp.headers.end_to_end();
   headers.set("x-fyro-cache", label);
   sink.head(status, &headers, None)?;
   let mut collector =
      (store.is_some() && cfg.cache_streaming && status == 200).then(SseCollector::default);
   let mut buf = [0u8; 8 * 1024];
   loop {
      let n = match resp.read_body(&mut buf) {
         Ok(n) => n,
         Err(_) => {
            Stats::bump(&cache.stats.upstream_errors);
            // No terminating chunk: the client sees a broken stream.
            return Err(io::Error::other("upstream stream failed"));
         }
      };
      if n == 0 {
         break;
      }
      sink.body(&buf[..n])?;
      if let Some(c) = collector.as_mut() {
         c.feed(&buf[..n]);
      }
   }
   sink.finish()?;
   cache
      .stats
      .record_upstream(started.elapsed().as_millis() as u64);
   if let (Some(ctx), Some(c)) = (store, collector)
      && let Some(completion) = c.into_completion()
      && openai::is_cacheable_completion(&completion)
   {
      cache.store_vector(
         &ctx.tenant,
         ctx.scope,
         &ctx.prompt,
         &ctx.vector,
         completion.to_string().into_bytes(),
         None,
      );
   }
   Ok(())
}
