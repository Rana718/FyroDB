//! OpenAI-compatible HTTP reverse proxy and routing (`mio`, `uring`, or `threads`).
//! Cached routes emit `x-fyro-cache: HIT|MISS|BYPASS|BLOCKED`.

pub mod evented;
pub mod router;
pub mod sink;
mod threaded;

use crate::cache::SemanticCache;
use crate::config::{IoMode, SemCacheConfig};
use std::io;
use std::net::TcpListener;
use std::sync::Arc;

pub fn start_listener(config: SemCacheConfig, cache: Arc<SemanticCache>) -> io::Result<()> {
   let listener = TcpListener::bind(&config.listen_addr)?;
   let config = Arc::new(config);
   match config.io_mode {
      IoMode::Threads => threaded::start(listener, config, cache),
      IoMode::Mio => evented::start(listener, config, cache, false),
      IoMode::Uring => {
         if !cfg!(feature = "io-uring") {
            eprintln!("fyrodb: FYRODB_SEMCACHE_IO=uring needs the io-uring feature; using mio");
         }
         evented::start(listener, config, cache, cfg!(feature = "io-uring"))
      }
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use crate::http::message::read_request;
   use crate::http::{Response, UpstreamUrl};
   use serde_json::{Value, json};
   use std::io::{BufRead, BufReader, Read, Write};
   use std::net::TcpStream;
   use std::sync::atomic::{AtomicUsize, Ordering};
   use std::time::Duration;

   /// A fake OpenAI upstream: JSON for normal calls, SSE when asked to
   /// stream. Counts the calls it receives.
   fn fake_upstream() -> (String, Arc<AtomicUsize>) {
      let listener = TcpListener::bind("127.0.0.1:0").unwrap();
      let addr = listener.local_addr().unwrap();
      let calls = Arc::new(AtomicUsize::new(0));
      let counter = Arc::clone(&calls);
      std::thread::spawn(move || {
         for s in listener.incoming() {
            let Ok(mut s) = s else { continue };
            counter.fetch_add(1, Ordering::SeqCst);
            let mut r = BufReader::new(s.try_clone().unwrap());
            let req = read_request(&mut r, &mut Vec::new(), 1 << 20)
               .ok()
               .flatten();
            let stream = req
               .and_then(|r| serde_json::from_slice::<Value>(&r.body).ok())
               .and_then(|b| b.get("stream").and_then(Value::as_bool))
               .unwrap_or(false);
            if stream {
               let sse = "data: {\"id\":\"s\",\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"Use the \"}}]}\n\n\
                          data: {\"id\":\"s\",\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"reset link.\"},\"finish_reason\":\"stop\"}]}\n\n\
                          data: [DONE]\n\n";
               let mut resp = Response::new(200, "text/event-stream", sse.as_bytes().to_vec());
               resp.headers.set("cache-control", "no-cache");
               let _ = resp.write_to(&mut s, false);
            } else {
               let body = json!({"id": "c", "object": "chat.completion", "model": "m",
                  "choices": [{"index": 0, "message": {"role": "assistant", "content": "Use the reset link."}, "finish_reason": "stop"}]});
               let _ = Response::json(200, &body).write_to(&mut s, false);
            }
         }
      });
      (format!("http://{addr}"), calls)
   }

   fn free_addr() -> String {
      let l = TcpListener::bind("127.0.0.1:0").unwrap();
      l.local_addr().unwrap().to_string()
   }

   /// One request on its own connection; returns (head, body).
   fn post(addr: &str, body: &Value, extra: &str) -> (String, String) {
      let mut s = TcpStream::connect(addr).unwrap();
      s.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
      let payload = body.to_string();
      write!(
         s,
         "POST /v1/chat/completions HTTP/1.1\r\nhost: x\r\ncontent-type: application/json\r\n{extra}content-length: {}\r\nconnection: close\r\n\r\n{payload}",
         payload.len()
      )
      .unwrap();
      let mut r = BufReader::new(s);
      let mut head = String::new();
      loop {
         let mut line = String::new();
         r.read_line(&mut line).unwrap();
         if line == "\r\n" || line.is_empty() {
            break;
         }
         head.push_str(&line);
      }
      let mut rest = String::new();
      r.read_to_string(&mut rest).unwrap();
      (head, rest)
   }

   fn ask(q: &str, stream: bool) -> Value {
      json!({"model": "m", "stream": stream, "messages": [{"role": "user", "content": q}]})
   }

   fn exercise(io_mode: IoMode) {
      let (upstream, calls) = fake_upstream();
      let addr = free_addr();
      let cfg = SemCacheConfig {
         enabled: true,
         listen_addr: addr.clone(),
         upstream: UpstreamUrl::parse(&upstream).unwrap(),
         threshold: 0.8,
         io_mode,
         event_loops: 2,
         upstream_workers: 4,
         ..Default::default()
      };
      let cache = Arc::new(SemanticCache::new(cfg.clone()));
      start_listener(cfg, Arc::clone(&cache)).unwrap();
      std::thread::sleep(Duration::from_millis(50));
      let acme = "x-fyro-tenant: acme\r\n";
      let (h1, _) = post(&addr, &ask("How do I reset my password?", false), acme);
      assert!(h1.contains("x-fyro-cache: MISS"), "{h1}");
      let (h2, b2) = post(&addr, &ask("how to reset password", false), acme);
      assert!(h2.contains("x-fyro-cache: HIT"), "{h2}");
      assert!(b2.contains("Use the reset link."));
      let (h3, _) = post(
         &addr,
         &ask("how to reset password", false),
         "x-fyro-tenant: other\r\n",
      );
      assert!(h3.contains("x-fyro-cache: MISS"), "{h3}");
      let (h4, _) = post(
         &addr,
         &ask("how to reset password", false),
         "x-fyro-tenant: acme\r\nx-fyro-cache: bypass\r\n",
      );
      assert!(h4.contains("x-fyro-cache: BYPASS"), "{h4}");
      // Streaming miss is relayed as chunked SSE and cached; the streamed
      // hit is replayed as SSE.
      let (h5, b5) = post(&addr, &ask("what is the capital of france", true), acme);
      assert!(
         h5.contains("x-fyro-cache: MISS") && h5.contains("transfer-encoding: chunked"),
         "{h5}"
      );
      assert!(b5.contains("reset link"));
      let (h6, b6) = post(&addr, &ask("what is the capital of france", true), acme);
      assert!(h6.contains("x-fyro-cache: HIT"), "{h6}");
      assert!(b6.contains("data: [DONE]"));
      assert_eq!(calls.load(Ordering::SeqCst), 4);
   }

   #[test]
   fn evented_proxy_serves_hits_misses_and_streams() {
      exercise(IoMode::Mio);
   }

   #[test]
   fn threaded_proxy_behaves_the_same() {
      exercise(IoMode::Threads);
   }

   #[test]
   fn evented_proxy_keeps_alive_and_pipelines() {
      let (upstream, _) = fake_upstream();
      let addr = free_addr();
      let cfg = SemCacheConfig {
         enabled: true,
         listen_addr: addr.clone(),
         upstream: UpstreamUrl::parse(&upstream).unwrap(),
         ..Default::default()
      };
      start_listener(cfg.clone(), Arc::new(SemanticCache::new(cfg))).unwrap();
      std::thread::sleep(Duration::from_millis(50));
      let mut s = TcpStream::connect(&addr).unwrap();
      s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
      s.write_all(b"GET /fyro/health HTTP/1.1\r\nhost: x\r\n\r\nGET /fyro/health HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
         .unwrap();
      let mut all = String::new();
      s.read_to_string(&mut all).unwrap();
      assert_eq!(all.matches("HTTP/1.1 200 OK").count(), 2, "{all}");
      assert!(all.contains("connection: keep-alive") && all.contains("connection: close"));
   }
}
