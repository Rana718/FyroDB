//! Embeddings from the upstream's OpenAI-compatible `/v1/embeddings`.

use super::{Embedder, normalize};
use crate::http::client;
use crate::http::{Headers, UpstreamUrl};
use std::time::Duration;

pub struct UpstreamEmbedder {
   url: UpstreamUrl,
   model: String,
   api_key: Option<String>,
   timeout: Duration,
}

impl UpstreamEmbedder {
   pub fn new(url: UpstreamUrl, model: String, api_key: Option<String>, timeout: Duration) -> Self {
      Self {
         url,
         model,
         api_key,
         timeout,
      }
   }
}

impl Embedder for UpstreamEmbedder {
   fn name(&self) -> &str {
      &self.model
   }

   fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
      let body = serde_json::json!({"model": self.model, "input": text}).to_string();
      let mut h = Headers::default();
      h.set("content-type", "application/json");
      if let Some(key) = &self.api_key {
         h.set("authorization", format!("Bearer {key}"));
      }
      let resp = client::send(
         &self.url,
         "POST",
         "/v1/embeddings",
         &h,
         body.as_bytes(),
         self.timeout,
      )
      .map_err(|e| format!("embedding request failed: {e}"))?;
      let status = resp.status;
      let raw = resp
         .read_all(64 << 20)
         .map_err(|e| format!("embedding response failed: {e}"))?;
      if status != 200 {
         return Err(format!(
            "embedding endpoint returned {status}: {}",
            String::from_utf8_lossy(&raw)
               .chars()
               .take(200)
               .collect::<String>()
         ));
      }
      let json: serde_json::Value = serde_json::from_slice(&raw)
         .map_err(|e| format!("embedding response is not JSON: {e}"))?;
      let arr = json["data"][0]["embedding"]
         .as_array()
         .ok_or("embedding response has no data[0].embedding")?;
      let mut v: Vec<f32> = arr
         .iter()
         .map(|x| {
            x.as_f64()
               .map(|f| f as f32)
               .ok_or("non-numeric embedding component")
         })
         .collect::<Result<_, _>>()?;
      if v.is_empty() {
         return Err("empty embedding".into());
      }
      normalize(&mut v);
      Ok(v)
   }
}
