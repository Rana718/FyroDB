//! Text → vector embedders for semantic lookups.

mod local;
mod upstream;

pub use local::HashEmbedder;
pub use upstream::UpstreamEmbedder;

pub trait Embedder: Send + Sync {
   fn name(&self) -> &str;
   /// A unit-length embedding of `text`.
   fn embed(&self, text: &str) -> Result<Vec<f32>, String>;
}

/// Scales `v` to unit length in place (no-op for the zero vector).
pub fn normalize(v: &mut [f32]) {
   let norm = v.iter().map(|x| x * x).sum::<f32>().sqrt();
   if norm > 1e-12 {
      for x in v.iter_mut() {
         *x /= norm;
      }
   }
}

/// Cosine similarity in [-1, 1].
pub fn cosine(a: &[f32], b: &[f32]) -> f32 {
   let (mut dot, mut na, mut nb) = (0f32, 0f32, 0f32);
   for (x, y) in a.iter().zip(b) {
      dot += x * y;
      na += x * x;
      nb += y * y;
   }
   if na <= 0.0 || nb <= 0.0 {
      return 0.0;
   }
   dot / (na.sqrt() * nb.sqrt())
}
