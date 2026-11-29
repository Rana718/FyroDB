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

/// `v` at unit length, borrowed when it already is (the zero vector stays zero).
pub fn unit(v: &[f32]) -> std::borrow::Cow<'_, [f32]> {
   let norm_sq = fyro_vector::kernels::norm_sq_f32(v);
   if (norm_sq - 1.0).abs() < 1e-4 || norm_sq <= 1e-24 {
      return v.into();
   }
   let inv = norm_sq.sqrt().recip();
   v.iter().map(|x| x * inv).collect::<Vec<_>>().into()
}
