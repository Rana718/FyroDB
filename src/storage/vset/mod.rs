//! Native vector sets (`VSET`): embeddings with JSON attributes and inline HNSW filtering.

mod codec;
mod engine;
pub mod filter;
mod ops;

pub use engine::{
   DEFAULT_EF_CONSTRUCTION, DEFAULT_EF_SEARCH, DEFAULT_M, Hit, QueryShape, VsetCore, VsetParams,
};
pub use filter::Filter;
pub use ops::{QuerySource, VsetInfo};

use std::sync::Arc;

/// Copy-on-write handle: clones (snapshots, `COPY`) share the payload and
/// the first mutation of a shared payload rebuilds a private graph.
#[derive(Clone)]
pub struct VectorSet {
   core: Arc<VsetCore>,
}

impl VectorSet {
   pub fn new(dims: usize, params: VsetParams) -> Self {
      Self {
         core: Arc::new(VsetCore::new(dims, params)),
      }
   }

   pub fn from_core(core: VsetCore) -> Self {
      Self {
         core: Arc::new(core),
      }
   }

   #[inline]
   pub fn core(&self) -> &VsetCore {
      &self.core
   }

   pub fn core_mut(&mut self) -> &mut VsetCore {
      if Arc::get_mut(&mut self.core).is_none() {
         self.core = Arc::new(self.core.deep_clone());
      }
      Arc::get_mut(&mut self.core).expect("vector set payload is uniquely owned")
   }

   pub fn len(&self) -> usize {
      self.core.len()
   }

   pub fn is_empty(&self) -> bool {
      self.core.is_empty()
   }

   pub fn memory_bytes(&self) -> usize {
      self.core.memory_bytes()
   }

   pub fn compact(&mut self) {
      if let Some(core) = Arc::get_mut(&mut self.core) {
         core.compact();
      }
   }

   pub fn encode(&self) -> Vec<u8> {
      codec::encode(&self.core)
   }

   pub fn decode(bytes: &[u8]) -> std::io::Result<Self> {
      codec::decode(bytes).map(Self::from_core)
   }
}
