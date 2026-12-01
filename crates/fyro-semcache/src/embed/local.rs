//! Model-free hashing embedder (words, bigrams, trigrams) with sublinear damping.
//! Captures lexical overlap in microseconds with zero external model files.

use super::Embedder;

const STOPWORDS: &[&str] = &[
   "a", "an", "and", "are", "as", "at", "be", "by", "can", "could", "do", "does", "for", "from",
   "how", "i", "in", "is", "it", "me", "my", "of", "on", "or", "please", "so", "that", "the",
   "this", "to", "was", "we", "what", "with", "would", "you", "your",
];

const WORD_WEIGHT: f32 = 1.0;
const STOPWORD_WEIGHT: f32 = 0.15;
const BIGRAM_WEIGHT: f32 = 0.6;
const TRIGRAM_WEIGHT: f32 = 0.3;

#[inline]
fn hash(bytes: &[u8], seed: u64) -> u64 {
   let mut h = 0xcbf2_9ce4_8422_2325u64 ^ seed;
   for &b in bytes {
      h = (h ^ b as u64).wrapping_mul(0x100_0000_01b3);
   }
   h ^= h >> 33;
   h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
   h ^ (h >> 33)
}

pub struct HashEmbedder {
   dims: usize,
   pow2_mask: Option<usize>,
}

struct EmbedScratch {
   word_buf: [u8; 128],
   word_len: usize,
   word_ext: String,
   prev_buf: [u8; 128],
   prev_len: usize,
   prev_ext: String,
   has_prev: bool,
   bi_buf: [u8; 257],
   bi_ext: String,
   tri_chars: Vec<char>,
}

impl EmbedScratch {
   fn new() -> Self {
      Self {
         word_buf: [0u8; 128],
         word_len: 0,
         word_ext: String::new(),
         prev_buf: [0u8; 128],
         prev_len: 0,
         prev_ext: String::new(),
         has_prev: false,
         bi_buf: [0u8; 257],
         bi_ext: String::new(),
         tri_chars: Vec::new(),
      }
   }

   #[inline]
   fn push_word_bytes(&mut self, bytes: &[u8]) {
      if self.word_ext.is_empty() && self.word_len + bytes.len() <= self.word_buf.len() {
         self.word_buf[self.word_len..self.word_len + bytes.len()].copy_from_slice(bytes);
         self.word_len += bytes.len();
      } else {
         if self.word_ext.is_empty() {
            let existing =
               unsafe { std::str::from_utf8_unchecked(&self.word_buf[..self.word_len]) };
            self.word_ext.push_str(existing);
         }
         self
            .word_ext
            .push_str(unsafe { std::str::from_utf8_unchecked(bytes) });
      }
   }

   #[inline]
   fn has_word(&self) -> bool {
      self.word_len > 0 || !self.word_ext.is_empty()
   }
}

impl HashEmbedder {
   pub fn new(dims: usize) -> Self {
      let dims = dims.max(8);
      Self {
         dims,
         pow2_mask: dims.is_power_of_two().then_some(dims - 1),
      }
   }

   pub fn dims(&self) -> usize {
      self.dims
   }

   #[inline]
   fn add(&self, v: &mut [f32], feature: &[u8], seed: u64, weight: f32) {
      let h = hash(feature, seed);
      let idx = match self.pow2_mask {
         Some(m) => (h as usize) & m,
         None => (h % self.dims as u64) as usize,
      };
      let sign = if h >> 63 == 0 { 1.0 } else { -1.0 };
      v[idx] += sign * weight;
   }

   #[inline]
   fn emit_trigrams(&self, v: &mut [f32], word: &str, char_buf: &mut Vec<char>) {
      if word.is_ascii() {
         let b = word.as_bytes();
         if b.len() < 3 {
            return;
         }
         if b.len() <= 128 {
            let mut pad = [0u8; 130];
            pad[0] = b'^';
            pad[1..1 + b.len()].copy_from_slice(b);
            pad[1 + b.len()] = b'$';
            for tri in pad[..b.len() + 2].windows(3) {
               self.add(v, tri, 3, TRIGRAM_WEIGHT);
            }
            return;
         }
      }
      char_buf.clear();
      char_buf.push('^');
      char_buf.extend(word.chars());
      if char_buf.len() >= 4 {
         char_buf.push('$');
         let mut buf = [0u8; 16];
         for tri in char_buf.windows(3) {
            let mut len = 0;
            for c in tri {
               len += c.encode_utf8(&mut buf[len..]).len();
            }
            self.add(v, &buf[..len], 3, TRIGRAM_WEIGHT);
         }
      }
   }

   fn flush_word(&self, v: &mut [f32], st: &mut EmbedScratch) {
      let w: &str = if !st.word_ext.is_empty() {
         st.word_ext.as_str()
      } else if st.word_len > 0 {
         unsafe { std::str::from_utf8_unchecked(&st.word_buf[..st.word_len]) }
      } else {
         return;
      };
      let stop = w.len() <= 6 && STOPWORDS.binary_search(&w).is_ok();
      self.add(
         v,
         w.as_bytes(),
         1,
         if stop { STOPWORD_WEIGHT } else { WORD_WEIGHT },
      );
      if !stop {
         self.emit_trigrams(v, w, &mut st.tri_chars);
         if st.has_prev {
            let p: &str = if !st.prev_ext.is_empty() {
               st.prev_ext.as_str()
            } else {
               unsafe { std::str::from_utf8_unchecked(&st.prev_buf[..st.prev_len]) }
            };
            if p.len() + 1 + w.len() <= st.bi_buf.len() {
               let plen = p.len();
               st.bi_buf[..plen].copy_from_slice(p.as_bytes());
               st.bi_buf[plen] = b' ';
               st.bi_buf[plen + 1..plen + 1 + w.len()].copy_from_slice(w.as_bytes());
               self.add(v, &st.bi_buf[..plen + 1 + w.len()], 2, BIGRAM_WEIGHT);
            } else {
               st.bi_ext.clear();
               st.bi_ext.push_str(p);
               st.bi_ext.push(' ');
               st.bi_ext.push_str(w);
               self.add(v, st.bi_ext.as_bytes(), 2, BIGRAM_WEIGHT);
            }
         }
         if w.len() <= st.prev_buf.len() {
            st.prev_ext.clear();
            st.prev_buf[..w.len()].copy_from_slice(w.as_bytes());
            st.prev_len = w.len();
         } else {
            st.prev_ext.clear();
            st.prev_ext.push_str(w);
            st.prev_len = 0;
         }
         st.has_prev = true;
      }
      st.word_len = 0;
      st.word_ext.clear();
   }

   pub fn embed_text(&self, text: &str) -> Vec<f32> {
      let mut v = vec![0f32; self.dims];
      let mut st = EmbedScratch::new();
      if text.is_ascii() {
         for &b in text.as_bytes() {
            if b.is_ascii_alphanumeric() {
               st.push_word_bytes(&[b.to_ascii_lowercase()]);
            } else if st.has_word() {
               self.flush_word(&mut v, &mut st);
            }
         }
      } else {
         let mut tmp = [0u8; 4];
         for ch in text.chars() {
            if ch.is_alphanumeric() {
               if ch.is_ascii() {
                  st.push_word_bytes(&[ch.to_ascii_lowercase() as u8]);
               } else {
                  for lc in ch.to_lowercase() {
                     st.push_word_bytes(lc.encode_utf8(&mut tmp).as_bytes());
                  }
               }
            } else if st.has_word() {
               self.flush_word(&mut v, &mut st);
            }
         }
      }
      if st.has_word() {
         self.flush_word(&mut v, &mut st);
      }

      let mut sq = 0.0f32;
      for x in v.iter_mut() {
         if *x != 0.0 {
            let d = x.signum() * x.abs().ln_1p();
            *x = d;
            sq += d * d;
         }
      }
      let norm = sq.sqrt();
      if norm > 1e-12 {
         let inv = 1.0 / norm;
         for x in v.iter_mut() {
            *x *= inv;
         }
      }
      v
   }
}

impl Embedder for HashEmbedder {
   fn name(&self) -> &str {
      "local-hash"
   }

   fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
      Ok(self.embed_text(text))
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use fyro_vector::kernels::dot_f32 as cosine;

   #[test]
   fn similar_prompts_score_higher_than_unrelated() {
      let e = HashEmbedder::new(384);
      let a = e.embed_text("How do I reset my password?");
      let b = e.embed_text("how to reset password");
      let c = e.embed_text("What is the capital of France?");
      assert!(cosine(&a, &b) > 0.7, "{}", cosine(&a, &b));
      assert!(cosine(&a, &c) < 0.3, "{}", cosine(&a, &c));
      assert!((cosine(&a, &a) - 1.0).abs() < 1e-5);
      assert_eq!(e.embed_text("").len(), 384);
   }
}
