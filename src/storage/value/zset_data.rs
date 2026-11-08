use super::small_str::SmallStr;
use super::table::Table;
use std::ops::{Deref, DerefMut};

const CHUNK_MAX: usize = 64;
const INDEX_ON: usize = 128;
const INDEX_OFF: usize = 64;

/// Chunks per entry of `Index::sums`.
const BLOCK: usize = 64;

type Scores = Table<f64>;

/// Lookup data of a large set: member scores, and the element count of each
/// block of chunks (empty while one block would hold them all).
#[derive(Clone, Default)]
struct Index {
   scores: Scores,
   sums: Vec<u32>,
}

impl Index {
   fn with_capacity(capacity: usize) -> Self {
      Self {
         scores: Scores::with_capacity(capacity),
         sums: Vec::new(),
      }
   }
}

impl Deref for Index {
   type Target = Scores;

   fn deref(&self) -> &Scores {
      &self.scores
   }
}

impl DerefMut for Index {
   fn deref_mut(&mut self) -> &mut Scores {
      &mut self.scores
   }
}

fn count(chunks: &[Vec<ZEntry>]) -> u32 {
   chunks.iter().map(|c| c.len() as u32).sum()
}

fn block(chunks: &[Vec<ZEntry>], b: usize) -> &[Vec<ZEntry>] {
   let start = (b * BLOCK).min(chunks.len());
   &chunks[start..(start + BLOCK).min(chunks.len())]
}

#[derive(Clone)]
pub struct ZSetData {
   chunks: Vec<Vec<ZEntry>>,
   index: Option<Box<Index>>,
   len: usize,
   fingerprint: u64,
}

#[inline(always)]
fn member_bloom_bit(m: &[u8]) -> u64 {
   let mut h = 0xcbf29ce484222325u64;
   for &b in m {
      h ^= b as u64;
      h = h.wrapping_mul(0x100000001b3);
   }
   1u64 << (h & 63)
}

#[inline(always)]
fn above(member: &[u8], min: &str, exclusive: bool) -> bool {
   member > min.as_bytes() || (!exclusive && member == min.as_bytes())
}

#[inline(always)]
fn below(member: &[u8], max: &str, exclusive: bool) -> bool {
   max == "+" || member < max.as_bytes() || (!exclusive && member == max.as_bytes())
}

#[derive(Clone)]
pub struct ZEntry {
   pub score: f64,
   pub member: SmallStr,
}

#[inline(always)]
fn before(e: &ZEntry, score: f64, member: &[u8]) -> bool {
   e.score < score || (e.score == score && e.member.as_bytes() < member)
}

#[derive(Clone)]
pub struct ZRange<'a> {
   chunks: &'a [Vec<ZEntry>],
   ci: usize,
   ei: usize,
   cj: usize,
   ej: usize,
   left: usize,
}

impl<'a> Iterator for ZRange<'a> {
   type Item = &'a ZEntry;

   #[inline]
   fn next(&mut self) -> Option<&'a ZEntry> {
      if self.left == 0 {
         return None;
      }
      while self.ei >= self.chunks[self.ci].len() {
         self.ci += 1;
         self.ei = 0;
      }
      let e = &self.chunks[self.ci][self.ei];
      self.ei += 1;
      self.left -= 1;
      Some(e)
   }

   #[inline]
   fn size_hint(&self) -> (usize, Option<usize>) {
      (self.left, Some(self.left))
   }
}

impl DoubleEndedIterator for ZRange<'_> {
   #[inline]
   fn next_back(&mut self) -> Option<Self::Item> {
      if self.left == 0 {
         return None;
      }
      while self.ej == 0 {
         self.cj -= 1;
         self.ej = self.chunks[self.cj].len();
      }
      self.ej -= 1;
      self.left -= 1;
      Some(&self.chunks[self.cj][self.ej])
   }
}

impl ExactSizeIterator for ZRange<'_> {}

impl ZSetData {
   pub fn new() -> Self {
      Self {
         chunks: Vec::new(),
         index: None,
         len: 0,
         fingerprint: 0,
      }
   }

   pub fn with_capacity(cap: usize) -> Self {
      let mut chunks = Vec::with_capacity(cap / CHUNK_MAX + 1);
      if cap > 0 {
         chunks.push(Vec::with_capacity(cap.clamp(4, CHUNK_MAX)));
      }
      let index = if cap > INDEX_ON {
         Some(Box::new(Index::with_capacity(cap)))
      } else {
         None
      };
      Self {
         chunks,
         index,
         len: 0,
         fingerprint: 0,
      }
   }

   pub fn reserve(&mut self, additional: usize) {
      if self.len + additional > INDEX_ON && self.index.is_none() {
         self.sync_index();
      }
      if let Some(ix) = &mut self.index {
         ix.reserve(additional);
      }
   }

   #[inline]
   pub fn len(&self) -> usize {
      self.len
   }

   #[inline]
   pub fn is_empty(&self) -> bool {
      self.len == 0
   }

   #[inline]
   fn bound(&self, pred: impl Fn(&ZEntry) -> bool) -> (usize, usize) {
      let ci = self.chunks.partition_point(|c| c.last().is_some_and(&pred));
      if ci == self.chunks.len() {
         return (ci, 0);
      }
      (ci, self.chunks[ci].partition_point(&pred))
   }

   fn sums(&self) -> &[u32] {
      self.index.as_ref().map_or(&[], |ix| &ix.sums)
   }

   fn rebuild_sums(&mut self) {
      if let Some(ix) = &mut self.index {
         ix.sums.clear();
         if self.chunks.len() > BLOCK {
            ix.sums.extend(self.chunks.chunks(BLOCK).map(count));
         }
      }
   }

   /// One element was added to (`true`) or taken from chunk `ci`.
   #[inline]
   fn resized(&mut self, ci: usize, grew: bool) {
      if let Some(ix) = &mut self.index
         && let Some(sum) = ix.sums.get_mut(ci / BLOCK)
      {
         *sum = if grew { *sum + 1 } else { *sum - 1 };
      }
   }

   /// A chunk was inserted at `at` (`true`) or removed from it: every later
   /// block passes one chunk on to its neighbour.
   fn rechunked(&mut self, at: usize, inserted: bool) {
      let blocks = self.chunks.len().div_ceil(BLOCK);
      let Some(ix) = &mut self.index else {
         return;
      };
      if blocks <= 1 || ix.sums.is_empty() {
         return self.rebuild_sums();
      }
      ix.sums.resize(blocks, 0);
      let len = |i: usize| self.chunks.get(i).map_or(0, |c| c.len() as u32);
      for (b, sum) in ix.sums.iter_mut().enumerate().skip(at / BLOCK + 1) {
         let (start, end) = (b * BLOCK, (b + 1) * BLOCK);
         let (gained, lost) = match inserted {
            true => (len(start), len(end)),
            false => (len(end - 1), len(start - 1)),
         };
         *sum = *sum + gained - lost;
      }
      let first_dirty = at.saturating_sub(1) / BLOCK;
      let last_dirty = (at / BLOCK).min(blocks - 1);
      for (b, sum) in ix
         .sums
         .iter_mut()
         .enumerate()
         .take(last_dirty + 1)
         .skip(first_dirty)
      {
         *sum = count(block(&self.chunks, b));
      }
   }

   #[inline]
   fn rank_of(&self, ci: usize, ei: usize) -> usize {
      if ci >= self.chunks.len() {
         return self.len;
      }
      if !self.sums().is_empty() {
         let b = ci / BLOCK;
         let blocks: u32 = self.sums()[..b].iter().sum();
         return (blocks + count(&self.chunks[b * BLOCK..ci])) as usize + ei;
      }
      if ci > self.chunks.len() / 2 {
         let tail_len: usize = self.chunks[ci + 1..].iter().map(Vec::len).sum();
         self
            .len
            .saturating_sub(tail_len + (self.chunks[ci].len().saturating_sub(ei)))
      } else {
         self.chunks[..ci].iter().map(Vec::len).sum::<usize>() + ei
      }
   }

   fn locate_rank(&self, mut r: usize) -> (usize, usize) {
      if r >= self.len {
         return (self.chunks.len(), 0);
      }
      if !self.sums().is_empty() {
         let mut b = 0;
         for &sum in self.sums() {
            if r < sum as usize {
               break;
            }
            r -= sum as usize;
            b += 1;
         }
         for (i, c) in block(&self.chunks, b).iter().enumerate() {
            if r < c.len() {
               return (b * BLOCK + i, r);
            }
            r -= c.len();
         }
      }
      if r > self.len / 2 {
         let mut remaining = self.len - r;
         for (ci, c) in self.chunks.iter().enumerate().rev() {
            if remaining <= c.len() {
               return (ci, c.len() - remaining);
            }
            remaining -= c.len();
         }
         return (0, 0);
      }
      for (ci, c) in self.chunks.iter().enumerate() {
         if r < c.len() {
            return (ci, r);
         }
         r -= c.len();
      }
      (self.chunks.len(), 0)
   }

   fn span(&self, start: usize, end: usize) -> ZRange<'_> {
      let end = end.min(self.len);
      let start = start.min(end);
      let (ci, ei) = self.locate_rank(start);
      let (cj, ej) = self.locate_rank(end);
      ZRange {
         chunks: &self.chunks,
         ci,
         ei,
         cj,
         ej,
         left: end - start,
      }
   }

   fn span_pos(&self, a: (usize, usize), b: (usize, usize)) -> ZRange<'_> {
      let ra = self.rank_of(a.0, a.1);
      let rb = self.rank_of(b.0, b.1);
      ZRange {
         chunks: &self.chunks,
         ci: a.0,
         ei: a.1,
         cj: b.0,
         ej: b.1,
         left: rb.saturating_sub(ra),
      }
   }

   #[inline]
   fn score_of(&self, member: &str) -> Option<f64> {
      match &self.index {
         Some(ix) => ix.get(member).copied(),
         None => {
            let m_bytes = member.as_bytes();
            if (self.fingerprint & member_bloom_bit(m_bytes)) == 0 {
               return None;
            }
            if self.chunks.len() == 1 {
               self.chunks[0]
                  .iter()
                  .find(|e| e.member.as_bytes() == m_bytes)
                  .map(|e| e.score)
            } else {
               self
                  .chunks
                  .iter()
                  .flatten()
                  .find(|e| e.member.as_bytes() == m_bytes)
                  .map(|e| e.score)
            }
         }
      }
   }

   fn locate_member(&self, member: &str) -> Option<(usize, usize)> {
      if self.index.is_none() {
         let m_bytes = member.as_bytes();
         if (self.fingerprint & member_bloom_bit(m_bytes)) == 0 {
            return None;
         }
         if self.chunks.len() == 1 {
            return self.chunks[0]
               .iter()
               .position(|e| e.member.as_bytes() == m_bytes)
               .map(|ei| (0, ei));
         }
         for (ci, c) in self.chunks.iter().enumerate() {
            if let Some(ei) = c.iter().position(|e| e.member.as_bytes() == m_bytes) {
               return Some((ci, ei));
            }
         }
         return None;
      }
      let score = self.score_of(member)?;
      let (ci, ei) = self.bound(|e| before(e, score, member.as_bytes()));
      let e = self.chunks.get(ci)?.get(ei)?;
      (e.member.as_bytes() == member.as_bytes()).then_some((ci, ei))
   }

   fn sync_index(&mut self) {
      if self.index.is_none() && self.len > INDEX_ON {
         let mut ix = Index::with_capacity(self.len);
         for e in self.chunks.iter().flatten() {
            ix.insert(e.member.clone(), e.score);
         }
         self.index = Some(Box::new(ix));
      } else if self.index.is_some() && self.len < INDEX_OFF {
         self.index = None;
      }
   }

   fn insert_new(&mut self, score: f64, member: &str) {
      self.fingerprint |= member_bloom_bit(member.as_bytes());
      let entry = ZEntry {
         score,
         member: SmallStr::new(member),
      };
      if let Some(ix) = &mut self.index {
         ix.insert(entry.member.clone(), score);
      }
      self.len += 1;
      self.place(entry);
      if self.index.is_none() && self.len > INDEX_ON {
         self.sync_index();
      }
   }

   fn place(&mut self, entry: ZEntry) {
      let (score, member) = (entry.score, entry.member.as_bytes());
      let Some(last) = self.chunks.last_mut() else {
         let mut c = Vec::with_capacity(4);
         c.push(entry);
         self.chunks.push(c);
         return;
      };
      if last.is_empty() || last.last().is_some_and(|e| before(e, score, member)) {
         let full = last.len() == CHUNK_MAX;
         if full {
            let mut next = Vec::with_capacity(CHUNK_MAX);
            next.push(entry);
            self.chunks.push(next);
         } else {
            last.push(entry);
         }
         let ci = self.chunks.len() - 1;
         return match full {
            true => self.rechunked(ci, true),
            false => self.resized(ci, true),
         };
      }

      let (ci, ei) = self.bound(|e| before(e, score, member));
      let chunk = &mut self.chunks[ci];
      if chunk.len() < CHUNK_MAX {
         chunk.insert(ei, entry);
         return self.resized(ci, true);
      }
      let mid = CHUNK_MAX / 2;
      let mut tail = chunk.split_off(mid);
      if ei < mid {
         chunk.insert(ei, entry);
      } else {
         tail.insert(ei - mid, entry);
      }
      self.chunks.insert(ci + 1, tail);
      self.rechunked(ci + 1, true);
   }

   fn remove_at(&mut self, ci: usize, ei: usize) -> ZEntry {
      let e = self.chunks[ci].remove(ei);
      self.len -= 1;
      if let Some(ix) = &mut self.index {
         ix.remove(e.member.as_str());
      }
      self.resized(ci, false);
      if self.chunks[ci].is_empty() {
         self.chunks.remove(ci);
         self.rechunked(ci, false);
      } else if ci + 1 < self.chunks.len()
         && self.chunks[ci].len() + self.chunks[ci + 1].len() <= CHUNK_MAX / 2
      {
         let next = self.chunks.remove(ci + 1);
         self.chunks[ci].extend(next);
         self.rechunked(ci + 1, false);
      }
      self.sync_index();
      e
   }

   pub fn insert(&mut self, score: f64, member: &str) -> bool {
      if let Some(ix) = self.index.as_deref_mut() {
         let (old, fresh) = ix.get_or_insert_with(member, || score);
         if !fresh {
            if *old != score {
               self.relocate(member, score);
            }
            return false;
         }
         self.fingerprint |= member_bloom_bit(member.as_bytes());
         self.len += 1;
         self.place(ZEntry {
            score,
            member: SmallStr::new(member),
         });
         return true;
      }
      match self.score_of(member) {
         Some(old) => {
            if old != score {
               self.relocate(member, score);
            }
            false
         }
         None => {
            self.insert_new(score, member);
            true
         }
      }
   }

   fn relocate(&mut self, member: &str, score: f64) {
      let Some((ci, ei)) = self.locate_member(member) else {
         return;
      };
      let bytes = member.as_bytes();
      let c = &self.chunks[ci];
      let prev_ok = if ei > 0 {
         before(&c[ei - 1], score, bytes)
      } else {
         ci == 0
            || self.chunks[ci - 1]
               .last()
               .is_some_and(|p| before(p, score, bytes))
      };
      let next_ok = if ei + 1 < c.len() {
         !before(&c[ei + 1], score, bytes)
      } else {
         ci + 1 >= self.chunks.len()
            || self.chunks[ci + 1]
               .first()
               .is_some_and(|n| !before(n, score, bytes))
      };
      if prev_ok && next_ok {
         self.chunks[ci][ei].score = score;
         if let Some(ix) = &mut self.index
            && let Some(s) = ix.get_mut(member)
         {
            *s = score;
         }
         return;
      }
      self.remove_at(ci, ei);
      self.insert_new(score, member);
   }

   pub fn remove(&mut self, member: &str) -> Option<f64> {
      let (ci, ei) = self.locate_member(member)?;
      Some(self.remove_at(ci, ei).score)
   }

   #[inline]
   pub fn get_score(&self, member: &str) -> Option<f64> {
      self.score_of(member)
   }

   pub fn rank(&self, member: &str) -> Option<usize> {
      let (ci, ei) = self.locate_member(member)?;
      Some(self.rank_of(ci, ei))
   }

   pub fn rev_rank(&self, member: &str) -> Option<usize> {
      self.rank(member).map(|r| self.len - 1 - r)
   }

   pub fn get(&self, rank: usize) -> Option<&ZEntry> {
      let (ci, ei) = self.locate_rank(rank);
      self.chunks.get(ci)?.get(ei)
   }

   pub fn range_by_rank(&self, start: usize, end: usize) -> ZRange<'_> {
      self.span(start, end)
   }

   pub fn range_by_score(&self, min: f64, max: f64) -> ZRange<'_> {
      let a = self.bound(|e| e.score < min);
      let b = self.bound(|e| e.score <= max);
      self.span_pos(a, b)
   }

   pub fn rev_range_by_score(&self, min: f64, max: f64) -> Vec<&ZEntry> {
      self.range_by_score(min, max).rev().collect()
   }

   pub fn count_in_score_range(&self, min: f64, max: f64) -> usize {
      let (start, end) = self.score_ranks(min, max);
      end - start
   }

   pub fn pop_min(&mut self) -> Option<ZEntry> {
      if self.len == 0 {
         return None;
      }
      Some(self.remove_at(0, 0))
   }

   pub fn pop_max(&mut self) -> Option<ZEntry> {
      let ci = self.chunks.len().checked_sub(1)?;
      let ei = self.chunks[ci].len() - 1;
      Some(self.remove_at(ci, ei))
   }

   pub fn from_sorted_entries(mut entries: Vec<(f64, SmallStr)>) -> Self {
      entries.sort_unstable_by(|a, b| {
         a.0.partial_cmp(&b.0)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| a.1.as_bytes().cmp(b.1.as_bytes()))
      });
      let len = entries.len();
      if len == 0 {
         return Self::new();
      }
      let mut chunks = Vec::with_capacity(len.div_ceil(CHUNK_MAX));
      let mut fingerprint = 0u64;
      let mut index = (len > INDEX_ON).then(|| Box::new(Index::with_capacity(len)));
      let mut cur = Vec::with_capacity(len.min(CHUNK_MAX));
      for (score, member) in entries {
         fingerprint |= member_bloom_bit(member.as_bytes());
         if let Some(ix) = &mut index {
            ix.insert(member.clone(), score);
         }
         cur.push(ZEntry { score, member });
         if cur.len() == CHUNK_MAX {
            chunks.push(cur);
            cur = Vec::with_capacity(CHUNK_MAX);
         }
      }
      if !cur.is_empty() {
         chunks.push(cur);
      }
      let mut set = Self {
         chunks,
         index,
         len,
         fingerprint,
      };
      set.rebuild_sums();
      set
   }

   pub fn iter(&self) -> ZRange<'_> {
      self.span(0, self.len)
   }

   pub fn iter_rev(&self) -> std::iter::Rev<ZRange<'_>> {
      self.iter().rev()
   }

   pub fn contains(&self, member: &str) -> bool {
      self.score_of(member).is_some()
   }

   pub fn members(&self) -> impl Iterator<Item = &SmallStr> {
      self.iter().map(|e| &e.member)
   }

   /// Emits about `count` members from `cursor` on, returning the next cursor
   /// (0 when done). Small sets come back whole.
   pub fn scan(&self, cursor: u64, count: usize, mut emit: impl FnMut(&SmallStr, f64)) -> u64 {
      match &self.index {
         Some(ix) => ix.scan(cursor, count, |m, &score| emit(m, score)),
         None => {
            self.iter().for_each(|e| emit(&e.member, e.score));
            0
         }
      }
   }

   pub fn random_members(&self, count: usize, allow_dup: bool) -> Vec<&ZEntry> {
      use std::collections::HashSet as StdSet;
      if self.len == 0 {
         return vec![];
      }
      let n = self.len;
      let mut rng = n.wrapping_mul(6364136223846793005).wrapping_add(1);
      let mut next = || -> usize {
         rng ^= rng << 13;
         rng ^= rng >> 7;
         rng ^= rng << 17;
         rng % n
      };
      if allow_dup {
         (0..count).filter_map(|_| self.get(next())).collect()
      } else if count >= n {
         self.iter().collect()
      } else {
         let mut seen = StdSet::with_capacity(count);
         let mut result = Vec::with_capacity(count);
         while result.len() < count {
            let idx = next();
            if seen.insert(idx)
               && let Some(e) = self.get(idx)
            {
               result.push(e);
            }
         }
         result
      }
   }

   #[inline]
   fn in_lex(e: &ZEntry, min: &str, max: &str, min_exclusive: bool, max_exclusive: bool) -> bool {
      let m = e.member.as_bytes();
      above(m, min, min_exclusive) && below(m, max, max_exclusive)
   }

   /// Rank range of a lex range; members are in order only if scores are equal.
   fn lex_ranks(
      &self,
      min: &str,
      max: &str,
      min_exclusive: bool,
      max_exclusive: bool,
   ) -> Option<(usize, usize)> {
      let first = self.chunks.first()?.first()?;
      let last = self.chunks.last()?.last()?;
      if first.score != last.score {
         return None;
      }
      let a = self.bound(|e| !above(e.member.as_bytes(), min, min_exclusive));
      let b = self.bound(|e| below(e.member.as_bytes(), max, max_exclusive));
      let start = self.rank_of(a.0, a.1);
      Some((start, self.rank_of(b.0, b.1).max(start)))
   }

   /// Members of a lex range, after `offset` and at most `count` of them.
   pub fn lex_range(
      &self,
      min: &str,
      max: &str,
      min_exclusive: bool,
      max_exclusive: bool,
      offset: usize,
      count: usize,
   ) -> Vec<&ZEntry> {
      if let Some((start, end)) = self.lex_ranks(min, max, min_exclusive, max_exclusive) {
         let start = start.saturating_add(offset).min(end);
         return self
            .span(start, start.saturating_add(count).min(end))
            .collect();
      }
      self
         .iter()
         .filter(|e| Self::in_lex(e, min, max, min_exclusive, max_exclusive))
         .skip(offset)
         .take(count)
         .collect()
   }

   pub fn count_lex_range(
      &self,
      min: &str,
      max: &str,
      min_exclusive: bool,
      max_exclusive: bool,
   ) -> usize {
      if let Some((start, end)) = self.lex_ranks(min, max, min_exclusive, max_exclusive) {
         return end - start;
      }
      self
         .iter()
         .filter(|e| Self::in_lex(e, min, max, min_exclusive, max_exclusive))
         .count()
   }

   /// Ranks `start..end` of the members scored within `min..=max`.
   pub fn score_ranks(&self, min: f64, max: f64) -> (usize, usize) {
      let a = self.bound(|e| e.score < min);
      let b = self.bound(|e| e.score <= max);
      let start = self.rank_of(a.0, a.1);
      (start, self.rank_of(b.0, b.1).max(start))
   }

   pub fn remove_range_by_rank(&mut self, start: usize, end: usize) -> usize {
      let end = end.min(self.len);
      if start >= end {
         return 0;
      }
      let mut r = 0;
      let mut removed = 0;
      for c in self.chunks.iter_mut() {
         if r >= end {
            break;
         }
         let clen = c.len();
         let lo = start.saturating_sub(r).min(clen);
         let hi = (end - r).min(clen);
         if lo < hi {
            if let Some(ix) = &mut self.index {
               for e in c.drain(lo..hi) {
                  ix.remove(e.member.as_str());
               }
            } else {
               c.drain(lo..hi).for_each(drop);
            }
            removed += hi - lo;
         }
         r += clen;
      }
      self.finish_bulk_remove(removed);
      removed
   }

   pub fn remove_range_by_score(&mut self, min: f64, max: f64) -> usize {
      let (start, end) = self.score_ranks(min, max);
      self.remove_range_by_rank(start, end)
   }

   pub fn remove_lex_range(
      &mut self,
      min: &str,
      max: &str,
      min_exclusive: bool,
      max_exclusive: bool,
   ) -> usize {
      if let Some((start, end)) = self.lex_ranks(min, max, min_exclusive, max_exclusive) {
         return self.remove_range_by_rank(start, end);
      }
      let mut removed = 0;
      let index = &mut self.index;
      for c in self.chunks.iter_mut() {
         c.retain(|e| {
            let hit = Self::in_lex(e, min, max, min_exclusive, max_exclusive);
            if hit {
               removed += 1;
               if let Some(ix) = index {
                  ix.remove(e.member.as_str());
               }
            }
            !hit
         });
      }
      self.finish_bulk_remove(removed);
      removed
   }

   fn finish_bulk_remove(&mut self, removed: usize) {
      if removed == 0 {
         return;
      }
      self.len -= removed;
      self.chunks.retain(|c| !c.is_empty());
      let mut i = 0;
      while i + 1 < self.chunks.len() {
         if self.chunks[i].len() + self.chunks[i + 1].len() <= CHUNK_MAX / 2 {
            let next = self.chunks.remove(i + 1);
            self.chunks[i].extend(next);
         } else {
            i += 1;
         }
      }
      for c in self.chunks.iter_mut() {
         if c.capacity() > c.len().saturating_mul(2).max(16) {
            c.shrink_to_fit();
         }
      }
      self.sync_index();
      self.rebuild_sums();
   }

   pub fn incr(&mut self, member: &str, increment: f64) -> f64 {
      match self.score_of(member) {
         Some(old) => {
            let new_score = old + increment;
            self.relocate(member, new_score);
            new_score
         }
         None => {
            self.insert_new(increment, member);
            increment
         }
      }
   }

   pub fn shrink_to_fit(&mut self) {
      for c in self.chunks.iter_mut() {
         c.shrink_to_fit();
      }
      self.chunks.shrink_to_fit();
      if let Some(ix) = &mut self.index {
         ix.shrink_to_fit();
      }
   }

   pub fn retain(&mut self, f: impl Fn(&str) -> bool) {
      let mut removed = 0;
      for c in self.chunks.iter_mut() {
         c.retain(|m| {
            let retain = f(m.member.as_str());
            if !retain {
               removed += 1;
               if let Some(ix) = &mut self.index {
                  ix.remove(m.member.as_str());
               }
            }
            retain
         });
      }
      self.finish_bulk_remove(removed);
   }
}

impl Default for ZSetData {
   fn default() -> Self {
      Self::new()
   }
}

#[cfg(test)]
mod tests {
   use super::*;
   use std::collections::BTreeMap;

   fn ordered(z: &ZSetData) -> Vec<(f64, String)> {
      z.iter().map(|e| (e.score, e.member.to_string())).collect()
   }

   fn check(z: &ZSetData, model: &BTreeMap<String, f64>) {
      let mut want: Vec<(f64, String)> = model.iter().map(|(m, s)| (*s, m.clone())).collect();
      want.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
      assert_eq!(z.len(), want.len());
      assert_eq!(ordered(z), want);
      if z.chunks.len() > BLOCK {
         let sums: Vec<u32> = z.chunks.chunks(BLOCK).map(count).collect();
         assert_eq!(z.sums(), sums);
      } else {
         assert!(z.sums().is_empty());
      }
      let rev: Vec<_> = z.iter_rev().map(|e| e.member.to_string()).collect();
      let mut fwd: Vec<_> = want.iter().map(|w| w.1.clone()).collect();
      fwd.reverse();
      assert_eq!(rev, fwd);
      for (r, (s, m)) in want.iter().enumerate().step_by(7) {
         assert_eq!(z.get_score(m), Some(*s));
         assert_eq!(z.rank(m), Some(r));
         assert_eq!(z.get(r).map(|e| e.member.as_str()), Some(m.as_str()));
      }
   }

   #[test]
   fn matches_a_reference_model_under_random_ops() {
      let mut z = ZSetData::new();
      let mut model = BTreeMap::new();
      let mut rng = 0x9e37_79b9_7f4a_7c15u64;
      let mut next = |n: u64| {
         rng ^= rng << 13;
         rng ^= rng >> 7;
         rng ^= rng << 17;
         rng % n
      };
      for step in 0..60_000 {
         let m = format!("m{}", next(3000));
         match next(10) {
            0..=4 => {
               let s = next(500) as f64;
               let fresh = z.insert(s, &m);
               assert_eq!(fresh, !model.contains_key(&m));
               model.insert(m, s);
            }
            5 | 6 => assert_eq!(z.remove(&m), model.remove(&m)),
            7 => {
               let inc = next(20) as f64 - 10.0;
               let got = z.incr(&m, inc);
               let e = model.entry(m).or_insert(0.0);
               *e += inc;
               assert_eq!(got, *e);
            }
            8 => {
               let lo = next(500) as f64;
               let hi = lo + next(20) as f64;
               let want = model.values().filter(|s| **s >= lo && **s <= hi).count();
               assert_eq!(z.count_in_score_range(lo, hi), want);
               if step % 5 == 0 {
                  assert_eq!(z.remove_range_by_score(lo, hi), want);
                  model.retain(|_, s| *s < lo || *s > hi);
               }
            }
            _ => {
               if step % 3 == 0 && !model.is_empty() {
                  let a = next(model.len() as u64) as usize;
                  let b = (a + next(10) as usize).min(model.len());
                  let mut want: Vec<(f64, String)> =
                     model.iter().map(|(m, s)| (*s, m.clone())).collect();
                  want.sort_by(|x, y| x.0.total_cmp(&y.0).then_with(|| x.1.cmp(&y.1)));
                  let got: Vec<_> = z
                     .range_by_rank(a, b)
                     .map(|e| e.member.to_string())
                     .collect();
                  let exp: Vec<_> = want[a..b].iter().map(|w| w.1.clone()).collect();
                  assert_eq!(got, exp);
                  assert_eq!(z.remove_range_by_rank(a, b), b - a);
                  for w in &want[a..b] {
                     model.remove(&w.1);
                  }
               }
            }
         }
         if step % 997 == 0 {
            check(&z, &model);
         }
      }
      check(&z, &model);
      while let Some(e) = z.pop_min() {
         assert!(model.remove(e.member.as_str()).is_some());
      }
      assert!(model.is_empty());
   }

   #[test]
   fn block_counts_stay_exact_through_splits_merges_and_pops() {
      let mut rng = 0x1234_5678_9abc_def1u64;
      let mut next = |n: u64| {
         rng ^= rng << 13;
         rng ^= rng >> 7;
         rng ^= rng << 17;
         rng % n
      };
      let mut z = ZSetData::new();
      let mut model = BTreeMap::new();
      for step in 0..60_000u64 {
         let (score, m) = match step % 3 {
            0 => (next(1000) as f64, format!("r{step}")),
            1 => (2000.0 + step as f64, format!("a{step}")),
            _ => (-(step as f64), format!("d{step}")),
         };
         z.insert(score, &m);
         model.insert(m, score);
         if step % 9973 == 0 {
            check(&z, &model);
         }
      }
      let bulk =
         ZSetData::from_sorted_entries(model.iter().map(|(m, s)| (*s, SmallStr::new(m))).collect());
      check(&bulk, &model);
      check(&z, &model);
      for step in 0..58_000u64 {
         match next(4) {
            0 => drop(model.remove(z.pop_min().unwrap().member.as_str())),
            1 => drop(model.remove(z.pop_max().unwrap().member.as_str())),
            2 => {
               let m = z
                  .get(next(z.len() as u64) as usize)
                  .unwrap()
                  .member
                  .to_string();
               assert!(z.remove(&m).is_some());
               model.remove(&m);
            }
            _ => {
               let m = z
                  .get(next(z.len() as u64) as usize)
                  .unwrap()
                  .member
                  .to_string();
               let score = next(4000) as f64 - 1000.0;
               z.insert(score, &m);
               model.insert(m, score);
            }
         }
         if step % 9973 == 0 || z.len() < 2 {
            check(&z, &model);
         }
      }
      check(&z, &model);
   }

   #[test]
   fn sorted_inserts_keep_finished_chunks_at_their_original_capacity() {
      let mut z = ZSetData::new();
      for i in 0..4 * CHUNK_MAX {
         assert!(z.insert(i as f64, &i.to_string()));
      }
      for chunk in &z.chunks {
         assert_eq!((chunk.len(), chunk.capacity()), (CHUNK_MAX, CHUNK_MAX));
      }
   }

   #[test]
   fn tiny_score_changes_survive_in_both_index_modes() {
      for count in [0, 150] {
         let mut z = ZSetData::new();
         for i in 0..count {
            z.insert(i as f64, &i.to_string());
         }
         assert!(z.insert(0.0, "member"));
         assert!(!z.insert(f64::EPSILON / 2.0, "member"));
         assert_eq!(z.get_score("member"), Some(f64::EPSILON / 2.0));
      }
   }

   #[test]
   fn re_adding_members_does_not_duplicate_them() {
      let mut zset = ZSetData::new();
      for i in 0..2000 {
         zset.insert(i as f64, &format!("m{i}"));
      }
      for i in 0..2000 {
         assert!(!zset.insert(i as f64, &format!("m{i}")), "m{i} counted new");
      }
      assert_eq!(zset.len(), 2000);
      for i in 0..2000 {
         assert_eq!(zset.get_score(&format!("m{i}")), Some(i as f64));
      }
   }

   #[test]
   fn changed_score_re_add_moves_the_member() {
      let mut zset = ZSetData::new();
      for i in 0..1000 {
         zset.insert(i as f64, &format!("m{i}"));
      }
      for i in 0..1000 {
         assert!(!zset.insert(i as f64 + 2000.0, &format!("m{i}")));
         assert_eq!(zset.get_score(&format!("m{i}")), Some(i as f64 + 2000.0));
      }
      assert_eq!(zset.len(), 1000);
      let scores: Vec<f64> = zset.iter().map(|e| e.score).collect();
      assert!(scores.windows(2).all(|w| w[0] <= w[1]));
   }

   #[test]
   fn retain_without_removals_preserves_members_and_index() {
      let mut zset = ZSetData::new();
      for i in 0..200 {
         zset.insert(i as f64, &format!("m{i}"));
      }
      assert!(zset.index.is_some());

      zset.retain(|_| true);

      assert_eq!(zset.len(), 200);
      assert_eq!(zset.iter().len(), 200);
      assert!(zset.index.is_some());
      assert_eq!(zset.get_score("m199"), Some(199.0));
   }

   #[test]
   fn retain_partial_removal_updates_count_index_and_mutations() {
      let mut zset = ZSetData::new();
      for i in 0..200 {
         zset.insert(i as f64, &format!("m{i}"));
      }

      zset.retain(|member| {
         member
            .strip_prefix('m')
            .and_then(|n| n.parse::<usize>().ok())
            .is_some_and(|i| i < 50)
      });

      assert_eq!(zset.len(), 50);
      assert_eq!(zset.iter().len(), 50);
      assert!(zset.index.is_none());
      for i in 0..50 {
         assert_eq!(zset.get_score(&format!("m{i}")), Some(i as f64));
      }
      assert_eq!(zset.get_score("m50"), None);

      assert!(zset.insert(201.0, "new"));
      assert_eq!(zset.remove("m0"), Some(0.0));
      assert_eq!(zset.len(), 50);
      assert_eq!(zset.iter().len(), 50);
      assert_eq!(zset.get_score("new"), Some(201.0));
   }

   #[test]
   fn retain_all_removes_members_and_allows_reuse() {
      let mut zset = ZSetData::new();
      for i in 0..200 {
         zset.insert(i as f64, &format!("m{i}"));
      }

      zset.retain(|_| false);

      assert_eq!(zset.len(), 0);
      assert!(zset.is_empty());
      assert_eq!(zset.iter().len(), 0);
      assert!(zset.index.is_none());
      assert!(zset.insert(1.0, "reused"));
      assert_eq!(zset.get_score("reused"), Some(1.0));
   }

   #[test]
   fn retain_rebuilds_large_rank_blocks_and_clones_own_their_keys() {
      let mut zset = ZSetData::new();
      let mut model = BTreeMap::new();
      for i in 0..12_000 {
         let member = format!("long-member-for-owned-index-{i:05}");
         zset.insert(i as f64, &member);
         if i % 3 != 0 {
            model.insert(member, i as f64);
         }
      }
      assert!(!zset.sums().is_empty());

      zset.retain(|member| {
         member.rsplit_once('-').unwrap().1.parse::<usize>().unwrap() % 3 != 0
      });
      assert!(!zset.sums().is_empty());
      check(&zset, &model);

      let mut cloned = zset.clone();
      drop(zset);
      check(&cloned, &model);
      let member = "long-member-for-owned-index-00001";
      assert_eq!(cloned.remove(member), Some(1.0));
      model.remove(member);
      assert!(cloned.insert(12_001.0, member));
      model.insert(member.to_owned(), 12_001.0);
      check(&cloned, &model);
   }

   #[test]
   fn retain_without_index_updates_members_and_allows_reuse() {
      let mut zset = ZSetData::new();
      for i in 0..20 {
         zset.insert(i as f64, &format!("m{i}"));
      }
      zset.retain(|member| member == "m10");
      assert!(zset.index.is_none());
      assert_eq!(zset.len(), 1);
      assert_eq!(zset.rank("m10"), Some(0));
      assert_eq!(zset.get_score("m0"), None);
      assert!(zset.insert(21.0, "new"));
      assert_eq!(zset.rank("new"), Some(1));
   }

   #[test]
   fn retain_repairs_metadata_when_predicate_panics() {
      let mut zset = ZSetData::new();
      let mut model = BTreeMap::new();
      for i in 0..500 {
         let member = format!("m{i}");
         zset.insert(i as f64, &member);
         if i >= 250 || i % 2 != 0 {
            model.insert(member, i as f64);
         }
      }
      let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
         zset.retain(|member| {
            let i = member[1..].parse::<usize>().unwrap();
            assert_ne!(i, 250);
            i % 2 != 0
         });
      }));
      assert!(result.is_err());
      check(&zset, &model);
      assert!(zset.insert(501.0, "new"));
      assert_eq!(zset.rank("new"), Some(model.len()));
   }

   #[test]
   fn member_ops_stay_sublinear_on_large_sets() {
      const N: usize = 200_000;
      let mut zset = ZSetData::new();
      for i in 0..N {
         zset.insert(((i * 7919) % N) as f64, &format!("m{i}"));
      }
      let start = std::time::Instant::now();
      for i in (0..N).step_by(3) {
         let m = format!("m{i}");
         assert!(zset.rank(&m).is_some());
         zset.incr(&m, 0.5);
         zset.remove(&m);
         zset.insert(1.0, &m);
      }
      let elapsed = start.elapsed();
      assert!(elapsed.as_millis() < 3000, "{elapsed:?}");
      assert_eq!(zset.len(), N);
   }
}
