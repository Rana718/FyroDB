use super::hash_volatile::{FieldTtl, VolatileHash};
use super::small_str::SmallStr;
use super::table::{Table, random_below, shuffle_front};
use foldhash::HashMap;

pub(crate) const COMPACT_THRESHOLD: usize = 128;
/// Past this an out-of-order sorted insert moves more memory than a hash insert costs.
const INTSET_MAX_ENTRIES: usize = 2048;
/// Ascending appends do not shift; keep the compact i64 array up to this limit.
const INTSET_APPEND_MAX_ENTRIES: usize = 65_536;

#[derive(Clone)]
pub enum HashInner {
   Compact(Vec<SmallStr>),
   Full(Box<Table<SmallStr>>),
   /// Some fields carry their own deadline (`HEXPIRE`).
   Volatile(Box<VolatileHash>),
}

#[derive(Clone)]
pub enum SetInner {
   Integers(Vec<i64>),
   Compact(Vec<SmallStr>),
   Full(Box<Table<()>>),
}

#[inline]
fn compact_find(v: &[SmallStr], field: &str) -> Result<usize, usize> {
   let target = field.as_bytes();
   let n = v.len() / 2;
   if n <= 4 {
      for i in (0..n * 2).step_by(2) {
         let f = unsafe { v.get_unchecked(i).as_bytes() };
         if f == target {
            return Ok(i / 2);
         }
         if f > target {
            return Err(i / 2);
         }
      }
      return Err(n);
   }
   compact_search::<2>(v, target)
}

/// Hashes interleave keys and values. Sets store only the keys.
#[inline]
fn compact_search<const STRIDE: usize>(v: &[SmallStr], target: &[u8]) -> Result<usize, usize> {
   let compare = SmallStr::compare_to(target);
   let mut lo = 0usize;
   let mut hi = v.len() / STRIDE;
   while lo < hi {
      let mid = lo + (hi - lo) / 2;
      match compare(&v[mid * STRIDE]) {
         std::cmp::Ordering::Less => lo = mid + 1,
         std::cmp::Ordering::Equal => return Ok(mid),
         std::cmp::Ordering::Greater => hi = mid,
      }
   }
   Err(lo)
}

#[inline]
fn compact_insert_pair(v: &mut Vec<SmallStr>, pair_idx: usize, key: SmallStr, val: SmallStr) {
   let idx = pair_idx * 2;
   let old_len = v.len();
   if old_len == v.capacity() {
      // Grow by a quarter: doubling left small hashes up to half empty.
      v.reserve_exact((old_len / 8 * 2).max(2));
   }
   if idx >= old_len {
      v.push(key);
      v.push(val);
      return;
   }
   v.reserve(2);
   unsafe {
      let p = v.as_mut_ptr();
      std::ptr::copy(p.add(idx), p.add(idx + 2), old_len - idx);
      std::ptr::write(p.add(idx), key);
      std::ptr::write(p.add(idx + 1), val);
      v.set_len(old_len + 2);
   }
}

#[inline]
fn compact_remove_pair(v: &mut Vec<SmallStr>, pair_idx: usize) -> SmallStr {
   let idx = pair_idx * 2;
   let old_len = v.len();
   debug_assert!(idx + 1 < old_len);
   unsafe {
      let p = v.as_mut_ptr();
      std::ptr::drop_in_place(p.add(idx));
      let val = std::ptr::read(p.add(idx + 1));
      let count = old_len - (idx + 2);
      if count > 0 {
         std::ptr::copy(p.add(idx + 2), p.add(idx), count);
      }
      v.set_len(old_len - 2);
      val
   }
}

impl Default for HashInner {
   fn default() -> Self {
      Self::new()
   }
}

impl HashInner {
   #[inline]
   pub fn new() -> Self {
      Self::Compact(Vec::with_capacity(16))
   }

   #[inline]
   pub fn with_capacity(field_count: usize) -> Self {
      if field_count <= COMPACT_THRESHOLD {
         Self::Compact(Vec::with_capacity(field_count * 2))
      } else {
         Self::Full(Box::new(Table::with_capacity(field_count)))
      }
   }

   #[inline]
   pub fn get(&self, field: &str) -> Option<&SmallStr> {
      match self {
         Self::Compact(v) => compact_find(v, field).ok().map(|i| &v[i * 2 + 1]),
         Self::Full(m) => m.get(field),
         Self::Volatile(v) => v.get(field),
      }
   }

   #[inline]
   pub fn get_mut(&mut self, field: &str) -> Option<&mut SmallStr> {
      match self {
         Self::Compact(v) => compact_find(v, field).ok().map(|i| &mut v[i * 2 + 1]),
         Self::Full(m) => m.get_mut(field),
         Self::Volatile(v) => v.get_mut(field),
      }
   }

   #[inline]
   pub fn insert(&mut self, field: String, value: String) -> bool {
      self.insert_small(SmallStr::from_string(field), SmallStr::from_string(value))
   }

   /// One scan finds-or-inserts; overwrites avoid two String temporaries.
   #[inline]
   pub fn insert_ref(&mut self, field: &str, value: &str) -> bool {
      self.insert_bytes(field, value.as_bytes())
   }

   #[inline]
   pub fn insert_bytes(&mut self, field: &str, value: &[u8]) -> bool {
      match self {
         Self::Compact(v) => match compact_find(v, field) {
            Ok(i) => {
               v[i * 2 + 1].overwrite_bytes(value);
               false
            }
            Err(i) => {
               compact_insert_pair(v, i, SmallStr::new(field), SmallStr::from_slice(value));
               if v.len() / 2 > COMPACT_THRESHOLD {
                  self.promote_hash();
               }
               true
            }
         },
         Self::Full(m) => {
            let (slot, fresh) = m.get_or_insert_with(field, || SmallStr::from_slice(value));
            if !fresh {
               slot.overwrite_bytes(value);
            }
            fresh
         }
         Self::Volatile(v) => v.insert_bytes(field, value),
      }
   }

   pub fn insert_field(&mut self, field: &str, value: SmallStr) -> bool {
      match self {
         Self::Compact(v) => match compact_find(v, field) {
            Ok(pair_idx) => {
               v[pair_idx * 2 + 1] = value;
               false
            }
            Err(pos) => {
               compact_insert_pair(v, pos, SmallStr::new(field), value);
               if v.len() / 2 > COMPACT_THRESHOLD {
                  self.promote_hash();
               }
               true
            }
         },
         Self::Full(m) => match m.get_mut(field) {
            Some(slot) => {
               *slot = value;
               false
            }
            None => {
               m.insert(SmallStr::new(field), value);
               true
            }
         },
         Self::Volatile(v) => v.insert_field(field, value),
      }
   }

   pub fn insert_small(&mut self, field: SmallStr, value: SmallStr) -> bool {
      match self {
         Self::Compact(v) => match compact_find(v, field.as_str()) {
            Ok(pair_idx) => {
               v[pair_idx * 2 + 1] = value;
               false
            }
            Err(pos) => {
               compact_insert_pair(v, pos, field, value);
               if v.len() / 2 > COMPACT_THRESHOLD {
                  self.promote_hash();
               }
               true
            }
         },
         Self::Full(m) => m.insert(field, value).is_none(),
         Self::Volatile(v) => v.insert_small(field, value),
      }
   }

   #[inline]
   pub fn remove(&mut self, field: &str) -> Option<String> {
      self.remove_small(field).map(SmallStr::into_string)
   }

   pub fn remove_small(&mut self, field: &str) -> Option<SmallStr> {
      match self {
         Self::Compact(v) => match compact_find(v, field) {
            Ok(pair_idx) => {
               let val = compact_remove_pair(v, pair_idx);
               if v.capacity() / 2 > v.len().max(4) {
                  v.shrink_to_fit();
               }
               Some(val)
            }
            Err(_) => None,
         },
         Self::Full(m) => {
            let out = m.remove(field);
            if m.len() <= COMPACT_THRESHOLD / 2 {
               self.demote_hash();
            }
            out
         }
         Self::Volatile(v) => v.remove_small(field),
      }
   }

   #[inline]
   pub fn len_at(&self, now: u64) -> usize {
      match self {
         Self::Compact(v) => v.len() / 2,
         Self::Full(m) => m.len(),
         Self::Volatile(v) => v.len_at(now),
      }
   }

   #[inline]
   pub fn len(&self) -> usize {
      match self {
         Self::Compact(v) => v.len() / 2,
         Self::Full(m) => m.len(),
         Self::Volatile(v) => v.len(),
      }
   }

   #[inline]
   pub fn is_empty(&self) -> bool {
      self.len() == 0
   }

   #[inline]
   pub fn contains_key(&self, field: &str) -> bool {
      self.get(field).is_some()
   }

   pub fn keys(&self) -> Vec<&SmallStr> {
      match self {
         Self::Compact(v) => v.iter().step_by(2).collect(),
         Self::Full(m) => m.iter().map(|(k, _)| k).collect(),
         Self::Volatile(v) => v.iter().map(|(k, _)| k).collect(),
      }
   }

   pub fn values(&self) -> Vec<&SmallStr> {
      match self {
         Self::Compact(v) => v.iter().skip(1).step_by(2).collect(),
         Self::Full(m) => m.iter().map(|(_, v)| v).collect(),
         Self::Volatile(v) => v.iter().map(|(_, val)| val).collect(),
      }
   }

   #[inline]
   pub fn iter_at(&self, now: u64) -> HashIter<'_> {
      match self {
         Self::Compact(v) => HashIter::Compact(v, 0),
         Self::Full(m) => HashIter::Full(m.iter()),
         Self::Volatile(v) => v.iter_at(now),
      }
   }

   pub fn iter(&self) -> HashIter<'_> {
      match self {
         Self::Compact(v) => HashIter::Compact(v, 0),
         Self::Full(m) => HashIter::Full(m.iter()),
         Self::Volatile(v) => v.iter(),
      }
   }

   pub fn shrink_to_fit(&mut self) {
      match self {
         Self::Compact(v) => v.shrink_to_fit(),
         Self::Full(m) => m.shrink_to_fit(),
         Self::Volatile(v) => v.shrink_to_fit(),
      }
   }

   #[inline]
   pub fn has_field_ttls(&self) -> bool {
      matches!(self, Self::Volatile(v) if v.has_ttls())
   }

   pub fn field_ttl(&self, field: &str) -> FieldTtl {
      match self {
         Self::Volatile(v) => v.ttl_of(field),
         _ if self.get(field).is_some() => FieldTtl::Persistent,
         _ => FieldTtl::Missing,
      }
   }

   /// Sets an absolute unix-ms deadline on a live field, switching the
   /// payload to its volatile representation on first use.
   pub fn set_field_expiry(&mut self, field: &str, at_ms: u64) -> bool {
      if self.get(field).is_none() {
         return false;
      }
      if !matches!(self, Self::Volatile(_)) {
         let plain = std::mem::take(self);
         *self = Self::Volatile(Box::new(VolatileHash::wrap(plain)));
      }
      match self {
         Self::Volatile(v) => v.set_expiry(field, at_ms),
         _ => false,
      }
   }

   pub fn persist_field(&mut self, field: &str) -> bool {
      let cleared = match self {
         Self::Volatile(v) => v.clear_expiry(field),
         _ => false,
      };
      self.normalize();
      cleared
   }

   pub fn purge_expired(&mut self, now_ms: u64) -> usize {
      let purged = match self {
         Self::Volatile(v) => v.purge(now_ms),
         _ => 0,
      };
      self.normalize();
      purged
   }

   pub fn next_field_deadline(&self) -> Option<u64> {
      match self {
         Self::Volatile(v) => v.next_deadline(),
         _ => None,
      }
   }

   /// Every `(field, deadline)` pair, expired ones included.
   pub fn field_deadlines(&self) -> Vec<(&SmallStr, u64)> {
      match self {
         Self::Volatile(v) => v.ttl_entries().collect(),
         _ => Vec::new(),
      }
   }

   /// Back to a plain payload once no field carries a deadline.
   pub(crate) fn normalize(&mut self) {
      if matches!(self, Self::Volatile(v) if !v.has_ttls()) {
         let Self::Volatile(v) = std::mem::take(self) else {
            unreachable!()
         };
         *self = v.into_fields();
      }
   }

   /// Emits about `count` live fields from `cursor` on, returning the next
   /// cursor (0 when done). Small hashes come back whole.
   pub fn scan_at(
      &self,
      now: u64,
      cursor: u64,
      count: usize,
      mut emit: impl FnMut(&SmallStr, &SmallStr),
   ) -> u64 {
      match self {
         Self::Full(m) => m.scan(cursor, count, emit),
         Self::Volatile(v) => match &v.fields {
            Self::Full(m) => m.scan(cursor, count, |field, value| {
               if v.ttls.get(field).is_none_or(|&at| now < at) {
                  emit(field, value);
               }
            }),
            _ => {
               v.iter_at(now).for_each(|(field, value)| emit(field, value));
               0
            }
         },
         Self::Compact(_) => {
            self.iter().for_each(|(field, value)| emit(field, value));
            0
         }
      }
   }

   pub fn random_at(&self, now: u64) -> Option<(&SmallStr, &SmallStr)> {
      match self {
         Self::Compact(v) if v.is_empty() => None,
         Self::Compact(v) => {
            let i = random_below(v.len() / 2) * 2;
            Some((&v[i], &v[i + 1]))
         }
         Self::Full(m) => m.random(),
         Self::Volatile(v) => {
            let live = |field: &SmallStr| v.ttls.get(field).is_none_or(|&at| now < at);
            for _ in 0..16 {
               let hit = v.fields.random_at(now)?;
               if live(hit.0) {
                  return Some(hit);
               }
            }
            let live: Vec<_> = v.iter_at(now).collect();
            (!live.is_empty()).then(|| live[random_below(live.len())])
         }
      }
   }

   /// Up to `count` distinct random live fields.
   pub fn sample_at(&self, now: u64, count: usize) -> Vec<(&SmallStr, &SmallStr)> {
      if let Self::Full(m) = self
         && let Some(picked) = m.sample(count)
      {
         return picked;
      }
      let mut all: Vec<_> = self.iter_at(now).collect();
      shuffle_front(&mut all, count);
      all
   }

   fn promote_hash(&mut self) {
      if let Self::Compact(v) = self {
         let mut map = Table::with_capacity(v.len() / 2);
         let old_v = std::mem::take(v);
         let mut it = old_v.into_iter();
         while let (Some(key), Some(val)) = (it.next(), it.next()) {
            map.insert(key, val);
         }
         *self = Self::Full(Box::new(map));
      }
   }

   fn demote_hash(&mut self) {
      let Self::Full(m) = self else { return };
      if m.len() > COMPACT_THRESHOLD / 2 {
         return;
      }
      let mut pairs: Vec<(SmallStr, SmallStr)> = m.drain().collect();
      pairs.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));
      let mut v = Vec::with_capacity(pairs.len() * 2);
      for (k, val) in pairs {
         v.push(k);
         v.push(val);
      }
      *self = Self::Compact(v);
   }
}

pub enum HashIter<'a> {
   Compact(&'a Vec<SmallStr>, usize),
   Full(hashbrown::hash_table::Iter<'a, (SmallStr, SmallStr)>),
   /// Skips fields whose deadline is at or before the captured clock.
   Volatile(Box<HashIter<'a>>, &'a HashMap<SmallStr, u64>, u64),
}

impl<'a> Iterator for HashIter<'a> {
   type Item = (&'a SmallStr, &'a SmallStr);
   fn next(&mut self) -> Option<Self::Item> {
      match self {
         Self::Compact(v, i) => {
            if *i >= v.len() {
               return None;
            }
            let pair = (&v[*i], &v[*i + 1]);
            *i += 2;
            Some(pair)
         }
         Self::Full(it) => it.next().map(|(k, v)| (k, v)),
         Self::Volatile(inner, ttls, now) => loop {
            let (k, v) = inner.next()?;
            match ttls.get(k.as_str()) {
               Some(&at) if *now >= at => continue,
               _ => return Some((k, v)),
            }
         },
      }
   }
}

impl Default for SetInner {
   fn default() -> Self {
      Self::new()
   }
}

impl SetInner {
   #[inline]
   pub fn new() -> Self {
      Self::Integers(Vec::new())
   }

   #[inline]
   pub fn with_capacity(cap: usize) -> Self {
      Self::Integers(Vec::with_capacity(cap))
   }

   #[inline]
   pub fn reserve(&mut self, additional: usize) {
      match self {
         Self::Integers(v) => v.reserve(additional),
         Self::Compact(v) => v.reserve(additional),
         Self::Full(s) => s.reserve(additional),
      }
   }

   pub fn from_strings(values: impl IntoIterator<Item = String>) -> Self {
      let mut set = Self::new();
      for value in values {
         set.insert(value);
      }
      set
   }

   #[inline]
   pub fn insert(&mut self, member: String) -> bool {
      self.insert_small(SmallStr::from_string(member))
   }

   #[inline]
   pub fn insert_str(&mut self, member: &str) -> bool {
      self.insert_small(SmallStr::new(member))
   }

   #[inline]
   pub fn insert_small(&mut self, member: SmallStr) -> bool {
      match self {
         Self::Integers(v) => {
            if let Some(n) = canonical_i64(member.as_str()) {
               if let Some(&last) = v.last() {
                  if n > last {
                     v.push(n);
                     if v.len() > INTSET_APPEND_MAX_ENTRIES {
                        self.promote_integers_with(None);
                     }
                     return true;
                  }
                  if n == last {
                     return false;
                  }
               } else {
                  v.push(n);
                  return true;
               }
               match v.binary_search(&n) {
                  Ok(_) => false,
                  Err(pos) => {
                     if v.len() >= INTSET_MAX_ENTRIES {
                        // Promote directly to avoid shifting a large sorted vec before hashing.
                        self.promote_integers_with(Some(SmallStr::from_int(n)));
                        return true;
                     }
                     v.insert(pos, n);
                     true
                  }
               }
            } else if v.len() >= COMPACT_THRESHOLD {
               self.promote_integers_with(Some(member));
               true
            } else {
               let mut strings =
                  Vec::with_capacity(v.capacity().min(COMPACT_THRESHOLD).max(v.len() + 1));
               strings.extend(v.drain(..).map(SmallStr::from_int));
               strings.push(member);
               strings.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
               *self = Self::Compact(strings);
               true
            }
         }
         Self::Compact(v) => {
            let m_bytes = member.as_bytes();
            if let Some(last) = v.last() {
               let last_bytes = last.as_bytes();
               if m_bytes > last_bytes {
                  v.push(member);
                  if v.len() > COMPACT_THRESHOLD {
                     self.promote_set();
                  }
                  return true;
               }
               if m_bytes == last_bytes {
                  return false;
               }
            }
            match v.binary_search_by(|m| m.as_bytes().cmp(m_bytes)) {
               Ok(_) => false,
               Err(pos) => {
                  v.insert(pos, member);
                  if v.len() > COMPACT_THRESHOLD {
                     self.promote_set();
                  }
                  true
               }
            }
         }
         Self::Full(s) => s.insert(member, ()).is_none(),
      }
   }

   #[inline]
   pub fn remove(&mut self, member: &str) -> bool {
      match self {
         Self::Integers(v) => canonical_i64(member)
            .and_then(|n| v.binary_search(&n).ok())
            .map(|pos| {
               v.remove(pos);
               true
            })
            .unwrap_or(false),
         Self::Compact(v) => {
            let m_bytes = member.as_bytes();
            match v.binary_search_by(|m| m.as_bytes().cmp(m_bytes)) {
               Ok(pos) => {
                  v.remove(pos);
                  if v.capacity() > v.len().saturating_mul(2).max(8) {
                     v.shrink_to_fit();
                  }
                  true
               }
               Err(_) => false,
            }
         }
         Self::Full(s) => {
            let removed = s.remove(member).is_some();
            if s.len() <= COMPACT_THRESHOLD / 2 {
               self.demote_set();
            }
            removed
         }
      }
   }

   #[inline]
   pub fn pop_small(&mut self) -> Option<SmallStr> {
      match self {
         Self::Integers(v) => {
            if v.is_empty() {
               return None;
            }
            let idx = random_below(v.len());
            Some(SmallStr::from_int(v.remove(idx)))
         }
         Self::Compact(v) => {
            if v.is_empty() {
               return None;
            }
            let idx = random_below(v.len());
            let item = v.remove(idx);
            if v.capacity() > v.len().saturating_mul(2).max(8) {
               v.shrink_to_fit();
            }
            Some(item)
         }
         Self::Full(s) => {
            let (item, ()) = s.pop_random()?;
            if s.len() <= COMPACT_THRESHOLD / 2 {
               self.demote_set();
            }
            Some(item)
         }
      }
   }

   #[inline]
   pub fn contains_member(&self, member: SetMemberRef<'_>) -> bool {
      match (self, member) {
         (Self::Integers(v), SetMemberRef::Integer(n)) => v.binary_search(&n).is_ok(),
         (_, SetMemberRef::Integer(n)) => {
            let mut buf = [0u8; 20];
            self.contains(crate::utils::int_format::write_i64_to(&mut buf, n))
         }
         (_, SetMemberRef::String(s)) => self.contains(s.as_str()),
      }
   }

   pub fn contains(&self, member: &str) -> bool {
      match self {
         Self::Integers(v) => canonical_i64(member).is_some_and(|n| {
            if v.len() <= 8 {
               v.contains(&n)
            } else {
               v.binary_search(&n).is_ok()
            }
         }),
         Self::Compact(v) => {
            let m_bytes = member.as_bytes();
            if v.len() <= 8 {
               v.iter().any(|m| m.as_bytes() == m_bytes)
            } else {
               compact_search::<1>(v, m_bytes).is_ok()
            }
         }
         Self::Full(s) => s.contains(member),
      }
   }

   #[inline]
   pub fn len(&self) -> usize {
      match self {
         Self::Integers(v) => v.len(),
         Self::Compact(v) => v.len(),
         Self::Full(s) => s.len(),
      }
   }

   #[inline]
   pub fn is_empty(&self) -> bool {
      self.len() == 0
   }

   pub fn iter(&self) -> SetIter<'_> {
      match self {
         Self::Integers(v) => SetIter::Integers(v.iter()),
         Self::Compact(v) => SetIter::Compact(v.iter()),
         Self::Full(s) => SetIter::Full(s.iter()),
      }
   }

   pub fn scan(&self, cursor: u64, count: usize, mut emit: impl FnMut(SetMemberRef<'_>)) -> u64 {
      if let Self::Full(s) = self {
         return s.scan(cursor, count, |m, ()| emit(SetMemberRef::String(m)));
      }
      self.iter().for_each(emit);
      0
   }

   pub fn random(&self) -> Option<SetMemberRef<'_>> {
      match self {
         Self::Full(s) => s.random().map(|(m, ())| SetMemberRef::String(m)),
         Self::Integers(v) if !v.is_empty() => {
            Some(SetMemberRef::Integer(v[random_below(v.len())]))
         }
         Self::Compact(v) if !v.is_empty() => Some(SetMemberRef::String(&v[random_below(v.len())])),
         _ => None,
      }
   }

   pub fn sample(&self, count: usize) -> Vec<SetMemberRef<'_>> {
      if let Self::Full(s) = self
         && let Some(picked) = s.sample(count)
      {
         return picked
            .into_iter()
            .map(|(m, ())| SetMemberRef::String(m))
            .collect();
      }
      let mut all: Vec<_> = self.iter().collect();
      shuffle_front(&mut all, count);
      all
   }

   fn promote_set(&mut self) {
      if let Self::Compact(v) = self {
         let set = v.drain(..).map(|item| (item, ())).collect();
         *self = Self::Full(Box::new(set));
      }
   }

   fn promote_integers_with(&mut self, extra: Option<SmallStr>) {
      if let Self::Integers(v) = self {
         let mut set = Table::with_capacity(v.len() + usize::from(extra.is_some()));
         for n in v.drain(..) {
            set.insert_unique(SmallStr::from_int(n), ());
         }
         if let Some(member) = extra {
            set.insert(member, ());
         }
         *self = Self::Full(Box::new(set));
      }
   }

   fn demote_set(&mut self) {
      let Self::Full(s) = self else { return };
      if s.len() > COMPACT_THRESHOLD / 2 {
         return;
      }
      let mut v: Vec<SmallStr> = s.drain().map(|(m, ())| m).collect();
      v.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
      *self = Self::Compact(v);
   }
}

pub enum SetIter<'a> {
   Integers(std::slice::Iter<'a, i64>),
   Compact(std::slice::Iter<'a, SmallStr>),
   Full(hashbrown::hash_table::Iter<'a, (SmallStr, ())>),
}

impl<'a> Iterator for SetIter<'a> {
   type Item = SetMemberRef<'a>;
   fn next(&mut self) -> Option<Self::Item> {
      match self {
         Self::Integers(it) => it.next().copied().map(SetMemberRef::Integer),
         Self::Compact(it) => it.next().map(SetMemberRef::String),
         Self::Full(it) => it.next().map(|(m, ())| SetMemberRef::String(m)),
      }
   }
}

#[derive(Clone, Copy)]
pub enum SetMemberRef<'a> {
   Integer(i64),
   String(&'a SmallStr),
}

impl SetMemberRef<'_> {
   pub fn len(self) -> usize {
      match self {
         Self::String(s) => s.len(),
         Self::Integer(n) => match n {
            0 => 1,
            1.. => n.ilog10() as usize + 1,
            _ => n.unsigned_abs().ilog10() as usize + 2,
         },
      }
   }
   pub fn is_empty(self) -> bool {
      self.len() == 0
   }
   pub fn matches(self, value: &str) -> bool {
      match self {
         Self::Integer(n) => canonical_i64(value) == Some(n),
         Self::String(s) => s.as_bytes() == value.as_bytes(),
      }
   }

   #[inline]
   pub fn to_small_str(self) -> SmallStr {
      match self {
         Self::Integer(n) => SmallStr::from_int(n),
         Self::String(s) => (*s).clone(),
      }
   }

   /// Writes the member as a RESP bulk: SmallStr directly, integers through
   /// a stack buffer so no String temporary is needed.
   pub fn write_bulk_to(self, out: &mut Vec<u8>) {
      match self {
         Self::String(s) => s.write_resp(out),
         Self::Integer(n) => crate::utils::resp::write_bulk_int(out, n),
      }
   }
}

impl std::fmt::Display for SetMemberRef<'_> {
   fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
      match self {
         Self::Integer(n) => n.fmt(f),
         Self::String(s) => s.fmt(f),
      }
   }
}

#[inline(always)]
pub fn canonical_i64(value: &str) -> Option<i64> {
   let bytes = value.as_bytes();
   if bytes.is_empty() {
      return None;
   }
   let b0 = bytes[0];
   if !b0.is_ascii_digit() && b0 != b'-' {
      return None;
   }
   if b0 == b'0' && bytes.len() > 1 {
      return None;
   }
   if bytes.len() >= 2 && b0 == b'-' && bytes[1] == b'0' {
      return None;
   }
   value.parse::<i64>().ok()
}

#[cfg(test)]
mod allocation_tests {
   use super::*;

   #[test]
   fn compact_search_preserves_byte_order_and_ignores_unused_bytes() {
      for len in [0, 1, 7, 8, 9, 15, 16, 17, 23, 24, 48] {
         let mut items = Vec::new();
         for i in 0..64 {
            let mut bytes = vec![0x80; len];
            if len != 0 {
               bytes[len - 1] = i * 2;
            }
            // Shortening an inline value leaves nonzero padding.
            let mut s = SmallStr::from_slice(&[0xff; 23]);
            s.overwrite_bytes(&bytes);
            items.push(s);
         }
         items.extend([SmallStr::new(""), SmallStr::new("a"), SmallStr::new("a\0")]);
         items.sort();
         items.dedup();
         let pairs: Vec<_> = items
            .iter()
            .flat_map(|k| [k.clone(), SmallStr::new("v")])
            .collect();
         for item in &items {
            let mut missing = item.as_bytes().to_vec();
            missing.push(0);
            for key in [item.as_bytes(), &missing] {
               let expected = items.binary_search_by(|k| k.as_bytes().cmp(key));
               assert_eq!(compact_search::<1>(&items, key), expected);
               assert_eq!(compact_search::<2>(&pairs, key), expected);
            }
         }
      }
   }

   #[test]
   fn hash_overwrites_reuse_heap_values_and_preserve_clones() {
      for fields in [3, COMPACT_THRESHOLD + 1] {
         let mut hash = HashInner::new();
         for i in 0..fields {
            assert!(hash.insert_bytes(&format!("field:{i}"), &[b'a'; 256]));
         }
         let snapshot = hash.clone();
         let ptr = hash.get("field:0").unwrap().as_bytes().as_ptr();
         assert!(!hash.insert_bytes("field:0", &[255; 256]));
         assert_eq!(hash.get("field:0").unwrap().as_bytes().as_ptr(), ptr);
         assert_eq!(hash.get("field:0").unwrap().as_bytes(), &[255; 256]);
         assert_eq!(snapshot.get("field:0").unwrap().as_bytes(), &[b'a'; 256]);
         assert!(!hash.insert_ref("field:0", "short"));
         assert_eq!(hash.get("field:0").unwrap().as_str(), "short");
         assert!(hash.insert_ref("new", "value"));
         assert_eq!(hash.len(), fields + 1);
         assert_eq!(hash.get("field:1").unwrap().as_bytes(), &[b'a'; 256]);
      }
   }

   #[test]
   fn intset_conversion_at_both_limits_and_non_int() {
      let mut asc = SetInner::new();
      for i in 0..INTSET_APPEND_MAX_ENTRIES {
         assert!(asc.insert(i.to_string()));
      }
      assert!(matches!(asc, SetInner::Integers(_)));
      // Duplicate out-of-order member must not trigger promotion.
      assert!(!asc.insert("42".into()));
      assert!(matches!(asc, SetInner::Integers(_)));
      assert!(asc.insert(INTSET_APPEND_MAX_ENTRIES.to_string()));
      assert!(matches!(asc, SetInner::Full(_)));
      assert_eq!(asc.len(), INTSET_APPEND_MAX_ENTRIES + 1);

      let mut ooo = SetInner::new();
      for i in 0..INTSET_MAX_ENTRIES {
         assert!(ooo.insert(i.to_string()));
      }
      assert!(matches!(ooo, SetInner::Integers(_)));
      assert!(ooo.insert("-1".into()));
      assert!(matches!(ooo, SetInner::Full(_)));
      assert_eq!(ooo.len(), INTSET_MAX_ENTRIES + 1);

      let mut non_int = SetInner::new();
      for i in 0..COMPACT_THRESHOLD {
         assert!(non_int.insert(i.to_string()));
      }
      assert!(matches!(non_int, SetInner::Integers(_)));
      assert!(non_int.insert("alpha".into()));
      assert!(matches!(non_int, SetInner::Full(_)));
      assert_eq!(non_int.len(), COMPACT_THRESHOLD + 1);
   }
}
