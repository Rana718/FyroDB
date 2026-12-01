//! Hash payload whose fields can carry individual deadlines (Redis 7.4
//! `HEXPIRE` family). Expired fields are invisible to every reader the
//! moment their deadline passes; they are physically removed by the next
//! write that calls `purge` and by the background field-expiry sweep.

use super::approx_now_ms;
use super::collections::{HashInner, HashIter};
use super::small_str::SmallStr;
use foldhash::HashMap;

/// TTL state of one hash field, as reported by `HTTL` and friends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldTtl {
   /// The field does not exist (or has already expired).
   Missing,
   /// The field exists and never expires.
   Persistent,
   /// The field expires at this absolute unix-millisecond deadline.
   At(u64),
}

#[derive(Clone, Default)]
pub struct VolatileHash {
   /// Field storage; never itself `HashInner::Volatile`.
   pub(super) fields: HashInner,
   /// Absolute unix-ms deadline per field that has one.
   pub(super) ttls: HashMap<SmallStr, u64>,
   earliest: u64,
}

impl VolatileHash {
   pub(super) fn wrap(fields: HashInner) -> Self {
      debug_assert!(!matches!(fields, HashInner::Volatile(_)));
      Self {
         fields,
         ttls: HashMap::default(),
         earliest: 0,
      }
   }

   fn refresh_earliest(&mut self, removed_at: u64) {
      if self.ttls.is_empty() {
         self.earliest = 0;
      } else if removed_at == self.earliest || self.earliest == 0 {
         self.earliest = self.ttls.values().copied().min().unwrap_or(0);
      }
   }

   /// False while no field can have expired (`earliest` is a lower bound).
   #[inline]
   fn any_due(&self, now: u64) -> bool {
      self.earliest <= now
   }

   #[inline]
   fn expired(&self, field: &str, now: u64) -> bool {
      self.any_due(now) && self.ttls.get(field).is_some_and(|&at| now >= at)
   }

   #[inline]
   pub(super) fn get(&self, field: &str) -> Option<&SmallStr> {
      if self.expired(field, approx_now_ms()) {
         return None;
      }
      self.fields.get(field)
   }

   #[inline]
   pub(super) fn get_mut(&mut self, field: &str) -> Option<&mut SmallStr> {
      if self.expired(field, approx_now_ms()) {
         return None;
      }
      self.fields.get_mut(field)
   }

   /// A logically expired field counts as absent, so overwriting it is an
   /// insert. Any write through the plain HSET path discards the field TTL.
   pub(super) fn insert_bytes(&mut self, field: &str, value: &[u8]) -> bool {
      let live_before = self.get(field).is_some();
      if let Some(old_at) = self.ttls.remove(field) {
         self.refresh_earliest(old_at);
      }
      self.fields.insert_bytes(field, value);
      !live_before
   }

   pub(super) fn insert_field(&mut self, field: &str, value: SmallStr) -> bool {
      let live_before = self.get(field).is_some();
      if let Some(old_at) = self.ttls.remove(field) {
         self.refresh_earliest(old_at);
      }
      self.fields.insert_field(field, value);
      !live_before
   }

   pub(super) fn insert_small(&mut self, field: SmallStr, value: SmallStr) -> bool {
      let live_before = self.get(field.as_str()).is_some();
      if let Some(old_at) = self.ttls.remove(field.as_str()) {
         self.refresh_earliest(old_at);
      }
      self.fields.insert_small(field, value);
      !live_before
   }

   pub(super) fn remove_small(&mut self, field: &str) -> Option<SmallStr> {
      let live = self.get(field).is_some();
      if let Some(old_at) = self.ttls.remove(field) {
         self.refresh_earliest(old_at);
      }
      let removed = self.fields.remove_small(field);
      if live { removed } else { None }
   }

   pub(super) fn len_at(&self, now: u64) -> usize {
      if !self.any_due(now) {
         return self.fields.len();
      }
      let dead = self.ttls.values().filter(|&&at| now >= at).count();
      self.fields.len().saturating_sub(dead)
   }

   pub(super) fn len(&self) -> usize {
      self.len_at(approx_now_ms())
   }

   pub(super) fn iter_at(&self, now: u64) -> HashIter<'_> {
      HashIter::Volatile(Box::new(self.fields.iter()), &self.ttls, now)
   }

   pub(super) fn iter(&self) -> HashIter<'_> {
      self.iter_at(approx_now_ms())
   }

   pub(super) fn shrink_to_fit(&mut self) {
      match &mut self.fields {
         HashInner::Compact(v) => v.shrink_to_fit(),
         HashInner::Full(m) => m.shrink_to_fit(),
         HashInner::Volatile(_) => {}
      }
      self.ttls.shrink_to_fit();
   }

   pub(super) fn ttl_of(&self, field: &str) -> FieldTtl {
      let now = approx_now_ms();
      match self.ttls.get(field) {
         Some(&at) if now >= at => FieldTtl::Missing,
         Some(&at) if self.fields.get(field).is_some() => FieldTtl::At(at),
         Some(_) => FieldTtl::Missing,
         None if self.fields.get(field).is_some() => FieldTtl::Persistent,
         None => FieldTtl::Missing,
      }
   }

   /// Sets a deadline on a live field; false when the field is absent.
   pub(super) fn set_expiry(&mut self, field: &str, at_ms: u64) -> bool {
      if self.get(field).is_none() {
         return false;
      }
      match self.ttls.get_mut(field) {
         Some(slot) => {
            let old = *slot;
            *slot = at_ms;
            if at_ms < old {
               self.earliest = if self.earliest == 0 {
                  at_ms
               } else {
                  self.earliest.min(at_ms)
               };
            } else if old == self.earliest {
               self.refresh_earliest(old);
            }
         }
         None => {
            self.ttls.insert(SmallStr::new(field), at_ms);
            self.earliest = if self.earliest == 0 {
               at_ms
            } else {
               self.earliest.min(at_ms)
            };
         }
      }
      true
   }

   pub(super) fn clear_expiry(&mut self, field: &str) -> bool {
      if self.get(field).is_none() {
         return false;
      }
      if let Some(old_at) = self.ttls.remove(field) {
         self.refresh_earliest(old_at);
         return true;
      }
      false
   }

   /// Drops every field whose deadline is at or before `now`.
   pub(super) fn purge(&mut self, now: u64) -> usize {
      if !self.any_due(now) {
         return 0;
      }
      let dead: Vec<SmallStr> = self
         .ttls
         .iter()
         .filter(|&(_, &at)| now >= at)
         .map(|(f, _)| f.clone())
         .collect();
      if dead.is_empty() {
         return 0;
      }
      for f in &dead {
         self.ttls.remove(f.as_str());
         self.fields.remove_small(f.as_str());
      }
      self.earliest = self.ttls.values().copied().min().unwrap_or(0);
      dead.len()
   }

   #[inline]
   pub(super) fn next_deadline(&self) -> Option<u64> {
      (self.earliest != 0).then_some(self.earliest)
   }

   pub(super) fn has_ttls(&self) -> bool {
      !self.ttls.is_empty()
   }

   pub(super) fn into_fields(self) -> HashInner {
      self.fields
   }

   pub(super) fn ttl_entries(&self) -> impl Iterator<Item = (&SmallStr, u64)> {
      self.ttls.iter().map(|(f, &at)| (f, at))
   }
}

#[cfg(test)]
mod tests {
   use super::super::now_ms;
   use super::*;

   #[test]
   fn expired_fields_are_invisible_and_purged() {
      let mut h = HashInner::new();
      h.insert_ref("a", "1");
      h.insert_ref("b", "2");
      assert!(h.set_field_expiry("a", 1));
      assert!(h.set_field_expiry("b", now_ms() + 60_000));
      assert!(h.get("a").is_none());
      assert_eq!(h.get("b").map(|v| v.as_str().to_string()), Some("2".into()));
      assert_eq!(h.len(), 1);
      assert_eq!(h.iter().count(), 1);
      assert!(matches!(h.field_ttl("b"), FieldTtl::At(_)));
      assert_eq!(h.field_ttl("a"), FieldTtl::Missing);
      assert_eq!(h.purge_expired(now_ms()), 1);
      assert!(h.persist_field("b"));
      assert!(!h.has_field_ttls());
      assert!(!matches!(h, HashInner::Volatile(_)));
   }

   #[test]
   fn hset_overwrite_discards_field_ttl() {
      let mut h = HashInner::new();
      h.insert_ref("f", "1");
      h.set_field_expiry("f", now_ms() + 10_000);
      assert!(!h.insert_ref("f", "2"));
      assert_eq!(h.field_ttl("f"), FieldTtl::Persistent);
   }

   #[test]
   fn rewriting_an_expired_field_counts_as_added() {
      let mut h = HashInner::new();
      h.insert_ref("f", "1");
      h.set_field_expiry("f", 1);
      assert!(h.insert_ref("f", "2"));
      assert_eq!(h.len(), 1);
   }
}
