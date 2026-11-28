mod collections;
mod json_value;
mod list;
mod quicklist;
mod small_str;
mod zset_data;

pub use collections::{HashInner, HashIter, SetInner, SetIter, SetMemberRef, canonical_i64};
pub use list::ListValue;
pub use quicklist::QuickList;
pub type ListInner = ListValue;
pub use json_value::JsonValue;
pub use small_str::SmallStr;
pub use zset_data::{ZEntry, ZSetData};

use foldhash::{HashMap, HashSet};
use std::collections::VecDeque;
#[cfg(feature = "expiration")]
use std::num::NonZeroU64;

#[derive(Clone)]
pub enum FyroDB {
   String(SmallStr),
   Hash(Box<HashInner>),
   List(Box<ListInner>),
   Set(Box<SetInner>),
   ZSet(Box<ZSetData>),
   Json(Box<str>),
   Stream(Box<crate::storage::stream::StreamData>),
}

impl FyroDB {
   pub fn compact_allocations(&mut self) {
      match self {
         FyroDB::Hash(inner) => match inner.as_mut() {
            HashInner::Compact(v) => v.shrink_to_fit(),
            HashInner::Full(m) => m.shrink_to_fit(),
         },
         FyroDB::List(inner) => inner.shrink_to_fit(),
         FyroDB::Set(inner) => match inner.as_mut() {
            SetInner::Integers(v) => v.shrink_to_fit(),
            SetInner::Compact(v) => v.shrink_to_fit(),
            SetInner::Full(v) => v.shrink_to_fit(),
         },
         FyroDB::ZSet(z) => z.shrink_to_fit(),
         FyroDB::Stream(s) => {
            s.groups.shrink_to_fit();
         }
         FyroDB::String(_) | FyroDB::Json(_) => {}
      }
   }

   pub fn type_name(&self) -> &'static str {
      match self {
         Self::String(_) => "string",
         Self::Hash(_) => "hash",
         Self::List(_) => "list",
         Self::Set(_) => "set",
         Self::ZSet(_) => "zset",
         Self::Json(_) => "ReJSON-RL",
         Self::Stream(_) => "stream",
      }
   }

   pub fn as_string(&self) -> Option<&SmallStr> {
      match self {
         Self::String(s) => Some(s),
         _ => None,
      }
   }

   pub fn as_string_mut(&mut self) -> Option<&mut SmallStr> {
      match self {
         Self::String(s) => Some(s),
         _ => None,
      }
   }

   pub fn as_hash(&self) -> Option<&HashInner> {
      match self {
         Self::Hash(h) => Some(h),
         _ => None,
      }
   }

   pub fn as_hash_mut(&mut self) -> Option<&mut HashInner> {
      match self {
         Self::Hash(h) => Some(h),
         _ => None,
      }
   }

   /// A drained list is kept allocated for queue reuse but is logically
   /// absent (Redis deletes a list when its last element is popped).
   #[inline]
   pub fn is_drained_collection(&self) -> bool {
      matches!(self, Self::List(l) if l.is_empty())
   }

   pub fn as_list(&self) -> Option<&ListInner> {
      match self {
         Self::List(l) => Some(l),
         _ => None,
      }
   }

   pub fn as_list_mut(&mut self) -> Option<&mut ListInner> {
      match self {
         Self::List(l) => Some(l),
         _ => None,
      }
   }

   pub fn as_set(&self) -> Option<&SetInner> {
      match self {
         Self::Set(s) => Some(s),
         _ => None,
      }
   }

   pub fn as_set_mut(&mut self) -> Option<&mut SetInner> {
      match self {
         Self::Set(s) => Some(s),
         _ => None,
      }
   }

   pub fn as_zset(&self) -> Option<&ZSetData> {
      match self {
         Self::ZSet(z) => Some(z),
         _ => None,
      }
   }

   pub fn as_zset_mut(&mut self) -> Option<&mut ZSetData> {
      match self {
         Self::ZSet(z) => Some(z),
         _ => None,
      }
   }

   pub fn as_json_str(&self) -> Option<&str> {
      match self {
         Self::Json(s) => Some(s),
         _ => None,
      }
   }

   pub fn parse_json(&self) -> Option<JsonValue> {
      match self {
         Self::Json(s) => JsonValue::parse(s),
         _ => None,
      }
   }

   pub fn set_json(&mut self, val: JsonValue) {
      *self = Self::Json(val.to_resp_string().into_boxed_str());
   }

   pub fn set_json_str(&mut self, s: String) {
      *self = Self::Json(s.into_boxed_str());
   }

   pub fn as_stream(&self) -> Option<&crate::storage::stream::StreamData> {
      match self {
         Self::Stream(s) => Some(s),
         _ => None,
      }
   }

   pub fn as_stream_mut(&mut self) -> Option<&mut crate::storage::stream::StreamData> {
      match self {
         Self::Stream(s) => Some(s),
         _ => None,
      }
   }

   pub fn mem_size(&self) -> usize {
      match self {
         Self::String(s) => s.len(),
         Self::Hash(h) => h.iter().map(|(k, v)| k.len() + v.len()).sum(),
         Self::List(l) => l.memory_bytes(),
         Self::Set(s) => s.iter().map(|m| m.len() + 24).sum(),
         Self::ZSet(z) => z.iter().map(|e| e.member.len() + 32).sum(),
         Self::Json(j) => j.len() + 16,
         Self::Stream(s) => s.memory_bytes(),
      }
   }
}

#[derive(Clone)]
pub struct StoreValue {
   pub(crate) value: FyroDB,
   #[cfg(feature = "expiration")]
   expires_ms: Option<NonZeroU64>,
}

// 64-byte alignment eliminates false sharing on timer ticks.
#[repr(align(64))]
struct PaddedAtomicU64(std::sync::atomic::AtomicU64);

static UNIX_MS_CACHE: PaddedAtomicU64 = PaddedAtomicU64(std::sync::atomic::AtomicU64::new(0));

#[inline(always)]
pub fn now_ms() -> u64 {
   use std::time::{SystemTime, UNIX_EPOCH};
   SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .unwrap_or_default()
      .as_millis() as u64
}

#[inline]
pub fn tick_clock() {
   // Gate store on value change to avoid bouncing exclusive cache lines.
   let now = now_ms();
   if UNIX_MS_CACHE.0.load(std::sync::atomic::Ordering::Relaxed) != now {
      UNIX_MS_CACHE
         .0
         .store(now, std::sync::atomic::Ordering::Relaxed);
   }
}

#[inline]
pub fn expiry_from_secs(secs: u64) -> Option<u64> {
   approx_now_ms().checked_add(secs.checked_mul(1000)?)
}

/// EXPIRE-family semantics: negative deltas place deadline in past to delete key.
#[inline]
pub fn expiry_from_secs_signed(secs: i64) -> Option<u64> {
   let deadline = (approx_now_ms() as i64).saturating_add(secs.saturating_mul(1000));
   Some(deadline.max(1) as u64)
}

#[inline]
pub fn expiry_from_ms_signed(ms: i64) -> Option<u64> {
   let deadline = (approx_now_ms() as i64).saturating_add(ms);
   Some(deadline.max(1) as u64)
}

#[inline]
pub fn expiry_from_ms(ms: u64) -> Option<u64> {
   approx_now_ms().checked_add(ms)
}

#[inline]
/// Unix **milliseconds** → absolute expiry deadline.
pub fn expiry_from_unix_ms(unix_ms: u64) -> Option<u64> {
   Some(unix_ms)
}

pub fn expiry_from_unix_secs(unix_secs: u64) -> Option<u64> {
   unix_secs.checked_mul(1000)
}

#[inline(always)]
pub fn approx_now_ms() -> u64 {
   let cached = UNIX_MS_CACHE.0.load(std::sync::atomic::Ordering::Relaxed);
   if cached == 0 { now_ms() } else { cached }
}

impl StoreValue {
   #[inline(always)]
   pub fn new(value: FyroDB) -> Self {
      Self {
         value,
         #[cfg(feature = "expiration")]
         expires_ms: None,
      }
   }

   #[inline(always)]
   pub fn with_expiry(value: FyroDB, expires_ms: u64) -> Self {
      let mut result = Self::new(value);
      result.set_expires_ms(expires_ms);
      result
   }

   #[cfg(feature = "expiration")]
   #[inline(always)]
   pub fn expires_ms(&self) -> Option<u64> {
      self.expires_ms.map(NonZeroU64::get)
   }

   #[cfg(not(feature = "expiration"))]
   #[inline(always)]
   pub const fn expires_ms(&self) -> Option<u64> {
      None
   }

   #[cfg(feature = "expiration")]
   #[inline(always)]
   pub fn set_expires_ms(&mut self, expires_ms: u64) {
      self.expires_ms = NonZeroU64::new(expires_ms);
   }
   #[cfg(not(feature = "expiration"))]
   #[inline(always)]
   pub const fn set_expires_ms(&mut self, _expires_ms: u64) {}

   pub fn compact_allocations(&mut self) {
      self.value.compact_allocations();
   }
   #[inline]
   pub fn string(s: String) -> Self {
      Self::new(FyroDB::String(SmallStr::from_string(s)))
   }

   #[inline]
   pub fn string_small(s: SmallStr) -> Self {
      Self::new(FyroDB::String(s))
   }

   #[inline]
   pub fn string_str(s: &str) -> Self {
      Self::new(FyroDB::String(SmallStr::new(s)))
   }

   #[inline]
   pub fn string_str_with_expiry(s: &str, expires_at: std::time::Instant) -> Self {
      let expires_ms = {
         let remaining = expires_at.saturating_duration_since(std::time::Instant::now());
         now_ms().saturating_add(remaining.as_millis() as u64)
      };
      Self::with_expiry(FyroDB::String(SmallStr::new(s)), expires_ms)
   }

   #[inline]
   pub fn string_with_expiry(s: String, expires_at: std::time::Instant) -> Self {
      let expires_ms = {
         let remaining = expires_at.saturating_duration_since(std::time::Instant::now());
         now_ms().saturating_add(remaining.as_millis() as u64)
      };
      Self::with_expiry(FyroDB::String(SmallStr::from_string(s)), expires_ms)
   }

   #[inline]
   pub fn hash(h: HashMap<String, String>) -> Self {
      let h = h
         .into_iter()
         .map(|(k, v)| (SmallStr::from_string(k), SmallStr::from_string(v)))
         .collect();
      Self::hash_inner(HashInner::Full(Box::new(h)))
   }

   #[inline]
   pub fn hash_inner(h: HashInner) -> Self {
      Self::new(FyroDB::Hash(Box::new(h)))
   }

   #[inline]
   pub fn list(l: VecDeque<String>) -> Self {
      Self::new(FyroDB::List(Box::new(ListValue::from_strs(
         l.iter().map(String::as_str),
      ))))
   }

   #[inline]
   pub fn list_inner(l: ListInner) -> Self {
      Self::new(FyroDB::List(Box::new(l)))
   }

   #[inline]
   pub fn set(s: HashSet<String>) -> Self {
      Self::new(FyroDB::Set(Box::new(SetInner::from_strings(s))))
   }

   #[inline]
   pub fn set_inner(s: SetInner) -> Self {
      Self::new(FyroDB::Set(Box::new(s)))
   }

   #[inline]
   pub fn zset(z: ZSetData) -> Self {
      Self::new(FyroDB::ZSet(Box::new(z)))
   }

   #[inline]
   pub fn json(j: JsonValue) -> Self {
      Self::new(FyroDB::Json(j.to_resp_string().into_boxed_str()))
   }

   #[inline]
   pub fn json_str(s: &str) -> Self {
      Self::new(FyroDB::Json(Box::from(s)))
   }

   #[inline]
   pub fn json_raw(s: String) -> Self {
      Self::new(FyroDB::Json(s.into_boxed_str()))
   }

   #[inline]
   pub fn stream(s: crate::storage::stream::StreamData) -> Self {
      Self::new(FyroDB::Stream(Box::new(s)))
   }

   #[cfg(feature = "expiration")]
   #[inline(always)]
   pub fn is_expired(&self) -> bool {
      self.is_expired_at(approx_now_ms())
   }

   #[cfg(not(feature = "expiration"))]
   #[inline(always)]
   pub const fn is_expired(&self) -> bool {
      false
   }

   /// Same test with a caller-supplied clock, so bulk scans pay one clock
   /// read instead of one per key.
   #[cfg(feature = "expiration")]
   #[inline(always)]
   pub fn is_expired_at(&self, now_ms: u64) -> bool {
      self.expires_ms().is_some_and(|v| now_ms >= v)
   }

   #[cfg(not(feature = "expiration"))]
   #[inline(always)]
   pub const fn is_expired_at(&self, _now_ms: u64) -> bool {
      false
   }

   #[cfg(feature = "expiration")]
   #[inline]
   pub fn is_expired_precise(&self) -> bool {
      self.is_expired_at(now_ms())
   }

   #[cfg(not(feature = "expiration"))]
   #[inline(always)]
   pub const fn is_expired_precise(&self) -> bool {
      false
   }

   #[cfg(feature = "expiration")]
   #[inline]
   pub fn ttl_ms(&self) -> Option<u64> {
      self
         .expires_ms()
         .and_then(|expires_ms| (now_ms() < expires_ms).then_some(expires_ms - now_ms()))
   }

   #[cfg(not(feature = "expiration"))]
   #[inline(always)]
   pub const fn ttl_ms(&self) -> Option<u64> {
      None
   }
}

const _: () = assert!(std::mem::size_of::<SmallStr>() == 24);
const _: () = assert!(std::mem::size_of::<FyroDB>() == 24);
#[cfg(feature = "expiration")]
const _: () = assert!(std::mem::size_of::<StoreValue>() == 32);
#[cfg(feature = "expiration")]
// 24-byte key + 8-byte state + 32-byte value: exactly one cache line.
const _: () = assert!(std::mem::size_of::<customhash::Entry<StoreValue>>() == 64);
#[cfg(feature = "expiration")]
const _: () = assert!(customhash::entry_size::<StoreValue>() == 64);
#[cfg(not(feature = "expiration"))]
const _: () = assert!(std::mem::size_of::<StoreValue>() == 24);

#[cfg(test)]
mod expiration_feature_tests {
   use super::*;

   #[test]
   fn persistent_values_have_no_expiry() {
      let mut value = StoreValue::with_expiry(FyroDB::String(SmallStr::new("value")), 0);
      let expires_ms: Option<u64> = value.expires_ms();
      assert_eq!(expires_ms, None);
      value.set_expires_ms(0);
      assert_eq!(value.expires_ms(), None);
      assert!(!value.is_expired_at(u64::MAX));
   }

   #[cfg(feature = "expiration")]
   #[test]
   fn deadline_is_stored_and_observed() {
      let mut value = StoreValue::with_expiry(FyroDB::String(SmallStr::new("value")), 10);
      assert_eq!(value.expires_ms(), Some(10));
      assert!(!value.is_expired_at(9));
      assert!(value.is_expired_at(10));
      value.set_expires_ms(20);
      assert_eq!(value.expires_ms(), Some(20));
      assert!(!value.is_expired_at(19));
      assert!(value.is_expired_at(20));
      value.set_expires_ms(0);
      assert_eq!(value.expires_ms(), None);
      assert!(!value.is_expired_at(u64::MAX));
      value.set_expires_ms(u64::MAX);
      assert_eq!(value.expires_ms(), Some(u64::MAX));
      assert!(!value.is_expired_at(u64::MAX - 1));
      assert!(value.is_expired_at(u64::MAX));
   }

   #[cfg(not(feature = "expiration"))]
   #[test]
   fn setter_rejects_deadline_when_disabled() {
      let mut value = StoreValue::string_str("value");
      value.set_expires_ms(10);
      assert_eq!(value.expires_ms(), None);
      assert!(matches!(&value.value, FyroDB::String(_)));
   }
}
