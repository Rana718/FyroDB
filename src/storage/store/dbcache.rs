use super::Store;
use fyro_dbcache::DbCacheStorage;

impl DbCacheStorage for Store {
   fn get(&self, key: &str) -> Option<String> {
      let _guard = self.command_guard(usize::MAX);
      self.get(key)
   }

   fn set(&self, key: &str, value: &str, ttl_ms: u64) {
      let _guard = self.command_guard(usize::MAX);
      #[cfg(not(feature = "expiration"))]
      if ttl_ms > 0 {
         self.del(key);
         return;
      }
      let expires_ms = if ttl_ms > 0 {
         crate::storage::value::now_ms() + ttl_ms
      } else {
         0
      };
      self.set_string(key, value, expires_ms);
   }

   fn del(&self, key: &str) -> bool {
      let _guard = self.command_guard(usize::MAX);
      self.del(key)
   }

   fn exists(&self, key: &str) -> bool {
      let _guard = self.command_guard(usize::MAX);
      self.exists(key)
   }

   fn get_with_expiry(&self, key: &str) -> Option<(String, u64)> {
      let _guard = self.command_guard(usize::MAX);
      self
         .data
         .get_locked(key, |val| {
            if val.is_expired() {
               return None;
            }
            let value = val.value.as_string()?.to_string();
            Some((value, val.expires_ms().unwrap_or(0)))
         })
         .flatten()
   }

   fn scan_prefix(&self, prefix: &str) -> Vec<(String, Option<String>)> {
      let _guard = self.command_guard(usize::MAX);
      let mut entries = Vec::new();
      self.data.for_each(|key, val| {
         if !key.starts_with(prefix) || val.is_expired() {
            return;
         }
         let value = val.value.as_string().map(|s| s.to_string());
         entries.push((key.to_string(), value));
      });
      entries
   }

   fn is_local(&self) -> bool {
      true
   }
}

#[cfg(all(test, not(feature = "expiration")))]
mod tests {
   use super::*;

   #[test]
   fn ttl_cache_write_does_not_leave_a_stale_value() {
      let store = Store::new();
      DbCacheStorage::set(&store, "cache:key", "old", 0);
      assert_eq!(
         DbCacheStorage::get(&store, "cache:key").as_deref(),
         Some("old")
      );
      DbCacheStorage::set(&store, "cache:key", "new", 1000);
      assert_eq!(DbCacheStorage::get(&store, "cache:key"), None);
   }
}
