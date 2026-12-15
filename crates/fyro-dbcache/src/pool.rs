use crate::query::compute_fingerprint;
use crate::upstream::UpstreamConnection;
use parking_lot::Mutex;
use std::time::{Duration, Instant};

#[derive(Clone, PartialEq, Eq, Hash, Debug)]
pub struct PoolKey {
   pub user: String,
   pub database: String,
   // Hash of startup parameters that cannot be restored after session reset.
   pub params: u64,
}

impl PoolKey {
   pub fn from_startup(params: &[(String, String)], user: &str, database: &str) -> Self {
      let mut joined = String::new();
      for (key, value) in params {
         // PostgreSQL reads `user` and `database` exactly, and any other
         // spelling as a setting. `application_name` is added below.
         if key == "user" || key == "database" || key.eq_ignore_ascii_case("application_name") {
            continue;
         }
         joined.push_str(key);
         joined.push('=');
         joined.push_str(value);
         joined.push('\u{1f}');
      }
      // The name a session was opened with is its reset default, which `SET`
      // cannot replace: `RESET` and `DISCARD ALL` would hand a later client the
      // name of the first. So each name, and none, has sessions of its own.
      if let Some(name) = application_name(params) {
         joined.push_str("application_name=");
         joined.push_str(name);
         joined.push('\u{1f}');
      }
      Self {
         user: user.to_string(),
         database: database.to_string(),
         params: compute_fingerprint(&joined),
      }
   }
}

pub fn application_name(params: &[(String, String)]) -> Option<&str> {
   // The last one wins, as PostgreSQL applies settings in order.
   params
      .iter()
      .rfind(|(key, _)| key.eq_ignore_ascii_case("application_name"))
      .map(|(_, value)| value.as_str())
}

// Validates that session parameters can be restored before pooling.
pub fn startup_allows_pooling(params: &[(String, String)]) -> bool {
   params.iter().all(|(key, _)| {
      key == "user" || key == "database" || key.eq_ignore_ascii_case("application_name")
   })
}

#[derive(Debug, Clone, Copy)]
pub struct PoolLimits {
   pub max_idle: usize,
   pub idle_timeout: Duration,
}

impl Default for PoolLimits {
   fn default() -> Self {
      Self {
         max_idle: 10,
         idle_timeout: Duration::from_secs(60),
      }
   }
}

struct IdleConnection {
   key: PoolKey,
   connection: UpstreamConnection,
   idle_since: Instant,
   required_password: bool,
}

// Keeps authenticated upstream sessions alive across client connections.
pub struct UpstreamPool {
   limits: PoolLimits,
   // In the order they came back, oldest first, under one lock so that
   // `max_idle` bounds them all together, however many keys there are.
   idle: Mutex<Vec<IdleConnection>>,
}

impl UpstreamPool {
   pub fn new(limits: PoolLimits) -> Self {
      Self {
         limits,
         idle: Mutex::new(Vec::new()),
      }
   }

   // Takes a matching idle connection (LIFO order to keep hot connections active),
   // pinging it before handing it out if idle for too long. One opened in an
   // earlier context epoch is closed instead: its role may have been renamed
   // away from the key, and new defaults only reach new sessions.
   //
   // The epoch is asked for as late as there is to ask, after the connection has
   // been reset and pinged, since the poll that finds a role renamed advances it
   // at any time: one read earlier would let a connection through that the
   // detection has since condemned.
   pub fn checkout(
      &self,
      key: &PoolKey,
      require_passwordless: bool,
      live_epoch: impl Fn() -> u64,
   ) -> Option<UpstreamConnection> {
      loop {
         let candidate = {
            let now = Instant::now();
            let mut idle = self.idle.lock();
            let index = idle.iter().rposition(|slot| {
               &slot.key == key
                  && now.duration_since(slot.idle_since) <= self.limits.idle_timeout
                  && (!require_passwordless || !slot.required_password)
            })?;
            idle.remove(index)
         };
         let idle_since = candidate.idle_since;
         let mut connection = candidate.connection;
         if connection.context_epoch() != live_epoch() || connection.finish_reset().is_err() {
            continue;
         }
         if idle_since.elapsed() > Duration::from_secs(10) {
            // Long-idle sessions may have missed a configuration reload, so
            // their remembered context is not trusted; probe again.
            connection.set_baseline_context(None);
            if connection.ping().is_err() {
               continue;
            }
         }
         // After the reset and the ping, which take as long as the server does.
         if connection.context_epoch() != live_epoch() {
            continue;
         }
         return Some(connection);
      }
   }

   // Returns a session that was reset and is known to be idle. A full pool
   // gives up the one that has waited longest.
   pub fn checkin(&self, key: PoolKey, connection: UpstreamConnection) {
      if self.limits.max_idle == 0 {
         return;
      }
      let required_password = connection.required_password();
      let oldest = {
         let mut idle = self.idle.lock();
         let oldest = (idle.len() >= self.limits.max_idle).then(|| idle.remove(0));
         idle.push(IdleConnection {
            key,
            connection,
            idle_since: Instant::now(),
            required_password,
         });
         oldest
      };
      // Closed outside the lock.
      drop(oldest);
   }

   pub fn prune(&self) {
      self
         .idle
         .lock()
         .retain(|slot| slot.idle_since.elapsed() <= self.limits.idle_timeout);
   }

   pub fn idle_count(&self) -> usize {
      self.idle.lock().len()
   }
}

#[cfg(test)]
mod tests {
   use super::*;

   fn startup(entries: &[(&str, &str)]) -> Vec<(String, String)> {
      entries
         .iter()
         .map(|(key, value)| (key.to_string(), value.to_string()))
         .collect()
   }

   #[test]
   fn startup_parameters_decide_pooling() {
      assert!(startup_allows_pooling(&startup(&[
         ("user", "u"),
         ("database", "d")
      ])));
      assert!(startup_allows_pooling(&startup(&[
         ("user", "u"),
         ("database", "d"),
         ("application_name", "app")
      ])));
      assert!(!startup_allows_pooling(&startup(&[
         ("user", "u"),
         ("database", "d"),
         ("options", "-c search_path=other")
      ])));
      assert!(!startup_allows_pooling(&startup(&[
         ("user", "u"),
         ("client_encoding", "LATIN1")
      ])));
   }

   #[test]
   fn startup_parameters_are_read_as_postgres_reads_them() {
      let twice = startup(&[("application_name", "one"), ("Application_Name", "two")]);
      assert_eq!(application_name(&twice), Some("two"));
      // `Database` is no parameter to PostgreSQL, so it must not share a session
      // that was opened without it.
      let spelled = startup(&[("user", "u"), ("Database", "d")]);
      assert!(!startup_allows_pooling(&spelled));
      assert_ne!(
         PoolKey::from_startup(&spelled, "u", "d"),
         PoolKey::from_startup(&startup(&[("user", "u")]), "u", "d")
      );
   }

   #[test]
   fn idle_sessions_stay_within_the_limit_whatever_their_keys() {
      let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
      let url = format!(
         "postgres://{}/db?sslmode=disable",
         listener.local_addr().unwrap()
      );
      let pool = UpstreamPool::new(PoolLimits {
         max_idle: 3,
         idle_timeout: Duration::from_secs(60),
      });
      // Many names, and many roles, so that the keys differ in every way.
      let key = |name: usize| {
         PoolKey::from_startup(
            &startup(&[("application_name", &name.to_string())]),
            &format!("u{name}"),
            "d",
         )
      };
      for name in 0..40 {
         let connection = UpstreamConnection::connect(&url).unwrap();
         drop(listener.accept().unwrap());
         pool.checkin(key(name), connection);
         assert!(pool.idle_count() <= 3, "{}", pool.idle_count());
      }
      // The ones that came back last are the ones kept.
      assert!(pool.checkout(&key(0), false, || 0).is_none());
      assert!(pool.checkout(&key(39), false, || 0).is_some());
      assert_eq!(pool.idle_count(), 2);
   }

   #[test]
   fn pool_keys_follow_the_application_name() {
      let named =
         |name: &str| startup(&[("user", "u"), ("database", "d"), ("application_name", name)]);
      let (params_a, params_b) = (named("first"), named("second"));
      let key_a = PoolKey::from_startup(&params_a, "u", "d");
      assert_eq!(key_a, PoolKey::from_startup(&named("first"), "u", "d"));
      assert_ne!(key_a, PoolKey::from_startup(&params_b, "u", "d"));
      let unnamed = startup(&[("user", "u"), ("database", "d")]);
      assert_ne!(key_a, PoolKey::from_startup(&unnamed, "u", "d"));
      assert_eq!(application_name(&params_a), Some("first"));
      assert_eq!(application_name(&params_b), Some("second"));

      let with_options = PoolKey::from_startup(
         &startup(&[
            ("user", "u"),
            ("database", "d"),
            ("options", "-c search_path=other"),
         ]),
         "u",
         "d",
      );
      assert_ne!(key_a, with_options);
   }
}
