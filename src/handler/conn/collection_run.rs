//! Writes to one hash, list, set or HyperLogLog, and runs of the same such write to
//! different keys: one write epoch, and every key prefetched, for all of them.

use super::read_run::next_is_same_command;
use super::*;
use crate::commands::{hash, hll, list, set};
use smallvec::SmallVec;

/// Commands of a run, and the parts they may have in all.
const RUN: usize = 64;
const PARTS: usize = 4 * RUN;

type Handler = fn(&[&str], &Store, &mut Vec<u8>);

impl CmdId {
   /// Whether a run of the command notes the use of its keys, for `maxmemory`.
   #[inline]
   pub(super) fn is_noted_run(self, parts: usize) -> bool {
      self != CmdId::JsonGet && self.fits_read_run(parts)
         || self.is_collection_write(parts)
         || self != CmdId::JsonSet && self.is_write_run_candidate()
   }

   /// Whether the command, of `parts` parts, is one that `write_collection` runs.
   #[inline(always)]
   pub(super) fn is_collection_write(self, parts: usize) -> bool {
      match self {
         CmdId::Lpop | CmdId::Rpop | CmdId::Spop => parts == 2,
         CmdId::Hincrby | CmdId::Hsetnx | CmdId::Lset => parts == 4,
         CmdId::Hset => parts >= 4 && parts.is_multiple_of(2),
         CmdId::Hdel | CmdId::Sadd | CmdId::Srem | CmdId::Lpush | CmdId::Rpush | CmdId::Pfadd => {
            parts >= 3
         }
         _ => false,
      }
   }

   /// These take any bytes in every argument; see `commands::binary`.
   #[inline]
   pub(super) fn collection_handler(self) -> Handler {
      match self {
         CmdId::Hset => hash::hset,
         CmdId::Hsetnx => hash::hsetnx,
         CmdId::Hdel => hash::hdel,
         CmdId::Hincrby => hash::hincrby,
         CmdId::Sadd => set::sadd,
         CmdId::Srem => set::srem,
         CmdId::Spop => set::spop,
         CmdId::Lpush => list::lpush,
         CmdId::Rpush => list::rpush,
         CmdId::Lpop => list::lpop,
         CmdId::Rpop => list::rpop,
         CmdId::Lset => list::lset,
         CmdId::Pfadd => hll::pfadd,
         _ => unreachable!("not a collection write"),
      }
   }
}

/// Runs the command and logs what it changed, going by the reply.
#[inline]
pub(super) fn run_one(handler: Handler, parts: &[&str], store: &Store, out: &mut Vec<u8>) -> bool {
   let before = (parts.len() == 4
      && store.replication.get().is_some()
      && !crate::storage::persistence::aof::enabled()
      && ["HSET", "ZADD", "LSET"]
         .iter()
         .any(|name| parts[0].eq_ignore_ascii_case(name)))
   .then(|| store.write_count())
   .flatten();
   let start = out.len();
   handler(parts, store, out);
   // A reply over the output limit is left out, but what it answers was done.
   let done = out.get(start) != Some(&b'-');
   if done && store.has_replication() && out[start..] != *crate::utils::resp::NIL {
      let reply = &out[start..];
      if let Some(before) = before
         && matches!(reply, crate::utils::resp::ZERO | crate::utils::resp::OK)
         && store.record_collection_edit(parts, before)
      {
         return done;
      }
      crate::handler::dispatch::record_collection_change(store, parts);
   }
   done
}

/// Notes the use of the key, the only one of a run.
#[inline]
pub(super) fn note_run_key(conn: &Conn<'_>, raw: &[(*const u8, usize)]) {
   if conn.store.tracks_use() {
      conn.store.note_use(unsafe { part_bytes(raw[1]) });
   }
}

/// `raw` is an `id.is_collection_write`.
pub(super) fn write_collection(
   store: &Store,
   id: CmdId,
   raw: &[(*const u8, usize)],
   out: &mut Vec<u8>,
) {
   let handler = id.collection_handler();
   let mut stack = [""; 8];
   if let Some(parts) = stack.get_mut(..raw.len()) {
      for (part, &raw) in parts.iter_mut().zip(raw) {
         *part = part_key(raw);
      }
      run_one(handler, parts, store, out);
   } else {
      let parts: Vec<&str> = raw.iter().map(|&part| part_key(part)).collect();
      run_one(handler, &parts, store, out);
   }
}

/// Runs `raw`, an `id.is_collection_write`, and those after it that are the same command.
#[inline]
pub(super) fn dispatch_collection_run<const CLUSTER: bool>(
   conn: &mut Conn<'_>,
   id: CmdId,
   raw: &[(*const u8, usize)],
) {
   if raw.len() <= 8 && next_is_same_command(conn, raw) {
      dispatch_run::<CLUSTER>(conn, id, raw);
   } else {
      note_run_key(conn, raw);
      write_collection(conn.store, id, raw, &mut conn.parser.wbuf);
   }
}

#[inline(never)]
fn dispatch_run<const CLUSTER: bool>(conn: &mut Conn<'_>, id: CmdId, raw: &[(*const u8, usize)]) {
   // They stay on the stack, and are not cleared for a run that is shorter.
   let mut parts: SmallVec<[&str; PARTS]> = SmallVec::new();
   let mut keys: SmallVec<[&[u8]; RUN]> = SmallVec::new();
   // Where the parts and the frame of each command end.
   let mut ends: SmallVec<[(usize, usize); RUN]> = SmallVec::new();
   let coalesces = !CLUSTER && (id.is_queue() || id.is_write_run_candidate());
   let mut twice;
   let mut frame = raw;
   loop {
      for &part in frame {
         parts.push(part_key(part));
      }
      // SAFETY: frames stay in the read buffer until the run is answered.
      let key = unsafe { part_bytes(frame[1]) };
      twice = coalesces && keys.len() > 1 && keys.last() == Some(&key);
      keys.push(key);
      ends.push((parts.len(), conn.parser.pos));
      if twice || keys.len() == RUN || conn.parser.pos >= conn.parser.filled {
         break;
      }
      let start = conn.parser.pos;
      match conn.parser.parse_one() {
         ParseResult::Complete => {
            frame = &conn.parser.parts_raw;
            let fits = frame.len() <= PARTS - parts.len()
               && id.is_collection_write(frame.len())
               && cmd_id(unsafe { part_bytes(frame[0]) }) == id
               && (!CLUSTER || conn.serves(unsafe { part_bytes(frame[1]) }));
            if !fits {
               conn.parser.pos = start;
               break;
            }
         }
         ParseResult::Incomplete => break,
         ParseResult::Error => {
            conn.parser.pos = start;
            break;
         }
      }
   }
   let mut count = keys.len();
   if twice {
      // Commands on one key in a row have a faster way, which starts at the first.
      count -= 2;
      conn.parser.rewind(ends[count - 1].1);
   }

   let most = flush_at(conn);
   let store: &Store = conn.store;
   if count > 1 {
      let mut hashes = [0u64; RUN];
      let mut tables = [std::ptr::null(); RUN];
      let mut entries = [std::ptr::null(); RUN];
      store.prefetch_slots_write(&keys[..count], &mut hashes[..count], &mut tables[..count]);
      store.probe_and_prefetch_entries_write(
         &tables[..count],
         &hashes[..count],
         &mut entries[..count],
      );
      if store.tracks_use() {
         store.note_use_of(&hashes[..count]);
      }
   } else if store.tracks_use() {
      store.note_use(keys[0]);
   }
   let out = &mut conn.parser.wbuf;
   let push = matches!(id, CmdId::Lpush | CmdId::Rpush);
   let handler: Handler = match id {
      CmdId::Lpush => list::lpush_unsignalled,
      CmdId::Rpush => list::rpush_unsignalled,
      _ => id.collection_handler(),
   };
   let command = |i: usize| {
      let from = if i == 0 { 0 } else { ends[i - 1].0 };
      &parts[from..ends[i].0]
   };
   let mut pushed = 0u64;
   let mut done = 0;
   // Evicting keys between two commands can take a while, which would hold up readers.
   let epoch = (!store.limits_memory()).then(|| store.data.write_epoch());
   while done < count {
      // The caller refuses commands without room, and sends long replies between them.
      let full = store.at_key_capacity() || out.len() >= most;
      if done != 0 && (full || crate::utils::resp::ReplyCap::overflowed()) {
         conn.parser.rewind(ends[done - 1].1);
         break;
      }
      pushed |= u64::from(run_one(handler, command(done), store, out)) << done;
      done += 1;
   }
   drop(epoch);
   if push {
      let pushes = (0..done).filter(|i| pushed >> i & 1 != 0).map(command);
      store
         .blocking
         .signal_each(pushes.map(|parts| (parts[1], parts.len() - 2)));
   }
}

#[cfg(test)]
mod tests {
   use crate::handler::conn::sock::tests::{frame, join_cluster, run};
   use crate::storage::store::Store;
   use std::sync::Arc;
   use std::sync::atomic::{AtomicUsize, Ordering};

   fn command(text: &str) -> Vec<u8> {
      frame(&text.split(' ').map(str::as_bytes).collect::<Vec<_>>())
   }

   fn new_store(replicated: bool) -> Arc<Store> {
      let mut store = Store::with_config_workers(2, usize::MAX, 2);
      if replicated {
         store.replication = crate::cluster::ReplicationCoordinator::new(4096).into();
      }
      seeded(store)
   }

   fn seeded(store: Store) -> Arc<Store> {
      let store = Arc::new(store);
      for i in 0..4 {
         let long = "x".repeat(40);
         let seeds = [
            format!("HSET h{i} f 1 g {long} n 9223372036854775807"),
            format!("RPUSH l{i} a b c {long} 5"),
            format!("SADD s{i} 1 -22 333 1000000000 0"),
            format!("SADD w{i} m {long} 7x"),
            format!("SADD one{i} m"),
            format!("SET t{i} text"),
            format!("PFADD p{i} a"),
            format!("JSON.SET j{i} $ {{\"a\":12,\"b\":\"s\",\"c\":[1.50,null],\"d\":\"\\n\"}}"),
            format!("HSET old{i} f 1"),
            format!("PEXPIRE old{i} 1"),
         ];
         let (_, replies) = run(
            &store,
            seeds.iter().flat_map(|text| command(text)).collect(),
         );
         assert!(!replies.contains(&b'-'));
         let items: Vec<String> = (0..300).map(|n| n.to_string()).collect();
         let items: Vec<&str> = items.iter().map(String::as_str).collect();
         let (list, set) = (format!("L{i}"), format!("S{i}"));
         store.rpush(&list, &items).unwrap();
         store.sadd(&set, &["a"]).unwrap();
         store.sadd(&set, &items).unwrap();
         store.record_current_value(&list);
         store.record_current_value(&set);
      }
      std::thread::sleep(std::time::Duration::from_millis(30));
      crate::storage::value::tick_clock();
      store
   }

   const COMMANDS: &[&str] = &[
      "HSET K f 2",
      "HSET K f 2 z 3",
      "HSET K f 2 z",
      "HSETNX K f 2",
      "HSETNX K q 2",
      "HDEL K f",
      "HDEL K f g n nope",
      "HINCRBY K f 5",
      "HINCRBY K g 5",
      "HINCRBY K n 1",
      "HINCRBY K f x",
      "SADD K 5",
      "SADD K m 5 5",
      "SREM K 1",
      "SREM K m 7x 1 -22 333 0 1000000000",
      "LPUSH K v",
      "RPUSH K v w",
      "LPOP K",
      "RPOP K",
      "LSET K 0 new",
      "LSET K 99 new",
      "LSET K x new",
      "PFADD K a",
      "PFADD K b c",
      "HGET K f",
      "HMGET K f nope g",
      "HGETALL K",
      "HEXISTS K g",
      "HLEN K",
      "SMEMBERS K",
      "SISMEMBER K 333",
      "SCARD K",
      "LRANGE K 0 -1",
      "LRANGE K 120 -3",
      "LRANGE K -2 1",
      "LRANGE K x 1",
      "LINDEX K 1",
      "LINDEX K -200",
      "LINDEX K 2x",
      "LLEN K",
      "JSON.GET K $",
      "JSON.GET K .a",
      "JSON.GET K $.b",
      "JSON.GET K $.c",
      "JSON.GET K $.d",
      "JSON.GET K $.none",
      "JSON.SET K $ {\"a\":2}",
      "JSON.SET K . {\"a\":3}",
      "JSON.SET K $ {bad",
   ];

   fn keys() -> Vec<String> {
      let kinds = [
         "h",
         "l",
         "s",
         "w",
         "one",
         "t",
         "p",
         "j",
         "old",
         "L",
         "S",
         "a:new:key:of:some:length",
      ];
      (0..4)
         .flat_map(|i| kinds.iter().map(move |kind| format!("{kind}{i}")))
         .collect()
   }

   /// The members of a large set come in another order from each store.
   fn sorted(mut replies: Vec<u8>, command: &str) -> Vec<u8> {
      if command.starts_with("SMEMBERS") {
         replies.sort_unstable();
      }
      replies
   }

   /// The replies to commands with another one after each, so that none makes a run.
   fn run_alone(store: &Arc<Store>, wire: &[Vec<u8>]) -> Vec<u8> {
      let ping = command("PING");
      let wire = wire.iter().flat_map(|one| [&one[..], &ping].concat());
      without_pongs(&run(store, wire.collect()).1)
   }

   fn without_pongs(replies: &[u8]) -> Vec<u8> {
      let text = unsafe { std::str::from_utf8_unchecked(replies) };
      text.replace("+PONG\r\n", "").into_bytes()
   }

   fn contents(store: &Arc<Store>) -> [Vec<u8>; 6] {
      [
         "HGETALL K",
         "SMEMBERS K",
         "LRANGE K 0 -1",
         "GET K",
         "JSON.GET K",
         "PFCOUNT K",
      ]
      .map(|read| sorted(run_alone(store, &for_keys(read, keys().iter())), read))
   }

   fn for_keys<'a>(text: &str, keys: impl Iterator<Item = &'a String>) -> Vec<Vec<u8>> {
      keys
         .map(|key| command(&text.replacen('K', key, 1)))
         .collect()
   }

   /// The two on `b` have a run of their own, which leaves one for `a`.
   #[test]
   fn a_run_cut_to_one_command_notes_the_use_of_its_key() {
      use crate::storage::store::Policy;
      let store = Arc::new(Store::with_config_workers(2, usize::MAX, 2));
      store.set_maxmemory(1 << 40, Policy::AllkeysLru, 5);
      std::thread::sleep(std::time::Duration::from_millis(40));
      store.eviction_tick();
      let wire = ["HSET a f 1", "HSET b f 1", "HSET b f 1 g 2 h 3 i 4 j 5"].map(command);
      assert_eq!(run(&store, wire.concat()).1, b":1\r\n:1\r\n:4\r\n");
      assert_eq!(store.last_use_of("a"), store.last_use_of("b"));
      assert_ne!(store.last_use_of("a"), store.last_use_of("c"));
   }

   /// A pipeline has to answer and change what its commands do one by one, also in a
   /// transaction, and a replica has to end up with the same data.
   #[test]
   fn runs_do_what_their_commands_do_alone() {
      let keys = keys();
      for text in COMMANDS {
         let twice = keys.iter().chain(keys.iter().rev());
         let mut wire = for_keys(
            text,
            twice
               .chain([&keys[1]; 4])
               .chain([&keys[11]; 4])
               .chain(&keys),
         );
         let alone = new_store(false);
         let expected = sorted(run_alone(&alone, &wire), text);
         // Another command in between, and a run of the shortest length after it.
         wire.insert(70, command("PING"));
         wire.insert(73, command("PING"));
         let batched = new_store(true);
         let (ok, replies) = run(&batched, wire.concat());
         let replies = sorted(without_pongs(&replies), text);
         assert!(ok);
         assert!(
            replies == expected,
            "{text}: {}\n{}",
            String::from_utf8_lossy(&replies),
            String::from_utf8_lossy(&expected)
         );
         let mut clustered = Store::with_config_workers(2, usize::MAX, 2);
         join_cluster(&mut clustered, 16383);
         let clustered = seeded(clustered);
         let (ok, replies) = run(&clustered, wire.concat());
         let replies = sorted(without_pongs(&replies), text);
         assert!(ok && replies == expected, "{text}: in a cluster");

         let data = contents(&alone);
         assert!(contents(&clustered) == data, "{text}: in a cluster");
         assert!(contents(&batched) == data, "{text}");

         let replica = Arc::new(Store::with_config(2, usize::MAX));
         for record in batched.replication.get().unwrap().replay_from(0).unwrap() {
            replica.apply_replica_mutation(&record).unwrap();
         }
         assert!(contents(&replica) == data, "{text}: replica");

         let atomic = new_store(false);
         let queued = [command("MULTI"), wire.concat(), command("EXEC")].concat();
         let (_, replies) = run(&atomic, queued);
         let replies = without_pongs(&replies);
         let expected = [format!("*{}\r\n", wire.len()).as_bytes(), &expected].concat();
         // A command that is refused as it is queued has the transaction refused.
         if !replies.windows(9).any(|w| w == b"EXECABORT") {
            let same = replies.ends_with(&expected);
            assert!(same || text.starts_with("SMEMBERS"), "{text}: transaction");
            assert!(contents(&atomic) == data, "{text}: transaction");
         }
      }
   }

   #[test]
   fn popped_members_are_popped_once_and_from_replicas_too() {
      let store = new_store(true);
      let pops = keys()
         .iter()
         .flat_map(|key| command(&format!("SPOP {key}")))
         .collect();
      let (_, replies) = run(&store, pops);
      let count = |reply: &[u8]| replies.windows(reply.len()).filter(|w| *w == reply).count();
      assert_eq!(count(b"-WRONGTYPE"), 4 * 6);
      assert_eq!(count(b"$-1\r\n"), 4 * 2);
      let replica = Arc::new(Store::with_config(2, usize::MAX));
      for record in store.replication.get().unwrap().replay_from(0).unwrap() {
         replica.apply_replica_mutation(&record).unwrap();
      }
      for (key, left) in [("s0", 4), ("w1", 2), ("one2", 0), ("S3", 300)] {
         assert_eq!(store.scard(key), Ok(left), "{key}");
         assert_eq!(replica.scard(key), Ok(left), "{key}");
      }
      assert!(!store.exists("one2") && !replica.exists("one2"));
   }

   #[test]
   fn a_run_stops_at_the_key_limit() {
      let store = Arc::new(Store::with_config_workers(2, 100, 2));
      let wire: Vec<u8> = (0..400)
         .flat_map(|i| command(&format!("SADD k{i} m")))
         .collect();
      let alone = Arc::new(Store::with_config_workers(2, 100, 2));
      let expected: Vec<u8> = (0..400)
         .flat_map(|i| run(&alone, command(&format!("SADD k{i} m"))).1)
         .collect();
      assert!(expected.windows(4).any(|w| w == b"-OOM"));
      assert!(run(&store, wire).1 == expected);
      assert_eq!(store.dbsize(), alone.dbsize());
   }

   #[test]
   fn a_run_of_pushes_wakes_the_clients_of_every_key_pushed_to() {
      struct Woken(AtomicUsize);
      impl crate::storage::blocking::Wake for Woken {
         fn wake_retry(&self, token: usize, _: u64) {
            self.0.fetch_or(1 << token, Ordering::Relaxed);
         }
      }
      let store = new_store(false);
      let woken = Arc::new(Woken(AtomicUsize::new(0)));
      for (token, key) in ["q0", "q1", "t0", "q3", "quiet"].iter().enumerate() {
         let waiter = crate::storage::blocking::Waiter {
            wake: woken.clone(),
            token,
            uid: token as u64,
         };
         store.blocking.register(&[key.to_string()], &waiter);
      }
      let pushes = ["q0", "q1", "t0", "q3"]
         .iter()
         .flat_map(|key| command(&format!("LPUSH {key} v")))
         .collect();
      run(&store, pushes);
      assert_eq!(woken.0.load(Ordering::Relaxed), 0b1011);
   }

   /// `HELLO 3` changes the form of replies, not which command gets which.
   #[test]
   fn runs_answer_resp3_clients_as_their_commands_do_alone() {
      let keys = keys();
      let extra = [
         "ZSCORE K m",
         "ZRANK K m",
         "TTL K",
         "SETNX K v",
         "GETSET K v",
         "INCR K",
      ];
      for text in COMMANDS.iter().chain(&extra) {
         let wire = for_keys(text, keys.iter().chain(keys.iter().rev()));
         let hello = command("HELLO 3");
         let replies = |separate: bool| {
            let store = new_store(false);
            let _ = run(
               &store,
               [command("ZADD S0 2 m"), command("ZADD zz 2.5 m")].concat(),
            );
            let ping = if separate {
               command("PING")
            } else {
               Vec::new()
            };
            let all: Vec<u8> = wire
               .iter()
               .flat_map(|one| [&one[..], &ping].concat())
               .collect();
            sorted(
               without_pongs(&run(&store, [&hello[..], &all].concat()).1),
               text,
            )
         };
         assert!(replies(false) == replies(true), "{text}");
      }
   }
}
