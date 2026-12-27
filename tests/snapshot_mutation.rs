//! Every byte of a snapshot or log damaged in turn: loading answers or refuses, and
//! never panics (on any thread), hangs or asks for memory the file cannot fill.

use fyro_db::storage::persistence::aof;
use fyro_db::storage::rdb;
use fyro_db::storage::store::Store;
use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant};

/// Largest request a damaged file of a few KB may cause, far above what loading needs.
const LARGEST_REQUEST: usize = 48 << 20;
/// Commands on what was loaded keep their own limits; a Bloom layer may take 128 MB.
const LARGEST_IN_USE: usize = 136 << 20;

struct Guarded;

static LARGEST: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Guarded {
   unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
      LARGEST.fetch_max(layout.size(), Ordering::Relaxed);
      // A refused request aborts the process, as it would without this limit.
      if layout.size() > 8 << 30 {
         return std::ptr::null_mut();
      }
      unsafe { System.alloc(layout) }
   }

   unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
      unsafe { System.dealloc(ptr, layout) }
   }

   unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
      LARGEST.fetch_max(layout.size(), Ordering::Relaxed);
      if layout.size() > 8 << 30 {
         return std::ptr::null_mut();
      }
      unsafe { System.alloc_zeroed(layout) }
   }

   unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
      LARGEST.fetch_max(size, Ordering::Relaxed);
      if size > 8 << 30 {
         return std::ptr::null_mut();
      }
      unsafe { System.realloc(ptr, layout, size) }
   }
}

#[global_allocator]
static ALLOC: Guarded = Guarded;

static PANICS: Mutex<Vec<String>> = Mutex::new(Vec::new());
static BEATS: AtomicU64 = AtomicU64::new(0);
/// The pool, the panic list and the request size are shared by the whole process.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

fn guard() -> impl Drop {
   static ONCE: Once = Once::new();
   let lock = ONE_AT_A_TIME
      .lock()
      .unwrap_or_else(std::sync::PoisonError::into_inner);
   ONCE.call_once(|| {
      std::panic::set_hook(Box::new(|info| {
         eprintln!("{info}");
         PANICS.lock().unwrap().push(info.to_string());
      }));
      std::thread::spawn(|| {
         let (mut last, mut since) = (u64::MAX, Instant::now());
         loop {
            std::thread::sleep(Duration::from_millis(500));
            let now = BEATS.load(Ordering::Relaxed);
            if now != last {
               (last, since) = (now, Instant::now());
            } else if !now.is_multiple_of(2) && since.elapsed() > Duration::from_secs(60) {
               eprintln!("a damaged file kept the loader busy for a minute");
               std::process::abort();
            }
         }
      });
   });
   LARGEST.store(0, Ordering::Relaxed);
   PANICS.lock().unwrap().clear();
   lock
}

fn run(store: &Arc<Store>, parts: &[&[u8]]) -> Vec<u8> {
   let mut out = Vec::new();
   let text: Vec<&str> = parts
      .iter()
      .map(|p| std::str::from_utf8(p).unwrap())
      .collect();
   fyro_db::commands::execute(&text, store, &mut out);
   out
}

fn line(store: &Arc<Store>, command: &str) -> Vec<u8> {
   run(
      store,
      &command.split(' ').map(str::as_bytes).collect::<Vec<_>>(),
   )
}

fn new_store() -> Arc<Store> {
   Arc::new(Store::with_config(1, usize::MAX))
}

fn filled(commands: &[&str]) -> Arc<Store> {
   let store = new_store();
   for command in commands {
      let reply = line(&store, command);
      assert_ne!(
         reply[0],
         b'-',
         "{command}: {}",
         String::from_utf8_lossy(&reply)
      );
   }
   store
}

const DIMS: usize = 4;

fn vector(i: usize) -> Vec<u8> {
   (0..DIMS)
      .flat_map(|d| ((i * 7 + d * 3) as f32 + 0.5).to_le_bytes())
      .collect()
}

fn set_vector(store: &Arc<Store>, key: &str, i: usize) {
   let mut out = Vec::new();
   fyro_db::commands::hash::hset_raw(key, &[(b"v", &vector(i)), (b"t", b"word")], store, &mut out);
   assert_ne!(out[0], b'-');
}

/// An index over a few documents whose graph is built, so the snapshot holds it.
fn indexed(algorithm: &str, quant: &str, docs: usize) -> Arc<Store> {
   let store = new_store();
   let extra = if algorithm == "HNSW" {
      format!("8 QUANTIZATION {quant}")
   } else {
      "6".into()
   };
   let create = format!(
      "FT.CREATE idx ON HASH PREFIX 1 d: SCHEMA t TEXT n NUMERIC g TAG v VECTOR {algorithm} {extra} TYPE FLOAT32 DIM {DIMS} DISTANCE_METRIC L2"
   );
   for i in 0..docs {
      set_vector(&store, &format!("d:{i}"), i);
   }
   let reply = line(&store, &create);
   assert_eq!(reply, b"+OK\r\n", "{}", String::from_utf8_lossy(&reply));
   let deadline = Instant::now() + Duration::from_secs(20);
   while store
      .search_state()
      .graphs_for_snapshot()
      .iter()
      .all(|g| g.2.len() < docs)
   {
      assert!(Instant::now() < deadline, "the graph was not built");
      std::thread::sleep(Duration::from_millis(5));
   }
   store
}

/// One small store for each kind of record.
fn samples() -> Vec<(&'static str, Arc<Store>)> {
   let one = |name, commands: &[&str]| (name, filled(commands));
   vec![
      one("string", &["SET k hello"]),
      one("volatile", &["SET k hello EX 1000"]),
      one("expired", &["SET k hello PX 1"]),
      one("hash", &["HSET k f 1 g 2"]),
      one("hash ttl", &["HSET k f 1 g 2", "HEXPIRE k 1000 FIELDS 1 f"]),
      one("list", &["RPUSH k a b c"]),
      one("set", &["SADD k x y"]),
      one("integer set", &["SADD k 1 2 3"]),
      one("sorted set", &["ZADD k 1 a 2.5 b -inf c"]),
      one("json", &["JSON.SET k $ {\"a\":[1,2,{\"b\":null}]}"]),
      one("stream", &["XADD k 1-0 f v", "XADD k 2-0 f v g w"]),
      one(
         "stream groups",
         &[
            "XADD k 1-0 f v",
            "XADD k 2-0 f v",
            "XGROUP CREATE k g 0",
            "XREADGROUP GROUP g c COUNT 1 STREAMS k >",
         ],
      ),
      one(
         "stream nacks",
         &[
            "XADD k 1-0 f v",
            "XGROUP CREATE k g 0",
            "XREADGROUP GROUP g c COUNT 1 STREAMS k >",
            "XNACK k g c 1-0",
         ],
      ),
      one("hyperloglog", &["PFADD k a b"]),
      one("bloom", &["BF.RESERVE k 0.01 10", "BF.ADD k a"]),
      one("cuckoo", &["CF.RESERVE k 8", "CF.ADD k a"]),
      one("count-min", &["CMS.INITBYDIM k 4 2", "CMS.INCRBY k a 1"]),
      one("top-k", &["TOPK.RESERVE k 2", "TOPK.ADD k a b"]),
      one(
         "vector set",
         &["VADD k VALUES 2 1 0 e1", "VADD k VALUES 2 0 1 e2"],
      ),
      one(
         "quantized vector set",
         &["VADD k VALUES 2 1 0 e1 Q8", "VADD k VALUES 2 0 1 e2 Q8"],
      ),
      one("semantic cache", &["AI.CACHE.STORE t m prompt answer"]),
      one(
         "json index",
         &["FT.CREATE idx ON JSON PREFIX 1 d: SCHEMA t TEXT n NUMERIC g TAG"],
      ),
   ]
}

fn graphs() -> Vec<(&'static str, Arc<Store>)> {
   vec![
      ("hnsw graph", indexed("HNSW", "NONE", 6)),
      ("int8 graph", indexed("HNSW", "INT8", 6)),
      ("rabitq graph", indexed("HNSW", "RABITQ", 6)),
      ("flat graph", indexed("FLAT", "", 3)),
   ]
}

fn scratch(name: &str) -> PathBuf {
   std::env::temp_dir().join(format!(
      "fyro-mutation-{}-{}",
      name.replace(' ', "_"),
      std::process::id()
   ))
}

/// The snapshot in the last format without a checksum.
fn snapshot(store: &Arc<Store>, file: &Path) -> Vec<u8> {
   rdb::save(store, file.to_str().unwrap()).unwrap();
   let mut bytes = std::fs::read(file).unwrap();
   bytes.truncate(bytes.len() - 4);
   bytes[4] = 4;
   bytes
}

/// What may still answer after a load that accepted a damaged file.
const PROBES: &[&str] = &[
   "GET k",
   "STRLEN k",
   "APPEND k x",
   "INCR k",
   "SETRANGE k 2 zz",
   "GETRANGE k 0 -1",
   "BITCOUNT k",
   "TTL k",
   "PTTL k",
   "EXPIRETIME k",
   "PEXPIRETIME k",
   "OBJECT ENCODING k",
   "TYPE k",
   "EXISTS k",
   "COPY k k2 REPLACE",
   "HGETALL k",
   "HTTL k FIELDS 1 f",
   "HPTTL k FIELDS 1 f",
   "HPEXPIRETIME k FIELDS 1 f",
   "HINCRBY k f 1",
   "HSET k new 1",
   "HDEL k f",
   "HLEN k",
   "HSCAN k 0",
   "LRANGE k 0 -1",
   "LPUSH k z",
   "RPOP k",
   "LINSERT k BEFORE a q",
   "LLEN k",
   "SMEMBERS k",
   "SADD k 9",
   "SREM k x",
   "SCARD k",
   "SSCAN k 0",
   "ZRANGE k 0 -1 WITHSCORES",
   "ZADD k 5 new",
   "ZINCRBY k 1 a",
   "ZRANK k a",
   "ZCOUNT k -inf +inf",
   "ZPOPMIN k",
   "ZSCAN k 0",
   "ZRANGEBYSCORE k -inf +inf",
   "ZREM k b",
   "JSON.GET k",
   "JSON.ARRLEN k $.a",
   "JSON.SET k $.z 1",
   "JSON.NUMINCRBY k $.z 1",
   "JSON.TYPE k $",
   "JSON.OBJKEYS k $",
   "XRANGE k - +",
   "XREVRANGE k + -",
   "XLEN k",
   "XINFO STREAM k FULL",
   "XINFO GROUPS k",
   "XINFO CONSUMERS k g",
   "XPENDING k g",
   "XPENDING k g - + 10",
   "XADD k * f v",
   "XREADGROUP GROUP g c COUNT 9 STREAMS k >",
   "XREADGROUP GROUP g c COUNT 9 STREAMS k 0",
   "XCLAIM k g d 0 1-0",
   "XAUTOCLAIM k g c 0 0",
   "XACK k g 1-0",
   "XDEL k 1-0",
   "XTRIM k MAXLEN 1",
   "XSETID k 99-0",
   "PFCOUNT k",
   "PFADD k z",
   "PFMERGE k3 k",
   "BF.EXISTS k a",
   "BF.ADD k q",
   "BF.INFO k",
   "BF.CARD k",
   "BF.MADD k r s t",
   "CF.EXISTS k a",
   "CF.ADD k q",
   "CF.COUNT k a",
   "CF.DEL k a",
   "CF.INFO k",
   "CMS.QUERY k a",
   "CMS.INCRBY k a 5",
   "CMS.INFO k",
   "TOPK.LIST k WITHCOUNT",
   "TOPK.ADD k q",
   "TOPK.INCRBY k q 3",
   "TOPK.QUERY k a",
   "TOPK.INFO k",
   "VSIM k VALUES 2 1 1",
   "VADD k VALUES 2 1 1 q",
   "VINFO k",
   "VCARD k",
   "VEMB k e1",
   "VLINKS k e1",
   "VREM k e1",
   "AI.CACHE.LOOKUP t m prompt",
   "AI.CACHE.STORE t m another answer",
   "FT.INFO idx",
   "FT._LIST",
   "KEYS *",
   "DBSIZE",
   "DEL k",
];

fn use_it(store: &Arc<Store>, probes: &[&str]) {
   for probe in probes {
      line(store, probe);
   }
}

/// Searches, changes and drops the restored index. The first search builds a missing
/// graph; `rebuild_missing` would leave a thread behind that keeps every store alive.
fn use_graph(store: &Arc<Store>) {
   let q: Vec<u8> = (0..DIMS).flat_map(|_| 1.5f32.to_le_bytes()).collect();
   for step in 0..3 {
      for text in ["*", "@t:word", "*=>[KNN 3 @v $q]"] {
         let mut out = Vec::new();
         // The blob is not UTF-8; its four floats are passed as they are.
         let q = unsafe { std::str::from_utf8_unchecked(&q) };
         let parts = [
            "FT.SEARCH",
            "idx",
            text,
            "PARAMS",
            "2",
            "q",
            q,
            "DIALECT",
            "2",
         ];
         fyro_db::commands::execute(&parts, store, &mut out);
      }
      match step {
         0 => (0..3).for_each(|i| set_vector(store, &format!("d:new{i}"), 20 + i)),
         _ => drop(line(store, "DEL d:1 d:new1")),
      }
   }
   line(store, "FT.INFO idx");
   line(store, "FT.DROPINDEX idx");
}

fn note_request(
   failures: &mut BTreeMap<String, String>,
   name: &str,
   doing: &str,
   limit: usize,
   what: &dyn Fn() -> String,
) {
   let largest = LARGEST.swap(0, Ordering::Relaxed);
   if largest > limit {
      let failure = format!("{name}: {doing} asked for {} MB", largest >> 20);
      failures.entry(failure).or_insert_with(what);
   }
}

struct Damage<'a> {
   name: &'a str,
   file: PathBuf,
   graph: bool,
   light: bool,
   loads: usize,
   accepted: usize,
   /// First damage that caused each distinct failure.
   failures: BTreeMap<String, String>,
}

impl Damage<'_> {
   fn check(&mut self, bytes: &[u8], what: &dyn Fn() -> String) {
      std::fs::write(&self.file, bytes).unwrap();
      BEATS.fetch_add(1, Ordering::Relaxed);
      self.loads += 1;
      let store = new_store();
      let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
         let path = self.file.to_str().unwrap();
         // Salvage reads on where a load would stop, through the same code.
         let ok = rdb::load(&store, path).is_ok();
         if !ok && self.loads.is_multiple_of(4) {
            let _ = rdb::salvage(&new_store(), path);
         }
         if ok {
            note_request(
               &mut self.failures,
               self.name,
               "loading",
               LARGEST_REQUEST,
               what,
            );
            if self.graph {
               use_graph(&store);
            }
            // Every command costs more than the load; the light run takes every third.
            if !self.light || self.loads.is_multiple_of(3) {
               use_it(&store, PROBES);
            }
         }
         ok
      }));
      BEATS.fetch_add(1, Ordering::Relaxed);
      self.accepted += usize::from(matches!(caught, Ok(true)));
      let panics = std::mem::take(&mut *PANICS.lock().unwrap());
      for panic in panics {
         self
            .failures
            .entry(panic)
            .or_insert_with(|| format!("{}: {}", self.name, what()));
      }
      let limit = if matches!(caught, Ok(true)) {
         LARGEST_IN_USE
      } else {
         LARGEST_REQUEST
      };
      note_request(&mut self.failures, self.name, "using", limit, what);
   }
}

fn damage_every_byte(samples: Vec<(&'static str, Arc<Store>)>, graph: bool, heavy: bool) {
   let mut failures = BTreeMap::new();
   let mut seed = 0x5EED_u64;
   let mut next = || {
      seed = seed
         .wrapping_mul(6364136223846793005)
         .wrapping_add(1442695040888963407);
      seed >> 33
   };
   for (name, store) in samples {
      std::thread::sleep(Duration::from_millis(5));
      let file = scratch(name);
      let whole = snapshot(&store, &file);
      LARGEST.store(0, Ordering::Relaxed);
      let mut d = Damage {
         name,
         file,
         graph,
         light: !heavy,
         loads: 0,
         accepted: 0,
         failures: BTreeMap::new(),
      };
      d.check(&whole, &|| "undamaged".into());
      assert_eq!(d.accepted, 1, "{name}: the undamaged file was refused");
      for at in 0..whole.len() {
         // Long records repeat themselves: the light run thins them out.
         let dense = heavy || whole.len() < 300 || at < 100 || at % (whole.len() / 100) == 0;
         let values: Vec<u8> = match (heavy, dense) {
            (true, _) => (0..=255).collect(),
            (_, true) if graph => vec![0, 0xFF, next() as u8],
            (_, true) => vec![0, 0xFF, 0x7F, 0x80, next() as u8],
            _ => vec![[0, 0xFF][at % 2]],
         };
         for value in values {
            let mut bytes = whole.clone();
            bytes[at] = value;
            d.check(&bytes, &|| format!("byte {at} {} -> {value}", whole[at]));
         }
         // A whole number: lengths, counts, ids, deadlines, scores.
         let fills: &[(usize, u8)] = &[(4, 0), (4, 0xFF), (8, 0xFF), (8, 0x7F)];
         for &(width, fill) in if dense {
            &fills[usize::from(graph && !heavy)..]
         } else {
            &[]
         } {
            if at + width <= whole.len() {
               let mut bytes = whole.clone();
               bytes[at..at + width].fill(fill);
               d.check(&bytes, &|| format!("{width} bytes at {at} -> {fill:#x}"));
            }
         }
         let numbers: &[u32] = if heavy {
            &[0x7FFF_FFFF, 0x4000_0000, 0x0010_0000, 1 << 16]
         } else {
            &[0x7FFF_FFFF, 1 << 16]
         };
         for &number in if dense { numbers } else { &[] } {
            if at + 4 <= whole.len() {
               let mut bytes = whole.clone();
               bytes[at..at + 4].copy_from_slice(&number.to_le_bytes());
               d.check(&bytes, &|| format!("number at {at} -> {number:#x}"));
            }
         }
         if dense {
            d.check(&whole[..at], &|| format!("cut at {at}"));
         }
      }
      for _ in 0..if heavy { 20_000 } else { 100 } {
         let mut bytes = whole.clone();
         let hits: Vec<(usize, u8)> = (0..2 + next() % 4)
            .map(|_| (next() as usize % whole.len(), next() as u8))
            .collect();
         for &(at, value) in &hits {
            bytes[at] = value;
         }
         d.check(&bytes, &|| format!("{hits:?}"));
      }
      let _ = std::fs::remove_file(&d.file);
      eprintln!(
         "{name}: {} bytes, {} loads, {} accepted",
         whole.len(),
         d.loads,
         d.accepted
      );
      failures.append(&mut d.failures);
   }
   assert!(failures.is_empty(), "{failures:#?}");
}

#[test]
fn damaged_records_of_every_kind_never_break_the_loader() {
   let _guard = guard();
   let samples = samples();
   std::thread::sleep(Duration::from_millis(20));
   damage_every_byte(samples, false, false);
}

#[test]
fn damaged_search_graphs_never_break_the_loader() {
   let _guard = guard();
   damage_every_byte(graphs(), true, false);
}

#[test]
#[ignore = "every value of every byte, about a quarter of an hour"]
fn every_value_of_every_byte_of_a_record() {
   let _guard = guard();
   damage_every_byte(samples(), false, true);
}

#[test]
#[ignore = "every value of every byte, about a quarter of an hour"]
fn every_value_of_every_byte_of_a_graph() {
   let _guard = guard();
   damage_every_byte(graphs(), true, true);
}

fn find(bytes: &[u8], pattern: &[u8]) -> usize {
   bytes
      .windows(pattern.len())
      .position(|w| w == pattern)
      .expect("pattern")
      + pattern.len()
}

fn load(file: &Path, bytes: &[u8]) -> (Arc<Store>, std::io::Result<usize>) {
   std::fs::write(file, bytes).unwrap();
   let store = new_store();
   let read = rdb::load(&store, file.to_str().unwrap());
   (store, read)
}

fn with_u32(bytes: &[u8], at: usize, number: u32) -> Vec<u8> {
   let mut out = bytes.to_vec();
   out[at..at + 4].copy_from_slice(&number.to_le_bytes());
   out
}

fn refused(read: std::io::Result<usize>, why: &str) {
   let error = read.expect_err(why);
   assert_eq!(
      error.kind(),
      std::io::ErrorKind::InvalidData,
      "{why}: {error}"
   );
}

const GRAPH: &[u8] = b"\x08\x03\0\0\0idx\x01\0\0\0v";

#[test]
fn an_index_with_an_impossible_dimension_is_refused() {
   let _guard = guard();
   let file = scratch("dims");
   for store in [indexed("HNSW", "NONE", 3), indexed("FLAT", "", 3)] {
      let bytes = snapshot(&store, &file);
      // name v, type vector, flags, separator, dimension
      let dims = find(&bytes, b"\x01\0\0\0v\x03") + 2;
      assert_eq!(bytes[dims..dims + 4], (DIMS as u32).to_le_bytes());
      for bad in [0, 32_769, u32::MAX] {
         refused(load(&file, &with_u32(&bytes, dims, bad)).1, "dimension");
      }
      // A dimension no document has: the index loads and its graph is built anew.
      let (store, read) = load(&file, &with_u32(&bytes, dims, 8));
      assert_eq!(read.unwrap(), 3);
      assert!(store.search_state().graphs_for_snapshot().is_empty());
   }
   let _ = std::fs::remove_file(file);
   assert!(PANICS.lock().unwrap().is_empty());
}

#[test]
fn a_graph_with_impossible_nodes_is_refused_or_built_anew() {
   let _guard = guard();
   let file = scratch("nodes");
   let bytes = snapshot(&indexed("FLAT", "", 3), &file);
   // linked 1, entry 4, centroids 4, their dimension 4, node count 4
   let first = find(&bytes, GRAPH) + 17;
   // key length 4, key 3, id 4, level 1, links 4
   let id = |n: usize| first + n * 16 + 7;
   let number = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap());
   assert!((0..3).all(|n| number(id(n)) < 3), "the node layout changed");
   refused(
      load(&file, &with_u32(&bytes, id(0), number(id(1)))).1,
      "the same id twice",
   );
   refused(
      load(&file, &with_u32(&bytes, id(0), u32::MAX >> 1)).1,
      "id over the limit",
   );
   LARGEST.store(0, Ordering::Relaxed);
   let (store, read) = load(&file, &with_u32(&bytes, id(0), 1_000_000_000));
   assert_eq!(read.unwrap(), 3);
   assert!(LARGEST.load(Ordering::Relaxed) <= LARGEST_REQUEST);
   assert!(store.search_state().graphs_for_snapshot().is_empty());
   use_graph(&store);
   // A few freed ids in between are normal, and the graph is kept.
   let (store, read) = load(&file, &with_u32(&bytes, id(0), 500));
   assert_eq!(read.unwrap(), 3);
   assert_eq!(store.search_state().graphs_for_snapshot()[0].2.len(), 3);
   use_graph(&store);
   let _ = std::fs::remove_file(file);
   assert!(PANICS.lock().unwrap().is_empty());
}

#[test]
fn links_to_missing_nodes_are_dropped() {
   let _guard = guard();
   let file = scratch("links");
   let bytes = snapshot(&indexed("HNSW", "NONE", 6), &file);
   let first = find(&bytes, GRAPH) + 17;
   // key length 4, key 3, id 4, level 1, link count 4, then the links
   assert!(
      bytes[first + 11] < 17 && bytes[first + 12] > 0,
      "the node layout changed"
   );
   for far in [6, 7, 5000, u32::MAX >> 2, u32::MAX] {
      let (store, read) = load(&file, &with_u32(&bytes, first + 16, far));
      assert_eq!(read.unwrap(), 6, "link to {far}");
      use_graph(&store);
   }
   let _ = std::fs::remove_file(file);
   assert!(PANICS.lock().unwrap().is_empty());
}

#[test]
fn a_sorted_set_without_an_order_is_refused() {
   let _guard = guard();
   let file = scratch("nan");
   let bytes = snapshot(&filled(&["ZADD k 1 a"]), &file);
   let score = find(&bytes, b"\x01\0\0\0a");
   let mut damaged = bytes.clone();
   damaged[score..score + 8].copy_from_slice(&f64::NAN.to_le_bytes());
   refused(load(&file, &damaged).1, "NaN");
   let value = [
      &damaged[6..14],
      &damaged[5..6],
      &damaged[19..damaged.len() - 1],
   ]
   .concat();
   assert!(rdb::decode_single_value(&value).is_err());
   damaged[score..score + 8].copy_from_slice(&f64::INFINITY.to_le_bytes());
   assert_eq!(load(&file, &damaged).1.unwrap(), 1);
   let _ = std::fs::remove_file(file);
}

/// Values of strings and hash fields may be any bytes, from a snapshot or a client.
#[test]
fn binary_values_do_not_break_search_or_object() {
   let _guard = guard();
   // NOINDEX fields are matched by scanning the documents instead.
   for flag in ["", " NOINDEX"] {
      let create = format!(
         "FT.CREATE idx ON HASH PREFIX 1 d: SCHEMA t TEXT{flag} n NUMERIC{flag} g TAG{flag}"
      );
      let store = filled(&[&create]);
      for (key, t, n, g) in [
         ("d:1", &b"\xff\xfe"[..], &b"1"[..], &b"a"[..]),
         ("d:2", b"word", b"\xff", b"a"),
         ("d:3", b"word", b"3", b"a\xff"),
         ("d:4", b"word", b"4", b"a"),
      ] {
         let mut out = Vec::new();
         let pairs: [(&[u8], &[u8]); 3] = [(b"t", t), (b"n", n), (b"g", g)];
         fyro_db::commands::hash::hset_raw(key, &pairs, &store, &mut out);
         assert_eq!(out, b":3\r\n");
      }
      for (query, found) in [
         ("*", 4),
         ("word", if flag.is_empty() { 3 } else { 0 }),
         ("@t:word", 3),
         ("@n:[0 9]", 3),
         ("@g:{a}", 3),
         ("@t:word @g:{a} @n:[4 4]", 1),
      ] {
         let reply = run(
            &store,
            &[b"FT.SEARCH", b"idx", query.as_bytes(), b"NOCONTENT"],
         );
         let first = reply.split(|&b| b == b'\r').nth(1).unwrap();
         let all = String::from_utf8_lossy(&reply);
         assert_eq!(
            first,
            format!("\n:{found}").as_bytes(),
            "{query}{flag}: {all}"
         );
      }
   }
   let store = filled(&["PFADD hll a"]);
   assert!(line(&store, "OBJECT ENCODING hll").ends_with(b"embstr\r\n"));
   assert!(PANICS.lock().unwrap().is_empty());
}

/// The value of the only key, `k`, as a log holds it.
fn encoded(commands: &[&str]) -> Vec<u8> {
   let file = scratch("value");
   let bytes = snapshot(&filled(commands), &file);
   let _ = std::fs::remove_file(file);
   // magic 4, version 1, type 1, deadline 8, key length 4, key 1, value, end 1
   [&bytes[6..14], &bytes[5..6], &bytes[19..bytes.len() - 1]].concat()
}

/// A record in the old log format, which has no checksum of its own.
fn old_record(seq: u64, kind: u8, key: &[u8], value: &[u8]) -> Vec<u8> {
   let mut out = ((13 + key.len() + value.len()) as u32)
      .to_le_bytes()
      .to_vec();
   out.extend(seq.to_le_bytes());
   out.push(kind);
   out.extend((key.len() as u32).to_le_bytes());
   out.extend(key);
   out.extend(value);
   out
}

#[test]
fn damaged_logs_never_break_the_replay() {
   let _guard = guard();
   let dir = scratch("aof");
   let _ = std::fs::remove_dir_all(&dir);
   std::fs::create_dir_all(&dir).unwrap();
   let store = indexed("HNSW", "NONE", 2);
   let mut file = old_record(1, 3, b"", &rdb::encode_indexes(&store));
   for (seq, command) in ["SET k hello", "HSET k f 1", "ZADD k 1 a", "XADD k 1-0 f v"]
      .iter()
      .enumerate()
   {
      file.extend(old_record(2 + seq as u64, 0, b"k", &encoded(&[command])));
   }
   file.extend(old_record(9, 1, b"k", b""));
   let path = dir.join("aof-00000001-0000.log");
   LARGEST.store(0, Ordering::Relaxed);
   let try_it = |bytes: &[u8], what: &dyn Fn() -> String| {
      std::fs::write(&path, bytes).unwrap();
      BEATS.fetch_add(1, Ordering::Relaxed);
      let target = new_store();
      let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
         let ok = aof::replay(&target, &dir).is_ok();
         if ok {
            use_graph(&target);
            use_it(
               &target,
               &["GET k", "ZRANGE k 0 -1", "XRANGE k - +", "TYPE k"],
            );
         }
         ok
      }));
      BEATS.fetch_add(1, Ordering::Relaxed);
      let panics = std::mem::take(&mut *PANICS.lock().unwrap());
      assert!(
         caught.is_ok() && panics.is_empty(),
         "{}: {panics:?}",
         what()
      );
      let largest = LARGEST.swap(0, Ordering::Relaxed);
      assert!(
         largest <= LARGEST_REQUEST,
         "{}: asked for {largest} bytes",
         what()
      );
      caught.unwrap()
   };
   assert!(try_it(&file, &|| "undamaged".into()));
   for at in 0..file.len() {
      for value in [0, 0xFF, 0x7F, 0x80, file[at] ^ 1] {
         let mut bytes = file.clone();
         bytes[at] = value;
         try_it(&bytes, &|| format!("byte {at} {} -> {value}", file[at]));
      }
      for (width, fill) in [(4, 0u8), (4, 0xFF), (8, 0xFF)] {
         if at + width <= file.len() {
            let mut bytes = file.clone();
            bytes[at..at + width].fill(fill);
            try_it(&bytes, &|| format!("{width} bytes at {at} -> {fill:#x}"));
         }
      }
      try_it(&file[..at], &|| format!("cut at {at}"));
   }
   let _ = std::fs::remove_dir_all(&dir);
}

/// The highest sequence and file number a name or record can hold.
#[test]
fn a_log_with_the_last_numbers_opens() {
   const CHILD: &str = "FYRODB_TEST_AOF_OPEN_CHILD";
   if std::env::var_os(CHILD).is_none() {
      let child = std::process::Command::new(std::env::current_exe().unwrap())
         .args([
            "--exact",
            "a_log_with_the_last_numbers_opens",
            "--nocapture",
         ])
         .env(CHILD, "1")
         .output()
         .unwrap();
      assert!(
         child.status.success(),
         "{}\n{}",
         String::from_utf8_lossy(&child.stdout),
         String::from_utf8_lossy(&child.stderr)
      );
      return;
   }
   let _guard = guard();
   let dir = scratch("aof-last");
   let _ = std::fs::remove_dir_all(&dir);
   std::fs::create_dir_all(&dir).unwrap();
   let record = old_record(u64::MAX, 0, b"k", &encoded(&["SET k v"]));
   std::fs::write(dir.join(format!("aof-{}-0000.log", u64::MAX)), record).unwrap();
   let target = new_store();
   let opened = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
      aof::open(&target, &dir, aof::Fsync::No, false)
   }));
   let panics = std::mem::take(&mut *PANICS.lock().unwrap());
   assert!(opened.is_ok() && panics.is_empty(), "{panics:?}");
   let _ = std::fs::remove_dir_all(&dir);
}
