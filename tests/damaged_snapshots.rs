//! Snapshots and encoded values that were cut short or changed on disk.

use fyro_db::storage::rdb;
use fyro_db::storage::store::Store;
use std::sync::Arc;

fn run(store: &Arc<Store>, line: &str) {
   let parts: Vec<&str> = line.split(' ').collect();
   let mut out = Vec::new();
   fyro_db::commands::execute(&parts, store, &mut out);
   assert!(
      !out.starts_with(b"-"),
      "{line}: {}",
      String::from_utf8_lossy(&out)
   );
}

/// One small value of every stored kind.
fn sample() -> Arc<Store> {
   let s = Arc::new(Store::with_config(4, usize::MAX));
   for line in [
      "SET str hello",
      "SET ttl v EX 1000",
      "HSET hash f 1 g 2",
      "HSET fieldttl a 1 b 2",
      "HEXPIRE fieldttl 1000 FIELDS 1 a",
      "RPUSH list a b c",
      "SADD set x y",
      "SADD ints 1 2 3",
      "ZADD zset 1 a 2.5 b",
      "XADD stream 1-0 f v",
      "XADD stream 2-0 f v",
      "XGROUP CREATE stream g 0",
      "XREADGROUP GROUP g c COUNT 1 STREAMS stream >",
      "PFADD hll a b",
      "BF.RESERVE bf 0.01 10",
      "BF.ADD bf a",
      "CF.RESERVE cf 8",
      "CF.ADD cf a",
      "CMS.INITBYDIM cms 4 2",
      "TOPK.RESERVE topk 2",
      "TOPK.ADD topk a",
      "VADD vset VALUES 2 1 0 e1",
      "VADD vset VALUES 2 0 1 e2",
      "FT.CREATE idx ON HASH PREFIX 1 d: SCHEMA t TEXT n NUMERIC v VECTOR HNSW 6 TYPE FLOAT32 DIM 2 DISTANCE_METRIC L2",
   ] {
      run(&s, line);
   }
   let mut out = Vec::new();
   fyro_db::commands::execute(&["JSON.SET", "json", "$", r#"{"a":[1,2]}"#], &s, &mut out);
   s
}

fn load_bytes(path: &std::path::Path, bytes: &[u8]) -> std::io::Result<Arc<Store>> {
   std::fs::write(path, bytes).unwrap();
   let store = Arc::new(Store::with_config(4, usize::MAX));
   rdb::load(&store, path.to_str().unwrap()).map(|_| store)
}

fn path(name: &str) -> std::path::PathBuf {
   std::env::temp_dir().join(format!("fyro-damaged-{name}-{}", std::process::id()))
}

#[test]
fn every_cut_and_every_flipped_bit_of_a_snapshot_is_refused() {
   let file = path("rdb");
   rdb::save(&sample(), file.to_str().unwrap()).unwrap();
   let bytes = std::fs::read(&file).unwrap();
   assert_eq!(
      load_bytes(&file, &bytes).unwrap().dbsize(),
      sample().dbsize()
   );
   for cut in 0..bytes.len() {
      assert!(load_bytes(&file, &bytes[..cut]).is_err(), "cut at {cut}");
   }
   for byte in 0..bytes.len() {
      for bit in 0..8 {
         let mut damaged = bytes.clone();
         damaged[byte] ^= 1 << bit;
         assert!(
            load_bytes(&file, &damaged).is_err(),
            "byte {byte} bit {bit}"
         );
      }
   }
   let mut longer = bytes.clone();
   longer.push(0);
   assert!(load_bytes(&file, &longer).is_err());
   let _ = std::fs::remove_file(&file);
}

/// The same file in the previous format, which has no checksum.
fn version_4(bytes: &[u8]) -> Vec<u8> {
   let mut old = bytes[..bytes.len() - 4].to_vec();
   old[4] = 4;
   old
}

#[test]
fn old_snapshots_still_load_and_damage_never_panics() {
   let file = path("v4");
   rdb::save(&sample(), file.to_str().unwrap()).unwrap();
   let old = version_4(&std::fs::read(&file).unwrap());
   assert_eq!(load_bytes(&file, &old).unwrap().dbsize(), sample().dbsize());
   for cut in 0..old.len() {
      assert!(load_bytes(&file, &old[..cut]).is_err(), "cut at {cut}");
   }
   let mut seed = 0x5eed_u64;
   for byte in 0..old.len() {
      for step in 0..6 {
         seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
         let mut damaged = old.clone();
         damaged[byte] = match step {
            0 => 0,
            1 => 0xFF,
            2 => 0x7F,
            _ => (seed >> 40) as u8,
         };
         let _ = load_bytes(&file, &damaged);
      }
   }
   for _ in 0..4000 {
      let mut damaged = old.clone();
      for _ in 0..1 + seed % 5 {
         seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
         let at = (seed >> 33) as usize % damaged.len();
         damaged[at] = (seed >> 20) as u8;
      }
      let _ = load_bytes(&file, &damaged);
   }
   let _ = std::fs::remove_file(&file);
}

/// The encoding of one value, cut out of a snapshot that holds only its key.
fn encoded_alone(store: &Arc<Store>, name: &str) -> Vec<u8> {
   let alone = Arc::new(Store::with_config(1, usize::MAX));
   let full = path("full");
   rdb::save(store, full.to_str().unwrap()).unwrap();
   rdb::load(&alone, full.to_str().unwrap()).unwrap();
   let mut out = Vec::new();
   fyro_db::commands::execute(&["KEYS", "*"], &alone, &mut out);
   run(&alone, "FT.DROPINDEX idx");
   for key in String::from_utf8(out).unwrap().split("\r\n") {
      if key != name && !key.starts_with(['$', '*']) && !key.is_empty() {
         run(&alone, &format!("DEL {key}"));
      }
   }
   rdb::save(&alone, full.to_str().unwrap()).unwrap();
   let file = std::fs::read(&full).unwrap();
   let _ = std::fs::remove_file(full);
   // magic 4, version 1, type 1, deadline 8, key length 4, key, value, end 1, crc 4
   let value = &file[18 + name.len()..file.len() - 5];
   [&file[6..14], &file[5..6], value].concat()
}

#[test]
fn damaged_values_never_panic_and_stay_usable() {
   let store = sample();
   let mut seed = 0xfeed_u64;
   let mut next = || {
      seed = seed
         .wrapping_mul(6364136223846793005)
         .wrapping_add(1442695040888963407);
      seed >> 33
   };
   let names = [
      "str", "hash", "fieldttl", "list", "set", "ints", "zset", "stream", "hll", "bf", "cf", "cms",
      "topk", "vset", "json",
   ];
   let probes: &[&str] = &[
      "GET",
      "HGETALL",
      "LRANGE k 0 -1",
      "SMEMBERS",
      "ZRANGE k 0 -1 WITHSCORES",
      "ZADD k 5 new",
      "XRANGE k - +",
      "XINFO STREAM k FULL",
      "PFCOUNT",
      "PFADD k z",
      "BF.EXISTS k a",
      "BF.ADD k q",
      "CF.EXISTS k a",
      "CF.ADD k q",
      "CF.DEL k a",
      "CMS.QUERY k a",
      "CMS.INCRBY k a 1",
      "TOPK.LIST k",
      "TOPK.ADD k q",
      "VSIM k VALUES 2 1 1",
      "VADD k VALUES 2 1 1 q",
      "VREM k e1",
      "JSON.GET",
      "JSON.ARRLEN k $.a",
      "HLEN",
      "SADD k zz",
      "XADD k * f v",
      "XREADGROUP GROUP g c COUNT 9 STREAMS k >",
      "XACK k g 1-0",
      "XAUTOCLAIM k g c 0 0",
   ];
   for name in names {
      let encoded = encoded_alone(&store, name);
      for cut in 0..encoded.len() {
         assert!(
            rdb::decode_single_value(&encoded[..cut]).is_err(),
            "{name} cut at {cut}"
         );
      }
      for round in 0..3000usize {
         let mut damaged = encoded.clone();
         for _ in 0..1 + round % 4 {
            let at = next() as usize % damaged.len();
            damaged[at] = match next() % 4 {
               0 => 0xFF,
               1 => 0,
               _ => next() as u8,
            };
         }
         let Ok(value) = rdb::decode_single_value(&damaged) else {
            continue;
         };
         let target = Arc::new(Store::with_config(1, usize::MAX));
         rdb::restore(&target, b"k", value);
         for probe in probes {
            let mut parts: Vec<&str> = probe.split(' ').collect();
            if parts.len() == 1 {
               parts.push("k");
            }
            let mut out = Vec::new();
            fyro_db::commands::execute(&parts, &target, &mut out);
         }
      }
   }
}

#[test]
fn a_key_that_is_not_text_survives_a_snapshot() {
   let path = std::env::temp_dir().join(format!("fyrodb-binary-key-{}.rdb", std::process::id()));
   let path = path.to_str().unwrap();
   let keys: [&[u8]; 3] = [b"\xff\xfe\0k", b"text", &[0x80; 40]];
   let store = Store::with_config(4, 1024);
   for key in keys {
      store.set_string_auto_bytes(key, None, std::ptr::null(), b"v\xff", 0);
   }
   rdb::save(&store, path).unwrap();
   let loaded = Store::with_config(4, 1024);
   assert_eq!(rdb::load(&loaded, path).unwrap(), keys.len());
   for key in keys {
      let mut out = Vec::new();
      assert!(loaded.get_to_buf_hinted_bytes(key, None, &mut out));
      assert_eq!(out, b"$2\r\nv\xff\r\n");
      assert!(loaded.del_bytes(key));
   }
   assert_eq!(loaded.dbsize(), 0);
   let _ = std::fs::remove_file(path);
}
