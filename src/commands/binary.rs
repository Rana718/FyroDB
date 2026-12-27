//! Which arguments may be bytes that are not UTF-8.

/// Commands on data that is bytes to this server, in every argument.
/// Upper case and sorted.
const ANY_BYTES: &[&str] = &[
   "APPEND",
   "BF.ADD",
   "BF.EXISTS",
   "BF.INSERT",
   "BF.MADD",
   "BF.MEXISTS",
   "CF.ADD",
   "CF.ADDNX",
   "CF.COUNT",
   "CF.DEL",
   "CF.EXISTS",
   "CF.INSERT",
   "CF.INSERTNX",
   "CF.MEXISTS",
   "CMS.INCRBY",
   "CMS.QUERY",
   "DELIFEQ",
   "ECHO",
   "GEOADD",
   "GEODIST",
   "GEOHASH",
   "GEOPOS",
   "GEOSEARCH",
   "GEOSEARCHSTORE",
   "GETSET",
   "HDEL",
   "HEXISTS",
   "HEXPIRE",
   "HEXPIREAT",
   "HEXPIRETIME",
   "HGET",
   "HGETDEL",
   "HGETEX",
   "HINCRBY",
   "HINCRBYFLOAT",
   "HMGET",
   "HMSET",
   "HPERSIST",
   "HPEXPIRE",
   "HPEXPIREAT",
   "HPEXPIRETIME",
   "HPTTL",
   "HSCAN",
   "HSET",
   "HSETEX",
   "HSETNX",
   "HSTRLEN",
   "HTTL",
   "KEYS",
   "LINSERT",
   "LPOS",
   "LPUSH",
   "LPUSHX",
   "LREM",
   "LSET",
   "MSET",
   "MSETEX",
   "MSETNX",
   "PFADD",
   "PING",
   "PSETEX",
   "PSUBSCRIBE",
   "PUBLISH",
   "PUBSUB",
   "PUNSUBSCRIBE",
   "RPUSH",
   "RPUSHX",
   "SADD",
   "SCAN",
   "SET",
   "SETEX",
   "SETNX",
   "SETRANGE",
   "SISMEMBER",
   "SMISMEMBER",
   "SMOVE",
   "SREM",
   "SSCAN",
   "SUBSCRIBE",
   "TOPK.ADD",
   "TOPK.COUNT",
   "TOPK.INCRBY",
   "TOPK.QUERY",
   "UNSUBSCRIBE",
   "XACK",
   "XACKDEL",
   "XADD",
   "XAUTOCLAIM",
   "XCLAIM",
   "XGROUP",
   "XINFO",
   "XNACK",
   "XPENDING",
   "XREAD",
   "XREADGROUP",
   "ZADD",
   "ZINCRBY",
   "ZLEXCOUNT",
   "ZMSCORE",
   "ZRANGE",
   "ZRANGEBYLEX",
   "ZRANGESTORE",
   "ZRANK",
   "ZREM",
   "ZREMRANGEBYLEX",
   "ZREVRANGE",
   "ZREVRANGEBYLEX",
   "ZREVRANK",
   "ZSCAN",
   "ZSCORE",
];

/// Whether the command takes the arguments of `parts` that are not UTF-8.
#[cold]
pub fn accepts(parts: &[&str]) -> bool {
   let name = parts[0].as_bytes().to_ascii_uppercase();
   if ANY_BYTES
      .binary_search_by(|known| known.as_bytes().cmp(&name))
      .is_ok()
   {
      return true;
   }
   let mut keys = Vec::new();
   // `AI.*` commands use their keys as text.
   if !name.starts_with(b"AI.") {
      let args: Vec<&[u8]> = parts[1..].iter().map(|arg| arg.as_bytes()).collect();
      keys.extend(crate::cluster::key_indices(&name, &args).map(|index| index + 1));
   }
   let any_bytes = |i: usize| match name.as_slice() {
      b"EVAL" | b"EVALSHA" => i >= 3,
      b"AI.CACHE.STORE" => i == 4,
      b"VADD" | b"VSIM" | b"VQUERY" => i > 1 && parts[i - 1].eq_ignore_ascii_case("FP32"),
      _ => false,
   };
   parts.iter().enumerate().all(|(i, part)| {
      std::str::from_utf8(part.as_bytes()).is_ok() || keys.contains(&i) || any_bytes(i)
   })
}

#[cfg(test)]
mod tests {
   use super::*;

   #[test]
   fn only_arguments_that_are_data_may_be_binary() {
      assert!(ANY_BYTES.is_sorted());
      let x = crate::storage::key_str(b"\xff\x80");
      for yes in [
         &["rpush", "l", x][..],
         &["XADD", "s", "*", x, x],
         &["DEL", "a", x],
         &["EVAL", "return 1", "0", x],
         &["VADD", "v", "FP32", x, "e"],
      ] {
         assert!(accepts(yes), "{}", yes[0]);
      }
      for no in [
         &[x][..],
         &["JSON.SET", "k", "$", x],
         &["EVAL", x, "0"],
         &["CONFIG", "SET", x, "1"],
         &["VADD", "v", "FP32", "a", x],
         &["AI.MEMORY.APPEND", x, "user", "hi"],
      ] {
         assert!(!accepts(no), "{}", no.len());
      }
   }
}
