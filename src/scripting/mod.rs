use mlua::LuaSerdeExt;
use mlua::prelude::*;
use sha1::{Digest, Sha1};
use smallvec::SmallVec;
use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use crate::storage::key_str;
use crate::storage::store::Store;
use crate::storage::value::SmallStr;
use crate::utils::resp;

mod call;

const HEX_CHARS: &[u8; 16] = b"0123456789abcdef";
const STACK_ARGS_CAP: usize = 8;

#[inline(always)]
pub fn compute_sha1_hex_buf<'a>(data: &[u8], buf: &'a mut [u8; 40]) -> &'a str {
   let mut hasher = Sha1::new();
   hasher.update(data);
   let result = hasher.finalize();
   for (i, &b) in result.iter().enumerate() {
      buf[i * 2] = HEX_CHARS[(b >> 4) as usize];
      buf[i * 2 + 1] = HEX_CHARS[(b & 0x0f) as usize];
   }
   // SAFETY: HEX_CHARS are all ASCII '0'-'9', 'a'-'f'
   unsafe { std::str::from_utf8_unchecked(buf) }
}

#[inline]
pub fn compute_sha1_hex(data: &[u8]) -> String {
   let mut buf = [0u8; 40];
   compute_sha1_hex_buf(data, &mut buf).to_string()
}

#[inline(always)]
pub fn normalize_sha1<'a>(input: &'a str, buf: &'a mut [u8; 40]) -> &'a str {
   let bytes = input.as_bytes();
   if bytes.len() == 40 {
      let mut has_upper = false;
      for &b in bytes {
         if b.is_ascii_uppercase() {
            has_upper = true;
            break;
         }
      }
      if !has_upper {
         return input;
      }
      for (i, &b) in bytes.iter().enumerate() {
         buf[i] = b.to_ascii_lowercase();
      }
      // SAFETY: to_ascii_lowercase on ASCII hex characters yields valid ASCII/UTF-8
      unsafe { std::str::from_utf8_unchecked(buf) }
   } else {
      input
   }
}

#[inline(always)]
fn format_i64(n: i64, buf: &mut [u8; 32]) -> &str {
   if n == 0 {
      return "0";
   }
   let neg = n < 0;
   let mut u = if neg {
      (n as i128).unsigned_abs() as u64
   } else {
      n as u64
   };
   let mut idx = 32;
   while u > 0 {
      idx -= 1;
      buf[idx] = b'0' + (u % 10) as u8;
      u /= 10;
   }
   if neg {
      idx -= 1;
      buf[idx] = b'-';
   }
   // SAFETY: All bytes written are ASCII digits or '-'
   unsafe { std::str::from_utf8_unchecked(&buf[idx..32]) }
}

/// Formats a Lua float using Valkey's `ld2string`/`fpconv` rules for `redis.call`.
#[inline]
fn format_lua_number<'a>(f: f64, buf: &'a mut [u8; 32], rbuf: &mut ryu::Buffer) -> &'a str {
   if f == 0.0 {
      return "0";
   }
   if f.is_nan() {
      return if f.is_sign_negative() { "-nan" } else { "nan" };
   }
   if f.is_infinite() {
      return if f.is_sign_negative() { "-inf" } else { "inf" };
   }
   if f.abs() <= (i64::MAX / 2) as f64 && f.fract() == 0.0 {
      return format_i64(f as i64, buf);
   }
   let raw = rbuf.format(f).as_bytes();
   let mut i = 0;
   let neg = raw.first() == Some(&b'-');
   if neg {
      i += 1;
   }
   let mut digits = [0u8; 24];
   let mut ndigits = 0usize;
   let mut seen_dot = false;
   let mut frac_digits = 0i32;
   while i < raw.len() && raw[i] != b'e' && raw[i] != b'E' {
      let b = raw[i];
      i += 1;
      if b == b'.' {
         seen_dot = true;
      } else {
         if ndigits != 0 || b != b'0' {
            digits[ndigits] = b;
            ndigits += 1;
         }
         if seen_dot {
            frac_digits += 1;
         }
      }
   }
   let mut exp = if i < raw.len() {
      let exp_str = unsafe { std::str::from_utf8_unchecked(&raw[i + 1..]) };
      exp_str.parse::<i32>().unwrap_or(0)
   } else {
      0
   };
   exp -= frac_digits;
   while ndigits > 1 && digits[ndigits - 1] == b'0' {
      ndigits -= 1;
      exp += 1;
   }

   let k = ndigits as i32 + exp;
   let use_decimal = if exp >= 0 {
      exp <= 7
   } else {
      k >= -2 || exp >= -6
   };

   let mut pos = 0usize;
   if neg {
      buf[pos] = b'-';
      pos += 1;
   }
   if use_decimal {
      if exp >= 0 {
         buf[pos..pos + ndigits].copy_from_slice(&digits[..ndigits]);
         pos += ndigits;
         for _ in 0..exp {
            buf[pos] = b'0';
            pos += 1;
         }
      } else if k > 0 {
         let k = k as usize;
         buf[pos..pos + k].copy_from_slice(&digits[..k]);
         pos += k;
         buf[pos] = b'.';
         pos += 1;
         let rest = ndigits - k;
         buf[pos..pos + rest].copy_from_slice(&digits[k..ndigits]);
         pos += rest;
      } else {
         buf[pos..pos + 2].copy_from_slice(b"0.");
         pos += 2;
         for _ in 0..(-k) {
            buf[pos] = b'0';
            pos += 1;
         }
         buf[pos..pos + ndigits].copy_from_slice(&digits[..ndigits]);
         pos += ndigits;
      }
   } else {
      buf[pos] = digits[0];
      pos += 1;
      if ndigits > 1 {
         buf[pos] = b'.';
         pos += 1;
         buf[pos..pos + ndigits - 1].copy_from_slice(&digits[1..ndigits]);
         pos += ndigits - 1;
      }
      let sci_exp = k - 1;
      buf[pos] = b'e';
      pos += 1;
      buf[pos] = if sci_exp >= 0 { b'+' } else { b'-' };
      pos += 1;
      let mut tmp = [0u8; 4];
      let mut ti = 4;
      let mut v = sci_exp.unsigned_abs();
      if v == 0 {
         ti -= 1;
         tmp[ti] = b'0';
      } else {
         while v > 0 {
            ti -= 1;
            tmp[ti] = b'0' + (v % 10) as u8;
            v /= 10;
         }
      }
      let elen = 4 - ti;
      buf[pos..pos + elen].copy_from_slice(&tmp[ti..4]);
      pos += elen;
   }
   // SAFETY: All written bytes are ASCII digits, '.', '-', '+', or 'e'.
   unsafe { std::str::from_utf8_unchecked(&buf[..pos]) }
}

struct ScratchBuffers {
   resp_buf: Vec<u8>,
   /// Arguments that were no strings, with their place.
   num_strings: Vec<(std::ffi::c_int, SmallStr)>,
}

impl ScratchBuffers {
   fn new() -> Self {
      Self {
         resp_buf: Vec::with_capacity(512),
         num_strings: Vec::with_capacity(8),
      }
   }

   #[inline(always)]
   fn prepare_for_cmd(&mut self) {
      if self.resp_buf.capacity() > 64 * 1024 {
         self.resp_buf = Vec::with_capacity(512);
      } else {
         self.resp_buf.clear();
      }
      if self.num_strings.capacity() > 32 {
         self.num_strings = Vec::with_capacity(8);
      } else {
         self.num_strings.clear();
      }
   }
}

/// A script as one worker runs it.
struct Compiled {
   func: LuaFunction,
   /// Its recency in the shared cache, which a run here does not reach.
   used: Option<Arc<AtomicU64>>,
   /// It could run unboundedly, so it needs the time limit.
   loops: bool,
}

type Scripts = foldhash::HashMap<Box<str>, Rc<Compiled>>;

thread_local! {
   static LUA: Lua = {
      let lua = Lua::new();
      setup_lua_env(&lua).expect("failed to setup lua environment");
      lua
   };
   /// Compiled scripts by SHA-1.
   static COMPILED: RefCell<Scripts> = RefCell::default();
   /// Some of them by source, which saves `EVAL` the hashing.
   static BY_SOURCE: RefCell<Scripts> = RefCell::default();
   static SOURCE_MISSES: Cell<u32> = const { Cell::new(0) };
   static REUSABLE_KEYS: RefCell<Option<LuaTable>> = const { RefCell::new(None) };
   static REUSABLE_ARGV: RefCell<Option<LuaTable>> = const { RefCell::new(None) };
   static LAST_KEYS_LEN: Cell<usize> = const { Cell::new(0) };
   static LAST_ARGV_LEN: Cell<usize> = const { Cell::new(0) };
   static CURRENT_STORE: Cell<*const Arc<Store>> = const { Cell::new(std::ptr::null()) };
   static LOCAL_STORE_ID: Cell<u64> = const { Cell::new(0) };
   static LOCAL_SCRIPT_EPOCH: Cell<u64> = const { Cell::new(0) };
   static SCRATCH: RefCell<ScratchBuffers> = RefCell::new(ScratchBuffers::new());
}

fn setup_lua_env(lua: &Lua) -> LuaResult<()> {
   // Configure Lua 5.4 generational garbage collection for minimal memory footprint and fast sweeps
   lua.gc_set_mode(LuaGcMode::Generational(LuaGcGenParams::default()));

   let keys_table = lua.create_table_with_capacity(8, 0)?;
   lua.globals().raw_set("KEYS", keys_table.clone())?;
   REUSABLE_KEYS.with_borrow_mut(|opt| *opt = Some(keys_table));

   let argv_table = lua.create_table_with_capacity(8, 0)?;
   lua.globals().raw_set("ARGV", argv_table.clone())?;
   REUSABLE_ARGV.with_borrow_mut(|opt| *opt = Some(argv_table));

   let redis_table = lua.create_table()?;

   call::install(lua, &redis_table)?;

   let error_reply_fn = lua.create_function(|lua, msg: String| {
      let table = lua.create_table_with_capacity(0, 1)?;
      table.raw_set("err", msg)?;
      Ok(table)
   })?;
   redis_table.set("error_reply", error_reply_fn)?;

   let status_reply_fn = lua.create_function(|lua, msg: String| {
      let table = lua.create_table_with_capacity(0, 1)?;
      table.raw_set("ok", msg)?;
      Ok(table)
   })?;
   redis_table.set("status_reply", status_reply_fn)?;

   let sha1hex_fn =
      lua.create_function(|_lua, s: LuaString| Ok(compute_sha1_hex(&s.as_bytes())))?;
   redis_table.set("sha1hex", sha1hex_fn)?;

   let log_fn = lua.create_function(|_lua, (_level, _msg): (i32, String)| Ok(()))?;
   redis_table.set("log", log_fn)?;
   redis_table.set("LOG_DEBUG", 0)?;
   redis_table.set("LOG_VERBOSE", 1)?;
   redis_table.set("LOG_NOTICE", 2)?;
   redis_table.set("LOG_WARNING", 3)?;

   let rep_fn = lua.create_function(|_lua, ()| Ok(true))?;
   redis_table.set("replicate_commands", rep_fn)?;

   let setresp_fn = lua.create_function(|_lua, _ver: i32| Ok(true))?;
   redis_table.set("setresp", setresp_fn)?;

   lua.globals().set("redis", redis_table)?;

   let cjson = lua.create_table()?;
   cjson.set(
      "encode",
      lua.create_function(|lua, val: LuaValue| {
         let json_val: serde_json::Value = lua
            .from_value(val)
            .map_err(|e| LuaError::RuntimeError(format!("cjson encode error: {e}")))?;
         serde_json::to_string(&json_val)
            .map_err(|e| LuaError::RuntimeError(format!("cjson encode error: {e}")))
      })?,
   )?;
   cjson.set(
      "decode",
      lua.create_function(|lua, s: String| {
         let json_val: serde_json::Value = serde_json::from_str(&s)
            .map_err(|e| LuaError::RuntimeError(format!("cjson decode error: {e}")))?;
         lua.to_value(&json_val)
      })?,
   )?;
   lua.globals().set("cjson", cjson)?;

   // Redis Lua 5.1/5.2 bit library compatibility.
   let bit = lua.create_table()?;
   bit.set(
      "band",
      lua.create_function(|_lua, (a, b): (i64, i64)| Ok(a & b))?,
   )?;
   bit.set(
      "bor",
      lua.create_function(|_lua, (a, b): (i64, i64)| Ok(a | b))?,
   )?;
   bit.set(
      "bxor",
      lua.create_function(|_lua, (a, b): (i64, i64)| Ok(a ^ b))?,
   )?;
   bit.set("bnot", lua.create_function(|_lua, a: i64| Ok(!a))?)?;
   bit.set(
      "lshift",
      lua.create_function(|_lua, (a, n): (i64, u32)| Ok(a << (n % 64)))?,
   )?;
   bit.set(
      "rshift",
      lua.create_function(|_lua, (a, n): (i64, u32)| Ok(((a as u64) >> (n % 64)) as i64))?,
   )?;
   lua.globals().set("bit", bit)?;

   Ok(())
}

#[inline(always)]
fn disallowed_in_script(command: &[u8]) -> bool {
   match command.len() {
      4 => {
         command.eq_ignore_ascii_case(b"EVAL")
            || command.eq_ignore_ascii_case(b"EXEC")
            || command.eq_ignore_ascii_case(b"SAVE")
      }
      5 => command.eq_ignore_ascii_case(b"MULTI") || command.eq_ignore_ascii_case(b"WATCH"),
      6 => command.eq_ignore_ascii_case(b"SCRIPT") || command.eq_ignore_ascii_case(b"BGSAVE"),
      7 => {
         command.eq_ignore_ascii_case(b"EVALSHA")
            || command.eq_ignore_ascii_case(b"DISCARD")
            || command.eq_ignore_ascii_case(b"UNWATCH")
      }
      _ => false,
   }
}

#[inline(always)]
fn read_crlf_line<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
   let bytes = *input;
   let len = bytes.len();
   if len >= 3 && bytes[1] == b'\r' && bytes[2] == b'\n' {
      let line = &bytes[..1];
      *input = &bytes[3..];
      return Some(line);
   }
   if len >= 4 && bytes[2] == b'\r' && bytes[3] == b'\n' {
      let line = &bytes[..2];
      *input = &bytes[4..];
      return Some(line);
   }
   if len >= 5 && bytes[3] == b'\r' && bytes[4] == b'\n' {
      let line = &bytes[..3];
      *input = &bytes[5..];
      return Some(line);
   }
   if let Some(pos) = memchr::memchr(b'\r', bytes)
      && pos + 1 < len
      && bytes[pos + 1] == b'\n'
   {
      let line = &bytes[..pos];
      *input = &bytes[pos + 2..];
      return Some(line);
   }
   None
}

#[inline(always)]
fn parse_i64_fast(bytes: &[u8]) -> Option<i64> {
   if bytes.len() == 1 && bytes[0].is_ascii_digit() {
      return Some((bytes[0] - b'0') as i64);
   }
   if bytes == b"-1" {
      return Some(-1);
   }
   if bytes.is_empty() {
      return None;
   }
   let (neg, digits) = match bytes[0] {
      b'-' => (true, &bytes[1..]),
      b'+' => (false, &bytes[1..]),
      _ => (false, bytes),
   };
   if digits.is_empty() {
      return None;
   }
   let mut n: i64 = 0;
   for &b in digits {
      if !b.is_ascii_digit() {
         return None;
      }
      n = n.checked_mul(10)?.checked_add((b - b'0') as i64)?;
   }
   Some(if neg { -n } else { n })
}

pub fn lua_to_resp(val: LuaValue, out: &mut Vec<u8>) {
   match val {
      LuaValue::Nil => {
         resp::write_nil(out);
      }
      LuaValue::Boolean(false) => {
         resp::write_nil(out);
      }
      LuaValue::Boolean(true) => {
         resp::write_integer(out, 1);
      }
      LuaValue::Integer(i) => {
         resp::write_integer(out, i);
      }
      LuaValue::Number(f) => {
         resp::write_integer(out, f.trunc() as i64);
      }
      LuaValue::String(s) => {
         resp::write_bulk_bytes(out, &s.as_bytes());
      }
      LuaValue::Table(t) => {
         let len = t.raw_len();
         if len == 0 {
            if let Ok(LuaValue::String(s)) = t.raw_get::<LuaValue>("err") {
               let msg = s.to_str();
               let msg_ref = msg.as_deref().unwrap_or("ERR unknown");
               if msg_ref.starts_with("ERR")
                  || msg_ref.starts_with("WRONGTYPE")
                  || msg_ref.starts_with("NOSCRIPT")
               {
                  out.extend_from_slice(b"-");
                  resp::write_line_bytes(out, msg_ref.as_bytes());
                  out.extend_from_slice(b"\r\n");
               } else {
                  out.extend_from_slice(b"-ERR ");
                  resp::write_line_bytes(out, msg_ref.as_bytes());
                  out.extend_from_slice(b"\r\n");
               }
               return;
            }
            if let Ok(LuaValue::String(s)) = t.raw_get::<LuaValue>("ok") {
               if let Ok(msg) = s.to_str() {
                  resp::write_simple(out, &msg);
               } else {
                  resp::write_simple(out, "OK");
               }
               return;
            }
         }
         resp::write_array_header(out, len);
         for i in 1..=len {
            if let Ok(elem) = t.raw_get(i) {
               lua_to_resp(elem, out);
            } else {
               resp::write_nil(out);
            }
         }
      }
      _ => {
         resp::write_nil(out);
      }
   }
}

/// Compiled scripts kept per worker before the cache starts over.
const MAX_CACHED_SCRIPTS: usize = 4096;
/// Scripts found by their source, and the longest of them.
const MAX_BY_SOURCE: usize = 16;
const MAX_SOURCE_LEN: usize = 4096;
/// Misses after which those scripts make room for others.
const MAX_SOURCE_MISSES: u32 = 1024;
const HOOK_EVERY: u32 = 10_000;

/// `FYRODB_SCRIPT_TIME_LIMIT_MS` (default 10 s, 0 = unlimited).
fn time_limit() -> Option<std::time::Duration> {
   static LIMIT: std::sync::OnceLock<Option<std::time::Duration>> = std::sync::OnceLock::new();
   *LIMIT.get_or_init(|| {
      let ms = std::env::var("FYRODB_SCRIPT_TIME_LIMIT_MS")
         .ok()
         .and_then(|v| v.parse::<u64>().ok())
         .unwrap_or(10_000);
      (ms > 0).then(|| std::time::Duration::from_millis(ms))
   })
}

/// Count hooks slow the VM, so only scripts that can loop or recurse get one.
fn may_run_long(source: &str) -> bool {
   ["while", "for", "repeat", "goto", "function", "load"]
      .iter()
      .any(|word| source.contains(word))
}

fn arm_time_limit(lua: &Lua, limit: std::time::Duration) -> LuaResult<()> {
   let deadline = std::time::Instant::now() + limit;
   let every = LuaHookTriggers::new().every_nth_instruction(HOOK_EVERY);
   lua.set_global_hook(every, move |lua, _| {
      if std::time::Instant::now() < deadline {
         return Ok(LuaVmState::Continue);
      }
      // From here every instruction fails, so a script can't hide in `pcall`.
      let each = LuaHookTriggers::new().every_nth_instruction(1);
      lua.set_global_hook(each, |_, _| Err(time_limit_error()))?;
      Err(time_limit_error())
   })
}

fn time_limit_error() -> LuaError {
   LuaError::RuntimeError(
      "script exceeded the time limit and was stopped; earlier writes are kept".into(),
   )
}

struct ScopeGuard;

impl Drop for ScopeGuard {
   fn drop(&mut self) {
      CURRENT_STORE.set(std::ptr::null());
   }
}

pub fn eval_script(
   script: &str,
   keys: &[&str],
   argv: &[&str],
   store: &Arc<Store>,
   out: &mut Vec<u8>,
) {
   forget_old_scripts(store);
   let known = (script.len() <= MAX_SOURCE_LEN)
      .then(|| BY_SOURCE.with_borrow(|map| map.get(script).cloned()))
      .flatten();
   if let Some(compiled) = known {
      if let Some(used) = &compiled.used {
         store.touch_script(used);
      }
      return run(&compiled, keys, argv, store, out);
   }
   let mut buf = [0u8; 40];
   let sha1 = compute_sha1_hex_buf(script.as_bytes(), &mut buf);
   if let Some(compiled) = compiled(Some(script), sha1, store, out) {
      if script.len() <= MAX_SOURCE_LEN {
         remember_source(script, &compiled);
      }
      run(&compiled, keys, argv, store, out);
   }
}

fn remember_source(script: &str, compiled: &Rc<Compiled>) {
   BY_SOURCE.with_borrow_mut(|map| {
      if map.len() >= MAX_BY_SOURCE {
         let misses = SOURCE_MISSES.get() + 1;
         SOURCE_MISSES.set(misses % MAX_SOURCE_MISSES);
         if misses < MAX_SOURCE_MISSES {
            return;
         }
         map.clear();
      }
      map.insert(Box::from(script), Rc::clone(compiled));
   });
}

/// Runs a cached script; `false` if there is none with this SHA-1.
pub fn eval_sha(
   sha1: &str,
   keys: &[&str],
   argv: &[&str],
   store: &Arc<Store>,
   out: &mut Vec<u8>,
) -> bool {
   let mut buf = [0u8; 40];
   let norm_sha1 = normalize_sha1(sha1, &mut buf);
   forget_old_scripts(store);
   let at = out.len();
   match compiled(None, norm_sha1, store, out) {
      Some(compiled) => run(&compiled, keys, argv, store, out),
      // It is known, but does not compile.
      None if out.len() != at => {}
      None => return false,
   }
   true
}

/// Drops the compiled scripts after a change of store or `SCRIPT FLUSH`.
fn forget_old_scripts(store: &Store) {
   let epoch = store
      .script_epoch
      .load(std::sync::atomic::Ordering::Acquire);
   if LOCAL_STORE_ID.get() != store.store_id || LOCAL_SCRIPT_EPOCH.get() != epoch {
      clear_scripts();
      LOCAL_STORE_ID.set(store.store_id);
      LOCAL_SCRIPT_EPOCH.set(epoch);
   }
}

fn clear_scripts() {
   COMPILED.with_borrow_mut(|map| map.clear());
   BY_SOURCE.with_borrow_mut(|map| map.clear());
}

/// The compiled script of `sha1`, from `script` or the shared cache if this worker has not
/// run it yet. `None` if it is unknown, or if it does not compile and `out` says so.
fn compiled(
   script: Option<&str>,
   sha1: &str,
   store: &Arc<Store>,
   out: &mut Vec<u8>,
) -> Option<Rc<Compiled>> {
   if let Some(compiled) = COMPILED.with_borrow(|map| map.get(sha1).cloned()) {
      // A compiled hit never reaches the source cache, so refresh its recency here.
      if let Some(used) = &compiled.used {
         store.touch_script(used);
      }
      return Some(compiled);
   }
   if COMPILED.with_borrow(|map| map.len()) >= MAX_CACHED_SCRIPTS {
      clear_scripts();
   }
   let compile = |src: &str| {
      LUA.with(|lua| lua.load(src).into_function())
         .map(|func| (func, may_run_long(src)))
   };
   let result = match script {
      Some(src) => {
         store.ensure_script_cached(sha1, src);
         compile(src)
      }
      None => store.with_script(sha1, compile)?,
   };
   match result {
      Ok((func, loops)) => {
         let used = store.script_recency(sha1);
         if let Some(used) = &used {
            store.touch_script(used);
         }
         let compiled = Rc::new(Compiled { func, used, loops });
         COMPILED.with_borrow_mut(|map| map.insert(Box::from(sha1), Rc::clone(&compiled)));
         Some(compiled)
      }
      Err(err) => {
         let err_msg = err.to_string();
         out.extend_from_slice(b"-ERR Error compiling script: ");
         resp::write_line_bytes(out, err_msg.as_bytes());
         out.extend_from_slice(b"\r\n");
         None
      }
   }
}

fn run(script: &Compiled, keys: &[&str], argv: &[&str], store: &Arc<Store>, out: &mut Vec<u8>) {
   LUA.with(|lua| {
      CURRENT_STORE.set(store as *const Arc<Store>);
      let _guard = ScopeGuard;
      call::reset();

      let keys_len = keys.len();
      let last_klen = LAST_KEYS_LEN.get();
      if keys_len > 0 || last_klen > 0 {
         REUSABLE_KEYS.with_borrow(|opt| {
            if let Some(ref k_table) = *opt {
               for (i, &k) in keys.iter().enumerate() {
                  let _ = k_table.raw_seti(i + 1, k);
               }
               for i in (keys_len + 1)..=last_klen.max(k_table.raw_len()) {
                  let _ = k_table.raw_seti(i, LuaValue::Nil);
               }
            }
         });
         LAST_KEYS_LEN.set(keys_len);
      }

      let argv_len = argv.len();
      let last_alen = LAST_ARGV_LEN.get();
      if argv_len > 0 || last_alen > 0 {
         REUSABLE_ARGV.with_borrow(|opt| {
            if let Some(ref a_table) = *opt {
               for (i, &a) in argv.iter().enumerate() {
                  let _ = a_table.raw_seti(i + 1, a);
               }
               for i in (argv_len + 1)..=last_alen.max(a_table.raw_len()) {
                  let _ = a_table.raw_seti(i, LuaValue::Nil);
               }
            }
         });
         LAST_ARGV_LEN.set(argv_len);
      }

      let limit = time_limit().filter(|_| script.loops);
      // Compiling above and encoding the reply below touch no keys.
      let isolation = store.atomic_command_guard();
      let result: LuaResult<LuaValue> = match limit {
         Some(limit) => {
            let result = arm_time_limit(lua, limit).and_then(|_| script.func.call(()));
            lua.remove_global_hook();
            result
         }
         None => script.func.call(()),
      };
      drop(isolation);

      match result {
         Ok(val) => {
            lua_to_resp(val, out);
         }
         Err(err) => {
            let err_msg = err.to_string();
            out.extend_from_slice(b"-ERR Error running script: ");
            resp::write_line_bytes(out, err_msg.as_bytes());
            out.extend_from_slice(b"\r\n");
         }
      }
   })
}
