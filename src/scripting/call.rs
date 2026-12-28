//! `redis.call` and `redis.pcall` on Lua's C API: the arguments are read where they lie on
//! the Lua stack and the reply is pushed without a Rust value in between.

use super::*;
use mlua::ffi;
use std::ffi::{c_char, c_int};

/// Registry name of the function that raises `FAILURE`.
const RAISE: &std::ffi::CStr = c"_fyro_raise";

thread_local! {
   /// The message of a call that failed, on its way to `RAISE`.
   static FAILURE: Cell<Option<String>> = const { Cell::new(None) };
   /// A call is running, so that a finalizer cannot start another one in its buffers.
   static CALLING: Cell<bool> = const { Cell::new(false) };
}

/// For the start of a script.
pub(super) fn reset() {
   CALLING.set(false);
}

/// Sets `call` and `pcall` of the `redis` table.
pub(super) fn install(lua: &Lua, redis: &LuaTable) -> LuaResult<()> {
   let raise = lua.create_function(|lua, ()| -> LuaResult<()> {
      let message = FAILURE.try_with(Cell::take).ok().flatten();
      // Level 1 leaves this function out, so the client sees only its own calls.
      Err(LuaError::CallbackError {
         traceback: lua.traceback(None, 1)?.to_string_lossy(),
         cause: LuaError::RuntimeError(message.unwrap_or_default()).into(),
      })
   })?;
   lua.set_named_registry_value(RAISE.to_str().unwrap_or_default(), raise)?;
   // SAFETY: both keep to the C API's rules, see `enter`.
   unsafe {
      redis.set("call", lua.create_c_function(redis_call)?)?;
      redis.set("pcall", lua.create_c_function(redis_pcall)?)
   }
}

unsafe extern "C-unwind" fn redis_call(state: *mut ffi::lua_State) -> c_int {
   unsafe { enter::<false>(state) }
}

unsafe extern "C-unwind" fn redis_pcall(state: *mut ffi::lua_State) -> c_int {
   unsafe { enter::<true>(state) }
}

/// Why a call has no reply.
enum Refused {
   /// Raised by `call`, a table with `err` from `pcall`.
   Error(&'static str),
   /// Raised by both.
   Raise(&'static str),
}

/// # Safety
/// `state` is the running Lua state. Lua leaves this frame by `longjmp` when it raises an
/// error, so nothing here may need dropping across `push_reply`, `push_field` or `lua_call`.
unsafe fn enter<const PCALL: bool>(state: *mut ffi::lua_State) -> c_int {
   unsafe {
      if CALLING.replace(true) {
         return raise(state, b"redis.call() inside another call");
      }
      let refused = match execute(state) {
         Ok((reply, len)) => {
            // Only the next call writes to the buffer, and `CALLING` holds that one off.
            let mut reply = std::slice::from_raw_parts(reply, len);
            match push_reply::<PCALL>(state, &mut reply) {
               Ok(()) => {
                  CALLING.set(false);
                  return 1;
               }
               Err(message) => {
                  let failure = failure_text(message);
                  fail(failure);
                  CALLING.set(false);
                  return raise_failure(state);
               }
            }
         }
         Err(refused) => refused,
      };
      CALLING.set(false);
      match refused {
         Refused::Error(message) if PCALL => {
            push_field(state, c"err", message.as_bytes());
            1
         }
         Refused::Error(message) | Refused::Raise(message) => raise(state, message.as_bytes()),
      }
   }
}

/// Leaves the message for `RAISE`. Finalizers still call when the thread ends and its
/// storage is gone.
fn fail(message: String) {
   let _ = FAILURE.try_with(|failure| failure.set(Some(message)));
}

fn failure_text(message: &[u8]) -> String {
   std::str::from_utf8(message)
      .unwrap_or("ERR unknown")
      .to_string()
}

unsafe fn raise(state: *mut ffi::lua_State, message: &[u8]) -> c_int {
   fail(failure_text(message));
   unsafe { raise_failure(state) }
}

unsafe fn raise_failure(state: *mut ffi::lua_State) -> c_int {
   unsafe {
      ffi::lua_getfield(state, ffi::LUA_REGISTRYINDEX, RAISE.as_ptr());
      ffi::lua_call(state, 0, 0);
   }
   0
}

/// Runs the command on the stack; its reply is in the buffer of `SCRATCH` until the next one.
///
/// # Safety
/// `state` is the running Lua state. Nothing called here raises a Lua error.
unsafe fn execute(state: *mut ffi::lua_State) -> Result<(*const u8, usize), Refused> {
   let store = CURRENT_STORE.get();
   if store.is_null() {
      return Err(Refused::Raise("redis.call() invoked without active store"));
   }
   // SAFETY: `run` keeps the store alive and clears the pointer when it is done.
   let store = unsafe { &*store };
   let count = unsafe { ffi::lua_gettop(state) };
   if count == 0 {
      return Err(Refused::Error(
         "ERR wrong number of arguments for 'redis.call'",
      ));
   }
   SCRATCH.with_borrow_mut(|scratch| {
      scratch.prepare_for_cmd();
      let ScratchBuffers {
         resp_buf,
         num_strings,
      } = scratch;
      let mut parts: SmallVec<[&str; STACK_ARGS_CAP]> = SmallVec::new();
      for index in 1..=count {
         if unsafe { ffi::lua_type(state, index) } == ffi::LUA_TSTRING {
            let mut len = 0;
            // SAFETY: a string is not converted, and it stays in place while on the stack.
            parts.push(key_str(unsafe {
               let data = ffi::lua_tolstring(state, index, &mut len);
               std::slice::from_raw_parts(data.cast::<u8>(), len)
            }));
         } else {
            num_strings.push((index, unsafe { number_text(state, index) }?));
            parts.push("");
         }
      }
      for (index, text) in num_strings.iter() {
         parts[*index as usize - 1] = text.as_str();
      }
      run_command(store, &parts, resp_buf)?;
      Ok((resp_buf.as_ptr(), resp_buf.len()))
   })
}

/// The text of an argument that is no string.
unsafe fn number_text(state: *mut ffi::lua_State, index: c_int) -> Result<SmallStr, Refused> {
   let (mut digits, mut float) = ([0u8; 32], ryu::Buffer::new());
   unsafe {
      Ok(match ffi::lua_type(state, index) {
         ffi::LUA_TNUMBER if ffi::lua_isinteger(state, index) != 0 => {
            let n = ffi::lua_tointegerx(state, index, std::ptr::null_mut());
            SmallStr::new(format_i64(n, &mut digits))
         }
         ffi::LUA_TNUMBER => {
            let n = ffi::lua_tonumberx(state, index, std::ptr::null_mut());
            SmallStr::new(format_lua_number(n, &mut digits, &mut float))
         }
         ffi::LUA_TBOOLEAN if ffi::lua_toboolean(state, index) != 0 => SmallStr::new("1"),
         ffi::LUA_TBOOLEAN => SmallStr::new("0"),
         ffi::LUA_TNIL => SmallStr::default(),
         _ => {
            return Err(Refused::Raise("Invalid argument type for redis command"));
         }
      })
   }
}

fn run_command(store: &Arc<Store>, parts: &[&str], reply: &mut Vec<u8>) -> Result<(), Refused> {
   if disallowed_in_script(parts[0].as_bytes()) {
      return Err(Refused::Error(
         "ERR This Redis command is not allowed from scripts",
      ));
   }
   if !parts
      .iter()
      .all(|part| crate::utils::util::is_utf8(part.as_bytes()))
      && !crate::commands::binary::accepts(parts)
   {
      return Err(Refused::Error("ERR invalid UTF-8 in request"));
   }
   crate::commands::execute(parts, store, reply);
   crate::handler::dispatch::record_mutation(store, parts, reply);
   Ok(())
}

unsafe fn push_bytes(state: *mut ffi::lua_State, bytes: &[u8]) {
   unsafe {
      ffi::lua_pushlstring(state, bytes.as_ptr().cast::<c_char>(), bytes.len());
   }
}

/// Pushes a table with one field.
unsafe fn push_field(state: *mut ffi::lua_State, name: &std::ffi::CStr, value: &[u8]) {
   unsafe {
      ffi::lua_createtable(state, 0, 1);
      push_bytes(state, value);
      ffi::lua_setfield(state, -2, name.as_ptr());
   }
}

/// Pushes the Lua value of the reply at the start of `input`. An error that has to be raised
/// comes back as its message.
///
/// # Safety
/// As for `enter`.
unsafe fn push_reply<'a, const PCALL: bool>(
   state: *mut ffi::lua_State,
   input: &mut &'a [u8],
) -> Result<(), &'a [u8]> {
   unsafe {
      let Some((&prefix, rest)) = input.split_first() else {
         ffi::lua_pushnil(state);
         return Ok(());
      };
      *input = rest;
      let line = read_crlf_line(input).ok_or(&b"unexpected end of reply"[..])?;
      match prefix {
         b'+' => push_field(state, c"ok", utf8_or(line, "")),
         b'-' if PCALL => push_field(state, c"err", utf8_or(line, "ERR unknown")),
         b'-' => return Err(line),
         b':' => ffi::lua_pushinteger(state, parse_i64_fast(line).unwrap_or(0)),
         b'$' => match usize::try_from(parse_i64_fast(line).unwrap_or(-1)) {
            // A missing value is `false` in Lua.
            Err(_) => ffi::lua_pushboolean(state, 0),
            Ok(len) => {
               let data = input
                  .get(..len)
                  .filter(|_| input.len() >= len + 2)
                  .ok_or(&b"unexpected end of bulk string data"[..])?;
               *input = &input[len + 2..];
               push_bytes(state, data);
            }
         },
         b'*' => match usize::try_from(parse_i64_fast(line).unwrap_or(-1)) {
            Err(_) => ffi::lua_pushboolean(state, 0),
            Ok(count) => {
               if ffi::lua_checkstack(state, 4) == 0 {
                  return Err(b"reply is nested too deeply");
               }
               ffi::lua_createtable(state, c_int::try_from(count).unwrap_or(0), 0);
               for i in 1..=count {
                  push_reply::<PCALL>(state, input)?;
                  ffi::lua_rawseti(state, -2, i as ffi::lua_Integer);
               }
            }
         },
         b'_' => ffi::lua_pushboolean(state, 0),
         b'#' => ffi::lua_pushboolean(state, c_int::from(line == b"t")),
         b',' => {
            let number = std::str::from_utf8(line).ok().and_then(|s| s.parse().ok());
            ffi::lua_pushnumber(state, number.unwrap_or(0.0));
         }
         _ => ffi::lua_pushnil(state),
      }
      Ok(())
   }
}

fn utf8_or<'a>(line: &'a [u8], other: &'static str) -> &'a [u8] {
   match std::str::from_utf8(line) {
      Ok(_) => line,
      Err(_) => other.as_bytes(),
   }
}
