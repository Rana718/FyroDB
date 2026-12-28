use fyro_db::commands;
use fyro_db::storage::store::Store;
use std::sync::Arc;

fn run_cmd(store: &Arc<Store>, parts: &[&str]) -> String {
   let mut out = Vec::new();
   commands::execute(parts, store, &mut out);
   String::from_utf8(out).expect("valid utf-8 response")
}

#[test]
fn test_lua_eval_basic_returns() {
   let store = Arc::new(Store::new());

   assert_eq!(
      run_cmd(&store, &["EVAL", "return 'hello world'", "0"]),
      "$11\r\nhello world\r\n"
   );

   assert_eq!(run_cmd(&store, &["EVAL", "return 42", "0"]), ":42\r\n");

   assert_eq!(run_cmd(&store, &["EVAL", "return 42.9", "0"]), ":42\r\n");

   assert_eq!(run_cmd(&store, &["EVAL", "return true", "0"]), ":1\r\n");

   assert_eq!(run_cmd(&store, &["EVAL", "return false", "0"]), "$-1\r\n");

   assert_eq!(run_cmd(&store, &["EVAL", "return nil", "0"]), "$-1\r\n");

   assert_eq!(
      run_cmd(&store, &["EVAL", "return {'first', 100, false}", "0"]),
      "*3\r\n$5\r\nfirst\r\n:100\r\n$-1\r\n"
   );
}

#[test]
fn test_lua_keys_and_argv() {
   let store = Arc::new(Store::new());

   let script = "return {KEYS[1], KEYS[2], ARGV[1], ARGV[2]}";
   let res = run_cmd(&store, &["EVAL", script, "2", "k1", "k2", "a1", "a2"]);
   assert_eq!(
      res,
      "*4\r\n$2\r\nk1\r\n$2\r\nk2\r\n$2\r\na1\r\n$2\r\na2\r\n"
   );
}

#[test]
fn test_lua_redis_call_set_get_incr() {
   let store = Arc::new(Store::new());

   let script = r#"
      redis.call('SET', KEYS[1], ARGV[1])
      return redis.call('GET', KEYS[1])
   "#;
   assert_eq!(
      run_cmd(&store, &["EVAL", script, "1", "user:1", "alice"]),
      "$5\r\nalice\r\n"
   );

   let script_incr = r#"
      redis.call('SET', KEYS[1], ARGV[1])
      redis.call('INCR', KEYS[1])
      return redis.call('GET', KEYS[1])
   "#;
   assert_eq!(
      run_cmd(&store, &["EVAL", script_incr, "1", "counter", "10"]),
      "$2\r\n11\r\n"
   );
}

#[test]
fn test_lua_float_arguments_match_valkey_in_both_paths() {
   let store = Arc::new(Store::new());
   let script = r#"
      local values = {
         1.25, 42.0, 10/2, 1e100, -0.0, math.huge, -math.huge, 0/0,
         1e-5, 1e17, 1e-7, 1.23e-5, 4.61e18, 4.62e18, 0.3333333333333333
      }
      local fallback = {}
      local keys = {}
      for i, value in ipairs(values) do
         local stack_key = 'stack:' .. i
         local fallback_key = 'fallback:' .. i
         redis.call('SET', stack_key, value)
         keys[#keys + 1] = stack_key
         keys[#keys + 1] = fallback_key
         fallback[#fallback + 1] = fallback_key
         fallback[#fallback + 1] = value
      end
      redis.call('MSET', table.unpack(fallback))
      return redis.call('MGET', table.unpack(keys))
   "#;

   let expected = [
      "1.25",
      "42",
      "5",
      "1e+100",
      "0",
      "inf",
      "-inf",
      "-nan",
      "0.00001",
      "100000000000000000",
      "1e-7",
      "1.23e-5",
      "4610000000000000000",
      "4.62e+18",
      "0.3333333333333333",
   ];
   let mut want = format!("*{}\r\n", expected.len() * 2);
   for s in expected {
      want.push_str(&format!("${}\r\n{s}\r\n${}\r\n{s}\r\n", s.len(), s.len()));
   }
   assert_eq!(run_cmd(&store, &["EVAL", script, "0"]), want);

   let int_cmd_script = r#"
      redis.call('SET', 'numk', '1')
      local exp_ok = redis.call('EXPIRE', 'numk', 100/2)
      local inc_res = redis.call('INCRBY', 'numk', 10/2)
      local p_set = redis.pcall('SET', 'pnumk', 10/2)
      local p_get = redis.pcall('GET', 'pnumk')
      local p_nan = redis.pcall('SET', 'pnan', -(0/0))
      local p_nan_get = redis.pcall('GET', 'pnan')
      return {exp_ok, inc_res, p_get, p_nan_get}
   "#;
   assert_eq!(
      run_cmd(&store, &["EVAL", int_cmd_script, "0"]),
      "*4\r\n:1\r\n:6\r\n$1\r\n5\r\n$3\r\nnan\r\n"
   );
}

#[test]
fn test_lua_redis_call_error_propagation() {
   let store = Arc::new(Store::new());

   // Wrong type error in redis.call should fail the script
   let script = r#"
      redis.call('SET', KEYS[1], 'not_a_hash')
      return redis.call('HGET', KEYS[1], 'field')
   "#;
   let res = run_cmd(&store, &["EVAL", script, "1", "str_key"]);
   assert!(res.starts_with("-ERR Error running script:"));
   assert!(res.contains("WRONGTYPE"));
}

#[test]
fn test_lua_redis_pcall() {
   let store = Arc::new(Store::new());

   // pcall catches error and returns {err = msg}
   let script = r#"
      redis.call('SET', KEYS[1], 'not_a_hash')
      local res = redis.pcall('HGET', KEYS[1], 'field')
      if type(res) == 'table' and res.err ~= nil then
         return "caught_error"
      else
         return "no_error"
      end
   "#;
   assert_eq!(
      run_cmd(&store, &["EVAL", script, "1", "pcall_key"]),
      "$12\r\ncaught_error\r\n"
   );
}

#[test]
fn test_lua_status_and_error_replies() {
   let store = Arc::new(Store::new());

   assert_eq!(
      run_cmd(&store, &["EVAL", "return redis.status_reply('PONG')", "0"]),
      "+PONG\r\n"
   );

   // error_reply
   assert_eq!(
      run_cmd(
         &store,
         &["EVAL", "return redis.error_reply('Custom Error')", "0"]
      ),
      "-ERR Custom Error\r\n"
   );
}

#[test]
fn test_lua_sha1hex() {
   let store = Arc::new(Store::new());

   // Standard SHA1 of "hello world" is 2aae6c35c94fcfb415dbe95f408b9ce91ee846ed
   assert_eq!(
      run_cmd(
         &store,
         &["EVAL", "return redis.sha1hex('hello world')", "0"]
      ),
      "$40\r\n2aae6c35c94fcfb415dbe95f408b9ce91ee846ed\r\n"
   );
}

#[test]
fn test_lua_cjson() {
   let store = Arc::new(Store::new());

   let script = r#"
      local doc = cjson.decode('{"name":"rana","score":100}')
      return {doc.name, doc.score}
   "#;
   assert_eq!(
      run_cmd(&store, &["EVAL", script, "0"]),
      "*2\r\n$4\r\nrana\r\n:100\r\n"
   );

   let script_enc = r#"
      local t = { count = 42 }
      return cjson.encode(t)
   "#;
   assert_eq!(
      run_cmd(&store, &["EVAL", script_enc, "0"]),
      "$12\r\n{\"count\":42}\r\n"
   );
}

#[test]
fn test_lua_bit_ops() {
   let store = Arc::new(Store::new());

   assert_eq!(
      run_cmd(&store, &["EVAL", "return bit.band(6, 3)", "0"]),
      ":2\r\n"
   );
   assert_eq!(
      run_cmd(&store, &["EVAL", "return bit.bor(4, 1)", "0"]),
      ":5\r\n"
   );
}

#[test]
fn test_script_load_exists_flush_evalsha() {
   let store = Arc::new(Store::new());

   let script = "return tonumber(ARGV[1]) * 2";

   let load_res = run_cmd(&store, &["SCRIPT", "LOAD", script]);
   assert!(load_res.starts_with("$40\r\n"));
   let sha1 = load_res.trim().lines().nth(1).unwrap().trim();

   let exists_res = run_cmd(
      &store,
      &[
         "SCRIPT",
         "EXISTS",
         sha1,
         "0000000000000000000000000000000000000000",
      ],
   );
   assert_eq!(exists_res, "*2\r\n:1\r\n:0\r\n");

   let evalsha_res = run_cmd(&store, &["EVALSHA", sha1, "0", "21"]);
   assert_eq!(evalsha_res, ":42\r\n");

   let flush_res = run_cmd(&store, &["SCRIPT", "FLUSH"]);
   assert_eq!(flush_res, "+OK\r\n");

   let no_script_res = run_cmd(&store, &["EVALSHA", sha1, "0", "21"]);
   assert_eq!(
      no_script_res,
      "-NOSCRIPT No matching script. Please use EVAL.\r\n"
   );
}

#[test]
fn test_lua_nested_eval_rejected() {
   let store = Arc::new(Store::new());

   let script = r#"
      return redis.call('EVAL', 'return 1', 0)
   "#;
   let res = run_cmd(&store, &["EVAL", script, "0"]);
   assert!(res.contains("This Redis command is not allowed from scripts"));
}

#[test]
fn test_lua_rate_limiter_and_conditional_cas() {
   let store = Arc::new(Store::new());

   let rate_limiter = r#"
      local current = redis.call('INCR', KEYS[1])
      if current == 1 then
         redis.call('EXPIRE', KEYS[1], ARGV[1])
      end
      return current
   "#;

   assert_eq!(
      run_cmd(&store, &["EVAL", rate_limiter, "1", "rate:user_123", "60"]),
      ":1\r\n"
   );
   assert_eq!(
      run_cmd(&store, &["EVAL", rate_limiter, "1", "rate:user_123", "60"]),
      ":2\r\n"
   );

   let cas = r#"
      local old = redis.call('GET', KEYS[1])
      if old == ARGV[1] then
         redis.call('SET', KEYS[1], ARGV[2])
         return 1
      else
         return 0
      end
   "#;

   run_cmd(&store, &["SET", "cas_key", "version1"]);

   // Wrong expected value -> returns 0, no update
   assert_eq!(
      run_cmd(
         &store,
         &["EVAL", cas, "1", "cas_key", "wrong_val", "version2"]
      ),
      ":0\r\n"
   );
   assert_eq!(run_cmd(&store, &["GET", "cas_key"]), "$8\r\nversion1\r\n");

   // Correct expected value -> returns 1, updates
   assert_eq!(
      run_cmd(
         &store,
         &["EVAL", cas, "1", "cas_key", "version1", "version2"]
      ),
      ":1\r\n"
   );
   assert_eq!(run_cmd(&store, &["GET", "cas_key"]), "$8\r\nversion2\r\n");
}

#[test]
fn test_lua_precompiled_bytecode_reuse_and_throughput() {
   let store = Arc::new(Store::new());

   let script = "return redis.call('INCR', KEYS[1])";
   let load_res = run_cmd(&store, &["SCRIPT", "LOAD", script]);
   let sha = load_res
      .trim_start_matches("$40\r\n")
      .trim_end_matches("\r\n");

   let start = std::time::Instant::now();
   for i in 1..=5_000 {
      let res = run_cmd(&store, &["EVALSHA", sha, "1", "loop_counter"]);
      assert_eq!(res, format!(":{i}\r\n"));
   }
   let elapsed = start.elapsed();
   // 5,000 in-memory Redis calls inside Lua scripts should execute under 250ms
   assert!(
      elapsed.as_millis() < 250,
      "5,000 iterations took {elapsed:?}"
   );
}

#[test]
fn test_lua_uppercase_sha1_and_normalization() {
   let store = Arc::new(Store::new());

   let script = "return 999";
   let load_res = run_cmd(&store, &["SCRIPT", "LOAD", script]);
   let sha = load_res
      .trim_start_matches("$40\r\n")
      .trim_end_matches("\r\n");
   let sha_upper = sha.to_ascii_uppercase();

   assert_eq!(
      run_cmd(&store, &["SCRIPT", "EXISTS", &sha_upper]),
      "*1\r\n:1\r\n"
   );

   assert_eq!(run_cmd(&store, &["EVALSHA", &sha_upper, "0"]), ":999\r\n");
}

#[test]
fn test_lua_script_flush_epoch_invalidation() {
   let store = Arc::new(Store::new());

   let script = "return 'epoch_test'";
   let sha_res = run_cmd(&store, &["SCRIPT", "LOAD", script]);
   let sha = sha_res
      .trim_start_matches("$40\r\n")
      .trim_end_matches("\r\n");

   assert_eq!(
      run_cmd(&store, &["EVALSHA", sha, "0"]),
      "$10\r\nepoch_test\r\n"
   );

   assert_eq!(run_cmd(&store, &["SCRIPT", "FLUSH"]), "+OK\r\n");

   // EVALSHA must now fail with NOSCRIPT
   assert_eq!(
      run_cmd(&store, &["EVALSHA", sha, "0"]),
      "-NOSCRIPT No matching script. Please use EVAL.\r\n"
   );
}

#[test]
fn test_non_scripting_paths_unaffected() {
   let store = Arc::new(Store::new());

   // Set normal keys before script
   assert_eq!(run_cmd(&store, &["SET", "normal_k1", "val1"]), "+OK\r\n");
   assert_eq!(run_cmd(&store, &["SET", "normal_k2", "val2"]), "+OK\r\n");

   // Run complex script
   let script = r#"
      redis.call('SET', 'script_k', 'from_script')
      return redis.call('GET', KEYS[1])
   "#;
   assert_eq!(
      run_cmd(&store, &["EVAL", script, "1", "normal_k1"]),
      "$4\r\nval1\r\n"
   );

   // Normal paths after script continue to function with zero interference
   assert_eq!(run_cmd(&store, &["GET", "normal_k1"]), "$4\r\nval1\r\n");
   assert_eq!(run_cmd(&store, &["GET", "normal_k2"]), "$4\r\nval2\r\n");
   assert_eq!(
      run_cmd(&store, &["GET", "script_k"]),
      "$11\r\nfrom_script\r\n"
   );
   assert_eq!(
      run_cmd(&store, &["MGET", "normal_k1", "normal_k2"]),
      "*2\r\n$4\r\nval1\r\n$4\r\nval2\r\n"
   );
   assert_eq!(run_cmd(&store, &["PING"]), "+PONG\r\n");
}

#[test]
fn replies_become_the_same_lua_values_as_ever() {
   let store = Arc::new(Store::new());
   let eval = |script: &str| run_cmd(&store, &["EVAL", script, "0"]);
   assert_eq!(
      eval("return redis.call('SET', 'n', 1.5, 'NX').ok"),
      "$2\r\nOK\r\n"
   );
   assert_eq!(
      eval("return type(redis.call('GET', 'none'))"),
      "$7\r\nboolean\r\n"
   );
   // More arguments than fit on the stack buffer, of every type a command takes.
   assert_eq!(
      eval("return redis.call('RPUSH', 'l', 1, 2.5, 'x', true, false, nil, -7, 'long enough', 9)"),
      ":9\r\n"
   );
   assert_eq!(
      eval("return table.concat(redis.call('LRANGE', 'l', 0, -1), ',')"),
      "$29\r\n1,2.5,x,1,0,,-7,long enough,9\r\n"
   );
   assert_eq!(
      eval("redis.call('XADD', 's', '1-1', 'f', 'v') return redis.call('XRANGE', 's', '-', '+')"),
      "*1\r\n*2\r\n$3\r\n1-1\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n"
   );
   // An error of `call` is an object, one of `pcall` a table.
   let caught = eval(
      "local ok, e = pcall(redis.call, 'LPUSH', 'n', 1) return {tostring(ok), type(e), tostring(e)}",
   );
   assert!(
      caught.starts_with("*3\r\n$5\r\nfalse\r\n$8\r\nuserdata\r\n"),
      "{caught}"
   );
   assert!(caught.contains("runtime error: WRONGTYPE"), "{caught}");
   assert_eq!(
      eval("return redis.pcall('LPUSH', 'n', 1).err"),
      "$65\r\nWRONGTYPE Operation against a key holding the wrong kind of value\r\n"
   );
   // Both raise what is no reply, and the next call works again.
   assert!(eval("return redis.pcall('GET', {})").contains("Invalid argument type"));
   assert_eq!(
      eval("local f = coroutine.wrap(function() return redis.call('GET', 'n') end) return f()"),
      "$3\r\n1.5\r\n"
   );
}

#[test]
fn a_finalizer_cannot_call_in_the_middle_of_a_reply() {
   let store = Arc::new(Store::new());
   run_cmd(&store, &["SET", "k", "value"]);
   let script = r#"
      for i = 1, 20000 do
         setmetatable({}, { __gc = function() pcall(redis.call, 'SET', 'other', 'x') end })
         local got = redis.call('MGET', 'k', 'k', 'k')
         if got[1] ~= 'value' or got[2] ~= 'value' or got[3] ~= 'value' then return 'bad' end
      end
      return 'good'
   "#;
   assert_eq!(run_cmd(&store, &["EVAL", script, "0"]), "$4\r\ngood\r\n");
   assert_eq!(run_cmd(&store, &["GET", "k"]), "$5\r\nvalue\r\n");
}

#[test]
fn scripts_found_by_source_follow_flushes_and_stay_apart() {
   let store = Arc::new(Store::new());
   for round in 0..3 {
      // More of them than the cache by source holds.
      for i in 0..40 {
         let script = format!("return {i}");
         let want = format!(":{i}\r\n");
         assert_eq!(run_cmd(&store, &["EVAL", &script, "0"]), want, "{round}");
         assert_eq!(run_cmd(&store, &["EVAL", &script, "0"]), want, "{round}");
      }
   }
   let sha = fyro_db::scripting::compute_sha1_hex(b"return 0");
   assert_eq!(run_cmd(&store, &["EVALSHA", &sha, "0"]), ":0\r\n");
   run_cmd(&store, &["SCRIPT", "FLUSH"]);
   assert!(run_cmd(&store, &["EVALSHA", &sha, "0"]).starts_with("-NOSCRIPT"));
   assert_eq!(run_cmd(&store, &["EVAL", "return 0", "0"]), ":0\r\n");
   // The run after a flush puts the script back for every worker.
   assert_eq!(run_cmd(&store, &["SCRIPT", "EXISTS", &sha]), "*1\r\n:1\r\n");
   let broken = run_cmd(&store, &["EVAL", "return return", "0"]);
   assert!(
      broken.starts_with("-ERR Error compiling script"),
      "{broken}"
   );
}
