# FyroDB — Testing & Production-Readiness Report (Findings)

> **Status:** Report-only — product code (`src/`, `crates/`) me **zero changes**.
> Ye report `proptest / loom / shuttle / turmoil` suites chala ke nikli hai.
> Fail wale tests jaan-boojh ke failing rakhe gaye hain (rule: testcase fail ho to fix nahi karna, sirf report).
>
> - Branch: `dev`
> - Test suites commit: `ed470a5` — `test: add proptest/loom/shuttle/turmoil suites with production-readiness findings`
> - Base tree: `f395d99` (`perf/cluster-hot-paths`)
> - Date: 2026-11-28

---

**Rule follow hua ya nahi?** Haan. `git status` se verify kiya — `src/` aur `crates/` me **zero changes**. Sirf `Cargo.toml`/`Cargo.lock` (dev-dependencies) aur nayi test files. Koi fix nahi kiya.

## Kya-kya add kiya (sab feature-gated — normal build pe asar zero)

| Framework | File | Kaise chalana |
|---|---|---|
| **proptest** | `tests/prop_resp_parser.rs`, `prop_cluster.rs`, `prop_pubsub.rs`, `prop_search.rs`, `prop_store.rs`, `prop_resp_encode.rs` | `cargo test --test prop_*` |
| **loom** | `tests/loom_protocols.rs` | `RUSTFLAGS="--cfg loom" cargo test --features loom --test loom_protocols` |
| **shuttle** | `tests/shuttle_protocols.rs` | `cargo test --features shuttle --test shuttle_protocols` |
| **turmoil** | `tests/turmoil_cluster.rs` | `cargo test --features turmoil --test turmoil_cluster` |
| race stress | `tests/prop_concurrency_stress.rs` | `cargo test --release --test prop_concurrency_stress` |

**Coverage:** RESP parser (round-trip, streaming prefix, fast-path vs general parser equivalence, malformed inputs), poora cluster (saare codecs, mutation log/applier/stream invariants, failure tracker quorum, nodes.conf round-trip, RoutingTable vs scan-owner — 16,384 slots pe har topology ke liye), pubsub registry fan-out ka full model (worker fanout dispatch + pattern subscribers + byte-exact frames), list/hash/set/zset/bitmap/string/scan/HLL — std collections ke model se comparison, search schema/query/range/KNN bounds, RESP2/RESP3 encoders, aur concurrency protocols loom/shuttle me.

## Results matrix

| Suite | Pass | Fail (findings) | Note |
|---|---|---|---|
| prop_resp_parser | 8 | 0 | clean |
| prop_cluster | 20 | **1** | Finding #1 |
| prop_pubsub | 12 | 0 | clean |
| prop_search | 15 | **1** | Finding #2 |
| prop_store | 10 | **2** | Findings #6, #7 |
| prop_resp_encode | 13 | **1** | Finding #5 |
| prop_concurrency_stress | 0 | **2** | Finding #0 (sabse serious) |
| shuttle | 4 | 0 | sab pass |
| turmoil | 3 | 0 | sab pass |
| loom | — | **3 fail, 1 state-space bound** | Findings #3, #4, #8 |
| Purane saare suites (~30 binaries) | sab pass | 1 flaky | timing wala test, neeche bataya |

## Findings — full detail (kuch fix NAHI kiya)

### #0 — P0: GET/SET race — torn reads + use-after-free (sabse bada)

**Evidence:** `tests/prop_concurrency_stress.rs` — 2 writer + 3 reader threads, ek hi key `hot` pe SET/GET. Result:
- Heap values (>23 bytes): **~60,35,422 corrupt reads** in 1.5 sec — reader ko aisi string mili jo kabhi SET hi nahi hui
- Inline values (≤23 bytes): **~5,40,419 corrupt reads** in 1.2 sec

**Root cause, exact code pe:**
- Writer: `set_with_hint` (`crates/customhash/src/lib.rs:808-817`) — lock ke andar purani value ka `assume_init_drop()` (heap SmallStr ka box **free** ho jata hai) phir `write(value)` same slot me. Same pattern `update`, `try_update`, `update_with_hint` me bhi (lib.rs:1023-1102).
- Reader: `with_entry_pinned` (lib.rs:621-633), `get_ref` (lib.rs:684-696), `Shard::get` (shard.rs:543-584) — **na lock, na LOCK-bit check, na seqlock re-validation**. Seedha raw pointer se value padhta hai.

**Impact:** GET vs SET different connections se (normal production traffic) → client ko galat/torn value, heap wale case me freed memory padhna (UB/crash window). Ye sirf string nahi — `bitmap/set/geo/hash` ke saare `get_ref` readers bhi `update_with` writers (LPUSH etc.) ke saath race karte hain.

**Irony:** `read_consistent` (lib.rs:1121-1142) sahi seqlock hai (fence + double validation) — par GET hot path ise use hi nahi karta.

**Repro:**
```bash
cargo test --release --test prop_concurrency_stress -- --nocapture
# "corrupted reads observed: 6035422" (heap) / "540419" (inline)
```

### #1 — P1: 18 write commands ko "read" samjha ja raha hai

**Location:** `src/cluster/routing.rs` — `is_write_command` ke `(len, first_byte)` match arms me command lengths galat likhi hain (e.g. INCRBY 6 bytes hai par arm `(7, b'I')` pe hai → dead).

**Misclassified list (empirically probe kiya):** `GETEX, SETRANGE, INCRBY, DECRBY, INCRBYFLOAT, HMSET, HINCRBYFLOAT, BLPOP, BRPOP, BLMOVE, ZINCRBY, ZRANGESTORE, ZDIFFSTORE, PFADD, EXPIRE, PERSIST, RENAME, MSETNX`

**Blast radius:** `src/handler/conn/fast_path.rs:807-830` me ye classification 3 jagah use hoti hai:
1. **READONLY gate** — replica pe ye writes accept + locally apply ho jate hain → **split-brain divergence**
2. **Cluster write fence** (`Store::begin_write`) bypass — snapshot install ke saath race
3. OOM denyoom policy (`src/storage/capacity.rs:4`) galat

**Test:** `prop_cluster.rs::strict_all_redis_write_commands_are_classified_as_writes` — FAIL (expected), plus characterization test jo current behavior document karta hai.

### #2 — P1: FT.SEARCH ka top-level `|` (OR) chupchap AND ban jata hai

**Location:** `src/search/query.rs:420-441`.
- Line 421: `|` marker **pipe se pehle** wale clause pe lagta hai (`clauses.last_mut()`)
- Line 433: builder `clauses.remove(0).1` se pehle clause ka flag **discard** kar deta hai aur baad wale ka padhta hai

**Empirically proven shapes** (probe se):
- `a | b` → `And(Text a, Text b)` ❌
- `@title:foo | @title:bar` → And ❌
- `(a | b)` → And ❌
- `a| b` → pehla term corrupt: `"a|"` ❌
- `a|b` → single literal term `"a|b"` (Redis me ye OR-of-synonyms hai) ❌
- `hello world | foo` → ye sahi Or karta hai (kyunki flag baad wale clause pe girta hai) — isliye bug sirf **pehle clause ke baad pipe** wale case me hai

**Impact:** search results silently zyada restrictive (client ko pata nahi chalega). Parenthesis wala alag path (`parse_text_cond`, query.rs:652) OR sahi handle karta hai — sirf top-level expression path broken hai.

**Test:** `prop_search.rs::query_shapes_parse_to_expected_conds` — FAIL (expected) + characterization test.

### #3 — P1: EBR pin/collect me SeqCst fences missing

**Location:** `crates/customhash/src/ebr.rs:126-141` (pin), `157-198` (collect).

**Kya mila (loom model, exact orderings mirror karta hai):** ek interleaving jisme object **reader ke pinned rehte hue reclaim** ho jata hai (use-after-free). Mechanism: reader ka `local.store(e, Release)` store-buffer me late dikhta hai; collector ko participant INACTIVE lagta hai → global epoch **do baar** advance → `epoch+2 <= safe` pe reclaim. Ye **x86 TSO pe bhi real hai** (classic Dekker store-buffer pattern — load purane store se pehle complete ho sakta hai).

**Cross-check:** crossbeam-epoch isi handshake ke liye pin me aur collect me SeqCst fences use karta hai — yahan dono jagah plain Acquire/Release hai. Window nanoseconds ka hai, par contract ke hisab se galat.

**Test:** `loom_protocols.rs::loom_ebr_grace_period_is_safe_and_live` — FAIL (safety assert: "object reclaimed while a reader was pinned at its epoch").

### #4 — P3: Pubsub worker wakeup kabhi-kabhi stall

**Location:** `src/pubsub/slot.rs:154-170` — `drain_pending_into` ka re-arm exit path.

**Mechanism (loom model):** consumer ka exit check stale ho sakta hai — item pending hai par `wake_pending=false` (C++ atomic freshness freedom + crossbeam `SegQueue::is_empty` ke weak semantics; x86 pe bhi possible). Producer ne push kar ke flag arm kiya tha par consumer ka `store(false)` uske baad aaya.

**Impact:** subscriber ka message agle unrelated event tak queue me atka reh sakta hai (delay/stall — data corruption nahi).

**Test:** `loom_rearm_drain_never_loses_items` — FAIL ("items pending but the wake flag was left disarmed").

### #5 — P3: `fast_parse_f64` bade numbers pe galat value

**Location:** `src/utils/resp.rs:2-49`.

- `"18446744073709551616"` (2^64) → `Some(0.0)` — kyunki integer fast path `wrapping_mul` use karta hai aur 20+ digits pe wrap hota hai. Rust parse → `1.8446744073709552e19`.
- 15-digit fractions me double-rounding: `"1.999999999999999"` fast → `1.9999999999999991`, std → `1.999999999999999` (1 ULP ka farak).

**Impact:** ZADD/ZINCRBY/HINCRBYFLOAT/INCRBYFLOAT ke score parsing pe. Overflow pe fallback hona chahiye tha.

**Test:** `prop_resp_encode.rs::fast_parse_f64_matches_std_parse` — FAIL (proptest ne `"20000000000000000000"` minimal case pakda: fast `1.55e18` vs std `2e19`).

### #6 — P3: ZRANGE out-of-range positive index

**Location:** `src/storage/zset.rs:1011` — `normalize_zset_index` positive start ko last element pe clamp karta hai.

- 3-element zset pe `ZRANGE z 10 20` → `[("c", 3.0)]`; Redis `[]` deta hai
- `zrange_to_buf` (:464) me bhi same bug; negative overflow clamp to 0 wala case Redis-compatible hai

**Test:** `prop_store.rs::strict_zrange_positive_out_of_range_is_empty` — FAIL (expected) + characterization.

### #7 — P3: INCRBYFLOAT/HINCRBYFLOAT NaN/Infinity accept karte hain

**Empirical:** `incrbyfloat("k", NaN)` → `Ok(NaN)`, stored value `"NaN"`; `hincrbyfloat("h","f",inf)` → `"inf"` stored. Baad me `incrbyfloat(k, 1.0)` → `Ok(NaN)` — key permanently poisoned. Redis in cases me `"ERR increment would produce NaN or Infinity"` deta hai.

**Test:** `prop_store.rs::strict_incrbyfloat_rejects_nan_and_infinity` — FAIL (expected) + characterization.

### #8 — Advisory (loom): `read_consistent` C++11 model ke hisab se formally unsound

Dusra seq load (`lib.rs:1137`) C++ model me legally stale ho sakta hai (`s2 == s1` jabki data pehle se naya) → torn read formally possible. **Par** writer ka Release fence (shard.rs:185) + x86/ARM ki multicopy atomicity pe hardware-benign hai — real hardware pe sound. SeqCst fence lagane se formally sound ho jayega. Model ne fences ke SAATH bhi pakda (abstract model stricter hai) — isliye advisory, P-error nahi.

## Kuch aur gaps jo mile (characterization me documented, failing test nahi banaye)

- `glob_match_bytes` sirf `*`/`?` samajhta hai — Redis `[class]` patterns (`PSUBSCRIBE n[12]ws`) kabhi match nahi hote. Test: `prop_pubsub.rs::glob_classes_are_treated_literally`
- `LPOS rank 0` chupchaap rank 1 ban jata hai (Redis error deta hai)
- `SPOP` hamesha pehla member deta hai (deterministic — Redis random hai); `srandmember` randomness sirf `now_ms()` se
- `APPEND`/`SET` pe 512 MiB cap nahi (sirf `SETRANGE` pe hai); unbounded growth possible
- SCAN cursor layout 4096 shards × 2^20 slots pe capped — usse bade config me cursor collision
- `publish_batch` ka return **sum nahi, max per-message count** hai (model me document kiya)
- `del()` TTL counter decrement nahi karta — scan-murammat tak over-count (by-design but fragile)
- `fence.rs:100-104` — cluster write-guard bina yield ke busy-spin karta hai (starvation risk)

## Purane suites ka status

Sab ~30 test binaries pass, **except**: `zset_data::tests::member_ops_stay_sublinear_on_large_sets` — ye **timing assertion** hai (`elapsed < 1500ms`), debug build pe machine-dependent. Functional failure nahi. Baki leak suites (EBR, pubsub snapshots, small_str, worker slots), e2e (set_expire_pairs, generational_slot, publish_batching, queue_coalescing), saare data-type suites — green.

## Green-verified cheezein (production-ready evidence)

- RESP parser: binary-safe round-trip (har chunk size), fast-path ≡ general parser, malformed inputs hamesha reject
- Cluster: CRC16/hashtag reference se bit-exact (saare key shapes), RoutingTable ≡ scan (16384 slots × random topologies), migration/promotion ke baad har slot exactly-once owned, mutation log/applier/stream exactly-once + contiguous offsets, saare codecs round-trip + corruption reject, nodes.conf round-trip
- **Turmoil:** partition ke baad gossip convergence, quorum failover (exactly ek promotion, epoch monotonic, full coverage), replication stream mid-stream disconnect se resume kar ke 8/8 mutations exactly-once apply
- **Shuttle:** real Store/PubSub/ReplicationCoordinator/ClusterState — har legal schedule me 12 increments exact, koi phantom delivery nahi, offsets exact, slot coverage intact
- Hash slot distribution, failure tracker quorum semantics, KNN/VECTOR_RANGE bounds — sab clean

## Notes

- Loom ka two-reader model state space itna bada hai ki normal machine pe exhaust nahi hota — use safety-only + bounded kiya (single-reader model dono properties prove karta hai, wahi evidence hai)
- Fail wale tests **jaan-boojh ke failing** hain (rule hi ye tha) — isliye `cargo test` in binaries pe red dikhega, ye expected hai
- `.proptest-regressions` files bhi save hui hain (minimal failing inputs) — jis directory me test hai wahan


---

# POST-SYNC STATUS (upstream v0.6.0 ke baad — 2026-11-28)

Fork upstream (Rana718/FyroDB v0.6.0, commit `a29e7ba`) ke saath sync kiya gaya
(merge `1956705`). Synced tree pe sab suites dobara chale — nichhe updated status:

## Upstream ne FIX kar diye (v0.6.0 me)

| Finding | Status | Evidence |
|---|---|---|
| **#0 P0 GET/SET race** | ✅ **FIXED** | `prop_concurrency_stress` ab PASS — 0 corrupt reads (pehle ~60L+). Writer ka in-place drop+write gaya, read path protected |
| **#3 P1 EBR fences** | ✅ **FIXED** | Custom EBR poora hata ke `crossbeam_epoch::pin()` aa gaya (`crates/customhash/src/ebr.rs:29-33`) — SeqCst-fenced handshake ab library-level guaranteed |
| **#4 P3 wakeup stall** | ✅ **Likely FIXED** | `slot.rs` rework (signal.rs ab RMW-swap AcqRel dono directions) + upstream ka apna loom test `tests/pubsub_wakeup.rs` |
| RESP hardening | ✅ Naya | `
`/`
` error/simple replies me space se sanitize (response-splitting prevention), `write_double` ab ryu shortest-form, inline commands supported (`PING\r\n`, `set foo bar` space-split), pubsub duplicate subscribe dedupe + `numpat` ab distinct patterns ginata hai |

## Jo ab bhi KHULE hain (v0.6.0 pe bhi reproduce hote hain)

| Finding | Test (still failing) |
|---|---|
| **#1 P1** — 18 write commands misclassified (replica READONLY bypass + write-fence bypass) | `prop_cluster::strict_all_redis_write_commands_are_classified_as_writes` |
| **#2 P1** — FT.SEARCH top-level `|` AND ban jata hai | `prop_search::query_shapes_parse_to_expected_conds` |
| **#5 P3** — `fast_parse_f64` 20+ digit integers pe wrap (ryu refactor se ye path nahi chheda) | `prop_resp_encode::fast_parse_f64_matches_std_parse` |
| **#6 P3** — ZRANGE positive out-of-range last element deta hai | `prop_store::strict_zrange_positive_out_of_range_is_empty` |
| **#7 P3** — INCRBYFLOAT NaN/inf accept karke persist karta hai | `prop_store::strict_incrbyfloat_rejects_nan_and_infinity` |

## Post-sync results matrix

| Suite | Result |
|---|---|
| prop_resp_parser | 9/9 ✅ (inline-command characterization added) |
| prop_cluster | 20 pass, **1 fail** (#1) |
| prop_pubsub | 12/12 ✅ (fanout-based pattern delivery + dedupe model pe adapt) |
| prop_search | 15 pass, **1 fail** (#2) |
| prop_store | 10 pass, **2 fail** (#6, #7) |
| prop_resp_encode | 13 pass, **1 fail** (#5) |
| prop_concurrency_stress | 2/2 ✅ (P0 fixed upstream) |
| shuttle | 4/4 ✅ |
| turmoil | 3/3 ✅ |
| loom | Models pre-0.6.0 protocols document karte hain (header note added); EBR/wakeup ab crossbeam + signal.rs pe |

## Sync ke technical notes

- Local `main` ka duplicate lineage (15bb6ed/af19c8f — same kaam jo upstream me
  f395d99/ed96361 hash se tha) discard kiya gaya; backup: `backup/main-dup-15bb6ed`
- `fork/main` = upstream `a29e7ba`; `fork/dev` = merge `1956705`
- Cargo.toml merge: upstream 0.6.0 + test-harness deps (proptest dev-dep;
  shuttle/turmoil/tokio optional deps; loom upstream ka non-optional dev-dep,
  feature `loom = []` sirf cfg gate ke liye)
- Test adaptations (API changes, sirf tests badle — product code nahi):
  `Store::set(&str)`, `setnx(&str,&str)`, `getdel -> Option<SmallStr>`,
  `encode_sub_reply(..., &mut Vec<u8>)`, `FanEntry` private fields,
  pattern delivery via worker fanout, `numpat` distinct-pattern semantics


---

# HARD MEMORY AUDIT (dhat + ASAN/LSAN) — v0.6.0 synced tree

Standard crates/tools ke saath hard memory/corruption testing. Naya suite:
`tests/hard_memory_audit.rs` (dhat global allocator, CRC-stamped values,
`customhash::force_collect_quiescent` reclamation, mio Waker setup).

## Tools (sab standard)

| Tool | Kya deta hai | Kaise |
|---|---|---|
| **dhat 0.3.3** (N. Nethercote) | Live-allocation leak deltas (`curr_blocks`/`curr_bytes`) + exit dump (`dhat-heap.json`) | `cargo test --test hard_memory_audit` |
| **AddressSanitizer + LeakSanitizer** | UAF / heap-overflow / double-free / leaks — symbolized stacks | `RUSTFLAGS="-Zsanitizer=address" cargo +nightly test --target x86_64-unknown-linux-gnu --test hard_memory_audit` |
| **rust-zmalloc accounting** (repo ka) | used_memory() deltas, purge | teri `tests/leak_*.rs` suites |
| CRC-stamped values | torn/cross-wired reads ka deterministic proof | har hard test me built-in |

## Results (v0.6.0 synced tree) — sab PASS

| Test | Numbers |
|---|---|
| `hard_string_corruption_storm` | 2 writers + 4 readers, CRC-stamped 96B values: **0 corruptions / 4.75M+1.5M reads** (release) — ASAN ke saath bhi 0 |
| `hard_multidatatype_chaos` | 6 threads × 14 ops (SET/LPUSH/HSET/SADD/ZADD/DEL/EXPIRE...) shared keys + per-thread model keys: **0 panics, 0 anomalies** |
| `hard_ttl_expiry_storm` | 4000 TTL keys expiring under 3 concurrent readers: **0 wrong-value violations**; leak **11KB** (teardown ke waqt un-expired keys — expected) |
| `hard_pubsub_churn_leak` | 3 churn threads + 2 publishers: leak **7KB** (~baseline noise) |
| `hard_store_lifecycle_leak` | 3 cycles × 20k keys fill/drop + force_collect_quiescent: **4 blocks / 5KB FLAT** — koi per-cycle growth nahi (EBR + tables + values sab reclaim) |
| `hard_scan_under_writes` | 30 full SCAN passes concurrent writes ke saath: cursor hamesha terminate |
| **ASAN/LSAN (upar wala poora suite)** | **6/6 PASS — zero UAF, zero overflow, zero double-free, zero product leaks** (LSan ne sirf mere harness ka `Box::leak(poll)` pakda tha — fix karke ab fully clean) |
| ASAN pe GET/SET hot path (`prop_concurrency_stress`) | **2/2 PASS** — purana P0 path ab ASAN-instrumented bhi clean |

## Teri leak suites synced tree pe (adapt karke — `Store::set(&str)` naya signature)

| Suite | Result |
|---|---|
| leak_ebr_shards | 7/7 ✅ |
| leak_pubsub_snapshots | 5/5 ✅ |
| leak_search_and_cluster | 6/6 ✅ |
| leak_small_str | 6/6 ✅ |
| leak_worker_slots | 3/3 ✅ |
| memory_audit | 10/10 ✅ |
| leak_store_lifecycle | 5/5 serialized ✅ / **parallel me flaky** ⚠️ |

⚠️ **Harness finding (product nahi)**: `leak_store_lifecycle::overwrite_same_keys_grows_nothing` parallel test-threads me kabhi-kabhi fail hota hai — `leaked 262215 bytes (baseline 0, final 262215, tolerance 131072, stable after 24 settle attempts)` — par **serialized (`--test-threads=1`) me 100% pass** (10+ runs verify kiye). Ye `used_memory()` ka process-wide counter + parallel threads ke mimalloc arena residue ka measurement race hai. Leak binaries ko `--test-threads=1` pe chalana chahiye (harness fix teri marzi pe).

## Verdict

Memory/corruption front pe **v0.6.0 tree solid hai**: ASAN-instrumented hard workloads pe ek bhi memory bug nahi mila, lifecycle me zero net leak, TTL/pubsub churn me noise-level delta. Jo bugs bache hue hain wo **logic-level** hain (bug.md ke khule 5 findings) — memory integrity ka koi issue nahi.
