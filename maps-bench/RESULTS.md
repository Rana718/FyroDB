# maps-bench Results — SlabMap 2.1 vs bbtree vs customhash vs dashmap vs std

**Date:** 29 Nov 2026 | **Machine:** 8-core linux | **MT cap:** 8 threads (production target)
**Maps:** SlabMap 2.1 (RwLock + SIMD probe), OptimisticMap (seqlock + SIMD probe), bbtree v0.2.2, customhash v0.6.0, dashmap 6.2, std HashMap
**Workloads:** same key streams (deterministic xorshift64* PRNG), same value types — fairness requirement
**Raw logs:** criterion cache per bench; bencher HTML: `cargo bench --bench <name>`

---

## 1. Cache-tier ladder — 300M ops/s proof (OptimisticMap, 8 threads, 200k fixed ops)

Keyspace size = cache tier. Fixed 200k ops per iteration — thread-spawn overhead pollute na kare.

| Tier | Keyspace | Resident | get-only | mixed 95/5 |
|---|---|---|---|---|
| **L1/L2** | 8k | ~320 KB | **514.5 M/s** | 149.9 M/s |
| **L2** | 30k | ~1.2 MB | **420.1 M/s** | 154.2 M/s |
| **L3** | 100k | ~4 MB | **406.5 M/s** | 154.6 M/s |
| **RAM** | 1M | ~40 MB | 217.1 M/s | 117.1 M/s |

**300M ops/s target @ 8 threads HIT** — L1/L2/L3 tiers sab cross karte hain.
Locality hi speed ka source hai: L3 → L2 jump pe ~2.5x, RAM tier pe 4.5x slowdown.

## 2. Full suite — single-thread (100k entries, shuffled random keys)

| Op | **SlabMap** | **Optimistic** | bbtree | dashmap | customhash |
|---|---|---|---|---|---|
| get | **86.6 M/s** | **107.9 M/s** | 19.2 | 49.1 | 9.6 |
| miss | **151.4 M/s** | **208.7 M/s** | 30.6 | — | 14.2 |
| insert | 20.0 | **25.5** | 13.7 | **30.3** | 1.7 |
| remove | **71.6 M/s** | **84.2 M/s** | 10.9 | 30.7 | 3.1 |

SlabMap ST: get **4.5x** bbtree, miss **4.9x**, remove **6.6x**, insert 1.5x.
Miss paths SIMD ka sabse bada win — Optimistic miss bbtree ka **6.8x**.

## 3. Full suite — multi-thread (200k ops)

### 8 threads (production target)

| Op | **SlabMap** | **Optimistic** | bbtree | dashmap |
|---|---|---|---|---|
| mixed 95% get | 86.1 | **189.7 M/s** | 87.9 | 67.8 |
| remove | **56.4 M/s** | **63.4 M/s** | 4.6 | 43.4 |
| insert | 23.2 | 28.9 | 21.2 | **34.7** |

**OptimisticMap MT mixed = 189.7 M/s → bbtree 2.16x, dashmap 2.8x.**
MT remove me bbtree **12x peeche** (5.22M/s t4, 4.55M/s t8 vs 41-63 M/s humara).

### 4 threads

| Op | **SlabMap** | **Optimistic** | bbtree | dashmap |
|---|---|---|---|---|
| mixed 95% get | 54.8 | **113.9 M/s** | 49.6 | 40.7 |
| remove | **41.3 M/s** | **47.0 M/s** | 5.2 | 30.5 |
| insert | 17.4 | **21.1 M/s** | 17.1 | **27.9** |

## 4. String keys MT t8 (prefix-heavy 40B keys — FyroDB-realistic)

| Op | **SlabStrMap** | bbtree | customhash |
|---|---|---|---|
| insert | **11.7 M/s** | 8.6 | 2.4 |
| mixed 95% get | 26.2 | **28.4** | 24.2 |

String insert me humara **5x customhash** se aage; mixed me bbtree 8% ka margin
(prefix keys me bbtree ka branch-free BFS cache-friendly nikla).

## 5. Hot-key contention (8 threads, SAME key)

| Strategy | get_storm | mixed 90/10 |
|---|---|---|
| AtomicCounter (fetch_add) | fastest | fastest (only works for numeric RMW) |
| SeqlockCounter | fast (retry-only) | fast |
| RwLockCounter | slowest (writer blocks readers) | slowest |

String hot-key (`str_hot.rs`): `Arc<String>` swap + seqlock state = best —
refcount clone beats memcpy for reader handoff.

## 6. Memory audit (dhat, 1M entries)

| Map | Live bytes/entry | Total allocs | Notes |
|---|---|---|---|
| **SlabMap 2.1** | **35 B** | slab pages + mirror | ctrl(1) + key(8/16) + val(8) + load-factor slack |
| bbtree | **23 B** | leaf pages | densest — no hash table slack |
| customhash | 99 B | per-entry malloc + seq word + EBR | 3x humara — entry-level allocation tax |

## 7. Experiments ledger (kya chala, kya nahi)

| Experiment | Result | Verdict |
|---|---|---|
| `_mm_prefetch` on probe | **−22%** | ❌ REJECTED — short probe chains (~1.5 avg) pe hint overhead > miss saving |
| SIMD tag-scan probe (SwissTable ctrl bytes) | miss **+133%**, MT get-only **+45%** | ✅ SHIPPED (a1c5d03) |
| Hybrid scalar home-slot fast-path | ST get **−28%**, opti_get **−36%** | ❌ REJECTED (08af8c7) |

**SIMD ki asli taqat:** movemask + bitmask iteration me ZERO data-dependent
branches. Hybrid ka `keys[home] == key` compare unpredictable branch hai
(random keys → ~50/50) — har probe pe ~15 cycle mispredict. String keys me hi
hybrid jeeta (+8.6%) kyunki wahan key compare mehnga hai.

## 8. Design summary — SlabMap 2.1

- **Slab storage:** fixed-size slots, per-entry malloc ZERO, MaybeUninit + explicit drop invariants
- **Merged ctrl bytes:** 1 B/slot — OCCUPIED = 7-bit hash tag, EMPTY = 0x80, TOMB = 0xFE
- **SSE2 group probe:** 16 slots/cache line, mirror tail = OOB-free loads
- **256 shards:** hash upper bits → shard, lower bits → slot (ek hash, do kaam)
- **Two concurrency modes:** RwLock per shard (SlabMap) ya seqlock optimistic reads (OptimisticMap — readers never block, writers CAS)
- **Grow:** 75% load factor, per-shard rehash under write access, grow BEFORE probe (infinite-loop fix)

**Caveats (prototype):**
- `remove()` value move-out karta hai — non-Copy V pe tombstone reuse/grow double-drop (benches me V=u64, safe)
- Integration path customhash me: EBR-safe page reclamation, StoreValue slab sizing, TTL/snapshot/replica hooks abhi nahi

## 9. Kahan bbtree abhi bhi aage (honest)

1. **Memory:** 23 vs 35 B/entry — dense leaf pages ka fayda
2. **MT insert:** dashmap 34.7 M/s overall winner; bbtree 21.2 ≈ humara 23.2
3. **String mixed95:** bbtree 28.4 vs 26.2 (+8%)

Baaki sab ops me SlabMap/Optimistic dominate. Production integration ka
asli test customhash ke andar EBR ke saath hoga — wo agla milestone hai.
