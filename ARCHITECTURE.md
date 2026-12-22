# FyroDB — Architecture

## Overview

FyroDB is a two-engine system in a single Rust binary:

**KV Engine** — Redis-compatible in-memory key-value store. Speaks RESP2/RESP3 so any Redis client works unchanged. Uses a thread-per-core mio event loop, a sharded concurrent hash map with epoch-based reclamation, map admission epochs and per-entry read/write guards, zero-copy RESP parsing, embedded Lua 5.4 scripting runtime with SHA1 caching, and direct-write response building. Vector, full-text and hybrid search (`FT.*`) run on a separate persistent thread pool so heavy queries never stall the network workers.

**DB Cache Proxy** — PostgreSQL wire-protocol caching proxy. Applications connect to it exactly as they would to PostgreSQL (no driver or code changes). The proxy serves `SELECT` results from the shared in-memory store in ~1 µs. Misses are forwarded to the real upstream, results cached, and served instantly on every subsequent call. Both engines use separate mio event loops while sharing process and storage resources; slow work or contention can still affect shared resources.

---

## Recent Updates & Known Issues

- **CI/CD**: Added E2E integration and stress tests using Docker to ensure stability.
- **Safety**: Formal verification for critical safety invariants using Verus is now part of the CI/CD pipeline.
- **Performance**: Optimized concurrency and memory paths.
- The blocking regression in `blocking_e2e.py` checks that 200 clients each receive one distinct item. The first queued completion wakes the worker even when it arrives before the worker enters poll.

The descriptions below reflect the current source tree. Throughput and latency depend on payloads, client concurrency, CPU placement and workload; compare measurements only when their conditions match.

FyroDB is not end-to-end lock-free. Atomic table probing avoids a table-wide lookup mutex, but mutable values require protection. Entry guards, map read/write admission, script/transaction isolation and shard growth synchronization serve different purposes.

| Path | Current mechanism |
| --- | --- |
| I/O | One mio loop per configured worker; SO_REUSEPORT for TCP; explicit worker affinity is configurable |
| Parsing | Borrow arguments from the connection buffer; classify hot commands once; parse eligible runs into bounded stack arrays |
| Lookup | Foldhash, open addressing and a 14-bit hash tag plus marker in eligible slot pointers; full key/state validation before value use |
| Reads | EBR pin plus an entry read guard, or a successfully admitted map read epoch for a bounded read-only batch |
| Writes | Map write admission plus the entry write lock; snapshot pre-image capture before in-place mutation |
| GET replies | Serialize directly to the output buffer, or guarded scatter/gather for eligible large batches; the kernel still transmits/copies data |
| SET overwrite | Reuse existing SmallStr capacity; growth or encoding changes can allocate; selected large writes use fenced streaming copies |
| Script/transaction isolation | Shared per-worker command guards for normal work, including most `MSET`s and single-key transactions; exclusive admission across all slots for the other atomic commands |
| Pub/Sub | Shared encoded frames, Arc subscriber snapshots, grouped per-worker queues and bounded delivery/backpressure |
| Memory | Compact values, small initial shards, bounded stack batches, adaptive buffers and allocator maintenance; no universal RSS ceiling |

## CustomMap — guarded concurrent hash map

### Memory layout

The current 64-bit build has a 24-byte CompactKey, 24-byte SmallStr, 24-byte FyroDB enum, 32-byte StoreValue and a **64-byte, cache-line-aligned Entry<StoreValue>** (`#[repr(C, align(64))]`). Compile-time and regression assertions cover these layouts. Payload allocations are additional memory.

CompactKey stores up to twenty-three bytes inline and has a special inline representation for eligible twenty-four-byte keys; the key fills the space the entry's 64-byte alignment would otherwise leave as padding. SmallStr stores up to twenty-three value bytes inline. Longer strings allocate payload storage. Shards grow independently from their initial capacity.

CustomMap owns the map-level Access admission state, cache-padded shard metadata, published slot-table addresses, a write-observer hook and snapshot control. A shard has an insertion/growth gate and a growth mutex. Entries hold immutable keys, a packed atomic state and mutable values. The packed state carries occupied/lock bits, reader-count information, sequence/hash information and snapshot state.

### Protection layers

1. **Command isolation:** normal commands acquire a shared worker slot. EVAL, EVALSHA, EXEC, MSETNX and WATCH use exclusive command admission, serializing atomic operations and waiting for ordinary commands to leave every slot. A script holds it only while it runs, not while it is compiled or its reply is encoded. An EXEC of nothing or of one single-key command, with no watched keys, needs only the shared slot. Under contention an exclusive holder passes the locked slots to the next one, at most four times in a row. An MSET of up to 64 distinct keys also runs under the shared slot: it locks all its entries, writes, then unlocks, and never waits for a lock indefinitely. A striped gate keeps it apart from commands that may look at several keys. If a multi-key command is running, an entry stays contended, a table must grow first, a key limit is set or cluster mode is on, it uses exclusive admission instead. Nested redis.call/redis.pcall dispatch reuses that isolation scope.
2. **Map read/write admission:** A writer registers on one of sixteen cache-padded counters before checking for readers. It withdraws if a reader has claimed an epoch. A multi-key MGET claims an epoch, waits for admitted writers to finish, and uses one expiry timestamp for the entire reply. Standalone GET batches attempt optional admission at most once. Buffered reads release the epoch between replies when a writer is waiting. When the first GET value is at least 1 KiB, mixed traffic or failed admission makes the worker skip optional epochs for eight subsequent multi-key GET batches. Failed admission on a run of at least 16 GETs sets this countdown to 64 instead. A writer waiting after an epoch-protected send of at least 16 replies also triggers the 64-batch countdown. Single GETs and runs of one repeated key bypass the countdown. Thread-local nesting avoids duplicate registration for an already-held map and preserves out-of-order drops across nested maps.
3. **Entry read/write guards:** ordinary value reads acquire a shared reader count in the packed entry state. Writers acquire the entry lock and wait for readers to leave. A map read epoch can replace repeated entry admission for an eligible batch, but it is not interchangeable with EBR.
4. **EBR:** a pin keeps retired entries and tables alive while raw pointers are examined. EBR alone does not permit concurrently reading and mutating a Rust String, Vec or collection.
5. **Snapshot and watch hooks:** writers capture required pre-images before mutation, publish completion with the existing ordering, then notify the observing hooks. WATCH invalidation includes direct and optimized batch writes.

The sequentially consistent map-admission handshake and acquire/release entry operations remain intact. A sequence recheck after reading an unprotected mutable value is not a substitute for a read guard.

### Reader and writer flow

A reader pins EBR, probes slots, validates the occupied state and full key, acquires the appropriate value protection, checks expiry/type and reads or serializes while that protection remains held. Fallback reads and collection iteration use guarded access. The guard is released before the pin can permit reclamation.

Each worker can keep one encoded point-GET reply for an inline string without expiry, keyed by up to 32 bytes. To learn a reply it samples the started and finished writer counters before reading the entry under its guard. A subsequent hit requires the same map ID and the same start count on every stripe. A writer registers before changing data, so even an unrelated write invalidates the stamp. The cached reply owns its bytes and holds no EBR pin between commands.

When every MGET argument names the same key, the server serializes one guarded value and repeats its RESP bytes directly in the output buffer. Concurrent writers on other entries can proceed. For distinct keys, a read view holds one map read epoch and one reclamation pin for the command. Each lookup validates the complete key and borrows its value until the view is dropped.

A writer enters command isolation and map write admission, probes the entry, acquires its write lock, captures a snapshot pre-image if required, mutates the value, releases the entry state and issues write-observer/durability notifications. New inserts also coordinate with shard growth. In-place overwrites avoid allocation only when existing capacity and representation suffice.

Cluster pipelines check each key’s slot independently. Plain GETs use point reads, so copying a reply does not hold a map read epoch. Without replication or AOF, up to 64 consecutive SETs share one write admission starting at the first local write. Each write still locks its own entry.

Unrelated keys still share admission counters, allocator/cache/memory bandwidth and command-isolation machinery. Contended entry operations may spin, back off or yield. There is no wait-free lookup, bounded-retry, starvation-free or linear CPU-scaling guarantee for the complete value path.

### Retained large-payload algorithms

- **Bounded scatter/gather GET:** eligible string runs use stack RESP headers and IoSlice arrays for up to 256 replies. Runs of up to 32 replies can send under an admitted read epoch if no writer is waiting at the final check. Otherwise the server acquires one guard per unique entry and releases any map epoch before sending. Read-only runs of at least 16 GETs remain eligible for streaming at the usual size threshold during backoff. The EBR pin keeps entries alive throughout the send.
- **Partial-write ownership:** send attempts are bounded. Bytes that were not accepted by the socket are copied into the connection-owned output buffer before payload guards drop, preserving response order through short writes, EINTR, WouldBlock and later mutations.
- **Repeated-key routing:** multicore repeated large replies can use the guarded vectored path. Single-worker repeats retain the buffered copy/repeat path because the vectored alternative regressed that cohort.
- **SET prefetch tiles:** a standalone run starting with a value of at least 1 KiB uses up to 64 entries of stack scratch space. Smaller first values select the 256-entry batch. Key/state checks, snapshot capture, write admission and per-entry locks remain in both paths.
- Heap string overwrites reuse the allocation when the new value fits and the unused space is at most one eighth of the new length, capped at 255 bytes. Larger changes resize the allocation, and values up to 23 bytes move inline. In-place overwrites below 1 MiB use cached copies. At 1 MiB and above, x86-64 machines with AVX2 use aligned streaming stores for the body, copy the edges normally, and fence before releasing the writer guard. Other machines use the standard copy.
- **Allocation discipline:** these changes use bounded local arrays rather than persistent per-key/per-connection metadata. Payload growth, fallback buffering and snapshots can still allocate.

Implementation: [fast_path.rs](src/handler/conn/fast_path.rs), [bulk.rs](src/handler/conn/bulk.rs), [small_str.rs](src/storage/value/small_str.rs), [access.rs](crates/customhash/src/access.rs), [shard.rs](crates/customhash/src/shard.rs), [isolation.rs](src/storage/store/isolation.rs) and [watch.rs](src/storage/store/watch.rs).

### Earlier experiments

Counter-striping variants and a later handler that retained write admission across adjacent deep small-SET batches passed correctness checks but did not establish acceptable end-to-end gains. They are not in the retained runtime. The latter reduced one diagnostic locked-access instruction count by about 0.48%, while TCP medians were mixed, including slower cases. No new speedup is credited to it.

Regression suites cover deep binary pipelines, malformed and partial packets, nested admission, expiry, concurrent SET/read/SAVE and WATCH aborts.

### Dynamic Growth

With unlimited keys and no explicit `FYRODB_SHARD_CAPACITY`, each standalone shard starts with 8,192 slots. Cluster nodes divide that starting capacity by the number of primaries that own slots at startup, round up to a power of two and use at least 1,024 slots per shard. An empty topology uses the standalone default. Explicit capacity and key limits retain their existing sizing rules.

When a shard reaches its occupancy threshold, it follows these steps.

1. Set GROWING flag in insert_gate (blocks new inserts)
2. Wait for in-flight inserts to complete
3. Rebuild at the same capacity if removing tombstones frees enough slots. Otherwise grow by 4× through 32,768 slots and by at least 2× above that. An automatically downsized first table grows to at least 8,192 slots.
4. Rehash live Entry pointers from their keys (skip tombstones); the slot tag is rebuilt from the fresh hash
5. Atomic swap of table pointer
6. Retire the old table and its unmigrated tombstones in one EBR callback
7. Clear GROWING flag

### Epoch-Based Reclamation (EBR)

Crossbeam epoch pins keep retired entries and slot tables alive while readers can still reference them. A table rebuild publishes a replacement table, then schedules the old table and its tombstones together for deferred destruction. The final pin drop may drive collection; explicit quiescent collection is used during maintenance. A long-lived pin can delay reclamation and increase retained memory.

EBR protects lifetime, not mutable value access. Writers still acquire entry protection, and readers use an entry guard or an admitted read epoch. Overwrites may allocate when representation or capacity changes.

### Compact Values

Static assertions pin SmallStr and FyroDB to 24 bytes, StoreValue to 32 and Entry<StoreValue> to 64. CompactKey is 24 bytes: twenty-three inline key bytes plus a tag, with a special eligible twenty-four-byte representation.

- **Strings**: `SmallStr`, inline up to 23 bytes, one heap allocation beyond.
  JSON documents are boxed so the two string-carrying variants do not compete for
  the niche.
- **Hashes / sets**: compact sequential storage that promotes to hash maps (sets
  also have an integer-only form) and demotes on shrink.
- **Lists**: a quicklist — a deque of packed chunks (≤128 elements or 4 KB).
  Each chunk stores raw element bytes plus a `u32` offset table, about
  4 bytes of overhead per element instead of a 24-byte slot. Chunks keep reserved
  front space, so LPUSH is amortized O(1) without shifting, and a pop only moves a
  head index. A filled chunk is sealed (capacity trimmed) when the next one opens.
- **Sorted sets**: score-ordered chunks of ≤256 entries (a two-level B+-tree
  without internal nodes: chunk boundaries are found by binary search on each
  chunk's last entry). Above 128 members a `member → score` hash index turns
  ZSCORE into one probe, and ZRANK / ZREM / ZINCRBY into probe plus binary search.
  An in-place score change that keeps order skips the remove/insert.
- **Streams**: packed nodes of ≤100 entries or 4 KB keyed by their first ID in a
  `BTreeMap`. Entries are varint-encoded (ID delta from the node's master ID, field
  count, length-prefixed fields) with a tombstone byte, so XDEL is a flag flip and
  approximate (`~`) trimming drops whole nodes.
- Background maintenance can shrink collection capacity and rebuild fragmented
  values under the existing entry lock.

### Contention Behaviour

The per-key spinlock is a test-and-test-and-set: waiters spin on a plain load so
the line can stay shared, back off exponentially, then yield once the backoff
saturates. Yielding matters because a worker serves many connections — a worker
spinning on one hot key is a worker not serving anything else. Without the
backoff, every waiter observed the unlock in the same instant and issued a
compare-exchange against the same cache line, so a single handoff between N
contenders cost N exclusive-ownership transfers and a hot key scaled _negatively_
with worker count.

Reads either share the entry read state or use admitted map read protection.
Read/write mixtures still contend on admission, entry state and memory bandwidth;
a write-only hot key is additionally bounded by write-lock handoff.

### Memory Maintenance

- Active expiry runs 10 times per second with a 25 ms budget per tick: it scans
  32K slots in 1K-slot chunks (each chunk holds the map write epoch only for
  itself, so MGET is never blocked for a whole tick), and keeps scanning while more than 10% of the TTL keys it saw had
  expired (the Redis adaptive cycle, without a separate expires dictionary).
  Removal re-checks expiry under the entry lock, so a key that just received a
  new TTL is never deleted by a stale check
- EBR and allocator collection run every 10 seconds
- Fragmentation checks run every 60 seconds; when RSS exceeds live bytes by more
  than 20% a cursor-based defragmentation pass rebuilds a bounded number of
  values per tick, so a large keyspace never materializes at once
- Underutilized shard tables are compacted every 120 seconds
- Flush performs repeated EBR collection, a quiescent collection, then allocator purge
- `used_memory` is tracked by per-CPU striped counters over every allocation, so
  the fragmentation ratio reported by `INFO` is real rather than `rss / rss`

---

## Pub/Sub — Lock-Free Arc Snapshot

### Publish Path (Zero Locks)

```
PUBLISH channel message:
  1. Hash channel → select shard
  2. Pin EBR epoch, borrow the snapshot (no Arc clone, no refcount RMW)
  3. Find channel, encode the message frame once
  4. Fan out — hybrid by density:
       ≤ FANOUT_GROUP_RATIO (8) subscribers per distinct worker
         → one SegQueue push per subscriber
       denser → one FanEntry per worker (channel + frame)
  5. Coalesced epoll wake (deduplicated)
```

Dense fan-outs deliver per worker: the receiving worker resolves the channel's
subscribers from its worker-local `channel → connection tokens` map (maintained
by SUBSCRIBE/UNSUBSCRIBE, which run on that same worker) and copies frames
straight into each connection's reply buffer — plain memcpy, no atomics. A
connection already holding 256KB of unsent data spills into its per-subscriber
queue instead, so slow-subscriber shedding is unchanged. The grouping threshold
is measured, not guessed: per-subscriber pushes win below ~8 subscribers per
worker, grouping wins above (~37% faster at 100 subscribers), so publish picks
per message.

A pipelined run of same-channel PUBLISH commands never repeats the snapshot
scan: `publish_batch` encodes every frame up front and hands each receiving
worker one `FanEntry` carrying the whole run. Outbound frames use `CachedFrame`
to share byte representations across all channel subscribers, and subscriber sockets
configure a 1 MB `SO_SNDBUF` to prevent TCP pipeline backpressure under multi-gigabit
fanout bursts. Pattern (PSUBSCRIBE) subscribers stay on the per-message path,
since their frames embed the matched pattern.

### Subscribe/Unsubscribe (Copy-on-Write)

Rebuilds the channel list under a brief mutex, atomically swaps the Arc
snapshot pointer, and registers the connection token in the owning worker's
local `channel → tokens` map used by grouped fan-out delivery. In accordance
with the Redis protocol specification, subscribe and unsubscribe confirmations
are framed and emitted individually per channel directly into the connection
buffer, eliminating temporary `Vec` allocations during multi-channel subscriptions.
Publishers holding the old snapshot keep it alive until they finish.
holding the old snapshot keep it alive until they finish.

---

## Cluster

### Slot Routing

FyroDB implements Redis Cluster's 16384-slot model. Per command:

```
1. Match the command name to a routing scope (keyless / first key / many keys)
2. Keyless commands and the single-key majority skip building an argument array
3. CRC16 the key once (hash tags honoured) -> slot
4. One index into the shared RoutingTable -> owning node
5. Local -> execute; remote -> MOVED; importing/migrating -> ASK
```

`RoutingTable` is a flat 16384-entry `slot -> node index` array rebuilt once per
published topology and shared by every connection through an `Arc`, so lookup
cost does not scale with node count or client count. Each connection caches the
topology and its table together, revalidated against a version counter with a
single `Acquire` load — checking the version _before_ taking the lock is the
whole point, since an `RwLock` read is still an atomic read-modify-write on one
shared line.

### Write Fence

Slot migration and replica snapshot bootstrap need "no writes in flight", not
mutual exclusion between writers. Each worker owns an in-flight counter; a write
increments its own counter and reads a fence flag, both sequentially consistent
so the single total order guarantees one side observes the other. A fence holder
sets the flag, takes a mutex, then drains every counter. Steady-state cost is one
uncontended increment on the worker's own cache line instead of a process-wide
mutex acquire.

### Cluster Bus

Each node keeps one outbound connection per peer plus a reply reader, and accepts
one inbound connection per peer. Addresses resolve through `to_socket_addrs` on
every connect attempt — hostnames are normal under an orchestrator, and every
resolved candidate is tried because resolution order is not connectability order
(`localhost` yields IPv6 first while a node bound to `127.0.0.1` accepts only
IPv4).

`nodes.conf` separates the two addresses a node advertises: the client-facing
address returned in redirects, and the bus address used only between nodes. They
live in different reachability domains and must be set accordingly.

---

## Search — Vector, Full-Text, Hybrid

All index code lives in `src/search` (registry, schema, query parser, attribute
index, graph lifecycle) and `crates/fyro-vector` (kernels, HNSW, quantization,
thread pool), which has no dependency on the rest of the server.

### Indexes and incremental maintenance

`FT.CREATE` registers a schema (prefix, storage type, fields); documents stay
plain hashes. Index maintenance is driven by a write hook on `CustomMap`: every
committed write notifies `SearchHooks`, which appends the key to each matching
index's dirty set (16 sharded `Mutex<HashSet>` stripes, capped at 250K keys,
after which the index is marked for a rebuild). With no index defined the hook
costs one relaxed load. Queries drain the dirty set and apply exactly those keys
— there is no generation-wide rescan. The attribute index keeps tombstoned
postings (tag/text terms with term frequencies and document lengths, sorted
numeric arrays), so a dirty key is an O(fields) update.

### Execution model

`FT.SEARCH`, `FT.AGGREGATE`, `FT.HYBRID` and `FT.CURSOR` run off
the network workers: the connection parks, the query runs on the persistent
vector pool, and the reply returns through the worker's completion queue (see
Parked Connections). `FYRODB_SEARCH_INLINE=1` restores inline execution.

The pool (`fyro_vector::pool`) is a fixed set of optionally pinned threads with
high- and low-priority queues (index builds run low). Job dispatch uses a lock-free
`SegQueue<Job>` per queue so submission never takes a lock. `parallel(n, f)` hands
out tickets from a per-call counter, and the caller runs tickets itself while it
waits, so nested parallel calls cannot deadlock the pool. Idle workers spin briefly
before parking.

### Kernels and element types

Distance kernels are monomorphized per ISA (AVX-512 F/BW/VNNI/VPOPCNTDQ, AVX2+FMA,
NEON, scalar) behind a `Kernel` trait, selected once at startup
(`FYRODB_DISABLE_AVX512` opts out). FLOAT32, FLOAT16, BFLOAT16, INT8 and UINT8
vectors are decoded from the stored blob (F16C for halves).

### HNSW

Level 0 is a fixed-stride block per node: `u32` neighbour ids, count and flags
live in one cache-line-aligned stride, hnswlib-style, with per-node locks for
parallel insertion. Upper layers are sparse. The level distribution uses
`mL = 1/ln M`, neighbour selection uses Malkov's diversity heuristic with
`keepPrunedConnections`, and search keeps reusable scratch (visited epochs, heaps, Int8 query codes, ACORN
working sets) per thread — zero hot-path allocation after warmup. Ids are recycled
through a free list; deletions are tombstones that traversal skips, compacted once
they pass a threshold. Arena buffers shrink at each power-of-two node count
milestone tracked by `last_shrink: AtomicUsize`, so cache density improves for
streaming inserts as well as bulk builds. After a bulk build of ≥10K nodes the
graph is renumbered in BFS/RCM order so neighbours sit close in memory.

Builds are parallel on the pool. Queries are answered from the partially built
graph with an exact scan of the unbuilt remainder, and `FT.INFO` reports
`indexing` / `percent_indexed`.

### Quantization

`QUANTIZATION INT8 | RABITQ | NONE` per field (INT8 is the default for HNSW
fields of ≥256 dims). INT8 stores a per-vector symmetric scale and uses integer
dot products (VNNI where present). RaBitQ applies a randomized Hadamard rotation,
subtracts the nearest of ≤16 k-means centroids and stores a 1-bit residual code,
estimated against a 4-bit bit-plane query code. Both rerank their candidates with
exact distances read from the hash field itself, so quantized graphs hold no raw
float copy.

### Filters and ranges

Pre-filters resolve to an `IdSet` bitset. The strategy follows selectivity:
brute-force over the allowed ids when they are few (≤4096 or <2%), ACORN-1
two-hop expansion below 30%, and in-traversal filtering above. `VECTOR_RANGE`
walks the graph with a radius bound instead of scanning.

FLAT batches up to 32 queries in a scan. Workers score each live vector in
their partition against the queries, retain the best candidates locally, and
merge those candidates using full-precision scores for unquantized vectors.

### Text and hybrid

The tokenizer lowercases Unicode and drops RediSearch's stopword list; TEXT
fields rank by BM25 (k1 = 1.2, b = 0.75). Negated filter sets resolve as a
sorted merge over the ascending id range, using O(output) space instead of a
boolean array. `FT.HYBRID` runs the lexical and vector legs in parallel on the
pool and fuses them with RRF (Cormack) or LINEAR weighting. `FT.AGGREGATE`
streams matches through GROUPBY/REDUCE accumulators (COUNT, COUNT_DISTINCT, SUM,
AVG, MIN, MAX, TOLIST) with SORTBY/LIMIT and cursors.

### Persistence

RDB v3 stores each index's M / EF / type / quantization, and every HNSW graph's
links and centroids (`TYPE_VECTOR_GRAPH`), so a restart restores graphs without
rebuilding. Fields without a persisted graph rebuild in the background.

---

## Parked Connections and Blocking Commands

A command that cannot complete inline parks its connection. The connection keeps
reading (a closed socket is still noticed) but parses nothing, so pipelined
commands behind it keep their order.

- **Jobs** (off-worker search) complete through a per-worker `SegQueue` plus
  `mio::Waker`. A drop guard sends an error reply if a job panics, so no
  connection can stay parked forever.
- **Blocking commands** — BLPOP, BRPOP, BLMOVE, BRPOPLPUSH, BZPOPMIN, BZPOPMAX,
  XREAD BLOCK, XREADGROUP BLOCK — register a waiter per key in `BlockRegistry`
  and re-attempt once after registering, which closes the race with a write that
  lands in between. List pushes notify up to one waiter per new item. Streams notify all waiters on the key. Woken connections retry on their own worker, and the ones
  that lose the race stay registered. Timeouts live in a per-worker binary heap
  that bounds the poll timeout.

Streams implement consumer groups fully: XREADGROUP (`>` and history reads,
NOACK), XACK, XPENDING (summary and extended, IDLE, per consumer), XCLAIM (IDLE,
TIME, RETRYCOUNT, FORCE, JUSTID, LASTID), XAUTOCLAIM (reports deleted ids),
XGROUP CREATE / SETID / DESTROY / CREATECONSUMER / DELCONSUMER, and XINFO
STREAM / GROUPS / CONSUMERS. XADD validates IDs, supports `ms-*`, and trims by
MAXLEN or MINID, exact or approximate, with LIMIT.

---

## Redis Lua Scripting Engine

FyroDB provides a Redis-compatible Lua scripting subsystem embedded directly into the server process.

```
Client (EVAL / EVALSHA)
  │
  ▼
SHA1 Digest Lookup ──(hit)──► Cached Lua Chunk
  │                                │
  │ (miss: compile & cache)        ▼
  └────────────────────────► Execute in Lua 5.4 Runtime (mlua)
                                   │
                                   ├── redis.call / redis.pcall
                                   │     │
                                   │     ▼
                                   │   Re-entrant In-Process Command Dispatch
                                   │   (direct store access, zero network hop)
                                   │
                                   ▼
                             Zero-Alloc RESP Serialization → Connection Write Buffer
```

### Key Design Principles

1. **Embedded Lua 5.4 via `mlua`**: Uses Lua 5.4 compiled into the binary with memory limits and sandbox isolation.
2. **SHA1 Chunk Caching**: Scripts loaded via `SCRIPT LOAD` or `EVAL` are compiled once and stored in a shared script cache keyed by 40-character hexadecimal SHA1 digest. Subsequent `EVALSHA` invocations skip parsing and compilation entirely.
3. **Re-entrant Execution**: `redis.call` and `redis.pcall` execute commands through the same guarded storage interfaces used by normal RESP clients. Re-entrant calls share the calling worker's context with zero thread handoff or IPC overhead.
4. **Generational Garbage Collection**: Generational GC mode keeps Lua state allocation low and minimizes GC pause latency during high-frequency script execution.
5. **Zero-Allocation RESP Conversions**: Conversions between RESP protocol frames and Lua data structures (numbers, strings, booleans, tables) use direct streaming serialization, avoiding intermediate string or vector allocations.

---

## Request Lifecycle

```
Client → TCP (SO_REUSEPORT) → Per-thread epoll → Conn::do_read()
  → Look-ahead prefetch of the next ≤16 queued keys
  → Zero-copy RESP parse → Inline fast path (SET/GET/INCR/DEL/LPUSH/RPOP/SADD)
  → Blocking or off-worker commands park the connection
  → Run coalescing look-ahead (same-key runs, SET+EXPIRE pairs, PUBLISH batches)
  → Or: dispatch table → Storage operation → Response to write buffer
  → Conn::do_write() → Client
```

All I/O is batched: read all ready events, then flush all responses in one pass.

### Pipeline prefetch

Before parsing, the connection scans already-buffered RESP for up to 16 commands
and prefetches in two stages, following Valkey's memory-access amortization. The
first stage hashes each key and prefetches its slot; the second loads each slot
whose tag matches and prefetches the entry. The cache misses of a pipeline then
overlap instead of serializing. Prefetch runs only when at least two keys are
buffered, so single-command traffic pays one short scan.

### Networking knobs

- `FYRODB_AFFINITY=auto` pins workers to cores `0..W` and the search pool to the
  remaining cores. `FYRODB_WORKER_CORES` / `FYRODB_SEARCH_CORES` take explicit
  lists such as `0-5,12`.
- `FYRODB_BUSY_POLL_US=N` keeps a worker polling with a zero timeout for N µs
  after activity, trading CPU for wake-up latency.
- `--features io-uring` with `FYRODB_IO_URING=1` submits all of a loop
  iteration's replies as one batch of `send` SQEs (one `io_uring_enter` instead
  of one `write` per connection). It is an opt-in experiment; reads stay on epoll.

---

## Pipelined-Run Coalescing

Pipelined clients send bursts of related commands. When consecutive commands
share a key (or channel), the dispatcher executes the whole run under **one
entry-lock acquisition** and synthesizes each command's reply individually. A
client that pipelined K commands has not seen any response yet, so it cannot
observe interleaving — the run is a valid linearization and the reply stream
is byte-identical to sequential execution.

Detection uses zero-copy fast-tail parsers over the socket read buffer:
- **`try_fast_tail`**: Rather than calling `parse_one` in a loop, `try_fast_tail` verifies command wire prefixes via a single 64-bit comparison and extracts argument slices directly into fixed stack arrays (`[RawSlice; QUEUE_RUN_MAX * 3]`). This eliminates argument heap allocations for `ZADD`, `SADD`, `HSET`, `PFADD`, `GEOADD`, `XADD`, and `LPUSH`/`RPOP`.
- **Greedy SET+EXPIRE Absorption**: `try_fast_set_expire_pair_at` directly parses adjacent `SET k v` and `EXPIRE k ttl` wire representations from the socket buffer (up to 128 pairs in a single burst), fusing them into an atomic set-with-TTL under a single entry lock.
- **Pipelined JSON.GET Dispatch**: `try_fast_json_get_key_at` and `dispatch_json_get_run` prefetch cache slots and entry pointers in parallel, emitting raw bulk bytes directly to the connection write buffer via `write_bulk_raw`.

| Run shape                  | Executes as                              | Reply synthesis                                          |
| -------------------------- | ---------------------------------------- | -------------------------------------------------------- |
| Same-key LPUSH/RPUSH ×K    | one variadic push                        | cumulative list lengths                                  |
| Same-key LPOP/RPOP ×K      | one count-pop                            | per-value bulks, nils on empty, WRONGTYPE per command    |
| `SET k v` + `EXPIRE k t`   | one atomic `set_string(k, v, ttl)`       | `+OK`, `:1` (or the generic error, byte-identical)       |
| Same-key SET ×K            | one store (last value wins)              | `+OK` ×K                                                 |
| Same-key INCR ×K           | one `incrby(key, K)`                     | consecutive counter values (overflow → sequential)       |
| Same-key HSET/SADD/ZADD ×K | one lock, per-command added flags        | `:1`/`:0` per command (direct buffer streaming)          |
| Pipelined JSON.GET ×K      | parallel prefetch + raw bulk streaming   | raw JSON payload bulks                                   |
| Same-channel PUBLISH ×K    | one snapshot scan + one fan-out per worker | subscriber count per command                           |

Correctness rules every collector obeys:

- The first command's argument pointers are **copied to the stack before any
  further parse** — `parts_raw` is cleared and overwritten by every
  `parse_one`, so a deferred read would fetch the wrong command's bytes.
- A run ends on op, key, or arity change; the already-consumed breaking
  command is dispatched inline (returning to the parse loop would drop it).
- Runs are bounded at `QUEUE_RUN_MAX` (512); collection memory allocates only
  after a second matching command proves a real run, so distinct-key streams
  (runs of one) stay allocation-free.
- Coalescing is disabled for unauthenticated connections, in cluster mode
  (cross-slot/MOVED must be decided per command), and at the key-capacity
  limit where refusal is per command.
- ZADD runs match only the plain form; NX/XX/GT/LT/CH variants change
  per-command replies and dispatch individually, and an unparsable score
  falls back to per-command execution so exactly that command errors.

---

## Persistence

### RDB snapshots (forkless, point-in-time)

- Format: `FLDB` magic + version (3) + typed records + index/graph records + EOF
- Supports String, Hash, List, Set, ZSet, JSON, Stream (packed nodes plus
  consumer groups, PELs and consumers), search indexes and HNSW graphs
- Atomic write: temp file → fsync → rename → directory fsync

A snapshot is consistent as of its start without `fork()`. Each entry's state
word carries one snapshot bit; starting a snapshot flips a global parity, so
every existing entry reads as "unsaved":

1. The saver walks each shard's table under one epoch pin, takes each unsaved
   entry's lock, encodes it straight into the file buffer (no value clone) and
   marks it saved.
2. A writer about to modify an unsaved entry first encodes the old value into a
   side buffer and marks it, still under the entry lock it already holds. Deletes
   and FLUSHALL do the same, so keys removed mid-snapshot are still saved.
3. Entries created during the snapshot are born "saved" and excluded.
4. The side buffer is drained into the file between shards; ending the snapshot
   takes the sink's write lock, so no in-flight pre-image is lost.

Outside a snapshot the hook is one `Acquire` load per write.

### AOF (optional)

`FYRODB_AOF=1` enables a state-based append-only log next to the RDB
(`FYRODB_AOF_DIR`, `FYRODB_AOF_FSYNC=always|everysec|no`). It hooks the same
capture points as replication: after a write, the key's current value (or a
delete / flush marker) is appended. Each thread writes its own file, and records
reach the kernel before the replies of the same loop iteration are sent.

Every record carries a global sequence number taken *before* the value is read,
so the record with the highest sequence for a key always reflects its final
state. Startup loads the RDB and then k-way-merges all AOF files by sequence.
Each snapshot starts a new file generation. After the RDB is renamed, a base
sequence is persisted, records at or after it are carried over, and older files
are deleted. Replay ignores records below the base, which keeps it correct even
if the process dies between those steps.

---

## DB Cache Proxy

### Two-Engine Independence

The KV workers (RESP engine) and the proxy workers each have their own `mio::Poll` instance running on independent OS threads. There is no shared epoll fd. A slow upstream PostgreSQL connection in the proxy cannot delay a KV `GET`, and a large KV scan cannot delay proxy latency. The only resource they share is the `CustomMap` store where proxy-cached query results live (under the `db:` key prefix).

```
┌─────────────────────────────────────────────────────┐
│ FyroDB process                                       │
│                                                      │
│  KV Worker 0  KV Worker 1  …  KV Worker N           │
│  [mio::Poll]  [mio::Poll]     [mio::Poll]            │
│        │              │                              │
│        └──────────────┼──────────────────────────┐  │
│                       │                           │  │
│                  CustomMap (shared)                │  │
│                       │                           │  │
│        ┌──────────────┘                           │  │
│  Proxy Worker 0  Proxy Worker 1  …  Proxy Worker M │  │
│  [mio::Poll]     [mio::Poll]        [mio::Poll]    │  │
└─────────────────────────────────────────────────────┘
```

### mio Event Loop per Proxy Worker

Each proxy worker thread calls `run_proxy_worker()`, which owns:

- One `TcpListener` bound with `SO_REUSEPORT` — the kernel distributes accepted connections across all workers with no userspace coordination.
- One `mio::Poll` driving all connections on that thread.
- One `BlockingPool` reference for upstream/miss work.

Token layout:

```
Token(0) = LISTENER_TK   — new accept events
Token(1) = WAKER_TK      — wakeup from BlockingPool completions
Token(id + 2) = connection slot id (CONN_BASE = 2)
```

The event loop reads all ready events in one batch, drains all readable frames per connection, then does one coalescing flush per connection. A write buffer is flushed when `wbuf.len() >= RELAY_FLUSH_BYTES` (32KB) or when the read buffer is empty (pipeline drained). This keeps the flush inside L2 cache (~128KB/2 threads per core = 64KB headroom per thread).

### ProxyConn State Machine

Each accepted connection moves through four states:

```
Startup ──► Active ──► Dead
   │
   └──► Offloaded ──► (BlockingPool owns the socket) ──► Dead
```

| State | Description |
|---|---|
| `Startup` | Initial state. The worker reads the PostgreSQL startup message, checks credentials, and probes session context (`search_path`, `timezone`, etc.) to build `context_hash`. |
| `Active(Box<ActiveState>)` | Normal operation. The mio thread handles all I/O inline. Cache hits are served without leaving the event loop thread. |
| `Offloaded` | On the first connection or any cache miss, the TCP socket is converted to blocking (`into_std()` + `set_nonblocking(false)`) and handed to `BlockingPool` which calls `session::handle_client`. The mio slot remains registered; a `Waker` notifies the event loop when the blocking thread completes. |
| `Dead` | Connection closed or errored. The mio slot is deregistered and the slot freed. |

### ReadBuf / WriteBuf

Non-blocking I/O requires buffering partial reads and partial writes:

- **`ReadBuf`**: staging area for incoming bytes. Supports compaction (`consume(n)` shifts remaining bytes to front with `copy_within`) so the frame parser always sees a contiguous buffer.
- **`WriteBuf`**: output staging. Accumulates encoded PostgreSQL frames. `flush_pending()` calls `write()` and tracks how many bytes were actually sent, allowing resumption on the next writable event without retransmission.

### Fast Path vs Slow Path

```
Incoming query
       │
       ▼
fingerprint = normalize(SQL) ^ encode(params) ^ context_hash
       │
  cache probe (CustomMap, tag-filtered and guarded)
       │
  ┌────┴──────────────────────────────────┐
  │ HIT                                   │ MISS (or Startup)
  ▼                                       ▼
encoded.rs: serialize wire frames    BlockingPool thread:
into WriteBuf directly                  connect upstream (blocking)
                                        execute query
No thread handoff.                      cache result in CustomMap
No blocking pool.                       return socket to mio via Waker
~1 µs, stays on mio thread.
```

Cache-hit traffic — the dominant steady-state path — is handled entirely inline in the mio worker. No thread pool, no mutex, no context switch.

### In-Process L1 Cache Routing & Extended Protocol Optimizations

The proxy and KV storage engine reside in the same process memory space, enabling direct in-process query caching:

- **In-Process L1 Routing**: Rather than issuing loopback network queries to retrieve cached results, the proxy directly queries the shared in-memory storage. Cache hits bypass TCP loopback overhead entirely.
- **8-Slot Hot Query Cache**: Each active proxy connection maintains an 8-slot direct-mapped hot query cache to bypass full fingerprint lookups on repetitive queries.
- **Zero-Allocation Parameter Decoding**: Extended protocol parameters are decoded directly from incoming buffer slices into stack descriptors, eliminating temporary `Vec` allocations during query parsing.
- **Unnamed Portal Fast-Path**: Unnamed portals (extensively used by ORMs and connection poolers like PgBouncer) bypass named portal lookup tables for direct execution.

### Session Context Fingerprinting

Who a session is (`system_user`, `session_user`, `current_user`, `SET ROLE`) and its PostgreSQL settings (`search_path`, `timezone`, `datestyle`, `application_name` and others) affect what a query returns. On every new connection the proxy probes these settings from the upstream, computes `context_hash = mix64(settings)`, and XORs it into every cache key fingerprint for that session.

```
effective_fingerprint = mix64(base_fingerprint ^ context_hash)
```

When `context_hash = 0` (no upstream, or settings are default), `effective_fingerprint = base_fingerprint`. This lets test code with no upstream store and retrieve entries using bare fingerprints.

### Cache Key Structure and Invalidation

Proxy results are stored in the shared `CustomMap` under:

```
db:<fingerprint_hex>
```

The default prefix `db:` is configurable via `FYRODB_PROXY_KEY_PREFIX`. Each cached entry also carries a set of table names extracted from the SQL at fingerprint time.

**Table-aware invalidation**: When the proxy forwards a write (INSERT, UPDATE, DELETE, DDL) to the upstream, it parses the affected table name(s) and atomically deletes every cached entry whose table set intersects. This keeps reads consistent after writes without manual cache invalidation by the application.

Multi-table queries (JOINs, CTEs) are invalidated when any of their referenced tables receive a write.

**Writes that bypass the proxy** (`proxy/sync.rs`): one thread with its own upstream session reads `pg_stat_get_tuples_{inserted,updated,deleted}`, and a hash of the catalog rows' `xmin` (DDL, `TRUNCATE`, grants, schema renames; it never repeats, so a change that is undone still shows) for every user relation each `FYRODB_PROXY_SYNC_MS`, only while results are cached. Names whose values changed are invalidated. A moved `xmin` hash retires the view catalog. The first snapshot, and any sign that the statistics started over (reset, crash recovery, another server) or that roles or settings changed, drops everything and advances a context epoch: sessions from an earlier epoch probe their context again before they use the cache, and pooled upstream connections from an earlier epoch are closed. A fill is planned and accepted under the tracker lock, which every catalog retirement and reload also takes, and is refused if its dependency list misses a base the current catalog knows. While the catalog is stale nothing new is cached, and a reload that changes view dependencies drops everything. Polls never overlap, time out, are spaced out when slow, back off on failure and end with the listener.

### flush_out_batched

`session.rs` exposes two flush functions:

- `flush_out()` — flush immediately (used only for error replies and initial handshake).
- `flush_out_batched()` — flush only when `out.len() >= RELAY_FLUSH_BYTES` or when the read buffer is exhausted. Used by `handle_sync` on every response path.

**Invariant**: `flush_out_batched` must be used on every hot-path `handle_sync` call. Replacing it with `flush_out()` cuts extended-protocol throughput by ~60% (3.89M → 1.57M ops/sec) because each reply triggers a separate syscall.

### Performance Characteristics

| Path | Throughput | What happens |
|---|---|---|
| Cache hit (simple query) | ~7.6M ops/sec | mio thread, inline, no blocking |
| Cache hit (extended protocol) | ~5M ops/sec | mio thread, inline, coalesced Sync flush |
| Cache miss (first query) | upstream latency + ~1 µs store | BlockingPool, one time per SQL pattern |
| In-memory lookup (no TCP) | ~10M ops/sec | raw CustomMap probe |

---

```
src/
├── main.rs                 Entry point, config, affinity plan, AOF open, expiry cycle, signals
├── worker.rs               Per-thread epoll loop, completions, timers, batched I/O, busy-poll
├── handler/
│   ├── conn/
│   │   ├── mod.rs          Connection state
│   │   ├── sock.rs         Read/parse loop, writes (write(2) and io_uring variants)
│   │   ├── fast_path.rs    Inline hot commands, blocking/off-worker routing
│   │   ├── coalesce.rs     Same-key run coalescing, SET+EXPIRE pairs, PUBLISH batches
│   │   ├── park.rs         Parked connections, blocking ops, timer heap
│   │   └── prefetch.rs     Pipeline look-ahead key prefetch
│   ├── dispatch.rs         First-byte fast path, enum fallback, replication/AOF capture
│   ├── uring.rs            io_uring batched sends (feature `io-uring`)
│   ├── subscription.rs     Pub/Sub state machine
│   └── pubsub_cmds.rs      PUBSUB subcommands
├── commands/               RESP command handlers per type (string, hash, list, set, zset,
│   │                       json, stream, bitmap, hll, geo, keys, scan, connection, transaction)
│   └── ft/                 FT.CREATE/INFO/…, FT.SEARCH, FT.AGGREGATE, FT.HYBRID, document helpers
├── search/
│   ├── mod.rs              Index registry, tokenizer, pool configuration
│   ├── hooks.rs            Write-hook dirty sets per index
│   ├── schema.rs           Field attributes (types, metrics, quantization)
│   ├── query.rs            Query parser (KNN, VECTOR_RANGE, filters)
│   ├── filter.rs           Incremental attribute index, BM25 postings
│   └── graph.rs            Graph lifecycle: builds, dirty apply, restore
├── storage/
│   ├── store/              Store struct, cluster hooks, write fence, TTL counters, memory stats
│   ├── value/              FyroDB values, SmallStr, quicklist, ZSetData, JSON, compact collections
│   ├── persistence/
│   │   ├── rdb/            Snapshot format, forkless save, load, stream codec, index/graph records
│   │   └── aof.rs          Per-thread state AOF, replay, rewrite after snapshot
│   ├── blocking.rs         Key waiters for blocking commands
│   ├── stream.rs           Packed stream nodes, consumer groups
│   ├── list.rs / zset.rs / hash.rs / set.rs / string.rs / json.rs / bitmap.rs / hll.rs / geo.rs
│   ├── keys.rs / scan.rs   Key operations, cursor scan
│   └── server.rs           INFO, flush, expiry sweep
├── pubsub/                 Arc-snapshot registry, per-subscriber queues, frames
├── cluster/                Slot routing, topology, replication, cluster bus
└── utils/                  RESP parser (resumable), RESP builders, affinity, glob/float utils

crates/fyro-dbcache/src/
├── lib.rs                  start_proxy_listener / start_proxy_listener_mio, public re-exports
├── config.rs               DbCacheConfig: proxy_port, upstream_url, workers, ttl, trust_auth, etc.
├── query.rs                SQL fingerprinting (normalize, params, context_hash → u64), table extraction
├── cache/
│   ├── mod.rs              Cache lookup/store, key prefix (db:), TTL, table invalidation
│   ├── encoded.rs          Serialize cached result rows directly into PostgreSQL wire frames
│   └── util.rs             Fingerprint mixing, effective_fingerprint, context_hash helpers
└── proxy/
    ├── sync.rs             Polls upstream table counters for writes that bypass the proxy
    ├── mod.rs              start_proxy_listener (thread-per-connection), start_proxy_listener_mio (SO_REUSEPORT N-worker)
    ├── mio_worker.rs       ReadBuf, WriteBuf, ProxyConn (Startup/Active/Offloaded/Dead), BlockingPool,
    │                       ActiveState (inline cache-hit handler for Q/P/B/E/S/D/C/X frames),
    │                       run_proxy_worker() — one mio event loop per thread
    └── session.rs          handle_client (blocking, used by BlockingPool for upstream path),
                            handle_sync, flush_out / flush_out_batched (RELAY_FLUSH_BYTES = 32KB)

crates/customhash/src/
├── lib.rs                  Public CustomMap API, write observer, prefetch_batch
├── shard.rs                Entry/table layout, probing, growth
├── ops.rs                  Iteration, expiry sweep, compaction, defrag, snapshot walk
├── snap.rs                 Forkless snapshot control (parity bit, pre-image sink)
├── key.rs                  24-byte CompactKey (23 inline bytes + eligible 24-byte encoding)
└── ebr.rs                  Epoch-based reclamation

crates/fyro-vector/src/
├── kernels/                ISA-dispatched distance kernels, element-type conversion
├── hnsw/                   Graph layout, insert, search, filters, range, quantization, tests
├── distance.rs             Metric definitions
└── pool.rs                 Persistent pinned thread pool with ticketed parallel()

crates/rust-zmalloc/src/
└── lib.rs                  mimalloc allocator, striped allocation counters, RSS, purge

bench/                      Go load generator: KV/mix, latency histograms (closed/open loop),
                            memory per key, ANN recall (SIFT/GIST or synthetic), vector/realworld suites
benches/core.rs             Criterion micro-benchmarks (parser, keyspace, kernels, HNSW)
scripts/                    bench_local.sh, bench_compare.py, pgo_train.sh, test.sh
```

Cluster sources:

```
src/cluster/
├── mod.rs               Public cluster API re-exports
├── config.rs            Env config, nodes.conf load/save
├── hash.rs              CRC16 slot hashing, hash tags, SlotRange
├── topology.rs          Topology, NodeInfo, flat RoutingTable
├── routing.rs           RoutingScope, MOVED/ASK/CROSSSLOT decisions
├── state.rs             Versioned topology, migrations, imports, failure quorum
├── replication.rs       Mutation log, replica apply
├── server.rs            Cluster bus listener
└── transport/
    ├── manager.rs       Peer queues, connect/handshake, health monitor, slot migration
    ├── codec.rs         Frame codec
    ├── peer.rs          Peer connection
    ├── requests.rs      Bounded request registry
    ├── health.rs        Per-peer health tracking
    └── topology.rs      Topology wire encoding
```

---

## Performance and verification

The E2E runner exercises concurrent binary values, multi-key isolation, transactions, blocking wakeups, connection bursts and persistence across restart. The same suite can run against a Docker image with explicit CPU limits. `cargo test --workspace` and the Verus job cover additional invariants. These checks do not prove the absence of every race.

Benchmark rates are workload-specific. Record client settings, payload size, key distribution, core allocation, memory and latency alongside throughput; aggregate throughput is not a latency percentile.

---

## Complexity Reference

| Operation                     | Time                                                                                                       | Mechanism                                                                                                                         |
| ----------------------------- | ---------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- |
| GET / HGET / SISMEMBER        | O(key bytes + value bytes) average                                                                                                       | Tag-filtered probe, EBR pin and guarded value access; raw-byte key comparison avoids decoding on eligible paths      |
| SET / DEL / EXPIRE            | O(key bytes + value bytes) average for SET; O(key bytes) average for DEL/EXPIRE                                                                                               | Tag-filtered probe + in-place atomic mutation via `SmallStr::overwrite_bytes` under per-key spinlock                              |
| INCR / LPUSH / SADD           | O(key bytes + input bytes) average                                                                                                       | Per-key spinlock + in-place mutate                                                                                                |
| MGET | O(total key bytes + total reply bytes + K) average | K keys; distinct-key reads hold one map epoch, while repeated identical keys reuse the serialized reply |
| HGETALL / SMEMBERS            | O(N)                                                                                                       | Guarded collection iteration                                                                                                       |
| ZADD                          | O(log N) + O(C) | Hash-index probe for an existing member; chunk located by binary search, C ≤ 256-entry memmove; direct RESP output buffers         |
| ZRANGE                        | O(N/C + K)    | Walk chunk lengths to the start rank, then iterate K entries                                                     |
| ZRANGEBYSCORE                 | O(log N + K)  | Binary search over chunk tails, then inside the chunk                                                            |
| ZSCORE / ZRANK                | O(1) / O(log N + N/C) | Member → score index; rank adds a binary search and a sum of preceding chunk lengths                   |
| ZPOPMIN / ZPOPMAX             | O(C)          | Remove from the first/last chunk                                                                                 |
| LINDEX / LSET                 | O(N/C)        | Walk chunk lengths from the nearer end (C ≤ 128)                                                                  |
| LRANGE                        | O(N/C + K)    | Locate the start chunk, then iterate packed elements                                                             |
| LREM / LPOS / LINSERT         | O(N)          | Linear scan; LREM/LINSERT rewrite only the touched chunks                                                         |
| LPUSH / RPUSH                 | O(1) amortized | Append to the tail chunk / write into the head chunk's reserved front space                                     |
| LPOP / RPOP                   | O(1)          | Advance the head index / truncate the tail; a single pop writes the reply straight to the output buffer           |
| SINTER                        | O(N × M)                                                                                                   | HashSet intersection (smallest-first)                                                                                             |
| SUNION / SDIFF                | O(N)                                                                                                       | HashSet union/difference                                                                                                          |
| GEOSEARCH                     | O(N)                                                                                                       | Full ZSet scan with haversine filter                                                                                              |
| JSON.SET (root)               | O(V)                                                                                                       | Dedicated fast-path RESP3 parser (`try_fast_json_set_key_val_at`) + atomic store                                                  |
| JSON.SET (path)               | O(D)                                                                                                       | D = path depth traversal                                                                                                          |
| JSON.GET                      | O(1)                                                                                                       | Direct path lookup                                                                                                                |
| XADD                          | O(1) amortized | Varint append coalesced into 4KB packed nodes via `WriteOp::Xadd`; `~` trims whole nodes                          |
| XRANGE / XREAD                | O(log N + K)  | BTreeMap seek to the node containing the start ID, decode forward                                                 |
| BITCOUNT                      | O(B)          | B = bytes; hardware `count_ones()` per byte; BITCOUNT byte-range is O(range)                                     |
| BITPOS                        | O(B)          | `leading_zeros()` per byte in byte mode; O(B) bit scan in bit mode                                               |
| BITFIELD                      | O(1)                                                                                                       | Single byte-range read/write with overflow check                                                                                  |
| PFADD / PFCOUNT               | O(1)                                                                                                       | HyperLogLog register update/estimate                                                                                              |
| GEOADD                        | O(log N + C) | 5-instruction Morton bit-interleaving (`spread26`) + ZSet chunked insert; C ≤ 256-entry chunk memmove             |
| GEODIST / GEOPOS              | O(1)          | ZSet score decode + haversine                                                                                    |
| GEOSEARCH                     | O(N)          | Full ZSet scan with haversine radius/box filter                                                                  |
| PUBLISH                       | O(S) sparse fan-out, O(W) dense                                                                           | W = workers; above ~8 subscribers/worker one queue entry per worker, delivery is a memcpy at the worker                         |
| PUBLISH pipelined run of K    | O(K·S) encode + O(W) enqueue                                                                              | One snapshot scan and one grouped fan-out for the whole run                                                                     |
| Pipelined GET / SET run of K  | O(K) prefetch + O(K) raw write, O(1) per op                                                               | Bulk prefetch batch (K ≤ 256) with redundant `prefetch_ahead` bypass; direct zero-copy write to TCP buffer                       |
| Same-key pipelined run of K   | O(K) work under 1 lock, O(1) amortized per command                                                        | Queue/write-run coalescing; per-command replies synthesized exactly                                                             |
| SET+EXPIRE adjacent pair      | O(1)                                                                                                       | Fused into one atomic set-with-TTL under a single entry lock                                                                    |
| SCAN / RANDOMKEY              | O(COUNT)      | Slot cursor; only key and expiry are read (values are never cloned)                                               |
| KEYS pattern                  | O(N)                                                                                                       | Full scan with per-slot EBR pin                                                                                                   |
| SORT                          | O(N log N)                                                                                                 | Vec collect + sort                                                                                                                |
| RDB save                      | O(N)          | Forkless snapshot walk, encoded without cloning; writers pay one pre-image encode per first touch                 |
| RESP parse                    | O(B)                                                                                                       | B = bytes, SIMD memchr for newlines                                                                                               |
| Command dispatch (fast-path)  | O(1)                                                                                                       | First-byte + `cmd_eq` for 13 hot commands (GET/SET/HGET/HSET/LPUSH/LPOP/LRANGE/RPUSH/RPOP/EXPIRE/ZADD/JSON.GET/JSON.SET)          |
| Command dispatch (all others) | O(1)                                                                                                       | Static `OnceLock<foldhash::HashMap>` — uppercase to 32-byte stack buf + one hash probe; built once, zero allocation per call      |
| Hash probe (avg)              | O(1)                                                                                                       | Open addressing at a two-thirds load factor; a slot's hash tag rejects non-matches without dereferencing the entry                         |
| Hash probe (worst)            | O(capacity per shard)                                                                                     | Linear probing may inspect every slot                                                                                                   |
| Growth / Resize               | O(old capacity + new capacity)                                                                              | Per-shard rebuild copies live pointers and retires the old table                                                                                              |
| EBR collect                   | O(G)                                                                                                       | G = garbage list length                                                                                                           |
| Cluster slot routing          | O(1)                                                                                                       | Key CRC16 once, then one index into the shared 16384-entry owner table                                                            |
| Cluster topology refresh      | O(1)                                                                                                       | One `Acquire` load of a version counter; only a change pays for the lock and `Arc` clone                                          |
| Cluster write fence           | O(1) per write, O(W) to engage                                                                             | Per-worker in-flight counter; a fence holder drains W counters                                                                    |
| Active expiry                 | O(budget) per tick | 32K-slot chunks, repeated while >10% of sampled TTL keys expired, ≤25 ms per 100 ms tick                   |
| Blocking wake                 | O(W_k)        | W_k = waiters on the written key; empty queues are removed from the shard                                         |
| XREADGROUP `>` / XACK         | O(log N + K) / O(log P) | Deliver after `last_delivered`, PEL is a BTreeMap plus per-consumer BTreeSet                          |
| FT.SEARCH KNN (HNSW)          | Workload-dependent; worst case scans reachable graph | Graph traversal on the pool; quantized distances, exact rerank of the candidates                                 |
| FT.SEARCH KNN (FLAT)          | O(N × dims)   | Full-precision distance scan with bounded top-k heaps, batched across concurrent queries  |
| FT.SEARCH filtered KNN        | O(A × dims) scan or workload-dependent traversal | A = allowed ids; brute-force, ACORN-1 or in-traversal chosen by filter selectivity                          |
| FT.SEARCH text filter         | O(P + K)      | P = postings for the term; negations resolve as O(total − matched) sorted merge                                   |
| FT.AGGREGATE cursor           | O(page)       | Rows are split off the cursor Vec with split_off; no full-cursor clone per page                                   |
| Index maintenance per write   | O(1) + O(fields) at query | Write hook marks the key dirty; the next query applies exactly the dirty keys                      |
| Value defragmentation         | O(budget)                                                                                                  | Cursor walks one shard per tick and rebuilds at most `budget` values                                                              |
| `used_memory`                 | O(S)                                                                                                       | Sums S per-CPU allocation stripes                                                                                                 |
| Proxy cache hit (simple Q)    | O(1) lookup + O(R) encode | R = result rows; tag-filtered CustomMap probe + serialize wire frames into WriteBuf inline on mio thread  |
| Proxy cache hit (extended)    | O(1) lookup + O(R) encode | Parse/Bind/Execute/Sync handled by `ActiveState`; `ParseComplete` coalesces with first `Sync` flush       |
| Proxy cache miss              | O(1) store after upstream | `BlockingPool` thread forwards to upstream, receives rows, stores under `db:<fingerprint>`; subsequent calls are O(1) hits        |
| Proxy SQL fingerprint         | O(B)                      | B = query bytes; normalize whitespace, lowercase, extract table names, mix params + context_hash into u64 |
| Proxy table invalidation      | O(E_t)                    | E_t = cached entries that reference the written table; deleted atomically via key prefix scan on write     |
| Proxy session context probe   | O(1) per connection       | Probes `search_path`, `timezone`, etc. once at startup; mixed into context_hash, valid for connection lifetime |

### Data Structures Used

| Type                   | Structure                                                                 | Why                                                                                                       |
| ---------------------- | ------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------- |
| Key→Value mapping      | Open-addressing hash table (linear probe)                                 | Cache-friendly, no pointer chasing                                                                        |
| Hash fields            | compact `Vec<SmallStr>` → `foldhash::HashMap<SmallStr, SmallStr>`         | Low overhead for small hashes, O(1) access after promotion                                                |
| List                   | Quicklist: `VecDeque` of packed chunks (bytes + `u32` offsets)            | ~4 bytes overhead per element, O(1) ends, cache-dense ranges                                              |
| Set                    | sorted integers → compact `Vec<SmallStr>` → `foldhash::HashSet<SmallStr>` | Representation follows member type and cardinality                                                        |
| Sorted Set             | Chunked sorted `Vec<ZEntry>` (≤256) + member → score hash index (>128)    | Cache-friendly ranges, O(1) score lookup, bounded memmove on insert                                        |
| Stream consumer groups | `HashMap<SmallStr, ConsumerGroup>`; PEL `BTreeMap<StreamId, PelEntry>`    | O(1) group/consumer lookup, ordered PEL for XPENDING / XAUTOCLAIM                                         |
| Command name → enum    | `OnceLock<foldhash::HashMap<&'static str, ComdType>>`                     | O(1) dispatch after one-time init                                                                         |
| JSON                   | Custom recursive enum (`JsonValue`)                                       | Zero-dependency, path traversal                                                                           |
| Stream                 | `BTreeMap<StreamId, Node>` of varint-packed nodes (≤100 entries / 4 KB)   | Ordered by ID, compact entries, tombstone deletes, whole-node trimming                                    |
| HyperLogLog            | 16384-register byte array                                                 | Fixed 16KB, probabilistic counting                                                                        |
| Geospatial             | ZSet with geohash-encoded scores                                          | Reuses sorted set, haversine filtering                                                                    |
| Pub/Sub channels       | Arc-snapshot Vec per shard                                                | Lock-free publish, copy-on-write subscribe                                                                |
| Worker-local subs      | `HashMap<String, Vec<usize>>` per worker                                  | Grouped fan-out resolves recipients without atomics; only the owning worker touches it                     |
| Subscriber queue       | `crossbeam::SegQueue`                                                     | Lock-free MPMC, bounded backpressure; also carries per-worker `FanEntry` frame batches                      |
| EBR garbage            | Crossbeam deferred callbacks and a pending counter                         | Retired objects wait for pinned readers; rebuilds batch tombstones                                                                      |
| Allocator accounting   | `rust-zmalloc` + mimalloc                                                 | Thread-local deltas and striped counters; RSS from /proc and explicit mi_collect         |
| Shard selection        | Bit shift + mask (foldhash)                                               | Single instruction, no modulo                                                                             |
| RESP newline scan      | `memchr` (SIMD AVX2)                                                      | 32 bytes per cycle                                                                                        |
| Vector graph           | Fixed-stride level-0 blocks (`u32` ids) + sparse upper layers             | Cache-line-aligned neighbour lists, parallel insert with per-node locks                                   |
| Vector codes           | INT8 per-vector scale or RaBitQ 1-bit residuals + ≤16 centroids           | 4–32× smaller than f32; exact rerank from the stored hash field                                           |
| Search dirty sets      | 16 sharded `HashSet` stripes per index                                    | Write hook stays cheap under concurrency; overflow falls back to a rebuild                                |
| Blocked clients        | `HashMap<key, VecDeque<Waiter>>` + per-worker deadline heap                    | Wake only the waiters of the written key; timeouts bound the poll                                         |
| AOF                    | Per-thread append files, sequence-numbered state records                  | No cross-thread contention; replay is a k-way merge                                                       |
| Proxy cached results   | CustomMap under `db:<fingerprint>` key prefix                             | Reuses the KV engine's guarded store; purge via SCAN + DEL or FLUSHALL                                  |
| Proxy conn state       | `ProxyConn` enum (Startup / Active / Offloaded / Dead) per mio token      | Zero-allocation state transitions; `Active` holds a boxed `ActiveState` only while the connection is live  |
| Proxy read/write bufs  | `ReadBuf` / `WriteBuf` (heap-allocated, per-connection)                   | Contiguous staging for partial reads and partial writes; compacted with `copy_within` on consume           |
| Proxy blocking pool    | `Arc<BlockingPool>` — bounded OS thread pool                              | Reuses existing `session::handle_client`; cache-hit traffic never enters the pool                          |
| Proxy token map        | Slab-style `Vec<Option<ProxyConn>>` indexed by `token.0 - CONN_BASE`     | O(1) connection lookup on every mio event; no HashMap                                                     |
