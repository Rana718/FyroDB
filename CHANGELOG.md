# Changelog

All notable changes to FyroDB are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [0.8.5] - 2027-01-02

### Upgrade notes

- Back up snapshots, logs and cluster configuration before upgrading. Older replicas can receive full values during a rolling upgrade from 0.8.1. Older binaries cannot replay the new incremental AOF or replication journal records. See the [release notes](.changeset/0.8.5-changeset.md) for rollback guidance.

### Fixed

- Under LRU eviction, a pipeline of collection writes could record activity for the wrong key and read freed memory when a write was followed by two writes of the same kind to another key.

### Changed

- Cluster servers batch strings, collection writes and single-key reads. With 16 commands per pipeline, earlier tests measured 55–60% less CPU for `INCR`, `EXPIRE`, `SETEX`, `APPEND`, `GETRANGE` and `EXISTS`, and 20–40% less for `HSET`, `HGET`, `SADD`, `SISMEMBER`, `LRANGE` and `ZSCORE`.
- Pipelined `GET` and `SET` skip clearing unused buffers, saving up to 7% CPU at depths 2–16. Eligible mixed RESP2 pipelines now batch on local cluster slots. Repeated `INCR`, `HSET` and `SADD` commands on one key can share a lock.
- Cluster startup validates slot ownership with a 2 KiB bitmap. Compatible replicas can receive individual hash, list and sorted-set overwrites when AOF is disabled.
- Standalone AOF records can store incremental changes to collections, agent memory and task boards. RDB v5 snapshots taken with AOF enabled include the replay boundary.
- Faster compact hash and set lookups, agent memory reads, exact semantic cache hits and selected JSON reads.

## [0.8.1] - 2026-12-29

### Fixed
- **Writes confirmed while the server stops are saved**: on `SIGTERM` or `SIGINT` the final save began after a fixed 100 ms, and a write that an idle worker confirmed later was lost. Earlier versions do this too, so stop your clients before you stop one of them. The server now waits for its workers first, for up to 5 seconds, and for idle ones not at all.

### Changed
- **Pub/sub costs less**: 7-27% less CPU per `SUBSCRIBE`, and half for `PUBSUB CHANNELS`, whose channels now come in no order, as in Redis.
- **`BITOP NOT`** takes up to 12% less CPU for large values.

## [0.8.0] - 2026-12-28

### Security
- **DB cache proxy: action needed if your upstream URL has no user or password and an `@` after the host** (a database such as `sales@east`, or `?application_name=me@host`). Write that `@` as `%40` before upgrading, or the proxy does not start. An unencoded `/` or `?` in a password cuts a URL short of its user, which let every name in; the `@` is what gives it away. URLs with a user or password are read as before.
- **DB cache proxy: `--db-upstream` replaces the URL from the environment, user and all.** The replaced URL's user was still let in. A password in the users variables now wins over the one in a `--db-upstream` URL, as it already did over the environment's.
- **DB cache proxy: unknown users are refused** (may break existing setups). A client naming a role the proxy was not given was checked against the upstream URL's password and logged in upstream as that role, so with `trust` in `pg_hba.conf` anyone holding that password could become a superuser. Once a user is configured or either users variable is set, even to nothing, only the upstream URL's user and those in `FYRODB_PROXY_USERS` / `FYRODB_PROXY_USERS_FILE` may connect, with `FYRODB_PROXY_TRUST_AUTH` and in `cache-only` mode too. A list naming nobody lets nobody else in, with an upstream a user listed with an empty password cannot log in without trust auth (`cache-only` mode checks no password), an unreadable users file, a user name over 63 bytes or an upstream URL that cannot be read for certain (another or misspelt scheme such as `Postgres://`, a bad port or host, a `%00`, credentials in the query) stops the proxy from starting, where such a URL could let every name in, a users or trust-auth variable set to nothing is no longer replaced by its legacy name, spaces in the URL's user and password are no longer trimmed, and a later `replication` startup parameter can no longer slip past the replication check.
- **DB cache proxy: a repeated `database` startup parameter could hand a pooled session on the wrong database to another client.** When the proxy rewrites the database, every `database` the client sent is now replaced. **If your applications connect as other roles, add each as `user:password` to `FYRODB_PROXY_USERS` or the users file before upgrading.**
- **DB cache proxy: the upstream password is no longer logged.** The startup `proxy_url` line now omits it, as does the debug output of the configuration. A URL with an `@` after a `/` or `?` may hold a password that was not percent-encoded, so its connection errors carry only the error code (a client the proxy authenticates now receives PostgreSQL's own SQLSTATE rather than `08006`). If your logs are shared, change the password.
- **An empty password stops the server** (may break existing setups). `FYRODB_AUTH` or `FYRODB_CLUSTER_AUTH` set to nothing, or to bytes that are not UTF-8, turned authentication off without a word, and `--requirepass ""` accepted an empty `AUTH`. The server now exits at startup, as it does when `--requirepass`, `--auth` or `-a` is the last argument with no value. **If you run without a password, remove the variable instead of leaving it empty**, including `${VAR:-}` lines in Compose files. A flag with a value still overrides an empty `FYRODB_AUTH`, and `FYRODB_CLUSTER_AUTH` is only read in cluster mode.
- **An empty bind address is refused** (may break existing setups). An empty `FYRODB_PROXY_BIND` or `FYRODB_DB_BIND` made the cache proxy listen on `0.0.0.0`; the proxy now does not start, and the rest of the server runs. Of the two, the first that is set decides, so an empty `FYRODB_PROXY_BIND` no longer falls back to `FYRODB_DB_BIND`. The server itself listened on `0.0.0.0` when `--bind` or `--unix-socket` was the last argument with no value, or `FYRODB_BIND` was not UTF-8; it now exits at startup with a message, as it also does for an empty `FYRODB_BIND`, `FYRODB_UNIX_SOCKET`, `--bind` or `--unix-socket`. **Remove the empty setting, including `${VAR:-}` lines in Compose files, or give it an address**; unset keeps the default, and an explicit `0.0.0.0` works as before.
- **DB cache proxy: a mistyped `sslmode` is refused** (may break existing setups). Any value other than `disable`, `allow`, `prefer`, `require`, `verify-ca` or `verify-full`, an empty one included, was read as `prefer`, which checks no certificate and falls back to plaintext. The proxy now does not start, and says why; the rest of the server runs.
- **DB cache proxy: `--db-port` keeps the bind address** (may break existing setups). It took the address from the legacy `FYRODB_DB_BIND` alone, `0.0.0.0` when that was unset, whatever `FYRODB_PROXY_BIND` said; it now changes only the port. **A proxy that was reachable from other hosts despite a loopback `FYRODB_PROXY_BIND` no longer is.** When both variables are set and differ, `FYRODB_PROXY_BIND` now wins here, as it does everywhere else, **which can widen a loopback listener**: beside `FYRODB_PROXY_BIND=0.0.0.0`, both `FYRODB_DB_BIND=127.0.0.1` and an empty `FYRODB_DB_BIND` (with which the proxy did not start) now give a listener on every interface. **Remove whichever of the two is stale before upgrading.**

### Added
- **Memory limit with eviction**: `FYRODB_MAXMEMORY`, `FYRODB_MAXMEMORY_POLICY` (`noeviction`, `volatile-lru`, `allkeys-lru`, `volatile-ttl`) and `FYRODB_MAXMEMORY_SAMPLES`, with flags of the same names and `CONFIG SET` / `CONFIG GET`. `INFO` shows `maxmemory`, `maxmemory_policy` and `evicted_keys`.
- **RESP3**: `HELLO 3` switches a connection to RESP3 replies. It used to change only the reply to `HELLO` itself.
- **`SET` options** `KEEPTTL`, `EXAT`, `PXAT`, `IFEQ` and `IFNE`, **`EXPIRE` options** `NX`, `XX`, `GT` and `LT`, and `DELIFEQ`.
- `HSTRLEN`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `ZREMRANGEBYLEX` and `ZREVRANGEBYLEX`, and all options of `ZRANGE`, `ZRANGESTORE` and `SORT`.
- **`WAIT`**, and `FYRODB_CLUSTER_MIN_REPLICAS` with `FYRODB_CLUSTER_MIN_REPLICAS_MAX_LAG_MS`, which refuse writes (`NOREPLICAS`) while too few replicas keep up.
- **Replica reads** after `READONLY`, until `READWRITE` or `RESET`.
- **`MIGRATE`** moves the keys of a slot while clients are served, so `redis-cli --cluster reshard` works.
- **`FYRODB_CLIENT_OUTPUT_LIMIT_MB`** disconnects a client with too many unread replies. The default is a quarter of the memory, at least 32 MiB (may break existing setups).
- **`FYRODB_AOF_REWRITE_MB`** (default `64`): the AOF is rewritten when it has grown by the size of the last snapshot and at least this much.

### Changed
- **Two servers cannot share a port** (may break existing setups). The second one exits with `Address already in use` before it loads any data. Both used to run and split the clients between them. A second server on the same Unix socket is refused too, where it used to delete the first one's socket.
- **Failover needs more than half of all nodes** (may break existing setups). `FYRODB_CLUSTER_FAILURE_QUORUM` was `2` by default.
- **A primary that is cut off stops accepting writes** (`CLUSTERDOWN`) after half the suspect timeout, so that it does not confirm writes that are lost when a replica takes over.
- **`GET`, `GETEX` and `INCR` return `WRONGTYPE`** for a key that is not a string (may break existing setups).
- **Faster pipelined `DEL`**: up to 64 in a row are parsed, hashed and looked up as one batch, for 33% less CPU per key at 128 per pipeline.
- **Slow commands and long pipelines take turns**, so one busy client no longer freezes the others on its worker.
- **`KEYS`** skips empty parts of the table.
- **Fewer commands stop every worker.** `MSET` of up to 64 distinct keys now normally runs beside other traffic and stays atomic. `EXEC` with at most one single-key command and no `WATCH` does too. Scripts are compiled, and their replies encoded, outside the global lock.
- **Faster large lists and set intersections**: `LSET` and `LINSERT` edit a list chunk in place when the result fits, and `SINTER` walks small sorted sets together.
- **Less memory for small collections**: lists, sets and hashes are created and grown closer to their real size.
- **Faster transactions and scripts in a pipeline**: commands after `MULTI`, `EXEC`, `EVAL`, `EVALSHA` or `MSETNX` no longer make the server read the rest of the pipeline again. An `MSETNX` refused by an existing key no longer stops the other workers.
- **`SCAN` with a `MATCH` that finds little returns sooner**, with a cursor to go on from, where one call could walk most of the keyspace and hold up a worker. Empty parts of the keyspace are passed faster.
- **`PFCOUNT`** sums a dense HyperLogLog with vector instructions.
- **Many commands cost far less CPU in pipelines**: 40-75% less for `SET` with options, `SETNX`, `SETEX`, `GETSET`, `APPEND`, `EXPIRE`, `HINCRBY` and `SREM`, and 20-45% less for `INCR`, `LPUSH`, `RPOP`, `LRANGE`, `HGETALL`, `ZINCRBY`, `ZRANK`, `ZRANGEBYSCORE`, `XADD`, `XRANGE`, `EVAL`, `JSON.SET` and `JSON.GET`. String commands and writes to hashes, lists and sets run in batches of up to 64.
- **`ZREVRANGE` no longer walks from the end of the set** to its first member, which took 28 us in a set of 100,000 and now takes less than 1 us.
- **5-10% less CPU without pipelining** when many clients are connected: their keys are loaded from memory together. New connections go to the worker with the fewest.
- **Profile-guided Docker image**: the build trains the server with a command mix and compiles it again with the result. Most commands take a further 5-20% fewer instructions. The image build takes about a minute longer; `--build-arg PGO=0` turns it off, and `scripts/pgo_build.sh` does the same outside Docker.
- **Faster image builds**: a changed `Cargo.lock` no longer downloads every crate again. `--build-arg PGO=0 --build-arg PROFILE=dev` builds an unoptimized image for tests in well under a minute once the downloads are cached.

### Fixed
- **Frozen or unplugged primaries** are replaced. Only a crash was noticed.
- **After a failover**, the old primary and the other replicas follow the new one. Before it does, the old primary saves its data to `<FYRODB_RDB_PATH>.replaced`.
- **Cluster transactions** run in full or not at all when a slot moves, and clients blocked on a key are redirected with its slot.
- **Multi-key commands in a cluster** are all routed by their keys.
- **Binary data** is accepted in keys and in every collection.
- **Commands sent before a close or a malformed frame** are answered.
- **Full disk**: with `everysec` and `no`, the server refuses writes (`MISCONF`) and serves reads until there is room. It used to confirm writes that were not in the AOF.
- **A killed primary took its journal for damaged** if it died while the journal switched files, and waited for a little more than twice `FYRODB_CLUSTER_SUSPECT_MS` before it served again. No data was lost.
- **Joining replicas** no longer make the primary's AOF start over.
- **Failed saves** leave no files behind, and `INFO` reports them (`rdb_last_bgsave_status`).
- **HNSW**: documents indexed in parallel could end up with no link leading to them, so KNN and `VECTOR_RANGE` never returned them (about 0.4% of a 3,000-document index). Indexes that were saved with such documents are repaired when they are loaded.
- **`VECTOR_RANGE`**: walks the graph once with the radius as its bound, which finds more of the matches and is faster when there are many. On quantized fields, matches whose estimated distance was just outside the radius are no longer dropped.
- **Queries while a vector index is built** compare all vectors instead of walking the unfinished graph, which missed documents in indexes of more than 20,000. Documents written during the build are found as well.
- **Vector index rebuilds**: a write acknowledged while an index was being rebuilt could be missing from the new index.
- **Emptied AOF segments**: a segment that was emptied, deleted, cut or zeroed is noticed at startup, which then stops unless `FYRODB_RECOVER=1` is set. Its writes used to be missing without a word.
- **Crashed primaries without an AOF** get all writes since the last snapshot back from the replication journal, or let a replica that has them take over. They save by size as well, even with `FYRODB_RDB_INTERVAL=0`.
- **Cluster primaries without an AOF** confirm a write only once the replication journal file has it. A crash right after the reply could lose it.
- **Power failures without an AOF**: the replication journal is synced once a second, and a primary that may have lost its last writes to a power failure lets a replica take over. The journal was not synced at all.
- **Clusters of one primary and one replica**: a primary that lost writes votes for its replica, which can then take over with them.
- **Cluster primaries without an AOF** refuse writes (`MISCONF`) while the replication journal cannot be written, or while saves fail and no replica has what the journal would have to drop. They used to go on, and a crash lost those writes.
- **Replicas** follow again about a second after a restart, whatever `FYRODB_CLUSTER_SUSPECT_MS` is, and get a snapshot if they keep rejecting a record.
- **Exclusive score bounds returned the excluded score**: `(5` in `ZCOUNT`, `ZRANGEBYSCORE` and `ZREVRANGEBYSCORE` was read as `5` for any score of about 2 or more, timestamps included. A bound that is not a number is now an error (may break existing setups); it was taken as infinity.
- **Lex ranges**: `[+` and `(+` as the maximum, `-` as the maximum and `+` as the minimum gave wrong members. A bound without `[`, `(`, `-` or `+` is now an error, as in Redis (may break existing setups).
- **`LIMIT` of `ZRANGEBYSCORE`, `ZREVRANGEBYSCORE` and `ZRANGEBYLEX`**: a count of `-1` was refused and a count of `0` returned everything.
- **DB cache proxy: writes that bypass the proxy**: `FYRODB_PROXY_SYNC_MS` (default `5000`, `0` disables) polls PostgreSQL again; the polling had been lost in a module split, so such writes stayed hidden until the cache TTL. Only changed tables are invalidated, and `TRUNCATE`, DDL, partition writes, grants and schema renames are detected too; role, policy and configuration changes, a statistics reset or crash recovery drop the whole cache, after which sessions are identified again and older pooled connections are closed. Detection usually takes up to one poll interval plus PostgreSQL's own statistics delay, and longer when polls are slow.
- **DB cache proxy: a view redefined behind the proxy reaches every process on the invalidation bus.** A process relying on another one's polling heard which tables changed but kept its old view definitions, and could serve stale rows. That includes a redefinition (or a revoked privilege) made before the poller's first successful poll: that poll now tells the bus once, and peers drop their results and view definitions. A process that has not joined the bus yet when it has something to tell sends one flush as it joins, instead of losing the message. A process not yet upgraded drops its whole cache on the new message; proxies sharing a bus should still be upgraded together, because an older polling proxy only sends table names and leaves a newer non-polling receiver's view definitions stale.
- **DB cache proxy: results shared between sessions that PostgreSQL tells apart**: the cache key now also holds `system_user`, `session_user`, `SET ROLE` and more of the settings that change a result. Sessions are asked again who they are after a role or session authorization switch the proxy's tokenizer reads, `DO` and `CALL` included, and after another process flushes the cache. Text that PostgreSQL's lexer reads differently from that tokenizer (a string literal continued over a line break, an escape string whose segments continue each other) can still hide a switch, a table creation or a write from the proxy.
- **DB cache proxy: temporary tables and `application_name`**: a temporary table could be served to other sessions, so a session stops using the cache once it runs anything that could create one, or has `standard_conforming_strings` off. `application_name` is now part of the cache key, so clients with different names no longer share results, and pooled connections are shared only by clients that send the same one. `FYRODB_PROXY_UPSTREAM_POOL` now bounds the idle connections in total.
- **DB cache proxy: the poller takes the password client logins take. Check your users list before upgrading.** A `FYRODB_PROXY_USERS` or users-file entry for the upstream URL's user now wins over the URL's password for the poller too. If the two disagree, including an empty entry (`alice:`) used to refuse that user's frontend logins, external-write detection stops wherever PostgreSQL asks for a password: make them agree. Removing the entry lets that user log in with the URL's password again.
- **DB cache proxy: stale results after invalidation**: a fill in flight could survive an invalidation or a cache flush, and results could be registered against view definitions that had since changed.
- **DB cache proxy: views over quoted or non-ASCII names** are now traced to their tables. Queries on views nested more than eight deep are no longer cached.
- **DB cache proxy: upstream connections** no longer wait forever for the TLS negotiation (15 s limit).
- **DB cache proxy: tables missing from a result's dependencies**: `FROM ONLY t`, a CTE sharing a table's name, `TABLE t` inside a query and mixed-case volatile functions were mishandled, and DDL inside a transaction could leave old view definitions loaded. A `SELECT` that cannot be fully parsed is no longer cached, and `REFRESH MATERIALIZED VIEW` now flushes the cache.
- **Proxy documentation**: examples no longer set `FYRODB_PROXY_TRUST_AUTH=true`, which disables the password check, and the bare `docker run` example now sets `FYRODB_PROXY_PORT=5432` to match its port mapping (the default is `5433`).
- **Counters on an expired key start again**: `INCR`, `DECR`, `INCRBY` and `DECRBY` added to the old value when the key had expired but was not yet removed, and the result was then lost.
- **`WATCH` on a key that is not UTF-8** missed changes by other clients, so `EXEC` ran when it should not have.
- **A script could stop the server**: a Lua `__gc` finalizer that called `redis.call` while another call was reading its reply aborted the process. It now gets an error.

## [0.7.0] - 2026-12-06

### Added
- **Hash Field Expiration**: Added per-field TTL commands `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT`, `HPEXPIREAT`, `HTTL`, `HPTTL`, `HEXPIRETIME`, `HPEXPIRETIME`, `HPERSIST`, `HGETEX`, `HSETEX`, and `HGETDEL`.
- **Vector Sets & Search**: Added native Vector Set commands (`VADD`, `VREM`, `VSIM`, `VQUERY`, `VCARD`, `VDIM`, `VEMB`, `VGETATTR`, `VSETATTR`, `VISMEMBER`, `VRANDMEMBER`, `VINFO`) and extended `FT.*` search with `FT.AGGREGATE`, `FT.ALIASADD`, `FT.ALTER`, `FT.HYBRID`, `FT.CURSOR READ`, and `|` OR queries.
- **Probabilistic Data Structures**: Added Bloom filter (`BF.*`), Cuckoo filter (`CF.*`), Count-Min Sketch (`CMS.*`), and Top-K (`TOPK.*`) commands.
- **AI Commands & Semantic Cache Proxy**: Added `AI.THROTTLE*`, `AI.IDEMPOTENT*`, `AI.SCHEMA*`, `AI.TOOLRESULT.SET`, `AI.MEMORY.*`, `AI.TASK.*`, `AI.CACHE.*`, and the OpenAI-compatible HTTP semantic cache proxy (`FYRODB_SEMCACHE*` with a 1 GiB default `FYRODB_SEMCACHE_MAX_BYTES` budget).
- **New KV Commands**: Added `INCREX` (atomic bounded counter), `LMOVEM`, `BLMOVEM`, `SUNIONCARD`, `SDIFFCARD`, and `XNACK`.
- **Configuration & Durability**: Added `FYRODB_SHARD_CAPACITY` (initial shard table size, default `8192`), `FYRODB_RECOVER` (copy damaged RDB/AOF and load readable data), `FYRODB_SCRIPT_TIME_LIMIT_MS` (default `10000`), and RDB v5 snapshots with trailing CRC-32 checksum.
- **Dependencies**: Added `crc32fast`, `hashbrown` (without default features), and workspace crate `fyro-semcache`.

### Changed
- **TTL Rounding**: `TTL` and `HTTL` now round to the nearest second (`(ms + 500) / 1000`), matching Valkey.
- **Snapshot & AOF Startup Validation**: The server now refuses to start on damaged RDB v5 or AOF files unless `FYRODB_RECOVER=1` is set.
- **Lua Script Execution & Replication**: Scripts stop after `FYRODB_SCRIPT_TIME_LIMIT_MS` (default 10 s; earlier writes are kept). `EVAL` and `EVALSHA` are classified as write commands: replicas return `READONLY` and writes are recorded in AOF and replication logs. The `EVAL` source cache is capped at 4,096 unpinned entries with LRU eviction (keeping 3,072), `SCRIPT LOAD` pins entries against eviction, and eviction bumps a shared script epoch so every worker drops its cached compiled copy (compiled-cache hits refresh recency lock-free).
- **FT Search Cursors**: `FT.AGGREGATE ... WITHCURSOR` is capped at 1,024 live/reserved cursors with atomic slot reservation before row collection (`-ERR Too many cursors allocated` when full), honours `MAXIDLE` (default `300,000` ms), and sweeps expired cursors every 1 s on the maintenance tick.
- **Lua Float Arguments**: `redis.call` and `redis.pcall` format float arguments using Valkey 9 rules (for example `1e-5` → `0.00001`, `42.0` → `42`, `-0.0` → `0`); Lua's global `tostring()` is unchanged.
- **Set Intset Capacity**: `SADD` keeps ascending integer sets in the compact integer-set encoding up to 65,536 entries (out-of-order inserts still promote past 2,048 entries).
- **Key & Type Semantics**: Emptied hashes, sets, sorted sets, and lists disappear automatically (streams remain). `SET ... GET`, `GETSET`, `GETDEL`, `APPEND`, `SETRANGE`, and `SMOVE` preserve existing data and return `WRONGTYPE` on wrong types. `JSON.SET` validates JSON syntax. `PFADD`/`PFCOUNT`/`PFMERGE` check key type. `EXPIRE` with zero or past time deletes the key and returns `1`.
- **SCAN Cursors**: Replaced cursor encoding with opaque 53-bit cursors guaranteeing full-scan coverage of keys existing from start to finish.

### Fixed
- **Client-Triggered Server Crashes**: Fixed crashes caused by binary (non-UTF-8) values in indexed `TEXT`/`TAG`/`NUMERIC` fields during `FT.SEARCH`/`FT.AGGREGATE`, `OBJECT ENCODING` on binary values, malformed frames, and extreme command arguments.
- **SCAN Coverage**: Fixed `SCAN` missing keys during concurrent growth, deletions, and background compaction.
- **`SPOP` Randomness & Glob Patterns**: `SPOP` now pops random members on integer sets and small text sets; `MATCH` patterns in `KEYS`, `SCAN`, `HSCAN`, `SSCAN`, and `ZSCAN` support `[...]`, `[^...]`, character ranges, and `\` escapes matching Valkey.
- **Command Error & Multi-Path Semantics**: `JSON.GET` supports two or more paths outside `MULTI`; `GETRANGE`/`SUBSTR` return `WRONGTYPE` on non-string keys; `HSCAN` on missing keys ignores invalid `COUNT` and other options like Valkey; `ZRANGE` validates options before checking key type and rejects unsupported options with a syntax error.
- **Loader & Persistence Safety**: Fixed damaged snapshots aborting the server or allocating excessive memory; fixed acknowledged writes lost on `kill -9`; fixed failed AOF writes corrupting the AOF file. Replication journal opens now read in bounded `64 KiB` chunks with a `16 MiB` per-record cap, sort out-of-order journals by offset on load, and fail open on torn payloads with the original `UnexpectedEof` error without truncating the file.
- **Cluster Stability**: Fixed a deadlock that could freeze a primary when a replica needed a snapshot, and writes being skipped during snapshot bootstrap. `CLUSTER MEET` now connects and gossips to seed peers with a pending `MEET` deadline (`FYRODB_CLUSTER_MEET_TIMEOUT_MS`, default `30,000` ms), forgotten-node tombstones (`4,096` max) and a persisted sliding admission window (`FYRODB_CLUSTER_TOMBSTONE_WINDOW_LIMIT` default `1,024`, `FYRODB_CLUSTER_TOMBSTONE_WINDOW_MS` default `60,000` ms), atomic `fsync`ed `nodes.conf` writes with completeness markers, persistent `<nodes.conf>.id` node identity with startup conflict checks, wildcard listener (`0.0.0.0` / `::`) self-checks across loopback/host interface IPs, and a 4-slot concurrent DNS resolver pool.
- **Blocking Command Cleanup**: Served or disconnected blocking-command clients now remove their deadline entries so no stale timers remain behind.

### Optimized
- **Pipelined Read Paths**: Improved server CPU per operation at pipeline 16 across `EXISTS`, `TTL`, `TYPE`, `STRLEN`, `HGET`, `HEXISTS`, `SISMEMBER`, `ZSCORE`, `BITCOUNT`, `PFCOUNT`, and `GEODIST`.
- **Hash Field Expiry & Pub/Sub**: Ordered hash field deadlines so expiry ticks scan only the due prefix, and sharded pub/sub subscription maps and channel tables so `SUBSCRIBE` copies only the subscribed slice.

## [0.6.0] - 2026-11-22

### Added
- **Exact-Match CustomHash Probing**: Added `TaggedSlot::probe_entry_matching_str` and `probe_entry_matching_bytes` with full circular `table.mask` wrapping across 16-slot windows to match exact keys and hashes before returning, eliminating false tag collision misses and premature full-table scans.
- **Standalone Concurrency & Anti-Tearing Verification**: Added comprehensive multi-client isolation and corruption test harnesses verifying multi-key `MULTI`/`EXEC` atomicity, bank transfer invariants, and zero torn reads with CRC32 checksums over TCP sockets.

### Fixed
- **Anti-Tearing Inline String Copies**: In `Store::get`, `Store::get_small_str`, and `get_to_buf_fast_entry_bytes`, cloned the 24-byte `SmallStr` onto the caller's stack (`s_copy`) before completing the seqlock verification (`state1 == state2`), guaranteeing that concurrent overwrites on inline values cannot tear serialized outputs.

### Optimized
- **Concurrency & Lock Modernization**: Replaced standard OS `std::sync::Mutex` and `RwLock` primitives with high-performance `parking_lot::Mutex`, `parking_lot::RwLock`, and lock-free atomic representations (`AtomicBool`, `AtomicU64`, `AtomicUsize`, `arc_swap::ArcSwap`), increasing multi-threaded lock contention throughput by over 10x (from 7.44 Mops/s to 76.57 Mops/s).
- **Optimistic Seqlock Read Fast Path for Inline Strings**: Avoids two atomic reader CAS operations (`STATE_READER_ONE`) per read for inline strings (≤ 23 bytes), eliminating reader cache line contention on shared entries.
- **Relaxed Slot Probe Loads**: Probe loops in `insert_or_update_slot_fast` use `Relaxed` slot loads, issuing an `Acquire` barrier only when the 15-bit hash tag matches.
- **Zero-Overhead EBR Guard Drop**: In `customhash::ebr::Guard::drop`, added `PENDING.load(Ordering::Relaxed) != 0` check to bypass accessing the `DIRTY` thread-local variable when no deferred garbage is queued.
- **Direct String Hinted Probing**: Optimized `Store::get_to_buf_hinted` to use `probe_entry_matching_str` and `locate_key` directly, avoiding byte conversion and byte slice comparison overhead.
- **Throughput Improvements**: Point GET throughput increased from 8.21 Mops/s to **11.67 Mops/s** (+42.1%), mixed SET/GET increased to **38.41M ops/sec**, JSON.GET increased to **65.13M ops/sec** (+37.8%), and PFADD/PFCOUNT increased to **307.17M ops/sec** (+23.7%).

### Removed
- **Dead Code Cleanup**: Purged unused functions, dead structs, redundant imports, and inactive `#[allow(dead_code)]` directives across the workspace.

## [0.5.0] - 2026-11-21

### Added
- **Formal Slot Range Invariants**: SMT machine-checked proofs in Verus (`proofs/verus/slot_ranges.rs`) verifying boundaries and coverage across 16,384 cluster hash slots.
- **Cluster E2E Integration Suite**: Comprehensive multi-node cluster failover test harness in Python (`cluster_e2e.py`) and cluster Go benchmarks (`bench/cluster.go`).
- **Configurable `io_uring`**: Opt-in runtime `io_uring` batched socket sends via Docker Compose (`FYRODB_IO_URING=1`) with transparent fallback to `send(2)`.
- **Intelligent CI/CD Routing & Labels**: Fast per-push checks (`test`, `lint`, `verus`), label-based targeted testing (`test-case`, `e2e-testcase`, `benchmark-validation`), and automated PR labeling.
- **Automated Scoped Changeset Releases**: Tag release workflow reading version-scoped changelogs directly from `.changeset/<version>-changeset.md`.

### Fixed
- **Cluster Failover & Routing Stability**: Stabilized node state transitions, epoch increment coordination, and dynamic topology routing tables.
- **AOF Sequence Refill Ordering**: Eliminated multi-writer sequence number assignment and refill races across concurrent worker threads.
- **RDB Snapshot Corruption Defenses**: Hardened restore routines to validate RDB header magic, slot mappings, and CRC checksums before committing table state.
- **CompactKey Binary Word Safety**: Hardened 64-bit unaligned word copies for arbitrary binary keys without allocations.

### Optimized
- **Quiescent Write Fence**: Enhanced write ticket barriers (`WriteFence`) to guarantee total keyspace quiescence during snapshot creation and slot migrations.
- **QuickList Allocation Right-Sizing**: Tuned slotted chunk pre-allocation to eliminate heap allocations during queueing bursts.
- **Sorted Set Vector Balancing**: Refined chunked vector balance in `ZSetData` and streamlined 64-bit member Bloom filter bit checking.

## [0.4.0] - 2026-11-19

### Fixed
- Preserve atomic multi-key snapshots and complete binary values during concurrent writes, Lua scripts, transactions, and persistence.
- Fix worker wakeups, blocking-command delivery, listener draining, and full-width vector searches.
- Protect CustomHash reclamation and nested writer admission, including wrapped-slot probes.

### Optimized
- Reduce repeated GET and SET work, use bounded heap reuse, and stream eligible large overwrites.
- Batch tombstone reclamation and avoid unnecessary allocations on repeated replies.

### Verification
- Add protocol, isolation, binary integrity, persistence, and blocking-client regressions for single- and multi-worker configurations.


### Tests and documentation — 2026-11-13

- Retain six new regressions for deep binary SET pipelines, GET/EVAL/WATCH/MULTI/EXEC/NX boundaries, partial/malformed protocol cleanup, nested admission scopes, expiry/large-value transitions and concurrent SET/read/SAVE. Expand WATCH abort checks to 64- and 1024-command pipelines.
- Publish the retained d5a178b runtime's normal Go TCP suite first, plus independent redis-benchmark/Dragonfly comparisons, earlier standalone Redis and memtier results, payload/RSS/container memory, hot-key and capacity diagnostics. Preserve higher historical best-of-three rates as historical, separately from current medians.
- Commit hashed measurement evidence, summaries, CSV/JSON downloads, ten SVG comparisons, a graph viewer and a deterministic documentation generator.
- Correct architecture claims: values use read/write guards, map admission and EBR; Lua/transactions also require command isolation. Document the 56-byte entry layout and retained bounded scatter/gather, duplicate-owner indexing, partial-write ownership and fenced large-SET copies.
- The later small-SET admission-reuse experiment was reverted after mixed/slower throughput results. This update adds tests/docs; it introduces no new runtime optimization. Recorded retained-source validation: 789 workspace passes, zero failures, three existing probes ignored; 14 io-uring-feature large-reply passes and Clippy clean.


## [0.3.1] - 2026-11-09

### Added
- **Unix Domain Socket Support (`unix-sockets`)** — Added high-performance Unix domain socket transport support via the `unix-sockets` feature. Clients can connect over local IPC sockets via `unix:/path/to/socket.sock` or `--unix-socket <path>`, reducing localhost round-trip latency to a third compared to loopback TCP. Features multi-worker listener cloning (`dup`) allowing all worker threads to accept incoming Unix connections concurrently.
- **Redis Lua Scripting Engine (`EVAL`, `EVALSHA`, `SCRIPT`)** — Full Redis-compatible Lua 5.4 scripting runtime powered by `mlua` 0.12.2. Features re-entrant `redis.call` and `redis.pcall` dispatch directly into FyroDB's command pipeline, pre-compiled SHA1 digest caching, generational garbage collection, isolated script execution state, and zero-allocation RESP type conversions.
- **In-Process L1 Cache Routing for DB Cache** — Direct memory-mapped query result routing between the PostgreSQL proxy and the KV storage engine. Cache hits bypass TCP loopback overhead entirely, serving warm PostgreSQL query results at raw in-process memory speeds.
- **Pipelined `JSON.GET` Run Dispatcher** — Fast-path parser `try_fast_json_get_key_at` with batch slot and entry prefetching (`dispatch_json_get_run`) and direct raw bulk byte emission (`write_bulk_raw`). Batch window for `JSON.SET` expanded to 256.
- **Greedy `SET` + `EXPIRE` Pair Absorption** — `try_fast_set_expire_pair_at` parser path greedily absorbs adjacent `SET key val` and `EXPIRE key ttl` command pairs directly out of the read buffer (up to 128 pairs per batch) into fused atomic writes under a single lock.

### Optimized
- **Zero-Allocation Write Run Parsing & Execution** — `try_fast_tail` verifies command prefixes via a single 64-bit comparison and extracts arguments into fixed stack arrays (`QUEUE_RUN_MAX * 3`), eliminating `parse_one()` overhead and heap allocations across `ZADD`, `SADD`, `HSET`, `PFADD`, `GEOADD`, `XADD`, and `LPUSH`/`RPOP`.
- **High-Throughput Pub/Sub TCP Pipeline Scaling** — Batched fanout delivery to same-channel subscribers, uniform cached frame encoding (`CachedFrame`), socket write buffer tuning (1 MB `SO_SNDBUF` on subscriber sockets), and `try_fast_publish_at` fast path in command dispatch.
- **Storage Shard Capacity & Memory Right-Sizing** — Right-sized default `INITIAL_SHARD_CAPACITY` from 131,072 to 32,768 (reducing idle empty table footprint by >100 MB across 128 shards) and implemented adaptive write buffer retention (32 KB for standard connections, 256 KB for subscribers).
- **Lookahead Cache-Line Prefetching** — Added `_mm_prefetch` hints during shard resizing table rebuilds and probe sequences in CustomHash.
- **Collection Fast Paths & Streamed Buffer Formatting** — Monotonic sequential integer insertion fast path in Set storage, `sadd_added_flags_into` streaming `:1\r\n` / `:0\r\n` responses directly into connection buffers without intermediate `Vec<bool>` allocations, and capacity-based index pre-allocation in `ZSetData` with `CHUNK_MAX = 64`.
- **DB Cache Extended Protocol & Pooling Enhancements** — 8-slot hot query cache, unnamed portal fast-path, zero-allocation parameter decoding, and optimized upstream connection pool management.
- **Fast Float Serialization** — Integrated `ryu` for zero-allocation floating point to string conversion.

### Fixed
- **CustomHash Spinlock Deadlock Under High Contention** — Fixed single-key contention deadlock in CustomHash spinlocks by introducing exponential backoff with thread yield.
- **Shard Capacity Growth Calculation** — Fixed capacity growth boundary checks in CustomHash shards to prevent premature rebuild stalls.
- **Pub/Sub Multi-Subscribe Protocol Alignment** — Fixed `SUBSCRIBE` / `UNSUBSCRIBE` responses to emit separate RESP frames per channel as mandated by the Redis specification, while eliminating temporary `Vec` allocations.
- **Pub/Sub Frame Length Calculation** — Corrected an off-by-one error in total byte length calculation in `encode_message()`.
- **`Store::hset_bytes` Return Count** — Fixed inconsistent return counter semantics in `Store::hset_bytes` to accurately reflect newly created fields versus updated fields.

---

## [0.3.0] - 2026-10-26

### Added
- **DB Cache Proxy: mio event loop** — replaced thread-per-connection with N mio worker threads, each owning an `SO_REUSEPORT` `TcpListener` and a private `mio::Poll`. Thousands of connections are multiplexed on a fixed thread count with no thread spawning per client. `FYRODB_PROXY_WORKERS` controls the thread count (default: `num_cpus / 2`).
- **`ProxyConn` state machine** — connections move through `Startup → Active → Dead` (or `Offloaded` for upstream/miss work). Cache-hit traffic is handled inline in `ActiveState` with no blocking pool involvement.
- **`BlockingPool`** — bounded OS thread pool for upstream connections and cache misses. Cache-hit traffic — the dominant steady-state path — never enters the pool.
- **`flush_out_batched`** — `handle_sync` accumulates response frames until `RELAY_FLUSH_BYTES` (32 KB) or the read buffer is drained, issuing one `write(2)` per pipeline batch instead of one per response. Extended-protocol throughput: **3.80M → 5.0M ops/sec** (+32%).
- **CustomHash `occupied` guard in `find()`** — closes a narrow race where a concurrent removal between a tag match and an epoch pin could expose an uninitialized entry to a reader.

### Optimized
- **`Acquire` load on entry state** — replaced `Relaxed` load + explicit `fence(Acquire)` with a single `Acquire` load on the entry state word in the fast string read path, providing the same happens-before guarantee with one fewer memory barrier.
- **CustomHash entry-line prefetch in probe loops** — `probe_occupied` and `probe_for_insert` prefetch the entry pointed to by each slot during the tag comparison of the next slot, overlapping L2 latency across the probe sequence.
- **`walk_shard` prefetch hint** — switched from `T2` to `T1` (shorter prefetch distance), improving L1 hit rate during expiry and defrag sweeps.
- **Zero-allocation KV hot paths** — eliminated heap allocations across `hash`, `get`, `setnx`, `srandmember`, `zrevrange`, `zadd`, `lindex`, canonical integer checks, member byte-length computation, and SmallStr RESP bulk header formatting. RESP replies now build directly into the output buffer on all these paths.
- **ZSet right-sizing** — `ZSetData` no longer over-allocates chunk capacity on init; idle shard tables are right-sized on compaction, reducing RSS under write-heavy workloads.
- **Cluster hot paths** (PR #23 by [@ananddub](https://github.com/ananddub)) — slot routing and topology resolution no longer allocate on the fast path; CRC16 single-key path drops a redundant branch.

### Fixed
- **Proxy wire cache invalidation** — deleting proxy cache keys through the KV port (`DEL db:*`, `FLUSHALL`) now correctly invalidates wire-format cache entries. Previously, the proxy's invalidation path was skipped for deletions originating from the KV engine, leaving stale encoded results in memory.
- **aarch64 CI** — resolved integer comparison failure in the RESP parser test suite on ARM64.
- **ZSet CI stability** — relaxed an overly tight timing threshold in the sorted-set concurrency test that intermittently failed under CI load.

---

## [0.2.4] - 2026-10-20

### Added
- **Pipelined Raw-Byte Cache Hit Path**:
  - `CompactKey::eq_bytes` performs byte-level key comparisons directly against prefetched `Entry` pointers in `dispatch_get_run`, bypassing UTF-8 string validation (`std::str::from_utf8`) on cache hits.
  - Zero-copy RESP bulk response generation directly in connection write buffers pushes **Pipelined GET** to an all-time record **53.38M ops/sec** (187ms for 10M keys).
- **Atomic In-Place SET Mutation Path**:
  - `SmallStr::overwrite_bytes` mutates string values directly in-place under per-key spinlock without memory reallocation, pushing **Pipelined SET** to **39.62M ops/sec** (252ms for 10M keys).
- **Redundant Prefetch Bypass for Pipeline Runs**:
  - `prefetch_ahead` early filter detects pipelined GET (`*2\r\n$3\r\nGET`) and SET (`*3\r\n$3\r\nSET`) runs, yielding directly to specialized run engines and eliminating 32 duplicate hash calculations and slot probes per pipeline batch.
  - Slashes **Mixed SET/GET (50/50)** elapsed time to **44ms** (**45.87M ops/sec**).
- **Parser Word-Level Branch Reduction**:
  - Unaligned 64-bit word reads (`u64::from_ne_bytes`) for `$3\r\nGET\r` and `$3\r\nSET\r` wire sequences in `try_fast_get_at`, `try_fast_get_key_at`, `try_fast_set_at`, and `try_fast_set_key_val_at` reduce branch count across all hot pipeline paths.
- **Stream Varint Coalescing (`WriteOp::Xadd`)**:
  - Integrated `WriteOp::Xadd` and `Store::xadd_batch` varint streaming, dropping **XADD streams** elapsed to **84ms** (**23.76M ops/sec**).
- **Fast Morton Interleaving (`spread26`) for Geospatial**:
  - Replaced 52-step division loop in `src/storage/geo.rs` with 5-instruction Morton bit-interleaving, reducing `GEOADD/GEODIST` elapsed time under **199ms**.
- **Sorted Set Direct RESP Serialization**:
  - Direct buffer writing in `zadd_added_flags_into` eliminates intermediate `Vec<bool>` allocations; right-append optimization in `ZSetData::place` with `CHUNK_MAX = 64` drops `ZADD` elapsed to **112ms** (**17.83M ops/sec**).
- **Fast-Path Document Parsing**:
  - Dedicated fast-path parser `try_fast_json_set_key_val_at` and `dispatch_json_set_run` drops `JSON.SET` elapsed to **123ms** (**16.28M ops/sec**) and `JSON.GET` to **76ms** (**26.21M ops/sec**).

### Optimized
- **Hot Key Contention Latency Cut by 2.4×**:
  - Single-key contention latency dropped from 647ms to **265ms** (**37.68M ops/sec** across 100 concurrent clients on a single contended key).
- **Pipeline Batch Expansion**:
  - Expanded pipeline prefetch batches to `BATCH = 256` in `fast_path.rs`, allowing 100-key bursts in `-m key` and 250-key bursts in `-m mix` to execute in a single prefetch and write pass without chunk splitting.
- **Strict Memory Safety**:
  - Maintained 24-byte `SmallStr` footprint and 64-byte `Entry` size in `mimalloc`, with peak RSS at **876.28 MB** (strictly below 900MB limit).

## [0.2.3] - 2026-10-19

### Added
- **Engine Performance & Latency Audit**:
  - In-process benchmark execution harness (`without_tcp`) profiling elapsed time, throughput, and per-op latency across 12 hardware threads.
  - Sub-10ns execution latency on atomic counters (8.3 ns) and contended key paths (8.15 ns).
  - Comprehensive vector and full-text search profiling: HNSW ANN queries (5.2k q/s at ~192.5 µs latency), FLAT KNN, and BM25 text term search (41.5k q/s at ~24.1 µs).
- **io-uring Batched Completions**:
  - Worker loops gate ring submissions to batch pending socket writes when multiple connections have unwritten data, amortizing completion queue submission costs.

### Optimized
- **Hot Key Contention Scaling**:
  - TTAS exponential spin backoff (`MAX_SPIN_BACKOFF = 64`) coupled with thread yielding prevents cache-line bouncing, lifting Hot Key throughput to **122.68M ops/sec** (76.2× vs Redis Cluster).
- **Atomic Counters**:
  - Direct 64-byte aligned `Entry` in-place integer mutation reaches **120.49M ops/sec** (18.4× vs Redis Cluster).
- **Pub/Sub Fan-Out Delivery**:
  - Lock-free Arc snapshot channel distribution reaches **152.20M msg/sec** delivery (18.8× vs Redis Cluster).
- **Pipelined KV Throughput**:
  - Pipelined GET achieves **40.21M ops/sec** (~24.9 ns/op).
  - Pipelined SET achieves **28.32M ops/sec** (~35.3 ns/op).
  - Pipeline-64 SET reaches **12.14M ops/sec** (~82.4 ns/op).
- **Queues, Hashes & Documents**:
  - LPUSH/RPOP achieves **67.72M ops/sec** (9.44× vs Redis Cluster).
  - HSET/HGET achieves **62.51M ops/sec** (9.43× vs Redis Cluster).
  - JSON.GET documents achieves **22.96M ops/sec**; JSON.SET achieves **11.07M ops/sec**.
  - HyperLogLog PFADD/PFCOUNT reaches **61.82M ops/sec** (10.3× vs Redis Cluster).

## [0.2.2] - 2026-10-10

### Added
- **Vector Search & AI (RedisVL-compatible)**:
  - Native `FT.CREATE`, `FT.INFO`, `FT.DROPINDEX`, `FT.ALTER`, `FT.ALIASADD`/`UPDATE`/`DEL`/`LIST`, `FT.SEARCH`, `FT.AGGREGATE` (with `WITHCURSOR` + `FT.CURSOR READ/DEL`), `FT.CONFIG`, `FT._LIST`, and `MODULE LIST`.
  - KNN (`*=>[KNN k @field $param AS alias]`) and `VECTOR_RANGE` queries with `PARAMS`, tag/numeric/text pre-filters (incl. negation, unions, exclusive bounds), `NOCONTENT`/`WITHSCORES`/`LIMIT`/`RETURN`/`SORTBY`/`INKEYS`/`DIALECT`.
  - Binary-safe `HSET` end to end (float32 embedding blobs via redisvl `array_to_buffer`), zero-copy `bytemuck` distance kernels (cosine/L2/IP) with bounded top-K selection.
  - **HNSW approximate index**: per (index, field) graph with incremental updates on new keys, flat-arena vector storage, `M`/`EF_CONSTRUCTION` config and `EF_RUNTIME` queries — 190x faster KNN than the old exact-scan path at 50k×768d (warm 0.04–0.06ms/q), top-k matching exact FLAT.
  - **Synchronous FT.CREATE backfill**: `FT.CREATE` over a populated keyspace builds every vector index inside the command (the documented RediSearch contract), so the first query never pays the multi-minute build — the old lazy first-query build stalled 14m on 50k×768d; it is now a 0.2ms warm query after a 24s (DRAM-bound, hnswlib-competitive) CREATE. Background builds remain for cold entries and streaming deltas.
  - **Attribute inverted index** for `FT.SEARCH` filters: generation-stamped tag/numeric/text postings + sorted numeric arrays turn a filtered search from a full keyspace scan (per-doc tag split + numeric parse) into a postings intersection that materializes only the `LIMIT` page — 36x faster tag+numeric filtering (112 → 4.0k q/s at 50k docs). Falls back to the exact scan for tag/text globs, `SORTBY`/`INKEYS`, or when the keyspace tracks TTLs (lazy expiry moves no generation).
  - **Text postings** (same generation-stamped index): text terms resolve through token postings that mirror the scan's word split + ASCII-case folding, and negations (`-@field:term`, `-@tag:{x}`) resolve as complements of the matching set — 90-109x faster text terms (656 → 59-71k q/s at 50k docs), 46x faster text negation (269 → 12.3k q/s). Text predicates also unlock the pre-filtered KNN allow-set path.
  - **`M`/`EF_CONSTRUCTION` actually wired**: `FT.CREATE ... M 32 EF_CONSTRUCTION 200` now sizes the graph's edge caps and candidate-search width (previously parsed and ignored), level 0 keeps `2×M` per hnswlib sizing (measured: recall@10 0.940 → 0.970 at 5k×64d, ~27% more query time — recall wins at 0.08ms/q), and `FT.INFO` reports both attributes. Build time now scales with M (50k×768d: M=16 33s, M=32 85s).
  - **`VECTOR_RANGE` filters**: the filter expression before the vector clause (`(@category:{tech} @embedding:[VECTOR_RANGE $r $v]`) is parsed and applied instead of silently dropped.
  - **Query parser paren fixes**: `@title:(a b)` groups no longer lose their last character to an off-by-one depth count (terms were mangled mid-query), whitespace-separated terms in a group are ANDed, `|` alternation is a real union, and vector-clause tails `[...]` in filter position scan to the correct closing bracket.
  - **KNN bounds**: `KNN k` is capped at 10,000 and `EF_RUNTIME` at 100,000 — a query with `k = usize::MAX` previously aborted the whole process on the heap preallocation (`panic = "abort"`); it now returns an error. An inverted numeric range (`@views:[40 20]`) returns an empty result instead of a slice panic in the postings fast path.
  - **Graph-build generation stamp** is taken before the keyspace scan, so a write landing mid-build leaves the entry stale and the next query's delta picks it up (post-scan stamping published the post-write generation and hid those writes indefinitely).
  - **Pre-filtered KNN**: a resolvable filter maps to a vector-id allow-set, then exact top-k over the subset (parallel when it exceeds L3) or unfiltered graph traversal collecting only matches (hnswlib semantics) — 23x faster filtered KNN (10 → 251 q/s).
  - Parallel shard-range scans (up to 8 threads) for FLAT KNN on ≥20k-key keyspaces; lazy field materialization only for the returned page.
  - O(1) `FT.INFO` doc counts via keyspace-length-keyed cache; real `num_records`/`doc_table_size_mb` stats; flat `FT.ALIASLIST` shape.
  - Search index + binary value persistence in the RDB snapshot and replication stream.
- **Compatibility**: `redis_version` in `INFO`/`HELLO`, search module registration (`ver 20811`), `parking_lot` locks, `bytemuck` dep.
- **Benchmarks**: `-m vec` mode — pipelined binary vector load (205k docs/s), FLAT KNN, filtered KNN, tag+numeric filters, text term/mixed/negation phases, concurrent clients, and HNSW phases incl. an `M 32 EF_CONSTRUCTION 200` variant; HNSW build time measured around `FT.CREATE` (which owns the synchronous backfill), not the first query; `task build-avx` for x86-64-v3 (FMA) codegen.
- **Search engine overhaul** (`crates/fyro-vector`, `src/search`):
  - HNSW with fixed-stride `u32` level-0 blocks, parallel insertion, the `mL = 1/ln M` level distribution, Malkov's neighbour heuristic, tombstones with compaction, and BFS/RCM reordering after bulk builds.
  - ISA-dispatched kernels (AVX-512 incl. VNNI/VPOPCNTDQ, AVX2+FMA, NEON, scalar), plus FLOAT16/BFLOAT16/INT8/UINT8 vector types.
  - `QUANTIZATION INT8 | RABITQ | NONE` with exact rerank from the stored field (INT8 default for HNSW ≥256 dims).
  - Filtered KNN over bitset allow-lists, with the brute-force / ACORN-1 / in-traversal strategy chosen by selectivity. Graph-based `VECTOR_RANGE`.
  - FT.* queries run on a persistent, pinnable thread pool; the connection parks meanwhile. FLAT scans batch concurrent queries into one pass.
  - Incremental index maintenance through a keyspace write hook and per-index dirty sets. Graphs and index settings persist in RDB v3.
  - BM25 text ranking with a shared Unicode tokenizer and stopwords, `FT.HYBRID` with RRF/LINEAR fusion, and streaming `FT.AGGREGATE` GROUPBY/REDUCE.
- **Blocking commands**: BLPOP, BRPOP, BLMOVE, BRPOPLPUSH, BZPOPMIN, BZPOPMAX, XREAD BLOCK and XREADGROUP BLOCK park the connection and wake only on writes to their keys, with per-worker timeout heaps.
- **Stream consumer groups**: XREADGROUP (`>`, history, NOACK), XPENDING (summary/extended), XCLAIM, XAUTOCLAIM, XGROUP SETID/CREATECONSUMER/DELCONSUMER, XINFO STREAM/GROUPS/CONSUMERS; XADD `ms-*` IDs, MINID and approximate trimming with LIMIT. Groups persist in the RDB.
- **Forkless point-in-time snapshots**: a per-entry snapshot bit lets writers hand pre-images to the saver, and values are encoded without cloning.
- **Optional AOF** (`FYRODB_AOF=1`): per-thread state logs with global sequence numbers, k-way-merge replay, and a rewrite after every snapshot.
- **Runtime knobs**: `FYRODB_AFFINITY=auto`, `FYRODB_WORKER_CORES`, `FYRODB_SEARCH_CORES`, `FYRODB_BUSY_POLL_US`, and an experimental `io-uring` feature for batched sends (`FYRODB_IO_URING=1`).
- **Measurement**: open- and closed-loop latency histograms (`-m lat`), bytes per key (`-m mem`), ANN recall on SIFT/GIST or synthetic data (`-m ann`), JSON output with `scripts/bench_compare.py`, criterion micro-benchmarks, Valkey / Redis 8 baselines, perf/flamegraph/heaptrack tasks, and the `cargo pgo` flow.

### Optimized
- **HNSW arena milestone-shrink**: arena buffers now shrink at each power-of-two node count milestone tracked by `last_shrink: AtomicUsize`, so cache density improves on streaming inserts (not only after bulk builds).
- **Thread-local Scratch zero-alloc**: `Scratch` gains `q_int8`, `acorn_hop`, and `acorn_frontier` fields; ACORN traversal and two-pass FLAT scans share pre-allocated working memory with zero hot-path allocation after warmup.
- **Two-pass FLAT scan**: an Int8 pre-filter pass narrows candidates before exact f32 rerank; `q_int8` codes are carried in `Scratch` to avoid per-query allocation.
- **Lock-free search pool**: job dispatch switches from `Mutex<VecDeque<Job>>` to `crossbeam::SegQueue<Job>`, removing the lock on every job submission.
- **`prepare_batch` for burst HSET**: N consecutive HSET writes on the same vector field take one write-lock instead of N, cutting lock contention on bulk ingestion.
- **`cursor_read` zero-clone**: replaced clone-and-drain with `Vec::split_off`, eliminating one full cursor-row clone per `FT.CURSOR READ` page.
- **`complement_ids` sorted-merge**: negated filter sets use an O(output) sorted merge over the ascending id range instead of a 100 KB boolean array per query.
- **ZSet no-alloc update**: `ZSetData::insert` probes the member index before allocating a `SmallStr`, skipping all allocation on score-update paths.
- **O(bytes) bitmap ops**: `BITCOUNT` and `BITPOS` in byte mode operate at the byte level using hardware `count_ones()` / `leading_zeros()` instead of per-bit loops.
- Zero clippy warnings across all crates.

### Changed
- `Entry` stays 64 bytes without a stored hash (shards rehash on growth). Inline keys and strings grew from 15 to 23 bytes; `FyroDB` stays 24 bytes, enforced by static asserts.
- Lists are a packed quicklist; sorted sets are chunked with a member → score index (ZSCORE O(1), ZRANK/ZREM O(log N) instead of O(N)); streams are varint-packed nodes.
- Pipelined commands prefetch their slots and entries ahead of execution.
- Active expiry is an adaptive 10 Hz cycle with a 25 ms budget instead of a fixed once-per-second scan.
- The Docker image builds for x86-64-v3 on amd64 (`--build-arg TARGET_CPU=x86-64` for a baseline image).
- Source layout: `src/commends` → `src/commands`; the connection, store and RDB modules are split into directories; search lives in `src/search`, vector code in `crates/fyro-vector`.

### Fixed
- XREAD treated the given ID as inclusive; it is now exclusive, as in Redis. `$` resolves once at block time.
- XACK now also clears the consumer's pending list, and XGROUP CREATE on an existing group returns BUSYGROUP instead of resetting it.
- Error replies no longer carry a doubled `ERR ERR` prefix, and `NOGROUP` / `BUSYGROUP` codes pass through.
- The expiry sweep re-checks the TTL under the entry lock, so a key that just got a new TTL is not deleted.
- SCAN, RANDOMKEY and RDB save no longer clone every value they visit.
- `LRANGE` on a drained list or with start > stop returns an empty array; drained lists read as absent.
- The RESP parser accepts commands with more than 1024 arguments (cap 16M) and resumes large commands without quadratic reparsing.
- DEL, EXPIRE and FLUSHALL are captured for the AOF (DEL/EXPIRE bypassed the generic capture path).

## [0.2.1] - 2026-09-06

### Optimized
- **Pipelined Batch Coalescing**:
  - Pipelined same-key queue commands (`LPUSH`, `RPUSH`, `LPOP`, `RPOP`) coalesce into a single lock acquisition per run, producing byte-identical replies and slashing queue lock contention.
  - Pipelined `SET` + `EXPIRE` / `PEXPIRE` / `EXPIREAT` / `PEXPIREAT` pairs fuse into atomic set-with-TTL operations under a single lock acquisition.
  - Same-channel `PUBLISH` runs batch into grouped per-worker fan-out queues, eliminating redundant per-message queue pushes.
  - Run-of-1 fast path with zero-alloc dispatch in the core connection event loop.
- **Zero-Allocation Command Paths**:
  - Direct output buffer serialization for `HGETALL`, `SMEMBERS`, `LRANGE`, `ZRANGE`, `HSET`, `HMGET`, `SMISMEMBER`, `ZMSCORE`, `HGET`, `SADD`, `ZADD`, `JSON.SET`, `JSON.GET`, `LPOP`, and `RPOP`.
  - Zero-alloc inline key parsing (`CompactKey`) and SmallStr inline string storage up to 23 bytes.
  - Dropped temporary intermediate `Vec` and heap string allocations across hash, list, set, and json command handlers.
- **Storage & Probing Performance**:
  - Fixed quadratic `ZADD` member re-add scan (eliminating 37x warm-server stalls) with score-ordered indexing optimizations.
  - Floor-probe decomposition in `customhash` for accelerated linear open-addressing table probing.
  - Feature-gated `glibc` and `jemalloc` allocator backends in `rust-zmalloc` (keeping `mimalloc` as default).
- **Cluster Vectorized Transport**:
  - Replaced per-frame buffer assembly with `writev` vectorized I/O for inter-node cluster bus framing (2.6x speedup per frame).

### Added
- **Performance Probes**: Standalone performance verification harnesses: `bench/expireprobe`, `bench/floorprobe`, `bench/queueprobe`, and `bench/probe`.
- **End-to-End Test Suites**: Dedicated integration tests for pipelined queue coalescing (`queue_coalescing.rs`), atomic TTL pairs (`set_expire_pairs.rs`), grouped publish batching (`publish_batching.rs`), and write runs (`write_runs.rs`).
- **Benchmark Flags**: Added `-f` (no-flush) flag in benchmark harness for persistent keyspace accumulation testing.

### Fixed
- **Concurrency & Safety**:
  - Resolved `insert_if_absent` race condition in hash map shards.
  - Fixed `SmallStr` clone double-free edge case.
  - Fixed CRC16 table generation in benchmark cluster harness.
- **Refactoring & Cleanliness**:
  - Cleaned all clippy warnings across tests (`clippy --tests` clean).
  - Bundled `zadd`, `geo`, and `cluster` arguments into named parameter structs.
  - Refactored server worker threads to use `std::thread::scope` for clean thread lifecycle management.

---

## [0.2.0] - 2026-08-28

### Added
- **Redis Cluster Support**: Complete 16,384 hash slots, CRC16 hashing, and hash tag (`{...}`) extraction for single-slot key affinity.
- **Client Redirections**: Automatic `MOVED <slot> <ip>:<port>` and `ASK <slot> <ip>:<port>` redirect replies.
- **Cross-slot Validation**: `CROSSSLOT` error detection for multi-key commands spanning multiple slots.
- **Cluster Management Commands**:
  - `CLUSTER INFO`, `CLUSTER MYID`, `CLUSTER NODES`, `CLUSTER SLOTS`, `CLUSTER SHARDS`
  - `CLUSTER KEYSLOT`, `CLUSTER COUNTKEYSINSLOT`, `CLUSTER GETKEYSINSLOT`
  - `CLUSTER MEET`, `CLUSTER FORGET`
  - `CLUSTER ADDSLOTS`, `CLUSTER DELSLOTS`, `CLUSTER SETSLOT` (`MIGRATING`, `IMPORTING`, `STABLE`, `NODE`)
  - `CLUSTER REPLICATE`, `CLUSTER RESET` (`HARD`/`SOFT`), `CLUSTER SAVECONFIG`, `CLUSTER BUMPEPOCH`, `CLUSTER FAILOVER`
  - `ASKING` command flag support per client connection.
- **High-Availability Replication & Auto-Failover**:
  - Master-replica replication engine (`ReplicationEngine`) with an in-memory replication backlog ring buffer.
  - Asynchronous partial resync (PSYNC) and full RDB resynchronization stream.
  - Gossip-based failure detector (`PFAIL`/`FAIL`) and consensus failover election.
- **Cluster Bus**: Inter-node cluster bus protocol with binary framing over port `port + 10000`.
- **Persistent Configuration**: Redis-compatible `nodes.conf` auto-loading, saving, and epoch management.
- **Benchmarks & Tooling**: 12-master and 6-master Redis Cluster benchmark comparison suite with Docker Compose and Taskfile automation.

### Optimized
- **Tagged-Pointer Hash Probing**: Embedded 7-bit hash tags into `customhash::CustomMap` slot metadata to skip non-matching entries during linear probing without pulling entry memory into CPU cache lines.
- **Contention Spin Backoff**: Exponential backoff with thread yield under spinlock contention to eliminate cache line thrashing and negative scaling on hot keys.
- **Flat 16K Routing Table**: Slot ownership resolved via shared flat routing table, cached per connection and verified in 1 atomic load.
- **Zero-Cost Standalone Path**: Complete bypass of cluster routing checks when cluster mode is disabled (`ClusterRouting::Disabled`).
- **Allocation-Free Pops**: `LPOP` and `RPOP` write replies directly into the TCP output buffer without temporary allocations.
- **Lazy Connection Buffers**: Connections allocate I/O buffers on demand rather than preallocating at accept, reducing idle connection memory footprint.
- **Cache Line Layout**: Cleaned up `Store` layout to prevent false sharing and cache line pollution on the hot dispatch path.
- **Striped TTL Counters & Bloom Filters**: Optimized background expiration scan and maintenance intervals.

### Changed
- **Key Admission Default**: Changed `FYRODB_MAX_KEYS` default to `0` (unlimited, matching Redis `maxmemory 0`).

---

## [0.1.2] - 2026-08-20

### Added
- **Compact Storage**: `CompactKey` (inline keys up to 15 bytes) and `SmallStr` (inline values up to 23 bytes).
- **Compact Collections**: Hashes and lists start in compact sequential representation and promote after 64 elements.
- **Sorted Set Memory Redesign**: Single score-ordered vector replacing two redundant indexes.
- **Compact JSON**: Compact text storage with on-demand parsing for path operations.
- **Internal Allocator**: `rust-zmalloc` crate backed by mimalloc with live allocation tracking and raw EBR helpers.
- **Adaptive Memory Reclamation**: Background EBR collection, page purging, value defragmentation, and shard compaction.

### Optimized
- Peak RSS reduced by 59% (from ~600 MB to 247 MB).
- Packed writer lock, occupied flag, and seqlock generation into a single atomic state word in `CustomMap`.
- In-place value storage in map entries, eliminating `ValueBox` allocation indirection.

---

## [0.1.1] - 2026-08-15

### Added
- **Data Types**: List, Set, Sorted Set, JSON, Bitmap, HyperLogLog, Geospatial, Stream.
- **Commands**: `SUBSTR`, `LCS`, `HRANDFIELD`, `HSCAN`, `EXPIRETIME`, `PEXPIRETIME`, `TOUCH`, `OBJECT`, `SORT`, `MULTI`/`EXEC`/`DISCARD`/`WATCH`/`UNWATCH`, `HELLO 3` (RESP3 protocol support).
- **Authentication**: `FYRODB_AUTH` password protection.
- **RDB v2**: Serialization and persistence for all data types.

### Optimized
- Zero-clone concurrency model using seqlock validation and per-key spinlocks.
- 326 unit and integration test coverage.

---

## [0.1.0] - 2026-08-01

### Added
- Initial release of FyroDB (formerly FlashDB).
- RESP2 protocol server with multi-threaded epoll I/O and lock-free concurrency.
- Core String and Hash commands with RDB snapshot persistence.
