<p align="center">
  <img src="docs/public/brand/banner.png" alt="FyroDB Banner" width="100%" />
</p>

<h1 align="center">⚡ FyroDB</h1>

<p align="center">
  <b>Ultra-high throughput, sub-millisecond in-memory multi-model database & query acceleration cache built in Rust.</b>
</p>

<p align="center">
  <i>Redis®-compatible (RESP2 &amp; RESP3) &bull; Native Vector Search (HNSW) &bull; Native JSON &bull; PostgreSQL Cache Proxy &bull; Thread-per-core</i>
</p>

<p align="center">
  <a href="https://github.com/Rana718/FyroDB/releases"><img src="https://img.shields.io/github/v/release/Rana718/FyroDB?color=orange&label=version" alt="Latest Release"></a>
  <a href="https://hub.docker.com/r/rana718/fyrodb"><img src="https://img.shields.io/docker/pulls/rana718/fyrodb?color=blue&logo=docker" alt="Docker Pulls"></a>
  <a href="https://github.com/Rana718/FyroDB/actions/workflows/ci.yml"><img src="https://github.com/Rana718/FyroDB/actions/workflows/ci.yml/badge.svg" alt="CI Status"></a>
  <a href="https://github.com/Rana718/FyroDB/actions/workflows/verus.yml"><img src="https://github.com/Rana718/FyroDB/actions/workflows/verus.yml/badge.svg" alt="Verus Invariants"></a>
  <a href="https://fyrodb.vercel.app"><img src="https://img.shields.io/badge/docs-fyrodb.vercel.app-6366f1?logo=vercel" alt="Documentation"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0%20%7C%20MIT-blue.svg" alt="License"></a>
</p>

---

## 📖 Table of Contents

- [Overview](#-overview)
- [Key Features](#-key-features)
- [Quick Start with Docker](#-quick-start-with-docker)
- [Quick Start from Source](#-quick-start-from-source)
- [Connecting with Existing Redis Clients](#-connecting-with-existing-redis-clients)
- [Supported Data Structures & Commands](#-supported-data-structures--commands)
- [PostgreSQL DB-Cache Proxy Mode](#-postgresql-db-cache-proxy-mode)
- [Performance & Benchmarks](#-performance--benchmarks)
- [Configuration Reference](#-configuration-reference)
- [Documentation & Community](#-documentation--community)
- [License](#-license)

---

## 🌟 Overview

**[FyroDB 0.8.5](.changeset/0.8.5-changeset.md)** adds batching for mixed cluster pipelines and smaller records for repeated collection updates. Check the [upgrade and rollback guidance](https://fyrodb.vercel.app/docs/persistence#upgrade-note) before reusing data files with an older binary.

**FyroDB** is a high-performance in-memory database and caching layer built in Rust. It speaks the Redis® RESP2 and RESP3 wire protocols and works with existing Redis clients for the supported command set while offering multi-threaded concurrency and multi-model data structures.

Unlike traditional single-threaded architectures, FyroDB uses a **thread-per-core** model with sharded lock-free hash tables (`customhash`), optimistic zero-copy seqlock reads (`SmallStr`), and epoch-based memory reclamation (EBR).

In addition to standard Key-Value operations, FyroDB natively integrates:
- **Vector Similarity Search**: High-performance HNSW indexing with cosine, Euclidean, and inner-product distance metrics, scalar quantization (SQ8), and hybrid filtering.
- **Document Store**: Full JSON document querying and mutation (`JSON.*`).
- **PostgreSQL Acceleration Proxy**: An intelligent read-through/write-through caching layer that speaks the PostgreSQL wire protocol, serving cached queries at 5M+ ops/sec with automatic table-aware invalidation.
- **Formal Verification**: Critical concurrency invariants and memory boundaries are mathematically verified using Verus.

---

## ⚡ Key Features

- **🚀 High-Concurrency Pipelined Engine**: Thread-per-core `mio` event loops with sub-microsecond pipelined read dispatch on multi-core hosts (see [Performance & Benchmarks](#-performance--benchmarks) and the [Documentation Benchmarks Page](https://fyrodb.vercel.app/docs/benchmarks)).
- **🔌 Redis® Wire-Compatible**: Speaks RESP2, and RESP3 after `HELLO 3`. Works with standard clients (`redis-cli`, `redis-py`, `ioredis`, `go-redis`, `redis-rs`) for the supported commands.
- **🧠 Native Vector Search & Sets (HNSW)**: Approximate Nearest Neighbor (ANN) search (`FT.*`, `VADD`/`VSIM`/`VQUERY`) with cosine, L2, and IP distance kernels, SIMD acceleration (AVX-512, AVX2, NEON), and scalar quantization.
- **📄 Native JSON, Probabilistic & AI Primitives**: RFC-8259 JSON documents (`JSON.*`), Bloom/Cuckoo/CMS/Top-K sketches, and AI rate limiting, memory, task boards, and an HTTP semantic cache proxy (`AI.*`).
- **🛡️ Formal Invariant Verification**: Memory safety invariants, non-tearing seqlock reads, CRC routing, and buffer framing are formally proved with **Verus**.
- **🐘 PostgreSQL Query Cache Proxy**: Transparently intercepts SQL queries in front of Postgres, returning cache hits from memory with automated table-aware invalidation on `INSERT`/`UPDATE`/`DELETE`.
- **🌐 Distributed Clustering**: 16,384 hash slots, epoch-based master-replica replication with failure quorum, gossip bus, and slot migration.
- **💾 Dual Durability**: Point-in-time snapshotting (RDB v5 with CRC-32) and Append-Only File (AOF) persistence for crash-safe durability.

---

## 🐳 Quick Start with Docker

The fastest way to get started with FyroDB is using our official Docker image.

### Run with Docker

```bash
# Pull the latest image
docker pull rana718/fyrodb:latest

# Run FyroDB mapping Redis port 6379 to FyroDB's internal port 8000
docker run -d \
  --name fyrodb \
  -p 6379:8000 \
  -v fyrodb-data:/data \
  rana718/fyrodb:latest
```

### Verify with `redis-cli`

```bash
# Ping the server
redis-cli -p 6379 PING
# Output: PONG

# Set and Get a key
redis-cli -p 6379 SET mykey "Hello from FyroDB!"
# Output: OK

redis-cli -p 6379 GET mykey
# Output: "Hello from FyroDB!"
```

### Run with Docker Compose

Save the following as `docker-compose.yml`:

```yaml
version: "3.8"

services:
  fyrodb:
    image: rana718/fyrodb:latest
    container_name: fyrodb
    ports:
      - "6379:8000"
    environment:
      - FYRODB_WORKERS=4
      - FYRODB_RDB_PATH=/data/fyrodb.rdb
      - FYRODB_RDB_INTERVAL=300
    volumes:
      - fyrodb-data:/data
    restart: unless-stopped

volumes:
  fyrodb-data:
```

Launch with:

```bash
docker compose up -d
```

---

### Local Docker benchmarks

For clients and servers on the same Linux host, the optional [local bridge override](docker-compose.local-mtu.yml) sets the Docker bridge MTU to 65,535 bytes. Large pipelines can require fewer TCP segments. Measure latency, throughput and CPU on your workload before adopting it. Keep the default network for traffic that crosses hosts, tunnels or external links.

```bash
docker compose -f docker-compose.cluster.yml -f docker-compose.local-mtu.yml up -d
```

For a standalone server, use the same override with the Compose file above. For a disposable benchmark network created directly with Docker, use `docker network create --internal --opt com.docker.network.driver.mtu=65535 fyro-local-bench` and attach the server with `--network fyro-local-bench`.

## 🛠️ Quick Start from Source

### Prerequisites

- **Rust**: Version 1.85+ (or `stable`).
- **Build Tools**: `clang`, `llvm`, `make`, `pkg-config`, and `openssl`.

### Build & Run

```bash
# 1. Clone repository
git clone https://github.com/Rana718/FyroDB.git
cd FyroDB

# 2. Build in release mode
cargo build --release

# 3. Start the server (binds to 0.0.0.0:6379)
./target/release/fyro_db --port 6379
```

---

## 💻 Connecting with Existing Redis Clients

Because FyroDB speaks the Redis RESP2 and RESP3 protocols for the supported commands, you can use your existing client libraries:

### Python (`redis-py`)

```python
import redis

client = redis.Redis(host="localhost", port=6379, decode_responses=True)

client.set("framework", "FyroDB")
print(client.get("framework"))  # Output: FyroDB

# Atomic counters
client.incr("page_views")
print(client.get("page_views"))  # Output: 1
```

### Node.js / TypeScript (`ioredis`)

```typescript
import Redis from "ioredis";

const redis = new Redis({ host: "localhost", port: 6379 });

async function main() {
  await redis.set("user:1000", JSON.stringify({ name: "Alice", role: "admin" }));
  const data = await redis.get("user:1000");
  console.log("User:", JSON.parse(data!));
}
main();
```

### Go (`go-redis`)

```go
package main

import (
    "context"
    "fmt"
    "github.com/redis/go-redis/v9"
)

func main() {
    ctx := context.Background()
    rdb := redis.NewClient(&redis.Options{
        Addr: "localhost:6379",
    })

    err := rdb.Set(ctx, "session:token", "xyz987", 0).Err()
    if err != nil {
        panic(err)
    }

    val, _ := rdb.Get(ctx, "session:token").Result()
    fmt.Println("session:token =", val)
}
```

### Rust (`redis-rs`)

```rust
use redis::Commands;

fn main() -> redis::RedisResult<()> {
    let client = redis::Client::open("redis://127.0.0.1:6379/")?;
    let mut con = client.get_connection()?;

    con.set("cluster_state", "healthy")?;
    let state: String = con.get("cluster_state")?;
    println!("State: {}", state);

    Ok(())
}
```

---

## 🧩 Supported Data Structures & Commands

FyroDB implements all primary Redis data structures and popular extensions:

| Category | Commands | Description |
| :--- | :--- | :--- |
| **Strings & Ints** | `GET`, `SET`, `SETNX`, `MGET`, `MSET`, `INCR`, `DECR`, `APPEND`, `STRLEN` | Optimistic seqlock reads with stack-copy anti-tearing |
| **Lists** | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LINDEX`, `LLEN`, `BLPOP` | Memory-efficient hybrid chunked `QuickList` |
| **Hashes** | `HSET`, `HGET`, `HMGET`, `HDEL`, `HINCRBY`, `HGETALL`, `HKEYS`, `HVALS` | Compact arrays for small hashes, fast hash maps for large |
| **Sets** | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD`, `SINTER`, `SUNION` | Int-set specialization + compact vector representations |
| **Sorted Sets** | `ZADD`, `ZREM`, `ZRANK`, `ZREVRANK`, `ZRANGE`, `ZSCORE`, `ZINCRBY` | High-concurrency skip lists with score/lex indexing |
| **Bitmaps** | `SETBIT`, `GETBIT`, `BITCOUNT`, `BITOP`, `BITPOS` | SIMD-unrolled popcount with amortized capacity headroom |
| **Streams** | `XADD`, `XRANGE`, `XREVRANGE`, `XLEN`, `XREAD`, `XACK` | Append-only event streams with monotonic ID generation |
| **HyperLogLog** | `PFADD`, `PFCOUNT`, `PFMERGE` | Cardinality estimation (`HLL...` internal format, not exchangeable with Redis) |
| **Geospatial** | `GEOADD`, `GEODIST`, `GEOPOS`, `GEOHASH`, `GEOSEARCH`, `GEOSEARCHSTORE` | 52-bit Geohash encoding mapped onto Sorted Sets |
| **Pub / Sub** | `PUBLISH`, `SUBSCRIBE`, `PSUBSCRIBE`, `UNSUBSCRIBE` | Lockless grouped worker notification rings |
| **Transactions & Lua** | `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH`, `EVAL`, `EVALSHA` | Optimistic serializable multi-key transactions and Lua 5.4 scripting |
| **JSON** | `JSON.SET`, `JSON.GET`, `JSON.DEL`, `JSON.TYPE`, `JSON.ARRAPPEND` | Native RFC-8259 JSON document manipulation |
| **Vector & Search** | `FT.CREATE`, `FT.SEARCH`, `FT.AGGREGATE`, `VADD`, `VSIM`, `VQUERY` | Full-text/tag/numeric search and HNSW ANN vector sets |
| **Probabilistic & AI** | `BF.*`, `CF.*`, `CMS.*`, `TOPK.*`, `AI.*` | Sketches, agent memory/tasks, throttling, and semantic cache |

---

## 🐘 PostgreSQL DB-Cache Proxy Mode

FyroDB can run as an intelligent caching proxy in front of PostgreSQL:

```
[ App / Backend ] ---> [ PostgreSQL Wire Protocol ] ---> [ FyroDB Proxy ] ---> [ PostgreSQL Database ]
                                                                |
                                                      Sub-millisecond Hits
                                                       (5M+ ops/sec memory)
```

1. **Zero Code Changes**: Connect with any standard PostgreSQL driver (`psycopg2`, `node-postgres`, `asyncpg`, GORM, Diesel).
2. **Table-Aware Invalidation**: Whenever a transaction commits writes (`INSERT`, `UPDATE`, `DELETE`, `DDL`) through the proxy to a table (e.g., `orders`), all cached queries that touch `orders` are invalidated at once. Writes made directly to PostgreSQL are found by polling its table counters every 5 s (`FYRODB_PROXY_SYNC_MS`), so they show after a delay that has no hard upper bound short of the cache TTL.
3. **Prepared Statements**: Parameterized queries and statement fingerprints are fully cached across connections.

The proxy is off by default. `FYRODB_PROXY_UPSTREAM_URL`, `--db-upstream` or `FYRODB_PROXY_ENABLED=true` turns it on, and it listens on port `5433` unless `FYRODB_PROXY_PORT` is set:

```bash
FYRODB_PROXY_PORT=6432 \
  ./target/release/fyro_db \
  --db-upstream postgres://user:pass@127.0.0.1:5432/mydb

psql postgres://user:pass@127.0.0.1:6432/mydb
```

Clients log in with the user and password from the upstream URL; other names are refused unless listed in `FYRODB_PROXY_USERS` or `FYRODB_PROXY_USERS_FILE`. `FYRODB_PROXY_TRUST_AUTH=true` or `--db-trust` **disables that password check**; do not use it on a port others can reach.

---

## 📊 Performance & Benchmarks

In the [0.8.5 cluster benchmarks](https://fyrodb.vercel.app/docs/benchmarks#cluster-pipelines-and-replication), alternating `HGET` and `HEXISTS` on local slots rose from 15.96M to 28.81M commands/s at pipeline depth 64. At depth eight the same pair gained 2.5%. The comparison isolates the cluster changes between `f7e69ec` and `4eee6f8`.

### Earlier single-node measurements

Measured on a Linux x86-64 laptop (Intel i5-11400H, 6 cores / 12 threads, 15 GB RAM) over loopback with `valkey-benchmark` (50 clients, pipeline 16, 4 workers, 1,000 keys; medians of 5 interleaved runs, 5–10% run-to-run noise):

| Command | Server CPU / op (Round 2 → Round 3) |
| :--- | :--- |
| **`EXISTS`** | `0.383 us` → `0.292 us` |
| **`TTL`** | `0.370 us` → `0.290 us` |
| **`TYPE`** | `0.412 us` → `0.295 us` |
| **`STRLEN`** | `0.383 us` → `0.295 us` |
| **`HGET`** | `0.438 us` → `0.318 us` |
| **`HEXISTS`** | `0.435 us` → `0.328 us` |
| **`SISMEMBER`** | `0.505 us` → `0.323 us` |
| **`ZSCORE`** | `0.535 us` → `0.340 us` |
| **`BITCOUNT`** | `0.785 us` → `0.422 us` |
| **`PFCOUNT`** | `0.823 us` → `0.455 us` |
| **`GEODIST`** | `1.062 us` → `0.595 us` |

- Without pipelining, socket overhead dominates and there is no measurable gain; `GET` and `SET` were unchanged by this pass.
- At 4M keys, pipeline-16 gains ranged from `-8.5%` (`LRANGE`) to `-41.4%` (`BITCOUNT`) across 3 runs (5 runs for hash commands; `PFCOUNT` and `GEODIST` tested at 1M keys).
- Crash durability (`kill -9` harness across `always`, `everysec`, and `no` fsync modes, with and without `SAVE`): **48 runs, 4.80M acknowledged writes, 0 lost** (process kill only; no power-cut test).

*Detailed benchmark methodologies and historical suites are available on the [Documentation Benchmarks Page](https://fyrodb.vercel.app/docs/benchmarks).*

---

## ⚙️ Configuration Reference

All configuration options can be passed via command-line arguments or environment variables:

| Environment Variable | CLI Option | Default | Description |
| :--- | :--- | :--- | :--- |
| `FYRODB_PORT` | `-p`, `--port` | `8000` | Listening port for client connections |
| `FYRODB_BIND` | `-b`, `--bind` | `0.0.0.0` | IP address or interface to bind; set but empty stops the server |
| `FYRODB_UNIX_SOCKET` | `--unix-socket`, `--unixsocket` | *None* | Unix domain socket path for local IPC |
| `FYRODB_WORKERS` | `-w`, `--workers` | Auto (allowed CPUs) | Number of worker event-loop threads |
| `FYRODB_SHARDS` | *N/A* | `max(512, workers × 32)` | Hash map shards (rounded up to power of 2) |
| `FYRODB_SHARD_CAPACITY` | *N/A* | `0` (automatic) | Initial slots per shard. With unlimited keys the default is 8,192 on a standalone server and 1,024–8,192 in a cluster, based on the number of primaries owning slots. |
| `FYRODB_AUTH` | `-a`, `--auth`, `--requirepass` | *None* | Require authentication password (`AUTH <pwd>`); a flag overrides the variable, and an empty password in effect stops the server |
| `FYRODB_MAXMEMORY` | `--maxmemory` | `0` (unlimited) | Memory ceiling, e.g. `100mb` |
| `FYRODB_MAXMEMORY_POLICY` | `--maxmemory-policy` | `noeviction` | At the ceiling: `noeviction`, `volatile-lru`, `allkeys-lru`, `volatile-ttl` |
| `FYRODB_MAX_CLIENTS` | *N/A* | `10000` | Maximum simultaneous client connections |
| `FYRODB_CLIENT_OUTPUT_LIMIT_MB` | *N/A* | a quarter of the memory | Disconnect a client with more than this many MiB of unread replies (`0` = no limit) |
| `FYRODB_RDB_PATH` | *N/A* | `fyrodb.rdb` | Target destination file for point-in-time snapshots |
| `FYRODB_RDB_INTERVAL` | *N/A* | `300` | Seconds between background RDB snapshots (`0` = disabled) |
| `FYRODB_AOF` | *N/A* | `false` | Enable Append-Only File durability (`1`/`yes`/`true`) |
| `FYRODB_AOF_DIR` | *N/A* | `aof` (next to RDB) | Directory for AOF segment files |
| `FYRODB_AOF_FSYNC` | *N/A* | `everysec` | AOF fsync policy (`always`, `everysec`, `no`) |
| `FYRODB_AOF_REWRITE_MB` | *N/A* | `64` | Take a snapshot and start the AOF over once it has grown by the last snapshot's size and at least this many MiB (`0` = off) |
| `FYRODB_RECOVER` | *N/A* | `false` | Copy damaged RDB/AOF (`<file>.damaged-<ms>`) and load readable data |
| `FYRODB_SCRIPT_TIME_LIMIT_MS` | *N/A* | `10000` | Lua script execution limit in ms (`0` = unlimited) |
| `FYRODB_IO_URING` | *N/A* | `false` | Enable Linux `io_uring` batched socket sends |
| `FYRODB_CLUSTER_ENABLED`| *N/A* | `false` | Enable distributed Redis cluster mode |

---

## 📚 Documentation & Community

- **Official Website & Documentation**: [https://fyrodb.vercel.app](https://fyrodb.vercel.app)
- **Architecture Overview**: [ARCHITECTURE.md](ARCHITECTURE.md)
- **Release Changelog**: [CHANGELOG.md](CHANGELOG.md)
- **Bug Reports & Issues**: [GitHub Issues](https://github.com/Rana718/FyroDB/issues)

---

## 📄 License

FyroDB is open-sourced under the terms of both the **Apache License (Version 2.0)** and the **MIT License**. You may choose either license at your option. See [LICENSE](LICENSE) for details.
