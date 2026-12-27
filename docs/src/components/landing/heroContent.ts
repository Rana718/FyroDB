// Every command, reply and fact on the landing page comes from the documentation pages.
// Keep them in sync with the .mdx files named next to each block instead of inventing new ones.

/** prompt: typed at the redis-cli prompt, shell: typed at `$`, out: the server's reply. */
export type TerminalLine = { kind: "shell" | "prompt" | "out"; text: string };

// getting-started.mdx, cli-usage.mdx and commands-server.mdx (COMMAND COUNT returns 316).
export const redisSession: TerminalLine[] = [
  { kind: "shell", text: "redis-cli -p 8000" },
  { kind: "prompt", text: "PING" },
  { kind: "out", text: "PONG" },
  { kind: "prompt", text: 'HSET user:1 email "rana@example.com" role "admin"' },
  { kind: "out", text: "(integer) 2" },
  { kind: "prompt", text: "HGETALL user:1" },
  {
    kind: "out",
    text: '1) "email"\n2) "rana@example.com"\n3) "role"\n4) "admin"',
  },
  { kind: "prompt", text: 'SET session:abc "token123" EX 3600' },
  { kind: "out", text: "OK" },
  { kind: "prompt", text: "TTL session:abc" },
  { kind: "out", text: "(integer) 3600" },
  { kind: "prompt", text: "COMMAND COUNT" },
  { kind: "out", text: "(integer) 316" },
];

export const REDIS_PROMPT = "127.0.0.1:8000> ";

// introduction.mdx ("Key features"), getting-started.mdx ("Requirements"), compatibility.mdx.
export const facts: {
  term: string;
  value: string;
  detail: string;
  href: string;
}[] = [
  {
    term: "Protocol",
    value: "RESP2 / RESP3 on :8000",
    detail: "HELLO 3 switches a connection to RESP3",
    href: "/docs/compatibility",
  },
  {
    term: "Commands",
    value: "316",
    detail: "names reported by COMMAND COUNT",
    href: "/docs/commands-server",
  },
  {
    term: "Core types",
    value: "Major Redis types",
    detail:
      "strings, hashes with field TTLs, lists, sets, sorted sets, streams, bitmaps, HyperLogLog, geospatial",
    href: "/docs/commands-strings",
  },
  {
    term: "Modules",
    value: "JSON, FT.*, vectors",
    detail: "plus BF / CF / CMS / TOPK sketches and the AI.* semantic cache",
    href: "/docs/commands-json",
  },
  {
    term: "Cluster",
    value: "16,384 slots",
    detail: "MOVED and ASK redirects, hash tags, gossip bus",
    href: "/docs/cluster",
  },
  {
    term: "Persistence",
    value: "RDB v5 + AOF",
    detail: "checksummed snapshots, FYRODB_RECOVER=1 for damaged files",
    href: "/docs/persistence",
  },
  {
    term: "Postgres proxy",
    value: "PG wire on :5433",
    detail: "caches SELECT results, drops them when the tables change",
    href: "/docs/db-cache-proxy",
  },
  {
    term: "Runs on",
    value: "Linux",
    detail: "epoll, SO_REUSEPORT, signalfd; Rust 1.85+ to build from source",
    href: "/docs/getting-started",
  },
];

// db-cache-proxy.mdx: the psql example under "Cache invalidation".
export const proxySession = `-- First SELECT: cache miss, forwarded to Postgres, result cached
SELECT id, name, email FROM users WHERE id = 42;

-- Write: FyroDB invalidates all cached results that touched "users"
UPDATE users SET name = 'Alice' WHERE id = 42;

-- Next SELECT: cache miss again (invalidated), goes to Postgres, re-cached
SELECT id, name, email FROM users WHERE id = 42;`;

/** The session above, one entry per line, numbered so each rendered line has a stable key. */
export const proxyLines = proxySession
  .split("\n")
  .map((text, line) => ({ line, text }));
