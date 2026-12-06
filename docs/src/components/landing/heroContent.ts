// Every command, reply and fact on the landing hero comes from the documentation pages.
// Keep them in sync with the .mdx files named next to each block instead of inventing new ones.

export const heroFacts = [
   { value: "RESP2", label: "Redis protocol on port 8000" },
   { value: "PG wire", label: "Cache proxy on port 5432" },
   { value: "16,384", label: "Hash slots in cluster mode" },
];

export const dataTypes = ["Strings", "Hashes", "Lists", "Sets", "Sorted sets", "JSON", "Streams", "Vector sets", "Search", "Sketches"];

/** shell: `$` command, cont: its continuation line, cli: typed at the session prompt, out: reply, note: SQL comment. */
export type TerminalLine = { kind: "shell" | "cont" | "cli" | "out" | "note"; text: string };

export type TerminalSession = {
   id: string;
   tab: string;
   title: string;
   prompt: string;
   lines: TerminalLine[];
   source: { href: string; label: string };
};

export const terminalSessions: TerminalSession[] = [
   {
      // getting-started.mdx and cli-usage.mdx
      id: "redis",
      tab: "redis-cli",
      title: "redis-cli -p 8000",
      prompt: "127.0.0.1:8000> ",
      lines: [
         { kind: "shell", text: "docker run -d --name fyrodb -p 8000:8000 rana718/fyrodb:latest" },
         { kind: "shell", text: "redis-cli -p 8000" },
         { kind: "cli", text: "PING" },
         { kind: "out", text: "PONG" },
         { kind: "cli", text: 'HSET user:1 email "rana@example.com" role "admin"' },
         { kind: "out", text: "(integer) 2" },
         { kind: "cli", text: "HGETALL user:1" },
         { kind: "out", text: '1) "email"' },
         { kind: "out", text: '2) "rana@example.com"' },
         { kind: "out", text: '3) "role"' },
         { kind: "out", text: '4) "admin"' },
         { kind: "cli", text: 'SET session:abc "token123" EX 3600' },
         { kind: "out", text: "OK" },
         { kind: "cli", text: "TTL session:abc" },
         { kind: "out", text: "(integer) 3600" },
      ],
      source: { href: "/docs/cli-usage", label: "redis-cli guide" },
   },
   {
      // db-cache-proxy.mdx: "Bare Docker", "Cache invalidation" and the psql example.
      id: "proxy",
      tab: "Cache proxy",
      title: "psql via fyrodb :5432",
      prompt: "mydb=> ",
      lines: [
         { kind: "shell", text: "docker run -d \\" },
         { kind: "cont", text: "  -p 8000:8000 \\" },
         { kind: "cont", text: "  -p 5432:5432 \\" },
         { kind: "cont", text: "  -e FYRODB_PROXY_ENABLED=true \\" },
         { kind: "cont", text: "  -e FYRODB_PROXY_UPSTREAM_URL=postgres://user:pass@your-db:5432/mydb \\" },
         { kind: "cont", text: "  -e FYRODB_PROXY_TRUST_AUTH=true \\" },
         { kind: "cont", text: "  -e FYRODB_PROXY_CACHE_TTL_MS=30000 \\" },
         { kind: "cont", text: "  rana718/fyrodb:latest" },
         { kind: "shell", text: "psql postgres://appuser:secret@localhost:5432/mydb" },
         { kind: "note", text: "-- First SELECT: cache miss, forwarded to Postgres, result cached" },
         { kind: "cli", text: "SELECT id, name, email FROM users WHERE id = 42;" },
         { kind: "note", text: '-- Write: FyroDB invalidates all cached results that touched "users"' },
         { kind: "cli", text: "UPDATE users SET name = 'Alice' WHERE id = 42;" },
         { kind: "note", text: "-- Next SELECT: cache miss again (invalidated), goes to Postgres, re-cached" },
         { kind: "cli", text: "SELECT id, name, email FROM users WHERE id = 42;" },
      ],
      source: { href: "/docs/db-cache-proxy", label: "DB cache proxy guide" },
   },
];
