import Link from "next/link";
import { EngineComparison } from "@/components/EngineComparison";
import { Hero } from "@/components/landing/Hero";
import { proxyLines } from "@/components/landing/heroContent";
import { latestRelease } from "@/lib/release";
import "./landing.css";

const guides = [
  {
    href: "/docs/getting-started",
    title: "Getting started",
    text: "Run the Docker image and check it with redis-cli.",
  },
  {
    href: "/docs/docker",
    title: "Docker",
    text: "Compose files, volumes, resource limits.",
  },
  {
    href: "/docs/configuration",
    title: "Configuration",
    text: "Every FYRODB_* environment variable.",
  },
  {
    href: "/docs/commands-strings",
    title: "Command reference",
    text: "Each command, its arguments and replies.",
  },
  {
    href: "/docs/cluster",
    title: "Cluster",
    text: "Hash slots, redirects and the gossip bus.",
  },
  {
    href: "/docs/persistence",
    title: "Persistence",
    text: "RDB v5 snapshots, the AOF and recovery.",
  },
  {
    href: "/docs/architecture",
    title: "Architecture",
    text: "Storage, concurrency and isolation.",
  },
  {
    href: "/docs/compatibility",
    title: "Compatibility",
    text: "Differences from Redis, stubs, missing commands.",
  },
];

export default function HomePage() {
  return (
    <main className="landing">
      <Hero />

      <section
        className="landing-wrap band split"
        aria-labelledby="proxy-title"
      >
        <div className="split-text">
          <h2 id="proxy-title">A PostgreSQL cache in the same binary</h2>
          <p>
            Point your application&apos;s <code>DATABASE_URL</code> at FyroDB on
            port 5432 instead of Postgres. Drivers and ORMs connect unchanged,
            because the proxy speaks the PostgreSQL wire protocol, prepared
            statements included.
          </p>
          <p>
            <code>SELECT</code> results are cached in memory, keyed by the SQL,
            its parameters and the session settings. An <code>INSERT</code>,{" "}
            <code>UPDATE</code>, <code>DELETE</code> or DDL statement drops
            every cached result that read the tables it touches.
          </p>
          <p className="muted">
            The proxy runs on its own threads beside the KV engine. It is off
            unless <code>FYRODB_PROXY_ENABLED=true</code>.
          </p>
          <Link className="text-link" href="/docs/db-cache-proxy">
            DB cache proxy guide
          </Link>
        </div>
        <figure className="code-sheet">
          <figcaption>psql, connected through FyroDB on :5432</figcaption>
          <pre>
            <code>
              {proxyLines.map(({ line, text }) => (
                <span
                  key={line}
                  className={text.startsWith("--") ? "sql-comment" : undefined}
                >
                  {text}
                  {"\n"}
                </span>
              ))}
            </code>
          </pre>
        </figure>
      </section>

      <section
        id="benchmarks"
        className="landing-wrap band"
        aria-labelledby="benchmarks-title"
      >
        <div className="band-head">
          <h2 id="benchmarks-title">Benchmarks</h2>
          <p>
            Three-run medians from the Go TCP suite. Throughput depends on
            payloads, clients and CPU budget, so compare like-for-like runs.{" "}
            <Link className="text-link" href="/docs/benchmarks">
              Full results and method
            </Link>
          </p>
        </div>
        <div className="bench">
          <section className="bench-native" aria-labelledby="native-title">
            <h3 id="native-title">12 workers over loopback TCP</h3>
            <dl>
              <div>
                <dt>Pipelined GET</dt>
                <dd>
                  49.75<span> M/s</span>
                </dd>
              </div>
              <div>
                <dt>Pipelined SET</dt>
                <dd>
                  44.27<span> M/s</span>
                </dd>
              </div>
              <div>
                <dt>Peak server RSS</dt>
                <dd>
                  1,096<span> MiB</span>
                </dd>
              </div>
            </dl>
            <p className="muted">
              Revision 021baed on an Intel Core i5-11400H. Server and Go client
              shared all twelve hardware threads.
            </p>
          </section>
          <EngineComparison />
        </div>
      </section>

      <nav className="landing-wrap band guides" aria-labelledby="guides-title">
        <h2 id="guides-title">Documentation</h2>
        <ul>
          {guides.map(({ href, title, text }) => (
            <li key={href}>
              <Link href={href}>
                <strong>{title}</strong>
                <span>{text}</span>
              </Link>
            </li>
          ))}
        </ul>
      </nav>

      <footer className="landing-wrap landing-footer">
        <span>FyroDB {latestRelease.version}</span>
        <nav aria-label="Footer">
          <Link href="/docs/introduction">Docs</Link>
          <Link href={latestRelease.href}>Changelog</Link>
          <a href="https://hub.docker.com/r/rana718/fyrodb">Docker Hub</a>
          <a href="https://github.com/Rana718/FyroDB">GitHub</a>
        </nav>
      </footer>
    </main>
  );
}
