import Link from "next/link";
import {
   FiArrowRight,
   FiArrowUpRight,
   FiBox,
   FiCode,
   FiDatabase,
   FiGithub,
   FiHardDrive,
   FiLayers,
   FiServer,
   FiTerminal,
} from "react-icons/fi";
import { EngineComparison } from "@/components/EngineComparison";
import { latestRelease } from "@/lib/release";
import "./landing.css";

const features = [
   {
      href: "/docs/cli-usage",
      title: "Redis protocol and cluster",
      text: "Standard Redis clients and redis-cli work with the documented commands. Redis Cluster mode uses 16,384 hash slots with MOVED and ASK redirects.",
      icon: FiServer,
   },
   {
      href: "/docs/commands-strings",
      title: "Many data types",
      text: "Strings, hashes with field TTLs, lists, sets, sorted sets, JSON, streams, vector sets, full-text search and probabilistic sketches.",
      icon: FiLayers,
   },
   {
      href: "/docs/persistence",
      title: "Snapshots and AOF",
      text: "Checksummed RDB v5 snapshots and an append-only file, with a recovery mode for damaged files.",
      icon: FiHardDrive,
   },
   {
      href: "/docs/db-cache-proxy",
      title: "PostgreSQL cache proxy",
      text: "The same binary can cache SELECT results in front of PostgreSQL and drop them when the underlying tables change.",
      icon: FiDatabase,
   },
];

const dataTypes = ["Strings", "Hashes", "Lists", "Sets", "Sorted sets", "JSON", "Streams", "Vector sets", "Search", "Sketches"];

const heroFacts = [
   { value: "RESP2", label: "Redis protocol on port 8000" },
   { value: "PG wire", label: "Cache proxy on port 5432" },
   { value: "16,384", label: "Hash slots in cluster mode" },
];

// Taken from the redis-cli session in docs/src/content/cli-usage.mdx and getting-started.mdx.
const terminalSession: { kind: "shell" | "cli" | "out"; text: string }[] = [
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
   { kind: "cli", text: "INCR page:views" },
   { kind: "out", text: "(integer) 1" },
];

const guides = [
   { href: "/docs/getting-started", title: "Getting started", text: "Install FyroDB and connect your first client.", icon: FiTerminal },
   { href: "/docs/docker", title: "Docker deployment", text: "Run a container and keep your data across restarts.", icon: FiBox },
   { href: "/docs/commands-strings", title: "Command reference", text: "Look up each command and its arguments.", icon: FiCode },
   { href: "/docs/architecture", title: "Architecture", text: "How storage, concurrency and isolation work.", icon: FiLayers },
];

export default function HomePage() {
   return (
      <main className="landing">
         <section className="hero" aria-labelledby="hero-title">
            <div className="hero-inner landing-wrap">
               <div className="hero-top">
                  <div className="hero-copy">
                     <Link className="hero-badge" href={latestRelease.href}>
                        <span className="hero-badge-version">v{latestRelease.version}</span>
                        <span>What&apos;s new in this release</span>
                        <FiArrowRight aria-hidden="true" />
                     </Link>
                     <h1 id="hero-title">
                        <span>Speak Redis.</span> <span>Cache Postgres.</span> <span className="hero-accent">Run one binary.</span>
                     </h1>
                     <p className="hero-sub">
                        An in-memory database written in Rust. Point redis-cli or any standard Redis client at it, and let the same
                        process cache your PostgreSQL SELECT results.
                     </p>
                     <div className="hero-actions">
                        <Link className="hero-button hero-button-main" href="/docs/getting-started">Get started <FiArrowRight aria-hidden="true" /></Link>
                        <Link className="hero-button" href="/docs/commands-strings"><FiCode aria-hidden="true" /> Browse commands</Link>
                        <a className="hero-button hero-button-quiet" href="https://github.com/Rana718/FyroDB"><FiGithub aria-hidden="true" /> GitHub</a>
                     </div>
                     <ul className="hero-facts" aria-label="At a glance">
                        {heroFacts.map(({ label, value }) => (
                           <li key={label}><strong>{value}</strong><span>{label}</span></li>
                        ))}
                     </ul>
                  </div>

                  <figure className="hero-term">
                     <div className="hero-term-bar" aria-hidden="true">
                        <span className="hero-term-dots"><i /><i /><i /></span>
                        <span className="hero-term-title">redis-cli -p 8000</span>
                     </div>
                     <pre>
                        <code>
                           {terminalSession.map((line, index) => (
                              // biome-ignore lint/suspicious/noArrayIndexKey: static list, never reordered
                              <span key={index} className={`hero-term-line is-${line.kind}`}>
                                 {line.kind === "shell" && <span className="hero-term-prompt">$ </span>}
                                 {line.kind === "cli" && <span className="hero-term-prompt">127.0.0.1:8000&gt; </span>}
                                 {line.text}
                                 {"\n"}
                              </span>
                           ))}
                           <span className="hero-term-line is-cli"><span className="hero-term-prompt">127.0.0.1:8000&gt; </span><span className="hero-term-cursor" aria-hidden="true" /></span>
                        </code>
                     </pre>
                     <figcaption>Commands and replies from the <Link href="/docs/cli-usage">redis-cli guide</Link>.</figcaption>
                  </figure>
               </div>

               <figure className="hero-map" aria-labelledby="hero-map-caption">
                  <div className="hero-map-head">
                     <h2 id="hero-map-caption">Two engines, one process</h2>
                     <p>Both engines run in one process on separate threads. The proxy is optional.</p>
                  </div>
                  <div className="hero-map-grid">
                     <div className="hero-map-process" aria-hidden="true"><span>fyro_db</span> one process</div>

                     <div className="hero-lane">
                        <div className="hero-node">
                           <FiTerminal aria-hidden="true" />
                           <strong>Redis clients</strong>
                           <span>redis-cli and standard SDKs</span>
                           <code>RESP2 · port 8000</code>
                        </div>
                        <i className="hero-link" aria-hidden="true" />
                        <div className="hero-node hero-engine">
                           <strong>KV engine</strong>
                           <ul className="hero-types" aria-label="Data types">
                              {dataTypes.map((type) => <li key={type}>{type}</li>)}
                           </ul>
                           <span>Cluster mode with 16,384 hash slots</span>
                        </div>
                        <i className="hero-link" aria-hidden="true" />
                        <div className="hero-node">
                           <FiHardDrive aria-hidden="true" />
                           <strong>Disk</strong>
                           <span>RDB v5 snapshots and an append-only file</span>
                        </div>
                     </div>

                     <div className="hero-lane hero-lane-proxy">
                        <div className="hero-node">
                           <FiCode aria-hidden="true" />
                           <strong>PostgreSQL drivers</strong>
                           <span>Your existing drivers and ORMs</span>
                           <code>PG wire · port 5432</code>
                        </div>
                        <i className="hero-link" aria-hidden="true" />
                        <div className="hero-node hero-engine">
                           <strong>DB cache proxy</strong>
                           <span>Serves cached SELECT results from memory. Writes and DDL drop the results for the tables they touch.</span>
                        </div>
                        <i className="hero-link" aria-hidden="true" />
                        <div className="hero-node">
                           <FiDatabase aria-hidden="true" />
                           <strong>PostgreSQL</strong>
                           <span>Cache misses go upstream, then the result is cached.</span>
                        </div>
                     </div>
                  </div>
               </figure>
            </div>
         </section>

         <div className="landing-wrap">
            <section className="landing-section" aria-labelledby="features-title">
               <header className="landing-section-head">
                  <h2 id="features-title">What you get</h2>
                  <p>A Redis-compatible server with persistence, clustering and a database cache in one process.</p>
               </header>
               <ul className="landing-features">
                  {features.map(({ href, title, text, icon: Icon }) => (
                     <li key={href}>
                        <Link href={href}>
                           <Icon aria-hidden="true" />
                           <h3>{title}</h3>
                           <p>{text}</p>
                        </Link>
                     </li>
                  ))}
               </ul>
            </section>

            <section id="benchmarks" className="landing-section" aria-labelledby="benchmarks-title">
               <header className="landing-section-head">
                  <h2 id="benchmarks-title">Benchmarks</h2>
                  <p>Three-run medians from the Go TCP suite. Throughput depends on payloads, clients and CPU budget, so compare like-for-like runs.</p>
                  <Link className="landing-text-link" href="/docs/benchmarks">Full results and method <FiArrowUpRight aria-hidden="true" /></Link>
               </header>
               <div className="landing-bench">
                  <article className="landing-card landing-native" aria-labelledby="native-title">
                     <h3 id="native-title">12 workers over loopback TCP</h3>
                     <dl>
                        <div><dt>Pipelined GET</dt><dd>49.75<span>M/s</span></dd></div>
                        <div><dt>Pipelined SET</dt><dd>44.27<span>M/s</span></dd></div>
                        <div><dt>Peak server RSS</dt><dd>1,096<span> MiB</span></dd></div>
                     </dl>
                     <p className="landing-card-note">Revision 021baed on an Intel Core i5-11400H. Server and Go client shared all twelve hardware threads.</p>
                  </article>
                  <EngineComparison />
               </div>
            </section>

            <section className="landing-section landing-resources" aria-label="Get started">
               <div className="landing-start">
                  <h2 id="start-title">Run it locally</h2>
                  <p>Start a container, then talk to it with redis-cli.</p>
                  <div className="landing-terminal">
                     <div><FiTerminal aria-hidden="true" /> Terminal</div>
                     <pre tabIndex={0} aria-label="Docker quick start commands"><code><span>$</span> docker run -d -p 127.0.0.1:8000:8000 rana718/fyrodb:latest{"\n"}<span>$</span> redis-cli -p 8000 SET hello world{"\n"}<b>OK</b>{"\n"}<span>$</span> redis-cli -p 8000 GET hello{"\n"}<b>"world"</b></code></pre>
                  </div>
               </div>
               <nav className="landing-guides" aria-labelledby="guides-title">
                  <h2 id="guides-title">Read the guides</h2>
                  <ul>
                     {guides.map(({ href, title, text, icon: Icon }) => (
                        <li key={href}>
                           <Link href={href}><Icon aria-hidden="true" /><div><h3>{title}</h3><p>{text}</p></div><FiArrowUpRight aria-hidden="true" /></Link>
                        </li>
                     ))}
                  </ul>
                  <Link className="landing-text-link" href="/docs/introduction">All documentation <FiArrowRight aria-hidden="true" /></Link>
               </nav>
            </section>

            <footer className="landing-footer">
               <span>FyroDB</span>
               <nav aria-label="Footer">
                  <Link href="/docs/introduction">Docs</Link>
                  <Link href={latestRelease.href}>Changelog</Link>
                  <a href="https://hub.docker.com/r/rana718/fyrodb">Docker Hub</a>
                  <a href="https://github.com/Rana718/FyroDB"><FiGithub aria-hidden="true" /> GitHub</a>
               </nav>
            </footer>
         </div>
      </main>
   );
}
