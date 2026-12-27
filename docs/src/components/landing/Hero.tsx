import Link from "next/link";
import { latestRelease } from "@/lib/release";
import { ShellCommand } from "./Highlight";
import { facts, REDIS_PROMPT, redisSession } from "./heroContent";

/** A redis-cli session from the docs, printed as it appears in a terminal. The cursor is the only moving part. */
function Terminal() {
  return (
    <figure className="term">
      <figcaption className="term-head">
        <span>redis-cli</span>
        <Link href="/docs/cli-usage">from the redis-cli guide</Link>
      </figcaption>
      <pre>
        <code>
          {redisSession.map((line, index) => (
            // biome-ignore lint/suspicious/noArrayIndexKey: static list, never reordered
            <span key={index} className={`term-${line.kind}`}>
              {line.kind === "shell" && <span className="term-ps">$ </span>}
              {line.kind === "prompt" && (
                <span className="term-ps">{REDIS_PROMPT}</span>
              )}
              {line.text}
              {"\n"}
            </span>
          ))}
          <span className="term-ps">{REDIS_PROMPT}</span>
          <span className="term-cursor" aria-hidden="true" />
        </code>
      </pre>
    </figure>
  );
}

export function Hero() {
  return (
    <section className="hero" aria-labelledby="hero-title">
      <div className="landing-wrap hero-grid">
        <div className="hero-copy">
          <p className="hero-release">
            <Link href={latestRelease.href}>
              v{latestRelease.version} release notes
            </Link>
          </p>
          <h1 id="hero-title">
            FyroDB is a <span className="nobreak">Redis-compatible</span>{" "}
            <span className="nobreak">in-memory</span> database written in Rust.
          </h1>
          <p className="hero-lede">
            It speaks RESP2 and RESP3 on port 8000, so <code>redis-cli</code> and standard
            Redis clients work with the documented commands. The same binary can
            also sit in front of PostgreSQL and cache <code>SELECT</code>{" "}
            results until the tables behind them change.
          </p>
          <div className="hero-actions">
            <Link className="btn btn-solid" href="/docs/getting-started">
              Get started
            </Link>
            <Link className="btn" href="/docs/compatibility">
              What differs from Redis
            </Link>
          </div>
          <div className="hero-install">
            <span>Run it</span>
            <code>
              <ShellCommand command="docker run -d --name fyrodb -p 8000:8000 rana718/fyrodb:latest" />
            </code>
          </div>
        </div>
        <Terminal />
      </div>

      <div className="landing-wrap">
        <dl className="facts" aria-label="FyroDB at a glance">
          {facts.map(({ term, value, detail, href }) => (
            <div key={term}>
              <dt>
                <Link href={href}>{term}</Link>
              </dt>
              <dd>
                <strong>{value}</strong>
                <span>{detail}</span>
              </dd>
            </div>
          ))}
        </dl>
      </div>
    </section>
  );
}
