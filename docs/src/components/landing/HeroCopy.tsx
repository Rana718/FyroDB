import Link from "next/link";
import type { CSSProperties } from "react";
import { FiArrowRight, FiCode, FiGithub } from "react-icons/fi";
import { latestRelease } from "@/lib/release";
import { heroFacts } from "./heroContent";

/** Staggers the entrance of each hero block; the order is set by --rise. */
const rise = (step: number) => ({ "--rise": step }) as CSSProperties;

export function HeroCopy() {
   return (
      <div className="hero-copy">
         <Link className="hero-badge hero-rise" style={rise(0)} href={latestRelease.href}>
            <span className="hero-badge-version">v{latestRelease.version}</span>
            <span>What&apos;s new in this release</span>
            <FiArrowRight aria-hidden="true" />
         </Link>
         <h1 id="hero-title" className="hero-rise" style={rise(1)}>
            <span>Speak Redis.</span> <span>Cache Postgres.</span> <span className="hero-accent">Run one binary.</span>
         </h1>
         <p className="hero-sub hero-rise" style={rise(2)}>
            An in-memory database written in Rust. Point redis-cli or any standard Redis client at it, and let the same
            process cache your PostgreSQL SELECT results.
         </p>
         <div className="hero-actions hero-rise" style={rise(3)}>
            <Link className="hero-button hero-button-main" href="/docs/getting-started">Get started <FiArrowRight aria-hidden="true" /></Link>
            <Link className="hero-button" href="/docs/commands-strings"><FiCode aria-hidden="true" /> Browse commands</Link>
            <a className="hero-button hero-button-quiet" href="https://github.com/Rana718/FyroDB"><FiGithub aria-hidden="true" /> GitHub</a>
         </div>
         <ul className="hero-facts hero-rise" style={rise(4)} aria-label="At a glance">
            {heroFacts.map(({ label, value }) => (
               <li key={label}><strong>{value}</strong><span>{label}</span></li>
            ))}
         </ul>
      </div>
   );
}
