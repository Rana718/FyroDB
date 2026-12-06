"use client";

import Image from "next/image";
import Link from "next/link";
import { usePathname, useRouter } from "next/navigation";
import { useTheme } from "next-themes";
import { useEffect, useMemo, useRef, useState } from "react";
import {
   FiArrowUpRight,
   FiBarChart2,
   FiBook,
   FiGift,
   FiMenu,
   FiMoon,
   FiSearch,
   FiSun,
   FiX,
   FiZap,
} from "react-icons/fi";
import { FaGithub } from "react-icons/fa";
import type { DocMeta, SearchRecord } from "@/lib/docs";
import { latestRelease } from "@/lib/release";

const navLinks = [
   { href: "/docs/getting-started",    label: "Get started", icon: FiZap       },
   { href: "/docs/commands-strings",   label: "Commands",    icon: FiBook      },
   { href: "/docs/benchmarks",         label: "Benchmarks",  icon: FiBarChart2 },
   { href: latestRelease.href,         label: "What's New",  icon: FiGift      },
];

function isLinkActive(href: string, pathname: string) {
   if (href === "/docs/commands-strings") return pathname.startsWith("/docs/commands");
   // Every changelog page counts as "What's New", not only the latest one.
   if (href === latestRelease.href) return pathname.startsWith("/docs/changelog");
   return pathname === href || pathname.startsWith(`${href}/`);
}

export function Navbar({ docs, searchRecords }: { docs: DocMeta[]; searchRecords: SearchRecord[] }) {
   const router = useRouter();
   const searchButton = useRef<HTMLButtonElement>(null);
   const [activeResult, setActiveResult] = useState(0);
   const pathname = usePathname();
   const { resolvedTheme, setTheme } = useTheme();
   const [mounted, setMounted] = useState(false);
   const [searchOpen, setSearchOpen] = useState(false);
   const [menuOpen, setMenuOpen] = useState(false);
   const [query, setQuery] = useState("");
   const [stars, setStars] = useState<string | null>(null);

   // Close mobile menu on route change
   useEffect(() => { setMenuOpen(false); }, [pathname]);

   const results = useMemo(() => {
      const terms = query.toLowerCase().trim().split(/\s+/).filter(Boolean);
      if (!terms.length) return docs.slice(0, 8).map((doc) => ({ ...doc, heading: "", text: doc.description }));
      return searchRecords.map((record) => {
         const title = record.title.toLowerCase();
         const heading = record.heading.toLowerCase();
         const text = record.text.toLowerCase();
         if (!terms.every((term) => `${title} ${heading} ${text}`.includes(term))) return null;
         const score = terms.reduce((sum, term) => sum + (title.includes(term) ? 8 : 0) + (heading.includes(term) ? 5 : 0) + (text.includes(term) ? 1 : 0), 0);
         const first = text.indexOf(terms[0]);
         const snippet = first < 0 ? record.text.slice(0, 160) : record.text.slice(Math.max(0, first - 60), first + 140);
         return { ...record, snippet, score };
      }).filter((item) => item !== null).sort((a, b) => b.score - a.score).slice(0, 12);
   }, [docs, searchRecords, query]);

   useEffect(() => {
      if (searchOpen) document.getElementById(`search-result-${activeResult}`)?.scrollIntoView({ block: "nearest" });
   }, [activeResult, searchOpen]);

   useEffect(() => setMounted(true), []);
   useEffect(() => {
      const onKey = (event: KeyboardEvent) => {
         if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
            event.preventDefault();
            setSearchOpen((open) => !open);
         }
         if (event.key === "Escape") {
            setSearchOpen(false);
            setMenuOpen(false);
         }
      };
      window.addEventListener("keydown", onKey);
      fetch("https://api.github.com/repos/Rana718/FyroDB")
         .then((r) => (r.ok ? r.json() : null))
         .then(
            (data) =>
               data?.stargazers_count != null &&
               setStars(
                  new Intl.NumberFormat("en", { notation: "compact" }).format(
                     data.stargazers_count,
                  ),
               ),
         )
         .catch(() => undefined);
      return () => window.removeEventListener("keydown", onKey);
   }, []);

   const closeSearch = () => {
      setSearchOpen(false);
      setQuery("");
      setActiveResult(0);
      searchButton.current?.focus();
   };

   return (
      <>
         <header className="site-header">
            <nav className="site-nav" aria-label="Main">
               <Link href="/" className="site-logo" aria-label="FyroDB home">
                  <Image src="/logo.png" alt="" width={30} height={30} className="object-contain" priority />
                  <span>Fyro<span className="site-logo-accent">DB</span></span>
               </Link>

               <span className="site-nav-divider" aria-hidden="true" />

               <div className="site-nav-links">
                  {navLinks.map(({ href, label, icon: Icon }) => {
                     const active = isLinkActive(href, pathname);
                     return (
                        <Link key={href} href={href} className="site-nav-link" aria-current={active ? "page" : undefined}>
                           <Icon aria-hidden="true" />
                           {label}
                        </Link>
                     );
                  })}
               </div>

               <div className="site-nav-actions">
                  <button
                     ref={searchButton}
                     type="button"
                     onClick={() => setSearchOpen(true)}
                     className="site-search"
                     aria-label="Search documentation"
                  >
                     <FiSearch aria-hidden="true" />
                     <span className="site-search-label">Search docs</span>
                     <kbd>⌘ K</kbd>
                  </button>

                  <a
                     href="https://github.com/Rana718/FyroDB"
                     target="_blank"
                     rel="noopener"
                     className="site-icon-button site-github"
                     aria-label="FyroDB on GitHub"
                  >
                     <FaGithub aria-hidden="true" />
                     <span className="site-github-label">{stars ? `${stars} stars` : "GitHub"}</span>
                     <FiArrowUpRight aria-hidden="true" className="site-github-arrow" />
                  </a>

                  {mounted ? (
                     <button
                        type="button"
                        onClick={() => setTheme(resolvedTheme === "dark" ? "light" : "dark")}
                        className="site-icon-button"
                        aria-label={resolvedTheme === "dark" ? "Switch to light theme" : "Switch to dark theme"}
                     >
                        {resolvedTheme === "dark" ? <FiSun aria-hidden="true" /> : <FiMoon aria-hidden="true" />}
                     </button>
                  ) : (
                     <span className="site-icon-button" aria-hidden="true" />
                  )}

                  <button
                     type="button"
                     onClick={() => setMenuOpen((o) => !o)}
                     className="site-icon-button site-menu-button"
                     aria-label={menuOpen ? "Close menu" : "Open menu"}
                     aria-expanded={menuOpen}
                     aria-controls="site-mobile-menu"
                  >
                     {menuOpen ? <FiX aria-hidden="true" /> : <FiMenu aria-hidden="true" />}
                  </button>
               </div>
            </nav>

            {menuOpen && (
               <div id="site-mobile-menu" className="site-mobile-menu">
                  {navLinks.map(({ href, label, icon: Icon }) => {
                     const active = isLinkActive(href, pathname);
                     return (
                        <Link
                           key={href}
                           href={href}
                           onClick={() => setMenuOpen(false)}
                           className="site-mobile-link"
                           aria-current={active ? "page" : undefined}
                        >
                           <Icon aria-hidden="true" />
                           {label}
                        </Link>
                     );
                  })}
               </div>
            )}
         </header>

         {/* Search modal */}
         {searchOpen && (
            <div
               className="fixed inset-0 z-[60] bg-black/50 p-4 pt-[10vh] backdrop-blur-sm"
               onMouseDown={closeSearch}
            >
               <div
                  role="dialog" aria-modal="true" aria-label="Search documentation"
                  className="mx-auto max-w-2xl overflow-hidden rounded-xl border border-border bg-bg shadow-2xl"
                  onMouseDown={(e) => e.stopPropagation()}
               >
                  <div className="flex items-center gap-3 border-b border-border px-5 py-4">
                     <FiSearch className="text-muted" />
                     <input
                        autoFocus
                        value={query}
                        onChange={(e) => { setQuery(e.target.value); setActiveResult(0); }}
                        onKeyDown={(event) => {
                           if (event.key === "ArrowDown" && results.length) { event.preventDefault(); setActiveResult((i) => (i + 1) % results.length); }
                           if (event.key === "ArrowUp" && results.length) { event.preventDefault(); setActiveResult((i) => (i + results.length - 1) % results.length); }
                           if (event.key === "Enter" && results[activeResult]) { event.preventDefault(); router.push(`/docs/${results[activeResult].slug}`); closeSearch(); }
                        }}
                        role="combobox" aria-expanded="true" aria-controls="docs-search-results" aria-activedescendant={results.length ? `search-result-${activeResult}` : undefined}
                        placeholder="Search every documentation page..."
                        className="flex-1 bg-transparent text-base text-fg outline-none placeholder:text-muted"
                     />
                     <kbd className="rounded border border-border px-2 py-1 text-xs text-muted">ESC</kbd>
                  </div>
                  <div id="docs-search-results" role="listbox" className="max-h-[55vh] overflow-y-auto p-2">
                     {results.length ? (
                        results.map((doc, index) => (
                           <Link
                              key={`${doc.slug}-${doc.heading}`}
                              id={`search-result-${index}`} role="option" aria-selected={index === activeResult}
                              href={`/docs/${doc.slug}`}
                              onClick={closeSearch}
                              className={`group flex items-center justify-between gap-6 rounded-lg px-3 py-3 hover:bg-card ${index === activeResult ? "bg-card" : ""}`}
                           >
                              <span>
                                 <span className="block text-sm font-medium text-fg group-hover:text-primary">
                                    {doc.title}{doc.heading && ` · ${doc.heading}`}
                                 </span>
                                 <span className="mt-0.5 block text-xs text-muted">
                                    {"snippet" in doc ? doc.snippet : doc.text}
                                 </span>
                              </span>
                              <FiArrowUpRight className="shrink-0 text-muted" />
                           </Link>
                        ))
                     ) : (
                        <p className="px-3 py-8 text-center text-sm text-muted">
                           No documentation matched "{query}".
                        </p>
                     )}
                  </div>
               </div>
            </div>
         )}
      </>
   );
}
