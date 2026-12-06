"use client";

import Image from "next/image";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { useTheme } from "next-themes";
import { useEffect, useRef, useState } from "react";
import { FaGithub } from "react-icons/fa";
import { FiArrowUpRight, FiBookOpen, FiMoon, FiSearch, FiStar, FiSun } from "react-icons/fi";
import { SearchDialog } from "@/components/SearchDialog";
import type { DocMeta, SearchRecord } from "@/lib/docs";

const REPO_URL = "https://github.com/Rana718/FyroDB";
const REPO_API = "https://api.github.com/repos/Rana718/FyroDB";

/** Star count of the GitHub repository in compact notation, or null until it loads. */
function useGitHubStars() {
   const [stars, setStars] = useState<string | null>(null);
   useEffect(() => {
      fetch(REPO_API)
         .then((r) => (r.ok ? r.json() : null))
         .then(
            (data) =>
               data?.stargazers_count != null &&
               setStars(new Intl.NumberFormat("en", { notation: "compact" }).format(data.stargazers_count)),
         )
         .catch(() => undefined);
   }, []);
   return stars;
}

function ThemeToggle() {
   const { resolvedTheme, setTheme } = useTheme();
   const [mounted, setMounted] = useState(false);
   useEffect(() => setMounted(true), []);

   // The theme is unknown on the server, so render a placeholder of the same size until mount.
   if (!mounted) return <span className="site-icon-button" aria-hidden="true" />;
   const dark = resolvedTheme === "dark";
   return (
      <button
         type="button"
         onClick={() => setTheme(dark ? "light" : "dark")}
         className="site-icon-button"
         aria-label={dark ? "Switch to light theme" : "Switch to dark theme"}
      >
         {dark ? <FiSun aria-hidden="true" /> : <FiMoon aria-hidden="true" />}
      </button>
   );
}

function GitHubStarButton() {
   const stars = useGitHubStars();
   return (
      <a href={REPO_URL} target="_blank" rel="noopener" className="site-github" aria-label="FyroDB on GitHub">
         <FaGithub aria-hidden="true" />
         <span className="site-github-label">
            {stars ? (
               <>
                  <FiStar aria-hidden="true" />
                  {stars} stars
               </>
            ) : (
               "GitHub"
            )}
         </span>
         <FiArrowUpRight aria-hidden="true" className="site-github-arrow" />
      </a>
   );
}

export function Navbar({ docs, searchRecords }: { docs: DocMeta[]; searchRecords: SearchRecord[] }) {
   const pathname = usePathname();
   const searchButton = useRef<HTMLButtonElement>(null);
   const [searchOpen, setSearchOpen] = useState(false);
   const docsActive = pathname.startsWith("/docs");

   useEffect(() => {
      const onKey = (event: KeyboardEvent) => {
         if ((event.metaKey || event.ctrlKey) && event.key.toLowerCase() === "k") {
            event.preventDefault();
            setSearchOpen((open) => !open);
         }
         if (event.key === "Escape") setSearchOpen(false);
      };
      window.addEventListener("keydown", onKey);
      return () => window.removeEventListener("keydown", onKey);
   }, []);

   const closeSearch = () => {
      setSearchOpen(false);
      searchButton.current?.focus();
   };

   return (
      <>
         <header className="site-header">
            <nav className="site-nav" aria-label="Main">
               <Link href="/" className="site-logo" aria-label="FyroDB home">
                  <Image src="/logo.png" alt="" width={28} height={28} className="object-contain" priority />
                  <span>Fyro<span className="site-logo-accent">DB</span></span>
               </Link>

               <Link href="/docs/introduction" className="site-nav-link" aria-current={docsActive ? "page" : undefined}>
                  <FiBookOpen aria-hidden="true" />
                  Docs
               </Link>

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
                  <GitHubStarButton />
                  <ThemeToggle />
               </div>
            </nav>
         </header>

         {searchOpen && <SearchDialog docs={docs} searchRecords={searchRecords} onClose={closeSearch} />}
      </>
   );
}
