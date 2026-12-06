"use client";

import Link from "next/link";
import { useRouter } from "next/navigation";
import { useEffect, useMemo, useState } from "react";
import { FiArrowUpRight, FiSearch } from "react-icons/fi";
import type { DocMeta, SearchRecord } from "@/lib/docs";

type SearchDialogProps = {
   docs: DocMeta[];
   searchRecords: SearchRecord[];
   onClose: () => void;
};

/** Full-text search over every documentation page. Opened from the navbar or with ⌘K / Ctrl+K. */
export function SearchDialog({ docs, searchRecords, onClose }: SearchDialogProps) {
   const router = useRouter();
   const [query, setQuery] = useState("");
   const [activeResult, setActiveResult] = useState(0);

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
      document.getElementById(`search-result-${activeResult}`)?.scrollIntoView({ block: "nearest" });
   }, [activeResult]);

   return (
      <div
         className="fixed inset-0 z-[60] bg-black/55 p-4 pt-[10vh]"
         onMouseDown={onClose}
      >
         <div
            role="dialog" aria-modal="true" aria-label="Search documentation"
            className="mx-auto max-w-2xl overflow-hidden rounded-lg border border-border bg-bg shadow-lg"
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
                     if (event.key === "Enter" && results[activeResult]) { event.preventDefault(); router.push(`/docs/${results[activeResult].slug}`); onClose(); }
                  }}
                  role="combobox" aria-expanded="true" aria-controls="docs-search-results" aria-activedescendant={results.length ? `search-result-${activeResult}` : undefined}
                  placeholder="Search every documentation page..."
                  className="docs-search-input flex-1 rounded-lg bg-transparent px-3 py-2 text-base text-fg outline-none placeholder:text-muted"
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
                        onClick={onClose}
                        className={`group flex items-center justify-between gap-6 rounded-md px-3 py-3 hover:bg-card ${index === activeResult ? "bg-card" : ""}`}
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
   );
}
