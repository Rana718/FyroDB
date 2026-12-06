"use client";

import Link from "next/link";
import { type CSSProperties, type KeyboardEvent, useRef, useState } from "react";
import { FiDatabase, FiTerminal } from "react-icons/fi";
import { type TerminalSession, terminalSessions } from "./heroContent";

const tabIcons = { redis: FiTerminal, proxy: FiDatabase } as const;

function SessionLines({ session }: { session: TerminalSession }) {
   return (
      <code>
         {session.lines.map((line, index) => (
            <span
               // biome-ignore lint/suspicious/noArrayIndexKey: static list, never reordered
               key={index}
               className={`hero-term-line is-${line.kind}`}
               style={{ "--line": index } as CSSProperties}
            >
               {line.kind === "shell" && <span className="hero-term-prompt">$ </span>}
               {line.kind === "cli" && <span className="hero-term-prompt">{session.prompt}</span>}
               {line.text}
               {"\n"}
            </span>
         ))}
         <span className="hero-term-line is-cli" style={{ "--line": session.lines.length } as CSSProperties}>
            <span className="hero-term-prompt">{session.prompt}</span>
            <span className="hero-term-cursor" aria-hidden="true" />
         </span>
      </code>
   );
}

/** Terminal window with one tab per documented session: the Redis protocol and the PostgreSQL cache proxy. */
export function HeroTerminal() {
   const [active, setActive] = useState(0);
   const tabs = useRef<(HTMLButtonElement | null)[]>([]);
   const session = terminalSessions[active];

   const onTabKey = (event: KeyboardEvent<HTMLDivElement>) => {
      const step = event.key === "ArrowRight" ? 1 : event.key === "ArrowLeft" ? -1 : 0;
      if (!step) return;
      event.preventDefault();
      const next = (active + step + terminalSessions.length) % terminalSessions.length;
      setActive(next);
      tabs.current[next]?.focus();
   };

   return (
      <figure className="hero-term">
         <div className="hero-term-window">
            <div className="hero-term-bar">
               <span className="hero-term-dots" aria-hidden="true"><i /><i /><i /></span>
               <div className="hero-term-tabs" role="tablist" aria-label="Example sessions" onKeyDown={onTabKey}>
                  {terminalSessions.map((item, index) => {
                     const Icon = tabIcons[item.id as keyof typeof tabIcons] ?? FiTerminal;
                     const selected = index === active;
                     return (
                        <button
                           key={item.id}
                           ref={(node) => { tabs.current[index] = node; }}
                           type="button"
                           role="tab"
                           id={`hero-tab-${item.id}`}
                           aria-selected={selected}
                           aria-controls={`hero-panel-${item.id}`}
                           tabIndex={selected ? 0 : -1}
                           className="hero-term-tab"
                           onClick={() => setActive(index)}
                        >
                           <Icon aria-hidden="true" />
                           {item.tab}
                        </button>
                     );
                  })}
               </div>
               <span className="hero-term-title" aria-hidden="true">{session.title}</span>
            </div>
            {/* Every panel stays in the grid so the window keeps the height of the longest session when tabs switch. */}
            <div className="hero-term-screens">
               {terminalSessions.map((item, index) => (
                  <pre
                     key={item.id}
                     id={`hero-panel-${item.id}`}
                     role="tabpanel"
                     aria-labelledby={`hero-tab-${item.id}`}
                     tabIndex={index === active ? 0 : -1}
                     className={index === active ? "is-active" : undefined}
                     aria-hidden={index !== active}
                  >
                     <SessionLines session={item} />
                  </pre>
               ))}
            </div>
         </div>
         <figcaption>
            Commands from the <Link href={session.source.href}>{session.source.label}</Link>.
         </figcaption>
      </figure>
   );
}
