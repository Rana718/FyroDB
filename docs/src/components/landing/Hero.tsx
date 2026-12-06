import type { CSSProperties } from "react";
import { EngineMap } from "./EngineMap";
import { HeroBackdrop } from "./HeroBackdrop";
import { HeroCopy } from "./HeroCopy";
import { HeroTerminal } from "./HeroTerminal";

/** Landing hero: copy and a terminal on top, the engine diagram below, over layered decorative backgrounds. */
export function Hero() {
   return (
      <section className="hero" aria-labelledby="hero-title">
         <HeroBackdrop />
         <div className="hero-inner landing-wrap">
            <div className="hero-top">
               <HeroCopy />
               <div className="hero-stage hero-rise" style={{ "--rise": 2 } as CSSProperties}>
                  <div className="hero-stage-back" aria-hidden="true" />
                  <span className="hero-chip hero-chip-redis" aria-hidden="true"><i />RESP2 · :8000</span>
                  <span className="hero-chip hero-chip-pg" aria-hidden="true"><i />PG wire · :5432</span>
                  <HeroTerminal />
               </div>
            </div>
            <EngineMap />
         </div>
      </section>
   );
}
