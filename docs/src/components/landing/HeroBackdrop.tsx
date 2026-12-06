/** Decorative layers behind the hero: ambient glows, a fading grid, and a light beam under the navbar. */
export function HeroBackdrop() {
   return (
      <div className="hero-backdrop" aria-hidden="true">
         <div className="hero-glow hero-glow-a" />
         <div className="hero-glow hero-glow-b" />
         <div className="hero-glow hero-glow-c" />
         <div className="hero-grid" />
         <div className="hero-beam" />
      </div>
   );
}
