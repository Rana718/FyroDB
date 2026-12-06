import { FiCode, FiDatabase, FiHardDrive, FiTerminal } from "react-icons/fi";
import { dataTypes } from "./heroContent";

/** Diagram of the two lanes through one fyro_db process: Redis clients to the KV engine, PostgreSQL drivers to the cache proxy. */
export function EngineMap() {
   return (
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
   );
}
