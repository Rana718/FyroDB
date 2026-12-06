// Normal Go TCP suite, November 16, 2026. Three-run medians in millions of operations per second.
const results = [
  { engine: "FyroDB", get: 24.39, set: 20.09 },
  { engine: "Dragonfly", get: 0.99, set: 0.83 },
  { engine: "Redis", get: 2.65, set: 1.54 },
];

export function EngineComparison() {
  return (
    <section className="engine-comparison" aria-labelledby="compare-title">
      <h3 id="compare-title">One core against other engines</h3>
      <div className="go-results-scroll">
        <table className="go-results">
          <caption>Millions of operations per second, Go TCP suite</caption>
          <thead>
            <tr>
              <th scope="col">Engine</th>
              <th scope="col">GET</th>
              <th scope="col">SET</th>
            </tr>
          </thead>
          <tbody>
            {results.map(({ engine, get, set }) => (
              <tr
                key={engine}
                className={engine === "FyroDB" ? "is-self" : undefined}
              >
                <th scope="row">{engine}</th>
                <td>{get.toFixed(2)}</td>
                <td>{set.toFixed(2)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}
