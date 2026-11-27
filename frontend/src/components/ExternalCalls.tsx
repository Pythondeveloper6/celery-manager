import { useCallback, useEffect, useState } from "react";
import { getExternalCalls, type ExternalOverview } from "../api/analytics";
import { formatPercent } from "../lib/insights";

function ms(value: number | null): string {
  if (value === null) return "\u2014";
  return value >= 1000 ? `${(value / 1000).toFixed(value >= 10000 ? 0 : 1)} s` : `${Math.round(value)} ms`;
}

/** Outbound calls per target over the last 24 hours, for the Insights page.
 *  Only runs that use celery_manager.contrib.http record calls. */
export function ExternalCallsSection({ hours = 24 }: { hours?: number }) {
  const [data, setData] = useState<ExternalOverview | null>(null);
  const [error, setError] = useState<string | null>(null);

  const load = useCallback(() => {
    setError(null);
    getExternalCalls(hours)
      .then(setData)
      .catch((err) => setError(err instanceof Error ? err.message : "Couldn't load the outbound calls."));
  }, [hours]);

  useEffect(() => {
    setData(null);
    load();
  }, [load]);

  let body;
  if (error) {
    body = (
      <div className="cm-stack">
        <p className="cm-error" role="alert">
          {error}
        </p>
        <button type="button" className="cm-btn cm-btn-outline" onClick={load}>
          Try again
        </button>
      </div>
    );
  } else if (!data) {
    body = (
      <p className="cm-loading">
        <span className="cm-live-dot" aria-hidden="true" />
        Loading outbound calls&hellip;
      </p>
    );
  } else if (data.targets.length === 0) {
    body = <p className="cm-chart-summary">No outbound calls recorded in the last {data.hours} hours.</p>;
  } else {
    body = (
      <div className="cm-table-scroll">
        <table className="cm-table">
          <thead>
            <tr>
              <th scope="col">Target</th>
              <th scope="col">Calls</th>
              <th scope="col">Errors</th>
              <th scope="col">Error rate</th>
              <th scope="col">429s</th>
              <th scope="col">p50</th>
              <th scope="col">p95</th>
              <th scope="col">Slowest</th>
            </tr>
          </thead>
          <tbody>
            {data.targets.map((t) => (
              <tr key={t.target}>
                <th scope="row" className="cm-exec-code">{t.target}</th>
                <td>{t.calls.toLocaleString()}</td>
                <td>{t.errors.toLocaleString()}</td>
                <td>{formatPercent(t.error_rate)}</td>
                <td>{t.status_429.toLocaleString()}</td>
                <td>{ms(t.p50_ms)}</td>
                <td>{ms(t.p95_ms)}</td>
                <td>{ms(t.max_ms)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    );
  }

  return (
    <section className="cm-card cm-card-pad" aria-labelledby="cm-external-calls-heading">
      <h2 className="cm-card-title" id="cm-external-calls-heading">
        Outbound calls
      </h2>
      <p className="cm-chart-summary">Per target over the last {hours} hours, from tasks that use the recorded HTTP client.</p>
      {body}
    </section>
  );
}
