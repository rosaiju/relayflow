import { Link, useParams } from "react-router-dom";

import { api, type BenchModelProgress, type BenchResource, type BenchStatus } from "../api";
import { Empty, ErrorBox, Loading, StaleBanner, Stat, StatusBadge } from "../components/common";
import { ago, clock, dateTime, duration, hoursMinutes, seconds, shortId, workerLabel } from "../format";
import { usePolling } from "../usePolling";

// Benchmark progress (docs/architecture.md section 12, "Progress"). Every number is read from
// PostgreSQL via the API; the time-left estimate uses only measured per-item times and is shown
// as unknown, with the reason, when nothing has been measured yet.

export function BenchmarksPage() {
  const runs = usePolling(api.benchRuns, 3000, []);
  if (runs.loading) return <Loading label="Loading benchmark runs" />;
  if (!runs.data) return runs.error ? <ErrorBox error={runs.error} onRetry={runs.refresh} /> : null;
  return (
    <div className="page">
      <StaleBanner error={runs.stale ? runs.error : null} />
      <h1>Benchmarks</h1>
      <section className="card">
        {runs.data.length === 0 ? (
          <Empty>
            No benchmark runs yet. Start one with <code>python -m relayflow.bench submit SPEC.json</code>.
          </Empty>
        ) : (
          <ul className="run-list" data-testid="bench-runs">
            {runs.data.map((r) => (
              <li key={r.id}>
                <Link to={`/bench/${r.id}`}>
                  <StatusBadge status={r.status} />
                  <span className="run-title">{r.benchmark}</span>
                  <span className="muted mono">{shortId(r.id)}</span>
                  <span className="muted">
                    {r.steps_done}/{r.steps_total} done
                    {r.steps_failed > 0 && ` · ${r.steps_failed} failed`} · started {dateTime(r.created_at)}
                  </span>
                </Link>
              </li>
            ))}
          </ul>
        )}
      </section>
    </div>
  );
}

export function BenchmarkRunPage() {
  const { runId = "" } = useParams();
  const status = usePolling(() => api.benchRun(runId), 3000, [runId]);
  if (status.loading) return <Loading label="Loading benchmark run" />;
  if (!status.data) return status.error ? <ErrorBox error={status.error} onRetry={status.refresh} /> : null;
  const s = status.data;
  const totals = s.models.reduce(
    (acc, m) => ({
      total: acc.total + m.total,
      done: acc.done + m.done,
      failed: acc.failed + m.failed,
      remaining: acc.remaining + m.remaining,
    }),
    { total: 0, done: 0, failed: 0, remaining: 0 },
  );
  const active = s.status === "running" || s.status === "cancelling";

  return (
    <div className="page">
      <StaleBanner error={status.stale ? status.error : null} />
      <Link to="/bench" className="back">
        ← Benchmarks
      </Link>
      <div className="page-head">
        <h1 data-testid="bench-name">{s.benchmark}</h1>
        <div className="controls">
          <StatusBadge status={s.status} />
          <Link to={`/runs/${s.run_id}`}>Run details and events →</Link>
        </div>
      </div>
      <p className="muted">
        Run <span className="mono">{s.run_id}</span> · started {dateTime(s.created_at)} · elapsed{" "}
        {duration(s.created_at, s.finished_at, s.db_now)}
      </p>
      {s.error && <div className="callout callout-error">{s.error}</div>}

      <section className="stats" aria-label="Generation steps">
        <Stat label="generation steps" value={totals.total} />
        <Stat label="done" value={totals.done} tone="succeeded" />
        <Stat label="failed" value={totals.failed} tone="failed" />
        <Stat label="remaining" value={totals.remaining} tone="running" />
        <Stat
          label="estimated time left"
          value={<span data-testid="bench-eta">{etaText(s.eta_seconds, active)}</span>}
          tone="recovered"
        />
      </section>
      {totals.failed > 0 && !active && (
        <div className="callout callout-warn">
          {totals.failed} generation step{totals.failed === 1 ? "" : "s"} failed every attempt. Scoring waits for
          them; a manual retry of the run re-runs only the failed steps, then scoring.
        </div>
      )}

      <section className="card">
        <div className="card-head">
          <h2>Progress per model</h2>
        </div>
        <ModelTable models={s.models} />
      </section>

      <section className="card">
        <div className="card-head">
          <h2>GPU assignment</h2>
          <span className="muted">refreshes every 3 s</span>
        </div>
        <ResourceTable resources={s.resources} status={s} active={active} />
        <p className="hint">
          The holder is the healthy worker that registered the resource; a worker registers only after taking the
          resource&apos;s PostgreSQL advisory lock. &ldquo;Last model loaded&rdquo; is this run&apos;s latest{" "}
          <code>model_loaded</code> event on the resource; after a worker crash the model is no longer resident.
        </p>
        <p className="hint">
          Time left = remaining steps × the mean measured seconds per item of each model ÷ the holder&apos;s slots,
          per resource; the run&apos;s estimate is the slowest resource. It assumes the remaining items take as long as
          the finished ones and excludes model loads not yet seen, retries and the score step. An item&apos;s measured
          time includes the model load it triggered, so the estimate runs high while a model has only a few results.
          It stays unknown until every model with work left has at least one stored result.
        </p>
      </section>

      <section className="card">
        <div className="card-head">
          <h2>Score step</h2>
          {s.score_step && <StatusBadge status={s.score_step.status} />}
        </div>
        {s.score_step?.last_error && <div className="callout callout-error">{s.score_step.last_error}</div>}
        <p className="muted">Runs after every generation step has succeeded.</p>
      </section>
    </div>
  );
}

function etaText(eta: number | null, active: boolean): string {
  if (!active) return "—";
  if (eta === null) return "unknown";
  return eta === 0 ? "generation done" : hoursMinutes(eta);
}

function ModelTable({ models }: { models: BenchModelProgress[] }) {
  return (
    <div className="table-scroll">
      <table className="table" data-testid="bench-models">
        <thead>
          <tr>
            <th>Model</th>
            <th>Resource</th>
            <th>Progress</th>
            <th>Done</th>
            <th>Failed</th>
            <th>Running</th>
            <th>Remaining</th>
            <th>Mean s / item</th>
            <th>Scores</th>
          </tr>
        </thead>
        <tbody>
          {models.map((m) => (
            <tr key={m.model} data-testid={`bench-model-${m.model}`}>
              <td>
                <strong>{m.model}</strong>
              </td>
              <td className="mono">{m.resource}</td>
              <td>
                <StackedBar model={m} />
                <span className="muted small">
                  {m.done}/{m.total}
                </span>
              </td>
              <td data-testid="done">{m.done}</td>
              <td data-testid="failed" className={m.failed > 0 ? "text-failed" : ""}>
                {m.failed}
              </td>
              <td>{m.running}</td>
              <td data-testid="remaining">{m.remaining}</td>
              <td title={`mean of ${m.results_stored} stored result(s)`}>
                {m.mean_wall_seconds === null ? "—" : seconds(m.mean_wall_seconds)}
              </td>
              <td className="small">
                {Object.keys(m.scores).length === 0
                  ? "—"
                  : Object.entries(m.scores)
                      .map(([k, n]) => `${k.toLowerCase().replace("_", " ")} ${n}`)
                      .join(" · ")}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

function StackedBar({ model: m }: { model: BenchModelProgress }) {
  const pct = (n: number) => (m.total > 0 ? `${(100 * n) / m.total}%` : "0%");
  return (
    <div
      className="progress progress-stacked"
      role="img"
      aria-label={`${m.done} done, ${m.failed} failed, ${m.running} running of ${m.total}`}
    >
      <div style={{ width: pct(m.done) }} />
      <div className="seg-failed" style={{ width: pct(m.failed) }} />
      <div className="seg-running" style={{ width: pct(m.running) }} />
    </div>
  );
}

function ResourceTable({
  resources,
  status,
  active,
}: {
  resources: BenchResource[];
  status: BenchStatus;
  active: boolean;
}) {
  return (
    <div className="table-scroll">
      <table className="table" data-testid="bench-resources">
        <thead>
          <tr>
            <th>Resource</th>
            <th>Held by</th>
            <th>Last model loaded</th>
            <th>Running now</th>
            <th>Time left</th>
          </tr>
        </thead>
        <tbody>
          {resources.map((r) => (
            <tr key={r.resource} data-testid={`bench-resource-${r.resource}`}>
              <td>
                <strong className="mono">{r.resource}</strong>
                <div className="muted small">{r.models.join(", ")}</div>
              </td>
              <td data-testid="holder">
                {r.worker ? (
                  <>
                    <StatusBadge status="healthy" /> {r.worker.name}
                    <div className="muted small">
                      {r.worker.concurrency} slot{r.worker.concurrency === 1 ? "" : "s"} ·{" "}
                      <span className="mono">{workerLabel(r.worker.id)}</span>
                    </div>
                  </>
                ) : (
                  <span className="muted">no healthy worker</span>
                )}
              </td>
              <td>
                {r.last_model_loaded ? (
                  <>
                    <strong>{r.last_model_loaded.model}</strong>
                    <div className="muted small">
                      at {clock(r.last_model_loaded.at)} ({seconds(ago(r.last_model_loaded.at, status.db_now))} ago),
                      load took {seconds(r.last_model_loaded.seconds)}
                    </div>
                  </>
                ) : (
                  <span className="muted">none yet</span>
                )}
              </td>
              <td>
                {r.running.length === 0 ? (
                  <span className="muted">—</span>
                ) : (
                  <ul className="plain-list">
                    {r.running.map((x) => (
                      <li key={`${x.model}/${x.item_id}`} className="small">
                        <span className="mono">{x.item_id}</span> · {x.model} · attempt {x.attempt_number} ·{" "}
                        {seconds(ago(x.started_at, status.db_now))}
                      </li>
                    ))}
                  </ul>
                )}
              </td>
              <td data-testid="resource-eta">
                {etaText(r.eta_seconds, active)}
                {active && <div className="muted small">{r.eta_basis}</div>}
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
