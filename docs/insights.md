# Insights

The **Insights** page answers "how are my tasks doing?" without leaving the
dashboard. The trends are read from a per-minute rollup of finished runs
that the listener and workers keep current; the failure groups and the task
page are computed from the run history when you open them.

## Trends

![Insights trends: KPIs, runs by status and runtime charts](assets/screenshots/insights-light.png){ .cm-shot .cm-only-light }
![Insights trends: KPIs, runs by status and runtime charts](assets/screenshots/insights-dark.png){ .cm-shot .cm-only-dark }

Pick a range (1h, 24h, 7d, 30d). The page shows:

- **KPIs**: runs, success rate, p95 runtime and failures.
- **Runs by status**: stacked bars per interval, in the same colours as the
  task list.
- **Runtime**: p95 (solid) and median (dashed) per interval.
- **Busiest tasks** and **Highest failure rate** (tasks with at least 3 runs).
  Each name links to that task's page. The busiest-tasks list also shows how
  many attempts were retried in the range.

Every chart has a written summary and a "View as a table" fallback.

| Range | Interval |
|---|---|
| 1h | 5 minutes |
| 24h | 1 hour |
| 7d | 6 hours |
| 30d | 1 day |

Definitions:

- A run is placed by `started_at`, or `finished_at` if it never started.
  Queued runs with neither timestamp are not counted.
- **Success rate** is succeeded divided by (succeeded + failed). Skipped,
  revoked, retried and in-flight runs are excluded from the ratio.
- **Runtime** percentiles use finished runs (succeeded or failed) with a
  recorded runtime, linearly interpolated, and are calculated in Python so
  they behave the same on SQLite, PostgreSQL and MySQL.
- **Rollup.** Once the rollup covers the whole range, finished runs are
  counted from it, in the minute they finished, and open runs (queued,
  started, retried, lost) are read from the runs by status. Runtime
  percentiles are then estimated from the rollup's runtime histogram (edges
  0.1, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900 and 3600 seconds, interpolated
  inside a bucket), so they are close to, not equal to, the exact values. The
  overview response says `"source": "rollup"`. After an upgrade, a range that
  starts before the rollup did is computed from the runs as before
  (`"source": "rows"`) until it passes, or until
  `celery-manager rollup-backfill --days 30` fills the earlier minutes.
- A query over the runs themselves scans at most 50,000 runs (newest first).
  If a range holds more, the page says the figures cover the newest runs only
  (`truncated: true`).

## Task page

![The page for one task: KPIs, charts and recent runs](assets/screenshots/task-overview-light.png){ .cm-shot .cm-only-light }
![The page for one task: KPIs, charts and recent runs](assets/screenshots/task-overview-dark.png){ .cm-shot .cm-only-dark }

Open `/task-types/<task name>` from the task name on a run's detail page or
from the Insights lists. It shows totals, success rate, median/p95/slowest
runtime, the last success and failure, the same charts filtered to the task,
the 10 most recent runs, and its top errors.

## Outbound calls

`GET /api/analytics/external?hours=24` (1 to 720) returns, per target of the
calls recorded by [`contrib.http`](llm-usage.md#without-code-in-the-task),
the number of calls, failed calls, `429` responses, total and longest time,
and p50/p95 latency, busiest first:

```json
{"hours": 24, "targets": [{"target": "https://api.example.test", "calls": 1200, "errors": 14,
  "status_429": 3, "error_rate": 0.0117, "total_ms": 96000.0, "max_ms": 2400.0,
  "p50_ms": 80.0, "p95_ms": 410.0, "sampled_calls": 1180}]}
```

Summary rows (calls past the per-attempt cap) count in `calls`, `errors` and
`max_ms`; percentiles come from individually stored calls (`sampled_calls`).
Alert on it with the `external_error_rate` and `external_latency` [rule
kinds](alerts.md#production-rule-kinds-03).

## Failures

![Failures grouped by exception signature, with retry all in group](assets/screenshots/failures-light.png){ .cm-shot .cm-only-light }
![Failures grouped by exception signature, with retry all in group](assets/screenshots/failures-dark.png){ .cm-shot .cm-only-dark }

The **Failures** tab groups failed runs by signature: exception type, message
with volatile parts masked (numbers, UUIDs, hex ids, memory addresses, quoted
values) and the last traceback frame (`file.py:function`). So
`ConnectionError('relay 10.0.0.1:587 refused')` and `...10.0.0.2:25...` fall
into one group. Groups are sorted by count and show first and last seen,
affected tasks and an example exception.

Actions per group:

- **Open latest run** opens the most recent failed run in the group.
- **Show runs** opens the task list on the Failed tab (and the task, when only
  one is affected).
- **Retry all in group** asks for confirmation showing the number of runs,
  then retries them through `POST /api/tasks/retry-bulk`, writing one audit
  row per run. A group retries at most its 100 most recent runs.

See [REST API](rest-api.md#analytics) for the endpoints.
