# Telemetry time budget and breaker

`demo.py` shows the three settings that bound what celery-manager may cost a
task or a request:

| Setting | Default | Meaning |
|---|---|---|
| `telemetry_timeout_seconds` | `2.0` | connect, pool-wait and statement limit on the telemetry engine (writes made inside tasks and requests). Migrations, Insights queries and prune batches use the general engine and are not bounded by it |
| `telemetry_slow_seconds` | `None` (= the timeout) | a write that succeeds but takes longer counts as a breaker failure |
| `control_cache_seconds` | `5.0` | how long `@track` trusts a control read that found nothing configured for a schedule; a pause set from another process applies within this delay. `0` reads on every run |

## Run it

From this directory, with celery-manager installed:

```shell
python demo.py        # a healthy store: 6 runs, 6 rows, breaker closed
python demo.py slow   # every write counts as slow: the breaker opens
```

No broker is needed; the task runs in-process with `.apply()`.

## What to look at

- The per-driver table: what a 2-second budget becomes for PostgreSQL
  (`statement_timeout`), MySQL (socket timeouts), SQL Server and SQLite. On
  SQLite, telemetry shares the general engine.
- In `slow` mode the breaker opens during the first run (each run makes
  several writes), the task bodies keep returning, and the skipped writes are
  counted (`writes skipped: 15`). A worker exports the total as
  `celery_manager_telemetry_writes_skipped_total` and `celery-manager doctor`
  lists it.
- After `telemetry_breaker_seconds` (1 s here, default 30) one probe is let
  through; once it succeeds the breaker closes and rows are stored again.
- On a prefork worker `setup()` puts the breaker in shared memory before the
  pool forks, so every child of one worker opens it together.

Reference: [Time budget for telemetry](../../../docs/production.md#time-budget-for-telemetry).
