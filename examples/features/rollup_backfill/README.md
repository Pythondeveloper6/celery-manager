# Run rollup and `rollup-backfill`

Every final status change also updates one row per minute, task and status
in `task_run_rollups`, in the same transaction. Metrics, the Insights
overview and the `failure_rate` alert read that table instead of scanning
`task_runs`, but only for a window the rollup fully covers. After an upgrade
it starts at the migration, so older history needs `rollup-backfill`.

`demo.py seed` writes 600 finished runs dated one to six days ago, as an older
version would have left them; `demo.py` prints where the 7-day Insights
overview was computed from.

## Run it

From this directory, with celery-manager and `httpx` installed:

```shell
python demo.py seed
python demo.py
celery-manager rollup-backfill --config demo:config --days 7
python demo.py
celery-manager rollup-backfill --config demo:config --days 7
```

No broker is needed.

## What to look at

- Before the backfill: `source=rows`. The window starts before the rollup
  did, so the overview reads the runs, as before (bounded to the newest
  50,000).
- `rollup-backfill` prints how many rollup rows it rebuilt from how many
  finished runs, and the window (`--days` back to where the live writers took
  over).
- After it: `source=rollup`, the same run count and success rate, and a
  `runtime_p95` that differs a little: percentiles from the rollup are
  estimated from its runtime histogram (edges 0.1 s to 3600 s), not computed
  from every run.
- Running the backfill again gives the same rows: the window is deleted and
  rebuilt in one transaction, so it is safe to repeat or to run after a
  partial failure. Runs without `finished_at` cannot be placed in a minute and
  are left out.
- On a database that has not been migrated it stops with an error asking you
  to run `celery-manager migrate` first.

Reference: [Insights](../../../docs/insights.md) and
[Large run tables](../../../docs/production.md#large-run-tables).
