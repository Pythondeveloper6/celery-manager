# Cooperative cancel and escalation

`demo.py` tracks every task through the `TrackedTask` base class
(`task_cls="celery_manager.task:TrackedTask"`) and shows:

- `reports.rebuild` stops when `report_progress()` returns `True` and returns
  normally; the run is recorded as `cancelled`, not `succeeded`.
- `shop.sync_catalog` is declared with `autoretry_for=(Exception,)` and calls
  `raise_if_cancelled()`. The cancel is final: `retries=0`, because
  `TaskCancelled` derives from Celery's `Ignore`. Its broad `except Exception`
  re-raises `TaskCancelled` first, as any broad handler must.
- A second cooperative cancel of a finished run is refused with `409`.
- `cancel_grace_seconds=60`: a run whose cancel was asked 90 seconds ago and
  that is still `started` is revoked by `escalate_cancels()` (the reconciler
  step), and terminated with `SIGTERM` once the grace has passed again.

## Run it

From this directory, with celery-manager installed:

```shell
python demo.py
```

The tasks run on a thread with `.apply()` against `cancellation.db`; the
revokes go to Celery's in-memory transport. No broker is needed.

## With a real worker

```shell
celery -A demo worker -E --pool=threads
celery-manager events --config demo:config   # runs the reconciler, which escalates
```

with `CM_EXAMPLE_BROKER_URL` set to a real broker (for example
`redis://127.0.0.1:6379/0`) in every process. Start `reports.rebuild` from a dashboard on that
database, then
`POST /api/tasks/{id}/cancel?mode=cooperative`. The task detail shows when the
task saw the request (`cancel_seen_at`).

## What to look at

- `status=cancelled` for both runs and `cancel_seen_at set=True`.
- `refused (409)` for the finished run. A cooperative cancel of a `queued`
  run is accepted and also stores a revoke.
- Escalation sends one revoke, then one terminate, then nothing.

Guide: [Cancelling runs](../../../docs/cancellation.md).
