# Reconciler

Celery events are not stored by the broker: a run whose `task-succeeded` was
sent while `celery-manager events` was down stays `started`. The reconciler
looks such runs up in the result backend and applies what it finds. Since
0.3.0b3 it runs by default as a thread of the listener
(`reconcile_interval_seconds=60`); `celery-manager reconcile --once` runs one
pass by hand.

`demo.py` spells out the defaults and seeds two runs that have been `started`
for ten minutes: one whose result is in the backend, one with no outcome
anywhere.

## Run it

From this directory, with celery-manager installed:

```shell
python demo.py
celery-manager reconcile --config demo:config --once
python demo.py show
celery-manager reconcile --config demo:config --once
```

No broker is needed. The result backend is a SQLite file
(`db+sqlite:///reconciler_results.db`, Celery's database backend).

## What to look at

- First pass: `checked 2, from result backend 1, marked lost 0, skipped by backoff 0.`
- `show`: the first run is `succeeded` with `status_source=backend` and its
  result; the second is still `started` with `reconcile_checks=1`. It is not
  marked `lost`: that needs every recently seen worker to answer and a Redis
  broker whose unacknowledged set can be read.
- Second pass: `checked 0 ... skipped by backoff 1.` A run still open after a
  lookup waits `reconcile_after_seconds * 2**checks` (at most an hour) before
  the next one.
- The thread (not `--once`) also waits `reconcile_warmup_seconds` after start
  before marking anything `lost`, and needs two agreeing checks. With
  `listener_lease_seconds` set, only the lease holder runs it.
- With `cancel_grace_seconds` the same thread escalates unhonoured cooperative
  cancels (see the [cancellation example](../cancellation/)).

Reference: [Reconciling after a listener gap](../../../docs/production.md#reconciling-after-a-listener-gap).
