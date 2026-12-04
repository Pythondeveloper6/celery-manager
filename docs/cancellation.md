---
title: Cancelling runs
---

# Cancelling runs

There are three ways to stop a run, from gentlest to most forceful. This page
explains when to use which, what is recorded, and how a cooperative cancel that
the task ignores is escalated. The code side (the calls a task makes) is under
[Cooperative cancel](decorator.md#cooperative-cancel); how revokes survive a
worker restart is under [Durable revokes](workers.md#durable-revokes).

## The three modes

`POST /api/tasks/{id}/cancel?mode=...` (operator, scope `tasks:cancel`):

| Mode | What happens | Use it for |
|---|---|---|
| `cooperative` | Only sets a flag on the run. The task stops itself at its next check and can clean up first. | Long loops, imports and exports that can stop between items |
| `revoke` (default) | A queued run never starts. A run already executing keeps going. | Work that has not started yet |
| `terminate` | Revokes and signals the process executing it: `SIGTERM` (default), `SIGUSR1` (Celery's soft time limit) or `SIGKILL` (admin only). | A run that must stop now, accepting it stops mid-step |

`terminate=true` is the older spelling of `mode=terminate`. Every mode writes
an audit row; `revoke` and `terminate` also store the revoke, so a worker that
restarts is told again.

## Cooperative cancel

The task reads the flag through `report_progress()` (its return value),
`cancel_requested()` or `raise_if_cancelled()`. `cancel_requested()` reads the
database at most every `cancel_check_interval_seconds` (2) per run;
`report_progress()` reads it from the row it writes anyway, so a task that
reports progress pays nothing extra. A read that fails answers "not
cancelled" and never fails the task.

The first time the task sees the flag, `cancel_seen_at` is stamped on the run
and shown in the task detail. That answers the question "did the task get my
request?": a cancel with no `cancel_seen_at` after a while means the body is
not reaching a check (a long blocking call, or a task that never checks).

The run is recorded as `cancelled` when it:

- raises `TaskCancelled` (from `raise_if_cancelled()`), or
- returns normally after it saw the flag, as in
  `if report_progress(i, n): break`.

### The cancel is final

`TaskCancelled` derives from Celery's `Ignore`, so a task declared with
`autoretry_for=(Exception,)` does not retry a cancel, whether it is tracked by
`@track` or by the `TrackedTask` base class. Two consequences to check in
your code:

- `TaskCancelled` is still an `Exception`. A broad `except Exception:` in the
  body catches it too; put `except TaskCancelled: raise` before it.
- The result backend gets `REVOKED` before the run stops, so a caller blocked
  on `AsyncResult.get()` gets `TaskRevokedError`, and a chord with a cancelled
  member errors instead of waiting for ever. A run that returned normally after
  seeing the flag is still stored as `SUCCESS` by Celery; only celery-manager
  records it as `cancelled`.

### The 409 rule

A cooperative cancel of a run that has already finished (`succeeded`,
`failed`, `cancelled`, `revoked`, `skipped`, `interrupted` or `lost`) answers
`409` with the run's status: there is nothing left to stop, and a flag set on a
finished row would be misleading. Treat the `409` as "already done", not as an
error to retry.

A cooperative cancel of a `queued` run is accepted and also stores a revoke, so
the worker drops the message when it is delivered instead of starting a body
only to have it stop at the first check.

A run recorded from an external observation (`external:` ids) cannot be
cancelled through Celery at all (`409`); it belongs to the host application.

## Escalating a cancel the task ignores

Set `cancel_grace_seconds` to give cooperative cancels a deadline:

```python
CeleryManagerConfig(cancel_grace_seconds=300)
```

The reconciler (a thread of `celery-manager events`, on by default) then
checks open runs that were asked to stop:

| Time since the cooperative cancel | Action |
|---|---|
| less than the grace | nothing: the task may still stop on its own |
| the grace | revoke (stored, audited as the escalation actor) |
| the grace, again, after that revoke | terminate with `SIGTERM` |

Only runs still `queued`, `received`, `started` or `retried` are escalated,
and each step is sent once. The default, `None`, never escalates. Pick a grace
longer than the longest step between two checks in your slowest task, or the
escalation will interrupt work that was about to stop cleanly. With
`listener_lease_seconds` set, only the lease holder escalates.

## Several runs at once

`POST /api/tasks/cancel-bulk` cancels by ids or by a filter (task name,
status, initiator, dates) with a dry run first; see
[Queues, purge and bulk cancel](queues.md).

## Example

[`examples/features/cancellation/`](https://github.com/Pythondeveloper6/celery-manager/tree/main/examples/features/cancellation)
runs a loop-style and a raise-style task (with `autoretry_for` on a
`TrackedTask` base) to `cancelled`, shows the `409` for a finished run, and
walks the escalation of a cancel that was never honoured.
