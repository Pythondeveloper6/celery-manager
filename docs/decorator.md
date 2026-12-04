# Task tracking and the `@track` decorator

To track every task without adding a decorator to each module, create the
Celery app with `task_cls="celery_manager.task:TrackedTask"` and call
`celery_manager.setup(config)` in each worker process. Set `track_tasks` or
`track_exclude` in `CeleryManagerConfig` to include or exclude task names
using glob patterns. A task that also uses `@track(...)` keeps its per-task
options and is wrapped once. Run `celery-manager doctor` to see scheduled
tasks that have neither tracking path.

Apply `celery_manager.decorator.track()` above `@app.task` to opt a task
into three things:

1. **Schedule control** — if someone pauses/cancels a specific future run
   from the dashboard, or pauses the whole schedule, this decorator is what
   makes the task actually skip its body instead of executing.
2. **Log capture** — `logging` output produced during the task is captured
   and shown on the task's detail page, not just the traceback on failure.
   See [What "log capture" actually captures](#what-log-capture-actually-captures)
   — `print()` is included in a real worker, but for a reason that is worth
   knowing.
3. **Visibility while the task is still running** — the decorator records a
   `started` row *before* it calls your function, so an in-flight task is
   visible even with no events-listener process running, and
   [`report_progress()`](progress.md) has a row to write to. See
   [The `started` row](#the-started-row-written-before-your-task-body).

```python
import celery_manager

@app.task(bind=True)
@celery_manager.track(schedule_name="send-report-every-2-hours")
def send_report(self):
    ...
```

(`from celery_manager.decorator import track` also works and is equivalent —
`celery_manager.track` is just the documented public alias.)

`bind=True` is **not** required. It is used throughout these docs because a
bound task is what lets you call `self.retry()`, and because it is the more
common shape for the kind of task worth tracking — but `@track` works on an
ordinary unbound task too, and records it under its real name and task id:

```python
@app.task                       # no bind=True
@celery_manager.track()
def send_welcome_email(address):
    ...
```

Under the hood the decorator identifies the bound `Task` by type and falls
back to Celery's `current_task` when there isn't one, rather than assuming the
first positional argument is the task. That distinction matters: assuming it
meant an unbound task's first argument was silently treated as the task
object, which is how this used to fail.

This decorator only does its job in a process that has been wired with
`celery_manager.setup(config)` — see [Wiring](#wiring--the-worker-process-must-call-celery_managersetup)
below, which is the step most easily missed.

`schedule_name` should match the name you use for this schedule in the
dashboard's periodic schedules (i.e. the key under `beat_schedule` in your
Celery app's config). If omitted, it defaults to the task's registered
name — fine as long as you only have one schedule per task.

Tasks without `@track` or `TrackedTask` are still visible in the dashboard (the events
listener picks up every task automatically) but don't support
per-occurrence pause/cancel or full log capture — only the traceback
Celery already provides on failure. ([`report_progress()`](progress.md) is
the exception: it works on an undecorated task too, via
`celery.current_task`.)

## Wiring — the worker process must call `celery_manager.setup()`

`@track` needs a session factory before it can do anything, and that wiring
is **per process**. Decorated tasks execute in your **Celery worker**
process, so the worker is the process that has to be wired — not (only) the
one that builds the dashboard app.

**Call `celery_manager.setup(config)` at import time in the module that
defines your tasks**, so it runs before any task does:

```python
import celery_manager
from celery_manager.config import CeleryManagerConfig

from myproject.celery import app

celery_manager.setup(CeleryManagerConfig(
    celery_app=app,
    db_url="sqlite:///celery_manager.db",  # the same DB the dashboard reads
    secret_key="a-real-secret-in-production",
))


@app.task(bind=True)
@celery_manager.track(schedule_name="send-report-every-2-hours")
def send_report(self):
    ...
```

`setup()` does the whole per-process wiring (create the engine, ensure the
tables exist, hand the decorator a session factory) and is idempotent, so
it's safe if more than one module calls it. `create_app()` calls the same
function internally, which is why the dashboard process doesn't need a
separate `setup()` call — but the dashboard process is *not* where your
tasks run, so wiring it does nothing for the worker.

If a decorated task runs in a process that never called `setup()`, `@track`
degrades gracefully rather than raising: the task body still runs normally,
but **with no log capture, no schedule-override check, and no `task_runs`
row of its own** — meaning per-occurrence pause/cancel silently does nothing
and `report_progress()` has nowhere to write. Because that failure is
invisible from the outside, the decorator logs a one-time `WARNING`
(`celery_manager.decorator`) the first time a tracked task runs unconfigured.
If you're not seeing pause/skip or captured logs, check the worker's log for
that warning first.

## Cooperative cancel

`POST /api/tasks/{id}/cancel?mode=cooperative` only sets a flag on the run.
The task reads it with `cancel_requested()`, `raise_if_cancelled()` or the
return value of `report_progress()` and stops on its own:

- `raise_if_cancelled()` raises `TaskCancelled`. The run is recorded as
  `cancelled`, the attempt too, and the result backend (when the task has one
  and does not ignore results) gets `REVOKED`, so `AsyncResult.get()` raises
  `TaskRevokedError` and a chord with a cancelled member errors instead of
  waiting for ever. A failure to write that state is logged and ignored.
- A body that returns normally after the flag was seen (the
  `if report_progress(i, n): break` loop) is recorded as `cancelled`. Celery
  still stores the return value as `SUCCESS`.
- `TaskCancelled` derives from Celery's `Ignore`, so a task declared with
  `autoretry_for=(Exception,)` does not retry a cancel, with `@track` or with
  the `TrackedTask` base class. Through `Ignore` it is still an `Exception`:
  a body that catches `Exception` broadly swallows it, and must re-raise it
  (`except TaskCancelled: raise` before the broad handler).
- A run that has already finished is refused with `409`. A cancel of a
  `queued` run also stores a revoke, so the worker drops it when it is
  delivered (see [Durable revokes](workers.md#durable-revokes)).

A task that never checks the flag keeps running. Set
`cancel_grace_seconds` to escalate: the reconciler (next to
`celery-manager events`) revokes a run still open that long after the
request, and terminates it with `SIGTERM` after as long again. The default,
`None`, never escalates.

## The `started` row written before your task body

Before calling your function, `@track` writes (or upserts) a `task_runs` row
with `status="started"`, the task name, its args/kwargs, the schedule name,
and `started_at`. The terminal `succeeded`/`failed` row is written afterwards
as before.

This exists because the decorator used to write *only* when a task finished.
A long-running task was therefore invisible in the dashboard unless the
separate events-listener process happened to be running, and
[`report_progress()`](progress.md) had no row to write to until the run was
already over — which defeats live progress entirely.

What makes it safe:

- **Against itself.** The `started` write and the terminal write happen in
  the same thread, in sequence, around the body. The final
  `succeeded`/`failed` always lands after the `started` and therefore wins.
  There is no "late started" window inside the decorator.
- **Against the events listener.** The listener treats `started` as an
  ordinary lifecycle status it may overwrite — only `skipped` is in its
  decorator-owned guard — and every event it could apply here
  (`task-started`, `task-succeeded`, `task-failed`) is emitted by the worker
  at or after the moment this row is written. `started` is deliberately
  *not* added to that guard: doing so would stop the listener applying the
  real terminal status to a run whose decorator write failed, which is
  strictly worse.

!!! note "What a retry attempt clears"
    Celery reuses the task id across retry attempts, so there is one row for
    all of them. Attempt N+1's `started` write rewrites the status (correct
    — the row should show the attempt now in flight) and additionally
    **erases** what the previous attempt left behind: `exception`,
    `traceback`, `finished_at`, `runtime_seconds`, and all four `progress_*`
    columns. Without that, a task that failed once and then succeeded showed
    as `succeeded` with a full traceback and a stale progress bar attached,
    which is a worse lie than showing nothing. `log_output` is *not* cleared
    here — it is rewritten wholesale by whichever branch ends the attempt.

**Cost: one extra INSERT/UPDATE and commit per tracked run.** That is
accepted deliberately — it is one write against a run that is about to do
real work, and it buys visibility of every in-flight task without requiring
the events listener at all. Like every other write in this decorator, a
failure is logged and dropped: it can never change your task's outcome.

### `self.retry()` is recorded as `retried`, not `failed`

`self.retry()` raises `celery.exceptions.Retry`, which is an ordinary
`Exception` subclass — so it used to land in the decorator's failure branch
and record a run Celery considers RETRY as `failed`, with Celery's
`"Retry in 30s: RuntimeError('boom')"` message sitting in the exception
column and a finish time on a run that has not finished. It is now recorded
as `status="retried"` with `finished_at`/`runtime_seconds` left unset,
matching the `retried` status the events listener writes from
`task-retried`; the `Retry` is re-raised unchanged, so Celery's own retry
machinery is untouched.

Only `Retry` is special-cased. `Ignore` and `Reject` share its base class but
mean "this message is being dropped", which has no status in
celery-manager's vocabulary — they still fall through to `failed`, which at
least surfaces them rather than silently reclassifying them.

### Args and kwargs are stored best-effort

The decorator serializes a run's args/kwargs to JSON *before* calling your
task body, which makes the serializer a hazard: `json.dumps` is stricter than
Celery is. Celery's own JSON serializer round-trips `datetime`, `date`,
`UUID` and `Decimal`, so `send_task(kwargs={"since": datetime(...)})` is
ordinary supported usage that arrives in the worker as a real `datetime` —
and stdlib `json.dumps` raises `TypeError` on it. That exception used to
propagate out of the wrapper, marking the task FAILURE without ever running
its body: celery-manager deciding a task's outcome, which is exactly what it
must never do.

Values stdlib JSON cannot express are now stored as their `repr` inside
otherwise-valid JSON, so the shape survives (a list stays a list) and the
value stays searchable by `q=`. The trade-off: those leaves no longer
round-trip, so [retrying such a run](rest-api.md#retrying-a-run-the-listener-recorded)
re-dispatches the repr string rather than the original object. Pass explicit
`args`/`kwargs` to `control.retry_task()` when that matters.

### Hiding arguments per task

`@track(redact_args=True)` stores every positional argument as `[redacted]`,
and `@track(redact_kwargs=("token", "payload.email"))` does the same for those
keyword names or dotted paths into nested dictionaries. Those values are also
removed from the stored exception and traceback, and the run is marked
`args_redacted`. Keys matching `sensitive_keys` are always redacted; see
[Redacting arguments](production.md#redacting-arguments-results-and-errors).

## What "log capture" actually captures

`capture_logs()` attaches a `logging.StreamHandler` to the **root logger**
for the duration of the task body, and nothing else. It does not redirect
`sys.stdout` or `sys.stderr`. So what lands in `log_output` is: anything
logged through the `logging` module by your task or by any library it calls,
as long as that logger propagates to root.

`print()` is captured too in a real Celery worker — but indirectly, and it is
worth knowing why, because it stops being true in some setups. Celery's
worker sets `worker_redirect_stdouts = True` by default, which replaces
`sys.stdout`/`sys.stderr` with a proxy that writes to the `celery.redirected`
logger at `WARNING`. That propagates to root, so our handler sees it:

```
2026-08-20 12:20:59,343 WARNING celery.redirected: PRINTED-IN-WORKER
```

Two consequences:

- **`print()` is not captured outside a worker.** Under
  `task_always_eager = True` (a test, a shell, `.apply()`), nobody installs
  that redirect, so `print()` goes to the real stdout and `log_output` holds
  only the `logging` calls.
- **`print()` is not captured if you turn the redirect off.** Setting
  `worker_redirect_stdouts = False`, or raising
  `worker_redirect_stdouts_level` above the level your prints land at, takes
  it away — and celery-manager has no way to notice.

If you want output that is reliably captured in every one of those setups,
log it: `logger.info(...)` rather than `print(...)`.

!!! warning "Empty `log_output`? Check your log level."
    `capture_logs()` adds a handler but never sets a level, so the **root
    logger's** effective level still decides whether a record is created at
    all. Python's default is `WARNING`, which means a task doing
    `logger.info("...")` produces an empty `log_output` unless something
    raised the level — and a Celery worker only does that if you started it
    with a level that allows it (`celery -A app worker -l info`). Started at
    the default `WARNING`, `logger.info()` from inside your task is dropped
    before celery-manager ever sees it.

    This bites in eager mode too: running the bundled demo's tasks through
    `.apply()` in a plain shell records the run correctly but leaves
    `log_output` empty, because nothing configured logging in that process.

## How the skip/cancel check works

Each skip or cancel targets one **occurrence**: a scheduled time of one
beat entry. To know which occurrence a message is, run beat with
celery-manager's scheduler:

```bash
celery -A yourapp beat -S celery_manager.beat:Scheduler
```

(or `app.conf.beat_scheduler = "celery_manager.beat:Scheduler"`). If you
already use a custom scheduler, put the mixin in front of it:

```python
from django_celery_beat.schedulers import DatabaseScheduler
from celery_manager.beat import StampOccurrencesMixin

class Scheduler(StampOccurrencesMixin, DatabaseScheduler):
    pass
```

To change schedules from the dashboard, run
`celery_manager.beat:DatabaseScheduler` instead: the same scheduler, plus
it applies the edits (see [Editing schedules](schedules.md)). The stamped
occurrence and interval then follow the edited schedule, so skips are
matched against the runs that actually happen.

Beat then adds headers to every message it sends: `cm_schedule` (the entry
name) and `cm_occurrence` (the scheduled time of this firing, computed from
the schedule, the same value the dashboard lists), `cm_sent_at`, and
`cm_interval` for interval schedules. Set
`app.conf.celery_manager_db_url` to the dashboard database URL in beat to
record each send and enable detection of schedules that never fired.

On every call, the wrapper reads those headers and looks for an unconsumed
`ScheduleOverride` row for that entry and that occurrence:

- **crontab / solar**: the override's `target_time` must equal the
  occurrence (within 1 second, for browser rounding).
- **interval schedules**: within `eta_tolerance_seconds` (default 60, capped
  at half the interval), because beat's real firing times move by a few
  milliseconds each firing.

How late the task starts does not matter: a firing that waited an hour in
the queue is still matched to its occurrence. A message **without** the
headers (`.delay()`, `apply_async`, a dashboard retry, Celery's own retry of
a run) never consumes an override.

**Older beats (rolling upgrades).** Until the worker has seen any stamped run
(a stamped message, or a `task_runs` row with `occurrence_at` set), a message
without headers falls back to the old rule: an override whose `target_time`
is within `eta_tolerance_seconds` of *now*. This keeps skips working while
an old beat is still running. It also keeps the old weaknesses (a late
start is missed, a manual call near the target consumes the skip), and the
worker logs a warning once when it uses it. Once stamped runs exist, the
fallback switches off by itself.

### When the check cannot be read

If the database cannot be read during the check, `control_check_on_failure`
decides what happens. A WARNING is logged in every case.

| Value | Behaviour |
|---|---|
| `"run"` (default) | Run the task body (fail open). |
| `"skip_scheduled"` | Skip beat-fired runs only. Manual `.delay()` / `.apply()` calls run. |
| `"retry"` | Requeue the task after `control_check_retry_seconds` (default 30), up to `control_check_max_retries` (default 20) times, then run it. |

The old value `"skip"` is deprecated. It maps to `"skip_scheduled"` and emits a
`DeprecationWarning`.

### Missed-run detection

The same stamps let the dashboard notice a run that was due but never
sent or was sent without a worker run arriving. The
schedule page lists them under **Missed runs**, and the schedule list shows
a badge with the last 24 hours' count. Rules:

- Judging starts at the schedule's first stamped run or beat firing. If beat
  records to the dashboard database, a schedule with no firing is judged
  from when the backend sync first saw it, after one period plus grace.
- A beat firing without a matching worker run is marked **sent, never
  arrived** when this schedule has worker tracking. A missing beat firing is
  marked **never sent**.
- A run **arrived** if any `task_runs` row has its `occurrence_at`, whatever
  its status: skipped (including runs skipped by a whole-schedule pause),
  revoked and failed runs all reached the worker.
- A run is reported only `missed_run_grace_seconds` (default 300) after it
  was due.
- crontab/solar: every expected firing is recomputed from the schedule and
  compared with the stamped `occurrence_at` values (1 second tolerance).
  Interval schedules have no fixed grid, so gaps in the chain of stamped
  `beat_sent_at` times are used: after beat downtime it fires once, and the
  slots in between never went out.
- The look-back is 7 days and at most 500 missed runs are returned.

See `GET /api/schedules/{name}/missed` in the [REST API](rest-api.md). The
functions behind it, `list_missed_runs` and `missed_run_counts` in
`celery_manager.control.missed`, are pure reads.

- If a matching override exists and its `action` is `skip` or `cancel`,
  the decorator marks it `consumed`, records a `TaskRun` with
  `status="skipped"`, and returns `None` **without calling the wrapped
  function** — the task body never runs for that occurrence.
- Otherwise, if the whole schedule is paused (`PeriodicSchedule.paused_at`
  is set, via `POST /api/schedules/{name}/pause` or
  `celery_manager.control.schedules.pause_schedule`), the run is recorded
  as `skipped` in the same way and the body does not run. The paused check
  uses the stamped entry name if there is one, otherwise
  `effective_schedule_name`; a name that isn't a known
  schedule is never paused. The override check runs first, so an override
  aimed at this firing is consumed even while the schedule is paused — the
  firing it targeted has happened. After a resume, the next firing beat
  sends runs normally; nothing is caught up.
- Otherwise the task runs normally. Its log output is captured (via
  `celery_manager.logcapture.capture_logs`, which attaches a handler to the
  root logger for the duration of the call) and, together with the outcome
  (`succeeded`/`failed`), exception, traceback, and runtime, persisted as a
  `TaskRun` row.

One implementation detail worth knowing if you inspect the database
directly: SQLite drops timezone info on `DateTime(timezone=True)` columns
on read-back, even though every value in this codebase is always written
as UTC. The matching logic treats any timezone-naive `target_time` read
from the database as UTC rather than as local time — this only matters if
you're querying `schedule_overrides` yourself; the decorator and API
handle it transparently.

`reschedule` exists as a value the `ScheduleOverride.action` column permits
(alongside the unused `reschedule_to` column), but the decorator's skip check
only special-cases `skip` and `cancel` — a `reschedule` override would not
change what the decorator does when the task's original occurrence comes
around. Because of that, the pause endpoint now rejects `action="reschedule"`
with a `422` rather than storing an override that does nothing while
displaying as paused.
