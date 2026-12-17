from __future__ import annotations

import dataclasses
import functools
import json
import logging
import sys
import traceback as tb_module
from collections import deque
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from celery import Task
from celery.exceptions import Ignore, Retry

from celery_manager import cancel as cancel_module
from celery_manager import progress as progress_module
from celery_manager.cancel import TaskCancelled
from celery_manager.logcapture import capture_logs
from celery_manager.occurrences import (
    CALENDAR_MATCH_WINDOW,
    INTERVAL_HEADER,
    OCCURRENCE_HEADER,
    SCHEDULE_HEADER,
    SENT_AT_HEADER,
    parse_occurrence,
)

logger = logging.getLogger(__name__)

_session_factory = None
_eta_tolerance_seconds = 60
_warned_unconfigured = False
_warned_legacy_match = False
# Set once this process has seen evidence that beat stamps occurrence
# headers (a stamped message, or a stamped `task_runs` row). From then on a
# message without headers never consumes an override.
_beat_stamps = False
_config = None


@dataclass
class _RuntimeState:
    sessions: object
    tolerance: int
    config: object = None
    beat_stamps: bool = False
    warned_legacy: bool = False
    warned_unconfigured: bool = False
    # Telemetry writes and the control check go through this factory (the
    # time-bounded engine); None means `sessions`.
    telemetry_sessions: object = None
    # schedule name -> (monotonic expiry, generation) for schedules with
    # nothing configured (see `_control_is_cached`).
    control_cache: dict = dataclasses.field(default_factory=dict)
    # `skipped` rows the store refused, written after its next successful write.
    # shortcut: in memory and capped; a process that exits first keeps only the log line.
    deferred_skips: deque = dataclasses.field(default_factory=lambda: deque(maxlen=1000))


_runtime_context = ContextVar("cm_task_runtime", default=None)


def _state_for_app(app):
    state = getattr(app, "_cm_runtime_state", None)
    if state is None:
        state = getattr(app, "_cm_unconfigured_state", None)
        if state is None:
            state = _RuntimeState(None, 60)
            if app is not None:
                app._cm_unconfigured_state = state
    return state


def _active_state():
    state = _runtime_context.get()
    if state is not None:
        return state
    # Direct configure(factory) remains the legacy process-wide integration.
    if _config is None or _session_factory is None:
        return None
    from celery import current_task
    task = current_task._get_current_object()
    if task is not None:
        return _state_for_app(task.app)
    return None


def _sessions():
    state = _active_state()
    if state is None:
        return _session_factory
    return state.telemetry_sessions or state.sessions


def _settings():
    state = _active_state()
    return state.config if state is not None else _config


def _with_task_runtime(function):
    @functools.wraps(function)
    def scoped(*args, **kwargs):
        if _config is None or _session_factory is None:
            state = None
        else:
            from celery import current_task
            task = args[0] if args and isinstance(args[0], Task) else current_task._get_current_object()
            state = _state_for_app(getattr(task, "app", None))
        token = _runtime_context.set(state)
        try:
            return function(*args, **kwargs)
        finally:
            _runtime_context.reset(token)
    return scoped


def configure(session_factory, eta_tolerance_seconds: int = 60, config=None, telemetry_sessions=None) -> None:
    """Wire the decorator to a session factory.

    Called once per *process* that runs `@track`-decorated tasks — which
    means the Celery worker process too, not just the API process.
    `celery_manager.setup(config)` does this for you (and is idempotent),
    so prefer that over calling this directly.
    """
    global _session_factory, _eta_tolerance_seconds, _warned_unconfigured, _warned_legacy_match, _beat_stamps
    global _config
    _config = config
    _session_factory = session_factory
    _eta_tolerance_seconds = eta_tolerance_seconds
    _warned_unconfigured = False
    _warned_legacy_match = False
    _beat_stamps = False
    if config is not None and config.celery_app is not None:
        previous = getattr(config.celery_app, "_cm_runtime_state", None)
        if previous is None or previous.sessions is not session_factory or previous.config is not config:
            config.celery_app._cm_runtime_state = _RuntimeState(session_factory, eta_tolerance_seconds, config,
                                                                telemetry_sessions=telemetry_sessions)


def _warn_unconfigured_once(task_name: str) -> None:
    """A `@track`ed task running in a process that never called
    `celery_manager.setup()` silently loses pause/skip and log capture.
    That is almost always a misconfigured worker rather than an intentional
    choice, so say so — once, at WARNING — instead of failing silently.
    Deliberately does not raise: an observability gap must never take down
    the host application's actual task."""
    global _warned_unconfigured
    state = _active_state()
    if state is not None:
        if state.warned_unconfigured:
            return
        state.warned_unconfigured = True
    else:
        if _warned_unconfigured:
            return
        _warned_unconfigured = True
    logger.warning(
        "celery-manager: @track task %r ran in a process that never called "
        "celery_manager.setup(config) — schedule pause/skip and log capture "
        "are inactive here. Call celery_manager.setup(config) at import time "
        "in your Celery worker's task module. (Logged once per process.)",
        task_name,
    )


@dataclass(frozen=True)
class BeatOccurrence:
    """The occurrence identity beat stamped on this message (see
    `celery_manager.beat`)."""

    schedule_name: str
    occurrence: datetime
    interval_seconds: float | None = None
    sent_at: datetime | None = None


def _header(request, name: str):
    """A custom message header from the task request. A real worker exposes
    message headers as request attributes; eager `apply(headers=...)` puts
    them in `request.headers`."""
    value = getattr(request, name, None)
    if value is None:
        headers = getattr(request, "headers", None)
        if isinstance(headers, dict):
            value = headers.get(name)
    return value


def _can_retry_control_check(task_self) -> bool:
    """A bound task with retries left may requeue itself when the control
    check cannot be read (control_check_on_failure="retry")."""
    if not hasattr(task_self, "retry") or getattr(task_self, "request", None) is None:
        return False
    retries = getattr(task_self.request, "retries", 0) or 0
    return retries < _settings().control_check_max_retries


def _beat_occurrence(task_self) -> BeatOccurrence | None:
    """Read the beat occurrence headers off the running task, or None if the
    message has none (a manual call, a retry, or a non-stamping beat).
    Never raises."""
    try:
        request = getattr(task_self, "request", None)
        if request is None:
            from celery import current_task

            request = getattr(current_task, "request", None)
        if request is None:
            return None
        schedule_name = _header(request, SCHEDULE_HEADER)
        occurrence = parse_occurrence(_header(request, OCCURRENCE_HEADER))
        if not isinstance(schedule_name, str) or not schedule_name or occurrence is None:
            return None
        interval = _header(request, INTERVAL_HEADER)
        try:
            interval = float(interval) if interval is not None else None
        except (TypeError, ValueError):
            interval = None
        _mark_beat_stamping()
        return BeatOccurrence(
            schedule_name=schedule_name,
            occurrence=occurrence,
            interval_seconds=interval if interval and interval > 0 else None,
            sent_at=parse_occurrence(_header(request, SENT_AT_HEADER)),
        )
    except Exception:  # noqa: BLE001 — a malformed header must not fail the task
        return None


def _mark_beat_stamping() -> None:
    global _beat_stamps
    state = _active_state()
    if state is not None:
        state.beat_stamps = True
    else:
        _beat_stamps = True


def _beat_is_stamping(session) -> bool:
    """True once any run in storage carries a beat occurrence stamp. Cached
    per process once true (a beat that stamps keeps stamping)."""
    global _beat_stamps
    state = _active_state()
    if state.beat_stamps if state is not None else _beat_stamps:
        return True
    from celery_manager.db.models import TaskRun

    if session.query(TaskRun.id).filter(TaskRun.occurrence_at.isnot(None)).first() is not None:
        if state is not None:
            state.beat_stamps = True
        else:
            _beat_stamps = True
    return state.beat_stamps if state is not None else _beat_stamps


def _warn_legacy_match_once(schedule_name: str) -> None:
    global _warned_legacy_match
    state = _active_state()
    if state is not None:
        if state.warned_legacy:
            return
        state.warned_legacy = True
    else:
        if _warned_legacy_match:
            return
        _warned_legacy_match = True
    logger.warning(
        "celery-manager: matched a schedule override for %r by wall-clock time "
        "because the message carries no occurrence headers. Run beat with "
        "`-S celery_manager.beat:Scheduler` (or the StampOccurrencesMixin) so a "
        "late start or a manual call near the target time cannot skip the "
        "wrong run. (Logged once per process.)",
        schedule_name,
    )


def _closest(candidates, t: datetime, window: timedelta):
    best = None
    best_diff = None
    for override in candidates:
        target_time = override.target_time
        if target_time.tzinfo is None:
            # SQLite drops tzinfo on round-trip even for DateTime(timezone=True)
            # columns; values are always written as UTC, so treat naive as UTC.
            target_time = target_time.replace(tzinfo=timezone.utc)
        diff = abs(target_time - t)
        if diff <= window and (best is None or diff < best_diff):
            best, best_diff = override, diff
    return best


def _find_matching_override(session, schedule_name: str, occurrence: BeatOccurrence | None = None):
    """The unconsumed override this run should apply, or None.

    With beat occurrence headers (the normal case once beat runs the
    stamping scheduler) the override must target that occurrence: exactly
    for crontab/solar (`CALENDAR_MATCH_WINDOW` only absorbs millisecond
    rounding), and within `eta_tolerance_seconds` (capped at half the
    period) for interval schedules, whose real firing times move by beat's
    scheduling jitter from one firing to the next. How late the task starts
    does not matter.

    Without headers: if beat is known to stamp (`_beat_is_stamping`), the
    message is a manual call or a retry and never consumes an override.
    Otherwise (an older beat, or beat without the scheduler) we keep the
    previous behaviour: an override within `eta_tolerance_seconds` of *now*.
    """
    from celery_manager.db.models import ScheduleOverride

    candidates = (
        session.query(ScheduleOverride)
        .filter_by(schedule_name=schedule_name, consumed=False)
        .all()
    )
    if not candidates:
        return None

    tolerance = timedelta(seconds=_active_state().tolerance if _active_state() is not None else _eta_tolerance_seconds)
    if occurrence is not None:
        if occurrence.interval_seconds is not None:
            window = min(tolerance, timedelta(seconds=occurrence.interval_seconds / 2))
        else:
            window = CALENDAR_MATCH_WINDOW
        return _closest(candidates, occurrence.occurrence, window)

    if _beat_is_stamping(session):
        return None
    match = _closest(candidates, datetime.now(timezone.utc), tolerance)
    if match is not None:
        _warn_legacy_match_once(schedule_name)
    return match


def _schedule_is_paused(session, schedule_name: str) -> bool:
    """True if the whole schedule is paused (`pause_schedule`). Unknown
    names — a `@track`ed task that is not in `beat_schedule` at all, or one
    whose `schedule_name` doesn't match a beat key — are never paused."""
    from celery_manager.control.schedules import expire_stale_pause
    from celery_manager.db.models import PeriodicSchedule

    row = (
        session.query(PeriodicSchedule.paused_at, PeriodicSchedule.paused_until)
        .filter_by(name=schedule_name)
        .one_or_none()
    )
    if row is None or row.paused_at is None:
        return False
    if row.paused_until is None:
        return True
    until = row.paused_until
    if until.tzinfo is None:
        until = until.replace(tzinfo=timezone.utc)
    if datetime.now(timezone.utc) < until:
        return True
    # `pause_schedule(until=...)` has elapsed: firings run normally again. Clear
    # the stale pause now (audited once, however many workers get here).
    expire_stale_pause(session, schedule_name, row.paused_until)
    return False


def _control_is_cached(schedule_name: str) -> bool:
    """True while a recent control read found nothing configured for this
    schedule (no unconsumed override, no pause, no maintenance window) and
    no control row changed in this process since."""
    state = _active_state()
    if state is None:
        return False
    entry = state.control_cache.get(schedule_name)
    if entry is None:
        return False
    import time

    from celery_manager.control.schedules import control_generation
    expires, generation = entry
    if generation != control_generation() or time.monotonic() >= expires:
        state.control_cache.pop(schedule_name, None)
        return False
    return True


def _read_control(session, schedule_name: str):
    """`control_state` for this schedule, cached while it is quiet."""
    from celery_manager.control.schedules import control_generation, control_state
    generation = control_generation()
    found = control_state(session, schedule_name)
    state = _active_state()
    seconds = getattr(_settings(), "control_cache_seconds", 0) or 0
    if found.quiet and state is not None and seconds > 0:
        import time
        if len(state.control_cache) > 10_000:
            state.control_cache.clear()
        state.control_cache[schedule_name] = (time.monotonic() + seconds, generation)
    return found


def _window_reason(windows, schedule_name: str, at: datetime) -> str | None:
    """`_maintenance_window_reason` over windows already loaded."""
    from celery_manager.control.maintenance import windows_active_at

    active = windows_active_at(windows, schedule_name, at)
    if not active:
        return None
    return "maintenance window: " + ", ".join(w.name for w in active)


def _maintenance_window_reason(session, schedule_name: str, at: datetime) -> str | None:
    """The skip reason if `at` (the firing's occurrence time) falls inside an
    enabled maintenance window that applies to this schedule, else None.
    Names every window when several overlap."""
    from celery_manager.control.maintenance import active_windows

    windows = active_windows(session, schedule_name, at)
    if not windows:
        return None
    return "maintenance window: " + ", ".join(w.name for w in windows)


def _safe_json(value) -> str:
    """Serialize a run's args/kwargs for `task_runs`, without ever raising.

    `json.dumps` is stricter than Celery is. Celery's own JSON serializer is
    kombu's extended one, which happily round-trips `datetime`, `date`,
    `UUID` and `Decimal` over the broker — so `send_task(kwargs={"since":
    datetime(...)})` is ordinary, supported usage that arrives in the worker
    as a real `datetime`. Feeding that to stdlib `json.dumps` raises
    `TypeError`, and because this call sits *before* the task body, the
    exception used to propagate straight out of the wrapper: the task was
    marked FAILURE and its body never ran at all. Same for a task invoked
    with any non-JSON object under `task_always_eager` or a pickle
    serializer. That is precisely the failure mode spec §4.1 forbids —
    celery-manager deciding a task's outcome.

    `default=repr` keeps the JSON *shape* (a list stays a list, a dict stays
    a dict) and replaces only the leaves stdlib json cannot express, so the
    stored value is still searchable by `q=` and still decodes to something
    of the right type. The outer guard catches what `default` cannot reach —
    non-string dict keys, circular references — and degrades to a repr of the
    whole structure rather than losing the run.
    """
    try:
        return json.dumps(value, default=repr)
    except Exception:  # noqa: BLE001 — serialising must never lose the run
        try:
            return json.dumps(repr(value))
        except Exception:  # noqa: BLE001 — a __repr__ that raises is still not our problem
            return '"<unserializable>"'


def _upsert_task_run(
    session, task_id: str, create_defaults: dict | None = None, clear: tuple[str, ...] = (),
    attempt_row: dict | None = None, backfill_attempt: int | None = None, **fields
):
    """Merge this run's decorator-owned facts into the `task_runs` row for
    `task_id`, creating the row only if nobody else has.

    `task_runs.task_id` is UNIQUE, and in the documented deployment topology
    (spec §4/§5) the events listener runs as its own process alongside the
    worker — so by the time a decorated task body finishes, the listener may
    already have inserted a row for this same UUID from `task-sent` /
    `task-started`. Blindly `session.add(TaskRun(...))` in that situation
    raises `IntegrityError`, which (empirically, in eager mode and in a real
    worker alike) surfaces as the *task* failing even though its body
    succeeded. Hence upsert, not insert.

    Merge, don't overwrite: per spec §4.1/§5 the events listener is the
    source of truth for the coarse lifecycle fields it owns (`worker`,
    `queue`, and the queued/started transitions), while the decorator owns
    `log_output`, `exception`, `traceback`, and the *final* status transition
    (skipped, or the real succeeded/failed outcome). We therefore only write
    the fields the decorator actually knows about, and skip any whose value
    is `None`, so a decorator write can never null out a value the listener
    established.

    `create_defaults` is for a writer that knows *some* fields only well
    enough to seed a brand-new row, never well enough to overwrite an
    existing one — `report_progress()`, which may be the very first writer to
    touch an undecorated task's uuid and must then supply the NOT NULL
    `task_name`/`status`, but must not restate them over whatever the
    decorator or the listener has since established. Applied only on the
    insert path, and only for non-None values.

    `clear` is the deliberate escape hatch from the skip-None rule, for the
    one caller that genuinely needs to *erase* a field: the `started` write
    at the top of a retry attempt. Celery reuses the task id across attempts,
    so without it the previous attempt's `exception`/`traceback`/progress
    stay on the row forever — a task that failed once and then succeeded
    displayed as `succeeded` with a full traceback attached. Named explicitly
    rather than inferred from a None in `fields`, so that "I don't know this
    field" and "I know this field is now empty" stay different statements.

    Race-safe: the get-or-create goes through `db.runs.lock_task_run`, which
    tolerates the listener (or `retry_task`) inserting the same uuid between
    our check and our commit. A plain SELECT-then-add here only *narrowed*
    that window — the `started` row is written at the same moment the
    worker emits task-started, so losing it was routine under a real worker.
    The seed is create_defaults overlaid with our own fields, matching what
    the old insert path produced.

    Status precedence: the decorator's status is applied unconditionally,
    unlike the listener's. Its writes happen in-process, in order, around
    the body (started, then the outcome), so there is no stale decorator
    write to guard against; events, by contrast, arrive from several
    producers out of order — see `listener._accepts_status`.

    Attempt history rides in the same transaction (run row locked first, the
    attempt row second, the same order the listener uses): `attempt_row` is
    the outcome of a retried attempt or of attempt > 0, and
    `backfill_attempt` names the attempt a retry has just replaced, whose
    outcome is copied from the run row before `clear` erases it, if no
    attempt row holds it yet. A run that never retried gets no attempt row.
    """
    from celery_manager.db.rollup import ROLLUP_STATUSES, note_change, state_of
    from celery_manager.db.runs import lock_task_run

    seed = {**(create_defaults or {}), **fields}
    if fields.get("status") is not None and seed.get("status") in ROLLUP_STATUSES:
        # Seeded open, then set below: the rollup sees the final status as
        # the transition it is (db/rollup.py).
        seed["status"] = "queued"
    run = lock_task_run(session, task_id, seed=seed)
    before = state_of(run)  # read from the locked row
    if backfill_attempt is not None and run.started_at is not None:
        from celery_manager.control.attempts import list_attempts, upsert_attempt
        if not any(a.attempt == backfill_attempt for a in list_attempts(session, task_id)):
            upsert_attempt(session, task_id, backfill_attempt, config=_settings(), task_name=run.task_name,
                           args=run.args, kwargs=run.kwargs, status=run.status, worker=run.worker,
                           started_at=run.started_at, finished_at=run.finished_at,
                           runtime_seconds=run.runtime_seconds, exception=run.exception,
                           traceback=run.traceback)
    for key in clear:
        setattr(run, key, None)
    for key, value in fields.items():
        if value is None:
            continue
        setattr(run, key, value)
    if attempt_row is not None:
        from celery_manager.control.attempts import upsert_attempt
        upsert_attempt(session, task_id, attempt_row["attempt"], config=_settings(),
                       task_name=attempt_row["task_name"], args=attempt_row["args"],
                       kwargs=attempt_row["kwargs"], **attempt_row["fields"])
    note_change(session, before, run)
    return run


def _persist_run(task_id: str, create_defaults: dict | None = None, clear: tuple[str, ...] = (),
                 attempt_row: dict | None = None, backfill_attempt: int | None = None,
                 note_cancel: bool = False, **fields) -> bool | None:
    """`_write_run`, then any `skipped` rows an outage held back."""
    written = _write_run(task_id, create_defaults=create_defaults, clear=clear, attempt_row=attempt_row,
                         backfill_attempt=backfill_attempt, note_cancel=note_cancel, **fields)
    state = _active_state()
    # Not after a progress write: that one leaves the run's buffered outbound
    # calls in place, and `_write_run` below would take them.
    if written is not None and not note_cancel and state is not None:
        for _ in range(len(state.deferred_skips)):
            try:
                deferred_id, deferred = state.deferred_skips.popleft()
            except IndexError:  # Another thread drained the queue.
                break
            if _write_run(deferred_id, **deferred) is None:
                state.deferred_skips.appendleft((deferred_id, deferred))
                break
    return written


def _write_run(task_id: str, create_defaults: dict | None = None, clear: tuple[str, ...] = (),
                 attempt_row: dict | None = None, backfill_attempt: int | None = None,
                 note_cancel: bool = False, **fields) -> bool | None:
    """Persist one run outcome, swallowing any storage failure.

    Spec §4.1: celery-manager is an observability/control layer wrapped
    around someone else's task. It must never be the reason a task's
    reported outcome changes — a failed write here must not turn a
    successful task into a reported failure, and must not swallow or
    displace a real task exception on the failure path. So every storage
    error is logged and dropped; the caller's control flow is unaffected.

    `note_cancel=True` (the progress write) also returns whether a cooperative
    cancel is set on the row it just locked, stamping `cancel_seen_at` the
    first time, so the caller needs no second query. None when nothing was
    written.
    """
    from celery_manager.telemetry import Skipped, guarded
    try:
        from celery_manager.db.runs import commit_with_deadlock_retry
        from celery_manager.redaction import redact_fields

        fields = redact_fields(_settings(), fields.get("task_name"), fields)
        # Outbound calls buffered during the body go in with the outcome
        # (not with progress writes, which pass note_cancel).
        http = sys.modules.get("celery_manager.contrib.http")
        calls = http.take_pending() if http is not None and not note_cancel else None

        def work():
            run = _upsert_task_run(session, task_id, create_defaults=create_defaults, clear=clear,
                                   attempt_row=attempt_row, backfill_attempt=backfill_attempt, **fields)
            if calls is not None:
                session.add_all(calls())
            if not note_cancel or run.cancel_requested_at is None:
                return False
            if run.cancel_seen_at is None:
                run.cancel_seen_at = datetime.now(timezone.utc)
            return True

        with guarded(_settings()), _sessions()() as session:
            return bool(commit_with_deadlock_retry(session, work))
    except Skipped:
        return None
    except Exception:  # deliberate: storage must never affect the task's outcome
        logger.exception(
            "celery-manager: could not persist the task_runs row for %s; "
            "the task's own outcome is unaffected.",
            task_id,
        )
        return None


def _store_revoked_state(task_self, task_id: str) -> None:
    """Write REVOKED to the task's result backend before a cancel raises
    `Ignore` (which stores nothing), so a caller or chord waiting on the
    result is not left waiting. Skipped without a real backend; never raises."""
    try:
        from celery.backends.base import DisabledBackend

        task = task_self
        if task is None:
            from celery import current_task
            task = current_task._get_current_object()
        request = getattr(task, "request", None)
        if getattr(task, "ignore_result", False) or getattr(request, "ignore_result", False):
            return
        backend = getattr(task, "backend", None)
        if backend is None or isinstance(backend, DisabledBackend):
            return
        backend.mark_as_revoked(task_id, "cancelled", request=request)
    except Exception:  # the result state is a courtesy; the run row is the record
        logger.warning("celery-manager: could not store REVOKED for %s", task_id, exc_info=True)


def _describe_exception(exc: BaseException) -> tuple[str, str]:
    """`(message, traceback)` for a task that raised, without ever raising.

    `str(exc)` looks harmless and is not: an exception class with a custom
    `__str__` that itself raises — a real pattern in database drivers and in
    exception types whose `__init__` skipped `super().__init__` — turned the
    decorator's failure branch into the failure. The `RuntimeError` from
    `__str__` propagated out of the `except` block and *replaced* the task's
    real exception, which is the precise thing `_persist_run`'s docstring
    promises never happens. (`traceback.format_exc` already guards its own
    stringification, but it is cheap to be sure here rather than to depend on
    that.)
    """
    try:
        message = str(exc)
    except Exception:  # noqa: BLE001 — a __str__ that raises must not mask the task error
        message = f"<unprintable {type(exc).__name__}>"
    try:
        formatted = tb_module.format_exc()
    except Exception:  # noqa: BLE001 — recording a failure must never raise
        formatted = f"<unformattable traceback for {type(exc).__name__}>"
    return message, formatted


def _identify_run(args: tuple, func) -> tuple[object | None, str | None, str]:
    """Work out whose run this is: `(task_self, task_id, task_name)`.

    `@track` is documented to sit under `@app.task(bind=True)`, where the
    first positional argument is the Task instance. It used to *assume* that
    and read `args[0].request.id` — so applying it to a task without
    `bind=True` raised `AttributeError: 'str' object has no attribute
    'request'` straight out of the wrapper, before the body ran, failing a
    task over a wiring mistake. Exactly the outcome spec §4.1 forbids, and
    the failure was type-dependent (a first argument that happened to have a
    `.request` attribute would have been silently mistaken for the task
    itself), which is worse than a consistent one.

    So identify the bound Task by type rather than by position, and fall back
    to `celery.current_task` for an unbound task — same guarded lookup, and
    same reasoning, as `progress._resolve_run`. That makes `@track` on an
    unbound task work properly (real name, real uuid, args recorded whole)
    rather than merely not crash. `task_self` is returned as well as used
    here because the caller needs it to know whether `args[0]` is the task
    instance or a real argument.
    """
    task_self = args[0] if args and isinstance(args[0], Task) else None
    if task_self is not None:
        return task_self, getattr(task_self.request, "id", None), getattr(task_self, "name", func.__name__)

    task_id = None
    task_name = func.__name__
    try:
        from celery import current_task

        task_id = getattr(getattr(current_task, "request", None), "id", None)
        task_name = getattr(current_task, "name", None) or func.__name__
    except Exception:  # noqa: BLE001, S110 — deliberate: current_task is a proxy; never trust it
        pass
    return None, task_id, task_name


def _workflow_lineage(task_self) -> dict:
    """`parent_id` / `root_id` / `group_id` from the running task's request.

    Celery sets these on `request` for chain/group/chord members. Missing or
    falsy values come back as None, which `_upsert_task_run` skips, so a
    standalone task writes nothing and a listener-captured value is kept.
    Never raises: lineage is a nicety, not worth failing a task over.
    """
    request = getattr(task_self, "request", None)
    if request is None:
        try:
            from celery import current_task

            request = getattr(current_task, "request", None)
        except Exception:  # noqa: BLE001 — current_task is a proxy; never trust it
            request = None
    lineage = {}
    for field, attr in (("parent_id", "parent_id"), ("root_id", "root_id"), ("group_id", "group")):
        value = getattr(request, attr, None)
        lineage[field] = value if isinstance(value, str) and value else None
    return lineage


def _initiator(task_self):
    request = getattr(task_self, "request", None)
    if request is None:
        from celery import current_task
        request = getattr(current_task, "request", None)
    value = _header(request, "cm_initiator")
    return value if isinstance(value, str) and 0 < len(value) <= 255 else None


def track(schedule_name: str | None = None, *, schedule_from=None, consume_kwargs: tuple[str, ...] = (),
          singleton=None, singleton_ttl: float = 1800, on_conflict: str = "skip",
          redact_args: bool = False, redact_kwargs: tuple[str, ...] = ()):
    """Decorator for Celery tasks. Apply directly below @app.task:

        @app.task(name="demo.echo", bind=True)
        @track(schedule_name="demo-every-2h")
        def echo(self, value):
            ...

    Checks for a matching schedule_overrides entry before running; if found
    and action is skip/cancel, records the run as 'skipped' and does not
    call the wrapped function. Does the same if the whole schedule is
    paused (`PeriodicSchedule.paused_at` set via `pause_schedule`) or the
    firing falls inside an enabled maintenance window
    (`celery_manager.control.maintenance`); the run's `skip_reason` says
    which. Otherwise it writes a `started` row, runs the
    task with log capture on, and rewrites that row with the outcome —
    `succeeded`, `failed`, or `retried` if the body raised Celery's `Retry`
    to schedule another attempt.

    Requires `celery_manager.setup(config)` to have been called in this
    process (the worker process, for tasks that actually execute there).
    Without it the wrapper degrades to a pass-through — the task body still
    runs, but with no pause/skip check and no log capture.

    `redact_args=True` stores every positional argument as a placeholder;
    `redact_kwargs=("token", "payload.email")` does the same for those keyword
    argument names or dotted paths into nested dictionaries. The run is marked
    `args_redacted`, and values hidden this way are also scrubbed from the
    stored exception and traceback.
    """
    if isinstance(redact_kwargs, str):
        redact_kwargs = (redact_kwargs,)

    if singleton is not None and singleton is not False:
        from celery_manager.locks import ttl_ms
        ttl_ms(singleton_ttl)
        if on_conflict not in ("skip", "retry"):
            raise ValueError("on_conflict must be 'skip' or 'retry'")
        if singleton is not True and not isinstance(singleton, str) and not callable(singleton):
            raise ValueError("singleton must be True, a key string, or a callable")

    def decorator(func):
        if isinstance(func, Task):
            raise TypeError("Apply @track() below @app.task, directly on the task function")
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            task_self, task_id, task_name = _identify_run(args, func)
            extracted = None
            if schedule_from is not None:
                try:
                    extracted = schedule_from(args[1:] if task_self else args, dict(kwargs))
                except Exception:
                    logger.exception("celery-manager: schedule identity extractor failed")
            for key in consume_kwargs:
                kwargs.pop(key, None)
            effective_schedule_name = extracted or schedule_name or task_name

            if _sessions() is None:
                # Not configured (e.g. task called outside a configured app) — run normally.
                _warn_unconfigured_once(task_name)
                return func(*args, **kwargs)

            run_args = _safe_json(args[1:] if task_self else args)
            run_kwargs = _safe_json(kwargs)

            # Which beat firing this is, if beat stamped it. The stamped
            # entry name is what overrides and pauses are keyed by, so it
            # wins over `schedule_name` for those checks.
            beat_occurrence = _beat_occurrence(task_self)
            if beat_occurrence and schedule_name is None and not extracted:
                # No explicit name (TrackedTask, bare @track()): file the run
                # under the beat entry that sent it, not the task name, or
                # missed-run detection never sees it arrive.
                effective_schedule_name = beat_occurrence.schedule_name
            control_schedule_name = beat_occurrence.schedule_name if beat_occurrence else effective_schedule_name
            occurrence_fields = {
                "occurrence_at": beat_occurrence.occurrence if beat_occurrence else None,
                "beat_sent_at": beat_occurrence.sent_at if beat_occurrence else None,
            }

            # Skip-check. Guarded for the same reason as _persist_run: if
            # storage is unreachable we fail *open* (run the task normally),
            # matching the documented degrade-gracefully behaviour above,
            # rather than raising out of the wrapper and failing a task that
            # celery-manager was only meant to observe.
            skipped = False
            skip_reason: str | None = None
            revoked = False
            from celery_manager.telemetry import Skipped, guarded
            try:
                with guarded(_settings()), _sessions()() as session:
                    # A stored revoke: the worker may have restarted and
                    # forgotten it (control.revokes).
                    if task_id:
                        from celery_manager.control.revokes import is_revoked
                        revoked = is_revoked(session, task_id)
                    # Schedule-level reads, skipped while a recent read found
                    # nothing configured (control_cache_seconds).
                    control = None if _control_is_cached(control_schedule_name) else _read_control(
                        session, control_schedule_name)
                    override = (_find_matching_override(session, control_schedule_name, beat_occurrence)
                                if control is not None and control.has_overrides else None)
                    if override is not None and override.action in ("skip", "cancel"):
                        # Commit the "this occurrence is consumed" decision on
                        # its own, before writing the task_runs row. Use an
                        # atomic conditional UPDATE so two concurrent deliveries
                        # for the same schedule cannot both consume the same
                        # override and skip both runs.
                        from sqlalchemy import update as sa_update

                        from celery_manager.db.models import ScheduleOverride
                        res = session.execute(
                            sa_update(ScheduleOverride)
                            .where(ScheduleOverride.id == override.id, ScheduleOverride.consumed.is_(False))
                            .values(consumed=True)
                        )
                        session.commit()
                        if res.rowcount:
                            skipped = True
                            skip_reason = "occurrence skipped by an operator"
                    # Whole-schedule pause. Checked *after* the occurrence
                    # override on purpose: an override aimed at this firing
                    # is consumed whether or not the schedule is also paused.
                    # The firing it targeted has happened (and is being
                    # skipped either way); leaving it unconsumed would keep a
                    # stale row in the pool that `pause_occurrence`'s
                    # tolerance matching and the occurrences view would have
                    # to keep stepping around.
                    if not skipped and control is not None and control.paused and _schedule_is_paused(session, control_schedule_name):
                        skipped = True
                        skip_reason = "schedule paused"
                    # Maintenance windows last, by the same code path: the
                    # firing is judged at its scheduled time (the stamped
                    # occurrence, so a late-delivered message is still
                    # judged by when it was due), or now when unstamped.
                    if not skipped and control is not None and control.windows:
                        at = beat_occurrence.occurrence if beat_occurrence else datetime.now(timezone.utc)
                        skip_reason = _window_reason(control.windows, control_schedule_name, at)
                        skipped = skip_reason is not None
            except Exception as exc:  # fail open by default: see _persist_run's docstring
                if not isinstance(exc, Skipped):
                    logger.exception("celery-manager: schedule-override check failed for %r", effective_schedule_name)
                policy = getattr(_settings(), "control_check_on_failure", "run")
                logger.warning(
                    "celery-manager: control check failed for task %r (id %s); policy %r",
                    task_name, task_id, policy,
                )
                if policy == "skip_scheduled" and beat_occurrence is not None:
                    skipped, skip_reason = True, "control check unavailable"
                elif policy == "retry" and _can_retry_control_check(task_self):
                    raise task_self.retry(
                        countdown=_settings().control_check_retry_seconds, max_retries=_settings().control_check_max_retries,
                    )

            if revoked:
                now = datetime.now(timezone.utc)
                _persist_run(task_id, task_name=task_name, status="revoked", args=run_args, kwargs=run_kwargs,
                             schedule_name=effective_schedule_name, finished_at=now,
                             create_defaults={"task_name": task_name, "status": "revoked"})
                # Ignore: Celery records no outcome, so no success event
                # replaces `revoked`.
                raise Ignore()

            if skipped:
                now = datetime.now(timezone.utc)
                skipped_id = task_id or f"skipped-{now.isoformat()}"
                skipped_row = dict(
                    task_name=task_name,
                    status="skipped",
                    args=run_args,
                    kwargs=run_kwargs,
                    schedule_name=effective_schedule_name,
                    started_at=now,
                    finished_at=now,
                    skip_reason=skip_reason,
                    initiator=_initiator(task_self),
                    **occurrence_fields,
                )
                if _persist_run(skipped_id, **skipped_row) is None and (state := _active_state()) is not None:
                    state.deferred_skips.append((skipped_id, skipped_row))
                return None

            started_at = datetime.now(timezone.utc)
            effective_task_id = task_id or f"run-{started_at.isoformat()}"
            request = getattr(task_self, "request", None)
            attempt = getattr(request, "retries", 0) or 0
            worker = getattr(request, "hostname", None)

            def attempt_info(status, finished=None, exception=None, traceback=None):
                # An attempt row only when it adds information: the plain
                # first attempt is already the run row (task detail
                # synthesises it). The row is written with the outcome.
                if attempt == 0 and status != "retried":
                    return None
                return {"attempt": attempt, "task_name": task_name, "args": run_args, "kwargs": run_kwargs,
                        "fields": {"status": status, "worker": worker, "started_at": started_at,
                                   "finished_at": finished,
                                   "runtime_seconds": (finished - started_at).total_seconds() if finished else None,
                                   "exception": exception, "traceback": traceback}}

            # Announce the run *before* calling the body. Until this existed
            # the decorator only ever wrote when a task finished, so a
            # long-running task was invisible in the dashboard unless the
            # separate events-listener process happened to be running — and
            # `report_progress()` had no row to write to until the run was
            # over, which defeats the point of live progress entirely.
            #
            # Ordering, which is what makes this safe: this write and the
            # terminal write below happen in the same thread, in sequence,
            # around the body, so the final succeeded/failed always lands
            # after (and therefore wins over) this `started`. There is no
            # "late started" window to worry about within the decorator.
            #
            # Against the events listener there is no new hazard either: the
            # listener treats `started` as an ordinary lifecycle status it may
            # overwrite (only `skipped` is in its _DECORATOR_OWNED_STATUSES
            # guard, deliberately), and every event it could apply here —
            # task-started, task-succeeded, task-failed — is emitted by the
            # worker at or after the moment we write this. Note we do not add
            # `started` to that guard: doing so would stop the listener
            # applying the real terminal status to a run whose decorator write
            # failed, which is strictly worse.
            #
            # Retries: Celery reuses the task id across attempts, so attempt
            # N+1 rewrites `started` over the previous attempt's status
            # (correct — the row should show the attempt now in flight). It
            # also has to *erase* what the previous attempt left behind, which
            # is what `clear` below is for. Without it the row kept the last
            # attempt's exception/traceback and progress counters: a task that
            # failed once and then succeeded rendered as `succeeded` with a
            # stale traceback and a stale progress bar, which is a worse lie
            # than showing nothing. finished_at/runtime_seconds are cleared
            # for the same reason — the run is in flight again and has no
            # finish time until it has one.
            #
            # Cost: one extra INSERT/UPDATE+commit per tracked run. Accepted:
            # it is one write against a run that is about to do real work, and
            # it buys visibility of every in-flight task without requiring the
            # listener process at all.
            _persist_run(
                effective_task_id,
                task_name=task_name,
                status="started",
                result_truncated=False,
                log_output_truncated=False,
                log_output="",
                args=run_args,
                kwargs=run_kwargs,
                schedule_name=effective_schedule_name,
                started_at=started_at,
                **occurrence_fields,
                initiator=_initiator(task_self),
                **_workflow_lineage(task_self),
                retry_count=attempt,
                backfill_attempt=attempt - 1 if attempt > 0 else None,
                clear=(
                    "exception", "traceback", "finished_at", "runtime_seconds",
                    "progress_current", "progress_total", "progress_message",
                    "progress_updated_at", "result_repr",
                ),
            )

            with progress_module._run_context(effective_task_id), capture_logs(_settings()) as buffer:
                try:
                    result = func(*args, **kwargs)
                except Retry as exc:
                    # `self.retry()` raises `celery.exceptions.Retry`, which
                    # is an ordinary Exception subclass and so used to land in
                    # the failure branch below — recording a run that Celery
                    # considers RETRY as `failed`, with "Retry in 30s: ..." in
                    # the exception column and a finish time for a run that
                    # has not finished. Celery's own vocabulary has a word for
                    # this and so does ours (`_STATUS_BY_EVENT` maps
                    # task-retried -> "retried"), so use it, and leave
                    # finished_at/runtime unset: another attempt is coming and
                    # will rewrite `started` over this.
                    cause = getattr(exc, "exc", None)
                    described = _describe_exception(cause) if isinstance(cause, BaseException) else (str(exc), None)
                    #
                    # Only `Retry` is special-cased. `Ignore`/`Reject` share
                    # its base class but mean "this message is being dropped",
                    # which has no status in our vocabulary — they keep
                    # falling through to `failed`, which at least surfaces
                    # them, rather than being silently reclassified.
                    _persist_run(
                        effective_task_id,
                        task_name=task_name,
                        status="retried",
                        args=run_args,
                        kwargs=run_kwargs,
                        schedule_name=effective_schedule_name,
                        started_at=started_at,
                        exception=_describe_exception(exc)[0],
                        log_output=buffer.getvalue(),
                        log_output_truncated=buffer.truncated,
                        attempt_row=attempt_info("retried", datetime.now(timezone.utc), described[0], described[1]),
                    )
                    raise
                except TaskCancelled:
                    finished_at = datetime.now(timezone.utc)
                    _persist_run(
                        effective_task_id, task_name=task_name, status="cancelled",
                        schedule_name=effective_schedule_name, started_at=started_at, finished_at=finished_at,
                        runtime_seconds=(finished_at - started_at).total_seconds(),
                        log_output=buffer.getvalue(), log_output_truncated=buffer.truncated,
                        attempt_row=attempt_info("cancelled", finished_at),
                    )
                    if task_id:
                        _store_revoked_state(task_self, task_id)
                    raise Ignore() from None
                except Exception as exc:
                    finished_at = datetime.now(timezone.utc)
                    message, formatted = _describe_exception(exc)
                    _persist_run(
                        effective_task_id,
                        task_name=task_name,
                        status="failed",
                        args=run_args,
                        kwargs=run_kwargs,
                        schedule_name=effective_schedule_name,
                        started_at=started_at,
                        finished_at=finished_at,
                        runtime_seconds=(finished_at - started_at).total_seconds(),
                        exception=message,
                        traceback=formatted,
                        log_output=buffer.getvalue(),
                        log_output_truncated=buffer.truncated,
                        attempt_row=attempt_info("failed", finished_at, message, formatted),
                    )
                    raise
                else:
                    finished_at = datetime.now(timezone.utc)
                    from celery_manager.logcapture import result_fields
                    output = result_fields(result, _settings()) if _settings() is None or _settings().store_results else {}
                    # A body that saw the cancel flag and returned (the
                    # `if report_progress(...): break` loop) stopped early:
                    # record what happened, not a success with partial work.
                    outcome = "cancelled" if cancel_module.seen(effective_task_id) else "succeeded"
                    _persist_run(
                        effective_task_id,
                        **output,
                        task_name=task_name,
                        status=outcome,
                        args=run_args,
                        kwargs=run_kwargs,
                        schedule_name=effective_schedule_name,
                        started_at=started_at,
                        finished_at=finished_at,
                        runtime_seconds=(finished_at - started_at).total_seconds(),
                        log_output=buffer.getvalue(),
                        log_output_truncated=buffer.truncated,
                        attempt_row=attempt_info(outcome, finished_at),
                    )
                    return result
                finally:
                    cancel_module.forget(effective_task_id)

        wrapper._cm_tracked = True
        wrapper._cm_redaction = (bool(redact_args), frozenset(redact_kwargs))
        controlled = wrapper
        if singleton is not None and singleton is not False:
            controlled = _singleton_wrapper(wrapper, func, singleton, singleton_ttl, on_conflict, consume_kwargs)
        return _with_task_runtime(controlled)

    return decorator


def _singleton_wrapper(wrapped, original, key_spec, ttl, on_conflict, consume_kwargs):
    @functools.wraps(wrapped)
    def controlled(*args, **kwargs):
        from celery_manager.locks import (
            SingletonConflict,
            SingletonUnavailable,
            provider_for,
            validate_key,
        )
        from celery_manager.singleton import maintain_lease
        task, task_id, task_name = _identify_run(args, original)
        if not task_id:
            raise SingletonUnavailable("singleton tasks must execute through Celery with a request id")
        if task is None:
            from celery import current_task
            task = current_task._get_current_object()
        user_args = args[1:] if args and isinstance(args[0], Task) else args
        body_failed = False
        try:
            # Match the task body's public argument contract; routing-only
            # schedule metadata is consumed by the tracking wrapper below.
            key_kwargs = {key: value for key, value in kwargs.items() if key not in consume_kwargs}
            key = task_name if key_spec is True else key_spec(*user_args, **key_kwargs) if callable(key_spec) else key_spec
            validate_key(key)
            provider = provider_for(_settings())
            acquired, lease = provider.acquire(key, task_id, task_name, ttl)
            if not acquired:
                reason = f"singleton lock held by task {lease.task_id} ({lease.task_name})"
                if on_conflict == "retry":
                    _persist_run(task_id, task_name=task_name, status="retried", exception=reason)
                    raise task.retry(exc=SingletonConflict(reason), countdown=min(ttl / 3, 60))
                _persist_run(task_id, task_name=task_name, status="skipped", skip_reason=reason[:255],
                             args=_safe_json(user_args), kwargs=_safe_json(kwargs),
                             finished_at=datetime.now(timezone.utc))
                return None
            with maintain_lease(provider, lease, ttl):
                try:
                    return wrapped(*args, **kwargs)
                except Exception:
                    body_failed = True
                    raise
        except (Retry, Ignore):
            raise
        except Exception as exc:
            # Explicit singleton enforcement is fail-closed, unlike ordinary
            # observability. A lock outage must never run an unguarded body.
            # When the task body itself raised, the inner tracking wrapper has
            # already persisted the redacted failure; do not overwrite it.
            if not body_failed:
                _persist_run(task_id, task_name=task_name, status="failed", exception=_describe_exception(exc)[0],
                             finished_at=datetime.now(timezone.utc))
            raise
    return controlled
