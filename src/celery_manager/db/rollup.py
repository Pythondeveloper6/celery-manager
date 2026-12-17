"""Finished runs per minute, task and final status: the `task_run_rollups` table.

Writers record a status change with `note_change(session, before, run)`,
where `before` is the run's state read from the *locked* row
(`db.runs.lock_task_run` / `select_locked`) before they merged their facts
into it. Only a real change of status counts: entering a final status adds
one run to that minute's row, and leaving one (a `failed` run that is
retried, say) takes it back off the minute it was counted in, so the rollup
always agrees with the statuses stored on the rows. The listener and the
decorator reporting the same `succeeded` for one run is one transition, not
two, because the second writer reads `succeeded` from the locked row.

The changes are buffered in `session.info` and applied by `apply_pending`
just before the commit (`db.runs.commit_with_deadlock_retry` does it), in
key order, so a batch of listener events touches each minute row once and
two writers lock rollup rows in the same order.

Ownership of time: migration 0039 records `rollup_live_from` (the minute
after it ran). Writers only touch buckets from that minute on; earlier
minutes belong to `celery-manager rollup-backfill`, which rebuilds them from
`task_runs` (delete and rebuild, so running it twice gives the same rows).
`rollup_covered_from` is the earliest minute the rollup is complete from;
readers use the rollup only for a window that starts at or after it and
fall back to scanning `task_runs` otherwise.
"""

from __future__ import annotations

import json
import threading
import time
import weakref
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone

from sqlalchemy import delete, func, insert
from sqlalchemy.exc import IntegrityError

from celery_manager.db.models import AppSetting, TaskRun, TaskRunRollup

# Final statuses the rollup counts. Everything else is an open run, read
# from `task_runs` by status (an indexed lookup).
ROLLUP_STATUSES = frozenset({"succeeded", "failed", "revoked", "cancelled", "skipped", "interrupted"})
OPEN_STATUSES = ("queued", "received", "started", "retried", "lost")
RUNTIME_BUCKETS = (0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0, 900.0, 3600.0)
BUCKET = timedelta(minutes=1)

LIVE_FROM_KEY = "rollup_live_from"
COVERED_FROM_KEY = "rollup_covered_from"
_PENDING_KEY = "cm_rollup_pending"
_NONE_TTL_SECONDS = 60.0

_live_cache: weakref.WeakKeyDictionary = weakref.WeakKeyDictionary()
_cache_lock = threading.Lock()


def _aware(value: datetime | None) -> datetime | None:
    if value is None:
        return None
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def minute(value: datetime) -> datetime:
    """The UTC minute `value` falls in."""
    return _aware(value).replace(second=0, microsecond=0)


def bucket_index(runtime: float) -> int:
    for i, edge in enumerate(RUNTIME_BUCKETS):
        if runtime <= edge:
            return i
    return len(RUNTIME_BUCKETS)


def decode_buckets(text: str | None) -> list[int]:
    """Per-bucket counts from the JSON column, padded to the bucket count."""
    try:
        values = json.loads(text) if text else []
    except ValueError:
        values = []
    if not isinstance(values, list):
        values = []
    counts = [int(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else 0 for v in values]
    size = len(RUNTIME_BUCKETS) + 1
    return (counts + [0] * size)[:size]


def histogram_percentile(counts: list[int], p: float) -> float | None:
    """Estimate the `p`-th percentile (0..100) from per-bucket counts by
    linear interpolation inside the bucket. The overflow bucket reports its
    lower edge: the histogram cannot say how far past it a runtime went."""
    total = sum(counts)
    if total <= 0:
        return None
    rank = p / 100 * total
    seen = 0
    for i, count in enumerate(counts):
        if count <= 0:
            continue
        if seen + count >= rank:
            if i >= len(RUNTIME_BUCKETS):
                return RUNTIME_BUCKETS[-1]
            low = RUNTIME_BUCKETS[i - 1] if i > 0 else 0.0
            high = RUNTIME_BUCKETS[i]
            return low + (high - low) * max(0.0, rank - seen) / count
        seen += count
    return RUNTIME_BUCKETS[-1]


@dataclass(frozen=True)
class RunState:
    status: str | None
    task_name: str | None
    finished_at: datetime | None
    runtime: float | None


def state_of(run: TaskRun | None) -> RunState | None:
    """What the rollup needs to know about a row, captured before a writer
    changes it."""
    if run is None:
        return None
    runtime = run.runtime_seconds
    if isinstance(runtime, bool) or not isinstance(runtime, (int, float)) or runtime < 0:
        runtime = None
    return RunState(run.status, run.task_name, _aware(run.finished_at), runtime)


def _add(pending: dict, state: RunState, sign: int, now: datetime) -> None:
    key = (minute(state.finished_at or now), state.task_name or "unknown", state.status)
    entry = pending.setdefault(key, [0, 0.0, [0] * (len(RUNTIME_BUCKETS) + 1)])
    entry[0] += sign
    if state.runtime is not None:
        entry[1] += sign * float(state.runtime)
        entry[2][bucket_index(state.runtime)] += sign


def note_change(session, before: RunState | None, run: TaskRun) -> None:
    """Record `run`'s status change since `before` for the next commit."""
    after = state_of(run)
    if after is None or (before is not None and before.status == after.status):
        return
    now = datetime.now(timezone.utc)
    pending = session.info.setdefault(_PENDING_KEY, {})
    if before is not None and before.status in ROLLUP_STATUSES:
        _add(pending, before, -1, now)
    if after.status in ROLLUP_STATUSES:
        _add(pending, after, 1, now)


def discard_pending(session) -> None:
    info = getattr(session, "info", None)
    if info is not None:
        info.pop(_PENDING_KEY, None)


def _engine_of(session):
    bind = session.get_bind()
    return getattr(bind, "engine", bind)


def _read_time(session, key: str) -> datetime | None:
    row = session.get(AppSetting, key)
    if row is None or not row.value:
        return None
    try:
        return _aware(datetime.fromisoformat(row.value))
    except ValueError:
        return None


def live_from(session, *, cached: bool = True) -> datetime | None:
    """The first minute live writers own, or None when the rollup is not
    enabled on this database (no migration 0039 marker): then nothing is
    written. A set value never changes, so it is cached per engine; a
    missing one is looked up again after a minute."""
    engine = _engine_of(session)
    if cached:
        with _cache_lock:
            entry = _live_cache.get(engine)
        if entry is not None and (entry[0] is not None or time.monotonic() - entry[1] < _NONE_TTL_SECONDS):
            return entry[0]
    value = _read_time(session, LIVE_FROM_KEY)
    try:
        with _cache_lock:
            _live_cache[engine] = (value, time.monotonic())
    except TypeError:  # not weak-referenceable: just don't cache
        pass
    return value


def covered_from(session) -> datetime | None:
    """The earliest minute the rollup is complete from, or None."""
    return _read_time(session, COVERED_FROM_KEY)


def covers(session, since: datetime) -> bool:
    """Whether a window starting at `since` can be read from the rollup."""
    start = covered_from(session)
    return start is not None and start <= minute(since)


def _ensure_row(session, key) -> None:
    from celery_manager.db.runs import insert_if_absent

    values = {"bucket_start": key[0], "task_name": key[1], "status": key[2],
              "runs": 0, "runtime_sum": 0.0, "runtime_buckets": "[]"}
    stmt = insert_if_absent(session.get_bind().dialect.name, TaskRunRollup, values,
                            ("bucket_start", "task_name", "status"))
    if stmt is not None:
        session.execute(stmt)
        return
    try:
        with session.begin_nested():
            session.execute(insert(TaskRunRollup).values(**values))
    except IntegrityError:
        pass  # another writer created it first


def apply_pending(session) -> None:
    """Apply the buffered changes to the rollup rows, in key order. Called
    inside the writer's transaction, just before it commits."""
    info = getattr(session, "info", None)
    pending = info.pop(_PENDING_KEY, None) if info is not None else None
    if not pending:
        return
    start = live_from(session)
    if start is None:
        return
    from celery_manager.db.runs import select_locked

    for key in sorted(pending):
        runs, total, buckets = pending[key]
        if key[0] < start or (runs == 0 and not any(buckets)):
            continue
        row = select_locked(session, TaskRunRollup, bucket_start=key[0], task_name=key[1], status=key[2])
        if row is None and runs > 0:
            _ensure_row(session, key)
            row = select_locked(session, TaskRunRollup, bucket_start=key[0], task_name=key[1], status=key[2])
        if row is None:
            continue  # taking back a run from a minute that was pruned
        row.runs = max(0, (row.runs or 0) + runs)
        row.runtime_sum = max(0.0, (row.runtime_sum or 0.0) + total)
        counts = decode_buckets(row.runtime_buckets)
        row.runtime_buckets = json.dumps([max(0, c + d) for c, d in zip(counts, buckets, strict=True)])


# --- reading -----------------------------------------------------------------


def window_rows(session, since: datetime, until: datetime, task_name: str | None = None,
                statuses=None):
    """Rollup rows for the minutes from `since`'s minute to `until`."""
    query = session.query(TaskRunRollup).filter(TaskRunRollup.bucket_start >= minute(since),
                                                TaskRunRollup.bucket_start <= until)
    if task_name is not None:
        query = query.filter(TaskRunRollup.task_name == task_name)
    if statuses is not None:
        query = query.filter(TaskRunRollup.status.in_(tuple(statuses)))
    return query.all()


def stored_totals(session) -> dict[tuple[str, str], int] | None:
    """`{(task, status): runs}` for finished runs, from the rollup, or None
    when the rollup does not reach back to the oldest stored finished run
    (then the caller counts `task_runs`). Rollup rows are pruned with the
    same retention rules as runs, so the sum covers runs inside retention."""
    start = covered_from(session)
    if start is None:
        return None
    oldest = session.query(func.min(TaskRun.finished_at)).scalar()
    if oldest is None or minute(oldest) < start:
        # Nothing finished yet (then a scan is cheap), or runs older than
        # the rollup are still stored.
        return None
    totals: dict[tuple[str, str], int] = {}
    for name, status, runs in (session.query(TaskRunRollup.task_name, TaskRunRollup.status,
                                             func.sum(TaskRunRollup.runs))
                               .group_by(TaskRunRollup.task_name, TaskRunRollup.status)):
        if runs:
            totals[(name, status)] = int(runs)
    return totals


# --- backfill and pruning ----------------------------------------------------


class RollupNotEnabled(RuntimeError):
    """The database has no rollup marker (migration 0039 has not run)."""


def _set_time(session, key: str, value: datetime) -> None:
    row = session.get(AppSetting, key)
    if row is None:
        row = AppSetting(key=key)
        session.add(row)
    row.value = value.isoformat()
    row.updated_at = datetime.now(timezone.utc)
    row.updated_by = "rollup"


def backfill(session, days: int, now: datetime | None = None, chunk: int = 1000) -> dict:
    """Rebuild the rollup for the `days` before the live writers took over,
    from the finished runs in `task_runs`, in one transaction: the rows of
    that window are deleted and rebuilt, so a second run gives the same
    result. Runs with no `finished_at` cannot be placed in a minute and are
    left out. Moves `rollup_covered_from` back to the window's start."""
    if days < 1:
        raise ValueError("days must be at least 1")
    now = _aware(now) or datetime.now(timezone.utc)
    end = live_from(session, cached=False)
    if end is None:
        raise RollupNotEnabled("the rollup is not enabled on this database: run `celery-manager migrate` first")
    start = minute(now - timedelta(days=days))
    if start >= end:
        return {"start": start.isoformat(), "end": end.isoformat(), "rows": 0, "runs": 0}
    session.execute(delete(TaskRunRollup).where(TaskRunRollup.bucket_start >= start,
                                                TaskRunRollup.bucket_start < end))
    pending: dict = {}
    runs = 0
    query = (session.query(TaskRun.task_name, TaskRun.status, TaskRun.finished_at, TaskRun.runtime_seconds)
             .filter(TaskRun.finished_at >= start, TaskRun.finished_at < end,
                     TaskRun.status.in_(tuple(ROLLUP_STATUSES)))
             .execution_options(yield_per=5000))
    for name, status, finished_at, runtime in query:
        if isinstance(runtime, bool) or not isinstance(runtime, (int, float)) or runtime < 0:
            runtime = None
        _add(pending, RunState(status, name, _aware(finished_at), runtime), 1, now)
        runs += 1
    rows = [{"bucket_start": key[0], "task_name": key[1], "status": key[2], "runs": value[0],
             "runtime_sum": value[1], "runtime_buckets": json.dumps(value[2])}
            for key, value in sorted(pending.items())]
    for i in range(0, len(rows), chunk):
        session.execute(insert(TaskRunRollup), rows[i:i + chunk])
    current = covered_from(session)
    if current is None or start < current:
        _set_time(session, COVERED_FROM_KEY, start)
    session.commit()
    return {"start": start.isoformat(), "end": end.isoformat(), "rows": len(rows), "runs": runs}


def prune(session, rules, now: datetime) -> int:
    """Delete rollup rows past the retention rules, the way `prune_runs`
    deletes runs (`failed_days` keeps failed minutes longer). Returns the
    number of rows deleted."""
    from sqlalchemy import and_, or_

    deleted = 0
    names = [r[0] for r in session.query(TaskRunRollup.task_name).distinct().all()]
    for name in sorted(names):
        days = rules.days_for(name)
        if days is None:
            continue
        cutoff = now - timedelta(days=days)
        failed_cutoff = now - timedelta(days=max(days, rules.failed_days or 0))
        condition = and_(TaskRunRollup.task_name == name, or_(
            and_(TaskRunRollup.status != "failed", TaskRunRollup.bucket_start < cutoff),
            and_(TaskRunRollup.status == "failed", TaskRunRollup.bucket_start < failed_cutoff)))
        deleted += session.execute(delete(TaskRunRollup).where(condition)).rowcount or 0
        session.commit()
    return deleted
