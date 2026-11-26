"""Cooperative cancel, read from inside a running task.

    for i, row in enumerate(rows):
        if report_progress(i, len(rows)):   # True once a cancel was requested
            break
        ...
    raise_if_cancelled()                    # or stop with TaskCancelled

A run that ends with `TaskCancelled`, or returns normally after the flag was
seen (the `break` above), is recorded as `cancelled`, not failed or succeeded.

`TaskCancelled` derives from Celery's `Ignore`, so `autoretry_for` never
retries it. Through `Ignore` it is still an `Exception`: a body that catches
`Exception` broadly swallows it too, and must re-raise it.
"""
from __future__ import annotations

import threading
import time

from celery.exceptions import Ignore

_checked: dict[str, tuple[float, bool]] = {}
_lock = threading.Lock()


class TaskCancelled(Ignore):
    """Raised by `raise_if_cancelled()`; the run is recorded as `cancelled`.

    A subclass of `celery.exceptions.Ignore` (and so of `Exception`): Celery's
    `autoretry_for` wrapper re-raises `Ignore` instead of retrying it."""


def cancel_requested() -> bool:
    """True once an operator asked this run to stop. Re-reads the flag at
    most every `cancel_check_interval_seconds`; False outside a task or when
    the flag cannot be read. Never raises."""
    try:
        from celery_manager import decorator
        from celery_manager.progress import _resolve_run

        task_id, _ = _resolve_run()
        sessions = decorator._sessions()
        if not task_id or sessions is None:
            return False
        interval = getattr(decorator._settings(), "cancel_check_interval_seconds", 2.0)
        now = time.monotonic()
        with _lock:
            cached = _checked.get(task_id)
        if cached is not None and (cached[1] or now - cached[0] < interval):
            return cached[1]
        from celery_manager.db.models import TaskRun
        from celery_manager.telemetry import guarded
        with guarded(decorator._settings()), sessions() as session:
            value = session.query(TaskRun.cancel_requested_at).filter_by(task_id=task_id).scalar() is not None
            if value:
                _mark_seen(session, task_id)
        note(task_id, value, now)
        return value
    except Exception:  # noqa: BLE001 - a failed read must not fail the task
        return False


def raise_if_cancelled() -> None:
    if cancel_requested():
        raise TaskCancelled("cancel requested")


def _mark_seen(session, task_id: str) -> None:
    """Stamp `cancel_seen_at` the first time the run reads its flag."""
    from datetime import datetime, timezone

    from celery_manager.db.models import TaskRun
    session.query(TaskRun).filter(TaskRun.task_id == task_id, TaskRun.cancel_seen_at.is_(None)).update(
        {TaskRun.cancel_seen_at: datetime.now(timezone.utc)}, synchronize_session=False)
    session.commit()


def note(task_id: str, value: bool, now: float | None = None) -> None:
    """Cache a flag read elsewhere (the progress write returns it)."""
    with _lock:
        if len(_checked) > 10_000:
            _checked.clear()
        _checked[task_id] = (time.monotonic() if now is None else now, bool(value))


def seen(task_id: str) -> bool:
    """True when this process has already read the flag as set for `task_id`.
    No query: the run's terminal write uses it to record `cancelled`."""
    with _lock:
        cached = _checked.get(task_id)
    return bool(cached and cached[1])


def forget(task_id: str) -> None:
    with _lock:
        _checked.pop(task_id, None)
