"""Durable revokes: workers keep revoked ids in memory only, so a revoke is
stored here, re-sent to each worker that comes online, and checked at run
start until it expires."""
from __future__ import annotations

import logging
import queue
import threading
from datetime import datetime, timedelta, timezone

from sqlalchemy.exc import IntegrityError

from celery_manager.db.models import TaskRun
from celery_manager.db.run_control import RevokedTask

logger = logging.getLogger(__name__)

ETA_MARGIN = timedelta(hours=1)
CHUNK = 100


def remember_revokes(session, task_ids, *, terminate=False, username=None, retention_hours=48, now=None,
                     signal=None) -> None:
    """Store revokes for `task_ids` (the caller commits). A run's ETA, when
    known and later, extends its expiry to the ETA plus a margin. `signal`
    is kept for a terminate, so a re-send uses the same one.

    Each id is inserted inside its own savepoint; when another writer stored
    the same id first, that row is updated instead, so one conflict never
    loses the rest of the batch."""
    ids = list(dict.fromkeys(t for t in task_ids if t))
    if not ids:
        return
    now = now or datetime.now(timezone.utc)
    default = now + timedelta(hours=retention_hours)
    etas = dict(session.query(TaskRun.task_id, TaskRun.eta).filter(TaskRun.task_id.in_(ids)).all())
    for task_id in ids:
        eta = etas.get(task_id)
        if eta is not None and eta.tzinfo is None:
            eta = eta.replace(tzinfo=timezone.utc)
        expires = max(default, eta + ETA_MARGIN) if eta is not None else default
        values = {"terminate": bool(terminate), "signal": signal if terminate else None,
                  "requested_by": username, "requested_at": now, "expires_at": expires}
        row = session.get(RevokedTask, task_id)
        if row is not None:
            for key, value in values.items():
                setattr(row, key, value)
            continue
        try:
            with session.begin_nested():
                session.add(RevokedTask(task_id=task_id, **values))
                session.flush()
        except IntegrityError:
            # Stored by a concurrent cancel since the read above: an UPDATE
            # sees the committed row even under repeatable read.
            session.query(RevokedTask).filter(RevokedTask.task_id == task_id).update(
                values, synchronize_session=False)


def live_revokes(session, now=None) -> list[RevokedTask]:
    now = now or datetime.now(timezone.utc)
    return session.query(RevokedTask).filter(RevokedTask.expires_at > now).all()


def resend_revokes(celery_app, session, hostname: str, now=None) -> int:
    """Re-send live revokes to one worker that just came online, grouped by
    `(terminate, signal)` so a terminate goes out with its stored signal."""
    rows = live_revokes(session, now)
    groups: dict[tuple[bool, str | None], list[str]] = {}
    for row in rows:
        terminate = bool(row.terminate)
        groups.setdefault((terminate, row.signal if terminate else None), []).append(row.task_id)
    for (terminate, signal), ids in sorted(groups.items(), key=lambda item: (item[0][0], item[0][1] or "")):
        extra = {"signal": signal} if signal else {}
        for start in range(0, len(ids), CHUNK):
            celery_app.control.revoke(ids[start:start + CHUNK], terminate=terminate, destination=[hostname], **extra)
    return len(rows)


class RevokeResender:
    """Re-sends stored revokes to workers that come online, on one daemon
    thread fed by a queue, so the event capture thread never waits on the
    database or the broker. A hostname already waiting is not queued twice.
    Hostnames still queued when the process exits are lost; the run-start
    check (`is_revoked`) still stops tracked tasks."""

    def __init__(self, celery_app, session_factory):
        self._celery_app = celery_app
        self._session_factory = session_factory
        self._queue: queue.Queue = queue.Queue()
        self._pending: set[str] = set()
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None

    def submit(self, hostname: str) -> bool:
        """Queue a re-send; False when one for `hostname` is already waiting."""
        with self._lock:
            if hostname in self._pending:
                return False
            self._pending.add(hostname)
            if self._thread is None:
                self._thread = threading.Thread(target=self._drain, name="cm-revoke-resend", daemon=True)
                self._thread.start()
        self._queue.put(hostname)
        return True

    def stop(self) -> None:
        with self._lock:
            if self._thread is None:
                return
            self._thread = None
            self._queue.put(None)

    def _drain(self) -> None:
        while True:
            hostname = self._queue.get()
            if hostname is None:
                return
            with self._lock:
                self._pending.discard(hostname)
            try:
                with self._session_factory() as session:
                    resend_revokes(self._celery_app, session, hostname)
            except Exception:  # a failure loses this re-send only
                logger.warning("celery-manager: could not re-send revokes to %s", hostname, exc_info=True)


def is_revoked(session, task_id: str, now=None) -> bool:
    row = session.get(RevokedTask, task_id)
    if row is None:
        return False
    expires = row.expires_at if row.expires_at.tzinfo else row.expires_at.replace(tzinfo=timezone.utc)
    return expires > (now or datetime.now(timezone.utc))


def prune_revokes(session, now=None, dry_run=False) -> int:
    expired = RevokedTask.expires_at <= (now or datetime.now(timezone.utc))
    query = session.query(RevokedTask).filter(expired)
    if dry_run:
        return query.count()
    deleted = query.delete(synchronize_session=False)
    session.commit()
    return deleted
