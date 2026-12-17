"""Repair `task_runs` after the events listener was down.

Celery events are not stored: one sent while nothing listened is gone, so a
run can stay `queued` or `started` for ever. Three passes close the gap:

1. Result backend: a run that has been open for `reconcile_after_seconds` is
   looked up (one `mget` per batch when the backend has one, else
   `backend.get_task_meta`); a terminal answer is applied and the row is
   marked `status_source = "backend"`. A run still open backs off
   (`after * 2**checks`, at most an hour); a run waiting on a future ETA is not
   looked up, and a `lost` run older than `reconcile_lost_days` leaves the scan.
2. Workers and broker: a still-`started` run that every expected worker
   denies holding (active, reserved, scheduled) and that the Redis unacked set
   does not hold is marked `lost`. If any source is unknown, nothing changes.
   Nothing is marked during `reconcile_warmup_seconds` after the thread starts,
   and the long-running loop requires the run to be absent on two consecutive
   checks. A later lifecycle event overwrites `lost`.
3. Seed (listener start only): tasks workers report as active or reserved
   get a row if they have none.
4. Cancel escalation (only with `cancel_grace_seconds`): a cooperative cancel
   still open after the grace period is revoked, and after as long again,
   terminated with SIGTERM.

`queued` and `retried` runs are never marked `lost`: they may be waiting in a
queue, which cannot be searched.
"""
from __future__ import annotations

import json
import logging
import threading
from datetime import datetime, timedelta, timezone

from celery_manager.db.models import TaskRun, WorkerState
from celery_manager.db.runs import (
    _select_locked,
    commit_with_deadlock_retry,
    lock_task_run,
)
from celery_manager.events.listener import (
    _merge_call_argument,
    _normalise_call_argument,
)
from celery_manager.redaction import redact_run

logger = logging.getLogger(__name__)

OPEN_STATUSES = ("queued", "started", "retried", "lost")
_BACKEND_STATUS = {"SUCCESS": "succeeded", "FAILURE": "failed", "REVOKED": "revoked"}
LOST_REASON = "Lost: no worker holds this task and the broker does not"
_WORKER_FRESH_SECONDS = 120


def _aware(value: datetime | None) -> datetime | None:
    return value.replace(tzinfo=timezone.utc) if value is not None and value.tzinfo is None else value


def _backend(app):
    from celery.backends.base import DisabledBackend
    backend = app.backend
    return None if isinstance(backend, DisabledBackend) else backend


def _done_at(meta: dict) -> datetime | None:
    value = meta.get("date_done")
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value)
        except ValueError:
            return None
    return _aware(value) if isinstance(value, datetime) else None


def _apply_backend(run: TaskRun, meta: dict, config) -> bool:
    status = _BACKEND_STATUS.get(meta.get("status"))
    if status is None or run.status not in OPEN_STATUSES:
        return False
    from sqlalchemy.orm import object_session

    from celery_manager.db.rollup import note_change, state_of
    before = state_of(run)
    limit = config.result_max_bytes
    run.status, run.status_source = status, "backend"
    run.finished_at = _done_at(meta) or datetime.now(timezone.utc)
    result = meta.get("result")
    if status == "succeeded" and config.store_results and run.result_repr is None:
        from celery_manager.logcapture import result_fields
        for key, value in result_fields(result, config).items():
            setattr(run, key, value)
    elif status == "failed":
        run.exception = repr(result)[:limit]
        if meta.get("traceback"):
            run.traceback = str(meta["traceback"])[:limit]
    if run.task_name == "unknown" and meta.get("name"):
        run.task_name = meta["name"]
    if meta.get("args") is not None:
        run.args = _merge_call_argument(run.args, meta["args"], "[]")
    if meta.get("kwargs") is not None:
        run.kwargs = _merge_call_argument(run.kwargs, meta["kwargs"], "{}")
    redact_run(config, run)
    session = object_session(run)
    if session is not None:
        note_change(session, before, run)
    return True


def _held_task_ids(app, timeout: float, expected: set[str]) -> set[str] | None:
    """Task ids workers say they hold, or None unless every expected worker
    answered the ping and all three follow-up inspects."""
    names = sorted(app.control.inspect(timeout=timeout).ping() or {})
    if not names or expected - set(names):
        return None
    follow_up = app.control.inspect(destination=names, timeout=timeout, limit=len(names))
    held: set[str] = set()
    for call in (follow_up.active, follow_up.reserved, follow_up.scheduled):
        replies = call()
        if not replies or set(names) - set(replies):
            return None
        for items in replies.values():
            for item in items or []:
                request = item.get("request", item) if call.__name__ == "scheduled" else item
                if isinstance(request, dict) and request.get("id"):
                    held.add(request["id"])
    return held


def _broker_task_ids(app, session, timeout: float) -> set[str] | None:
    """Task ids in the Redis unacked set, or None when the broker cannot say."""
    from celery_manager.control.unacked import list_unacked
    listing = list_unacked(app, session, timeout)
    if not listing["supported"] or listing["total"] > len(listing["entries"]):
        return None
    if any(not e["task_id"] or e["message_missing"] for e in listing["entries"]):
        return None
    return {e["task_id"] for e in listing["entries"]}


def _lost_candidates_held(config, session) -> set[str] | None:
    """Ids that something still holds; None means "do not conclude anything"."""
    app, timeout = config.celery_app, config.inspect_timeout_seconds
    fresh = datetime.now(timezone.utc) - timedelta(seconds=_WORKER_FRESH_SECONDS)
    expected = {w.hostname for w in session.query(WorkerState).filter(WorkerState.state == "online")
                if _aware(w.last_seen_at) >= fresh}
    try:
        workers = _held_task_ids(app, timeout, expected)
        broker = _broker_task_ids(app, session, timeout) if workers is not None else None
    except Exception:
        logger.warning("celery-manager reconcile: could not read workers or broker", exc_info=True)
        return None
    return None if workers is None or broker is None else workers | broker


_BACKOFF_CAP_SECONDS = 3600
# Ids remembered between passes for the two-pass `lost` rule. Bounded so a
# pathological backlog cannot grow the reconciler's memory without limit.
_ABSENT_MEMORY = 100_000


def _backoff_filter(after: float, now: datetime):
    """Rows due for a lookup: never checked, or checked longer ago than
    `after * 2**checks` (capped at an hour). Written as one OR term per
    exponent so it is plain SQL on every engine."""
    from sqlalchemy import and_, or_
    terms = [TaskRun.reconcile_checked_at.is_(None)]
    checks = 0
    while after * 2 ** checks < _BACKOFF_CAP_SECONDS:
        terms.append(and_(TaskRun.reconcile_checks == checks,
                          TaskRun.reconcile_checked_at < now - timedelta(seconds=after * 2 ** checks)))
        checks += 1
    terms.append(and_(or_(TaskRun.reconcile_checks >= checks, TaskRun.reconcile_checks.is_(None)),
                      TaskRun.reconcile_checked_at < now - timedelta(seconds=_BACKOFF_CAP_SECONDS)))
    return or_(*terms)


def _scan_filter(config, now: datetime):
    """Open runs worth a decision: untouched for `reconcile_after_seconds`, not
    waiting on a future ETA, and not `lost` for longer than `reconcile_lost_days`."""
    from sqlalchemy import and_, not_, or_
    cutoff = now - timedelta(seconds=config.reconcile_after_seconds)
    lost_days = getattr(config, "reconcile_lost_days", 1)
    return and_(
        TaskRun.source == "celery", TaskRun.status.in_(OPEN_STATUSES), TaskRun.updated_at < cutoff,
        or_(TaskRun.eta.is_(None), TaskRun.eta < now),
        not_(and_(TaskRun.status == "lost", TaskRun.updated_at < now - timedelta(days=lost_days))),
    )


def _backend_metas(backend, task_ids: list[str]) -> dict:
    """Result-backend metadata per id: one `mget` when the backend has one
    (Redis and the other key/value backends), else one lookup per id. A
    failed lookup leaves that id out."""
    metas: dict = {}
    if backend is None or not task_ids:
        return metas
    if callable(getattr(backend, "mget", None)) and callable(getattr(backend, "get_key_for_task", None)):
        try:
            values = backend.mget([backend.get_key_for_task(task_id) for task_id in task_ids])
            for task_id, value in zip(task_ids, values):
                metas[task_id] = backend.decode_result(value) if value else {"status": "PENDING", "result": None}
            return metas
        except Exception:  # noqa: BLE001 — fall back to single lookups
            logger.warning("celery-manager reconcile: bulk backend read failed; looking runs up one by one")
            metas.clear()
    for task_id in task_ids:
        try:
            metas[task_id] = backend.get_task_meta(task_id)
        except Exception:  # noqa: BLE001 — one bad lookup must not stop the pass
            logger.warning("celery-manager reconcile: backend lookup failed for %s", task_id)
    return metas


def reconcile_once(config, session_factory, *, now: datetime | None = None, warm: bool = True,
                   state: dict | None = None, count_skipped: bool = False) -> dict:
    """One pass over open runs that are due for a check.

    Returns counts: `checked`, `from_backend`, `lost` (and `skipped_backoff`
    with `count_skipped`). Nothing is marked `lost` unless `warm`. With a
    `state` dict (kept by `run_forever` between passes) a run is marked `lost`
    only when it was also absent the previous time it was checked; without
    one (`reconcile --once`) a single pass decides."""
    from sqlalchemy import func, not_, update
    app = config.celery_app
    now = now or datetime.now(timezone.utc)
    base = _scan_filter(config, now)
    due = _backoff_filter(config.reconcile_after_seconds, now)
    backend = _backend(app)
    counts = {"checked": 0, "from_backend": 0, "lost": 0}
    if count_skipped:
        with session_factory() as session:
            counts["skipped_backoff"] = session.query(func.count(TaskRun.id)).filter(base, not_(due)).scalar() or 0
    still_started: list[str] = []
    last_id = 0
    while True:
        with session_factory() as session:
            rows = (session.query(TaskRun.id, TaskRun.task_id)
                    .filter(base, due, TaskRun.id > last_id)
                    .order_by(TaskRun.id).limit(config.reconcile_batch_size).all())
            if not rows:
                break
            last_id = rows[-1].id
            metas = _backend_metas(backend, [task_id for _, task_id in rows])
            for row_id, task_id in rows:
                counts["checked"] += 1
                meta = metas.get(task_id)
                outcome = [None]

                def write(row_id=row_id, task_id=task_id, meta=meta, outcome=outcome):
                    outcome[0] = None
                    run = _select_locked(session, task_id)
                    if run is None:  # purged since the listing
                        return
                    if meta is not None and _apply_backend(run, meta, config):
                        outcome[0] = "from_backend"
                        return
                    if run.status == "started":
                        outcome[0] = "started"
                    # Still open: back off. `updated_at` is set to itself so
                    # the check is not published as a change.
                    session.execute(update(TaskRun).where(TaskRun.id == row_id).values(
                        reconcile_checked_at=now, reconcile_checks=func.coalesce(TaskRun.reconcile_checks, 0) + 1,
                        updated_at=TaskRun.updated_at).execution_options(synchronize_session=False))

                commit_with_deadlock_retry(session, write)
                if outcome[0] == "from_backend":
                    counts["from_backend"] += 1
                elif outcome[0] == "started":
                    still_started.append(task_id)
    held = None
    if still_started and warm:
        with session_factory() as session:
            held = _lost_candidates_held(config, session)
    previous = state.get("absent", set()) if state is not None else None
    absent = set() if held is None else {task_id for task_id in still_started if task_id not in held}
    if state is not None:
        if held is None:
            state["absent"] = set()  # undecided: the next agreement starts over
        else:
            # Ids absent now are remembered; held ids and ids not checked in
            # this pass (backoff) keep their previous verdict until rechecked.
            checked = set(still_started)
            kept = {task_id for task_id in previous if task_id not in checked}
            state["absent"] = set(list(kept | absent)[:_ABSENT_MEMORY])
    to_mark = absent if previous is None else absent & previous
    if to_mark:
        with session_factory() as session:
            for task_id in sorted(to_mark):
                marked = [False]

                def mark(task_id=task_id, marked=marked):
                    marked[0] = False
                    run = _select_locked(session, task_id)
                    if run is not None and run.status == "started":  # a late event may have moved it on
                        run.status, run.status_source, run.exception = "lost", "reconcile", LOST_REASON
                        marked[0] = True

                commit_with_deadlock_retry(session, mark)
                if marked[0]:
                    counts["lost"] += 1
    return counts


def seed_inflight(config, session_factory) -> int:
    """Create rows for tasks workers report as active or reserved and that have none."""
    app, created = config.celery_app, 0
    inspect = app.control.inspect(timeout=config.inspect_timeout_seconds)
    for state, status in (("reserved", "queued"), ("active", "started")):
        replies = getattr(inspect, state)() or {}
        for worker, items in replies.items():
            for item in items or []:
                if not isinstance(item, dict) or not item.get("id"):
                    continue
                with session_factory() as session:
                    if session.query(TaskRun.id).filter(TaskRun.task_id == item["id"]).first() is not None:
                        continue

                    inserted = [False]

                    def write(item=item, worker=worker, status=status, inserted=inserted):
                        inserted[0] = False
                        if session.query(TaskRun.id).filter(TaskRun.task_id == item["id"]).first() is not None:
                            return
                        run = lock_task_run(session, item["id"], seed={"task_name": item.get("name") or "unknown", "status": status})
                        if run.status_source not in (None, "seed") or run.worker is not None:
                            return
                        run.status_source, run.worker = "seed", worker
                        run.queue = (item.get("delivery_info") or {}).get("routing_key")
                        run.args = _normalise_call_argument(item.get("args", "[]"))
                        run.kwargs = _normalise_call_argument(item.get("kwargs", "{}"))
                        redact_run(config, run)
                        started = item.get("time_start")
                        if status == "started" and isinstance(started, (int, float)):
                            run.started_at = datetime.fromtimestamp(started, timezone.utc)
                        inserted[0] = True

                    commit_with_deadlock_retry(session, write)
                    if inserted[0]:
                        created += 1
    return created


ESCALATION_ACTOR = "celery-manager (cancel grace)"
_ESCALATE_STATUSES = ("queued", "received", "started", "retried")


def escalate_cancels(config, session_factory, now: datetime | None = None) -> int:
    """Escalate cooperative cancels the task has not honoured. A no-op unless
    `config.cancel_grace_seconds` is set. Once the grace has passed since
    the request, the run is revoked (and the revoke stored); once it has
    passed again since that revoke, it is terminated with SIGTERM. Returns
    the number of revoke broadcasts sent."""
    grace = getattr(config, "cancel_grace_seconds", None)
    app = getattr(config, "celery_app", None)
    if not grace or app is None:
        return 0
    from celery_manager.control.revokes import remember_revokes
    from celery_manager.db.run_control import RevokedTask

    now = now or datetime.now(timezone.utc)
    window = timedelta(seconds=grace)
    sent = 0
    with session_factory() as session:
        candidates = session.query(TaskRun.task_id, TaskRun.cancel_requested_at).filter(
            TaskRun.cancel_requested_at.isnot(None), TaskRun.status.in_(_ESCALATE_STATUSES),
            TaskRun.source == "celery").all()
        for task_id, asked in candidates:
            if _aware(asked) > now - window:
                continue
            stored = session.get(RevokedTask, task_id)
            if stored is not None and stored.terminate:
                continue  # already terminated
            if stored is None:
                terminate = False
            elif _aware(stored.requested_at) <= now - window:
                terminate = True
            else:
                continue
            try:
                if terminate:
                    app.control.revoke(task_id, terminate=True, signal="SIGTERM")
                else:
                    app.control.revoke(task_id, terminate=False)
                sent += 1
                remember_revokes(session, [task_id], terminate=terminate, signal="SIGTERM" if terminate else None,
                                 username=ESCALATION_ACTOR, now=now,
                                 retention_hours=getattr(config, "revoke_retention_hours", 48))
                session.commit()
                logger.info("celery-manager: cancel of %s not honoured within %ss; %s", task_id, grace,
                            "terminated" if terminate else "revoked")
            except Exception:
                session.rollback()
                logger.warning("celery-manager: could not escalate the cancel of %s", task_id, exc_info=True)
    return sent


def run_forever(config, session_factory, stop: threading.Event | None = None, *, seed: bool = False,
                gate: threading.Event | None = None) -> None:
    """Reconcile every `reconcile_interval_seconds`. With `gate` (the
    listener's lease), passes run only while it is set; the warm-up restarts
    each time it is gained."""
    import time
    stop = stop or threading.Event()
    interval = config.reconcile_interval_seconds or 60.0
    warmup = getattr(config, "reconcile_warmup_seconds", 180.0)
    state: dict = {}
    started: float | None = None
    seeded = not seed
    while not stop.is_set():
        if gate is not None and not gate.is_set():
            started, state = None, {}
            stop.wait(1)
            continue
        if started is None:
            started = time.monotonic()
        if not seeded:
            seeded = True
            try:
                logger.info("celery-manager reconcile: seeded %d in-flight run(s)", seed_inflight(config, session_factory))
            except Exception:
                logger.warning("celery-manager reconcile: seeding failed", exc_info=True)
        try:
            counts = reconcile_once(config, session_factory, warm=time.monotonic() - started >= warmup, state=state)
            if counts["from_backend"] or counts["lost"]:
                logger.info("celery-manager reconcile: %s", json.dumps(counts))
        except Exception:
            logger.exception("celery-manager reconcile: pass failed")
        try:
            escalate_cancels(config, session_factory)
        except Exception:
            logger.exception("celery-manager reconcile: cancel escalation failed")
        stop.wait(interval)


def start_in_background(config, session_factory, gate: threading.Event | None = None
                        ) -> tuple[threading.Thread, threading.Event] | None:
    """Run the reconciler next to the events listener. None when
    `reconcile_interval_seconds` is 0."""
    if not config.reconcile_interval_seconds:
        return None
    stop = threading.Event()
    thread = threading.Thread(target=run_forever, args=(config, session_factory, stop),
                              kwargs={"seed": True, "gate": gate}, name="cm-reconcile", daemon=True)
    thread.start()
    return thread, stop
