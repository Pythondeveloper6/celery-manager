"""Runtime snapshots: with `inspect_source = "snapshot"` the events listener
process asks workers and the broker every `inspect_snapshot_seconds` and
stores the replies, so dashboard reads never wait on the broker (a mounted
dashboard in a synchronous WSGI host otherwise holds a request worker per
broker call)."""
from __future__ import annotations

import json
import logging
import threading
from datetime import datetime, timedelta, timezone

from celery_manager.db.models import AppSetting

logger = logging.getLogger("celery_manager")
KEYS = {
    "workers": "runtime_snapshot:workers",
    "queues": "runtime_snapshot:queues",
    "delayed": "runtime_snapshot:delayed",
    "unacked": "runtime_snapshot:unacked",
    "broker": "runtime_snapshot:broker",
    "rate_limits": "runtime_snapshot:rate_limits",
    "rabbitmq_overview": "runtime_snapshot:rabbitmq_overview",
    "rabbitmq_dlqs": "runtime_snapshot:rabbitmq_dlqs",
}
# Workers and queues are collected every `inspect_snapshot_seconds`, the rest
# every this many times that.
SLOW_FACTOR = 3
SLOW_KINDS = ("delayed", "unacked", "broker", "rate_limits", "rabbitmq_overview", "rabbitmq_dlqs")


def _store(session, kind, value, now):
    row = session.get(AppSetting, KEYS[kind]) or AppSetting(key=KEYS[kind])
    row.value, row.updated_at = json.dumps(value, default=str), now
    session.add(row)
    session.commit()


def _due(session, kind, interval, now) -> bool:
    row = session.get(AppSetting, KEYS[kind])
    if row is None or row.value is None or row.updated_at is None:
        return True
    at = row.updated_at if row.updated_at.tzinfo else row.updated_at.replace(tzinfo=timezone.utc)
    return (now - at).total_seconds() >= interval * SLOW_FACTOR * 0.9


def collect_once(config, session_factory) -> None:
    """Store one snapshot of each source; a failing source keeps its last one."""
    from celery_manager.control import broker as broker_module
    from celery_manager.control import rabbitmq
    from celery_manager.control import unacked as unacked_module
    from celery_manager.control import workers as workers_module
    from celery_manager.control.queues import list_queues
    now = datetime.now(timezone.utc)
    app, timeout = config.celery_app, config.inspect_timeout_seconds
    interval = config.inspect_snapshot_seconds
    sources = {
        "workers": lambda s: workers_module.inspect_workers(app, timeout),
        "queues": lambda s: rabbitmq.annotate_queues(config, list_queues(app, s)),
        # Masked: a stored snapshot never holds task arguments.
        "delayed": lambda s: workers_module.list_delayed_tasks(app, s, timeout, reveal_args=False),
        "unacked": lambda s: unacked_module.list_unacked(app, s, timeout),
        "broker": lambda s: broker_module.broker_health(app),
        "rate_limits": lambda s: workers_module.list_task_rate_limits(app, s),
        "rabbitmq_overview": lambda s: rabbitmq.overview(config),
        "rabbitmq_dlqs": lambda s: rabbitmq.list_dlqs(config),
    }
    with session_factory() as session:
        for kind, fetch in sources.items():
            try:
                if kind in SLOW_KINDS and not _due(session, kind, interval, now):
                    continue
                _store(session, kind, fetch(session), now)
            except Exception:
                session.rollback()
                logger.warning("celery-manager: %s snapshot failed", kind, exc_info=True)


def read(session, kind):
    """`(value, taken_at)` of the last snapshot, or `(None, None)`."""
    row = session.get(AppSetting, KEYS[kind])
    if row is None or row.value is None:
        return None, None
    at = row.updated_at if row.updated_at.tzinfo else row.updated_at.replace(tzinfo=timezone.utc)
    return json.loads(row.value), at


def snapshot_metadata(config, kind, at):
    interval = config.inspect_snapshot_seconds * (SLOW_FACTOR if kind in SLOW_KINDS else 1)
    return {
        "snapshot_at": at.isoformat() if at else None,
        "snapshot_stale_at": (at + timedelta(seconds=3 * interval)).isoformat() if at else None,
    }


def snapshot_or(request, kind, live_fn, *, shape=None, empty=None, live: bool = False):
    """Answer a read from the stored snapshot when `inspect_source` is
    `"snapshot"`, otherwise (or when `live` is set) from `live_fn()`.

    The snapshot answer is the stored value (a list is wrapped under `kind`)
    plus `snapshot: true` and `snapshot_at` (null before the first one).
    `shape` turns the stored value into the response body; `empty` is the
    body before any snapshot exists.
    """
    config = request.app.state.cm_config
    if live or config.inspect_source != "snapshot":
        return live_fn()
    with request.app.state.cm_session_factory() as session:
        value, at = read(session, kind)
    if value is None:
        value = empty() if callable(empty) else (empty if empty is not None else {})
    if shape is not None:
        value = shape(value)
    body = dict(value) if isinstance(value, dict) else {kind: value}
    return {**body, "snapshot": True, **snapshot_metadata(config, kind, at)}


def start_in_background(config, session_factory, gate: threading.Event | None = None):
    """Run the collector on a daemon thread; a no-op unless
    `inspect_source == "snapshot"`. With `gate` (the listener lease), it
    collects only while the gate is set."""
    if config.inspect_source != "snapshot" or config.celery_app is None:
        return None
    stop = threading.Event()

    def loop():
        while True:
            if gate is not None and not gate.is_set():
                if stop.wait(1):
                    return
                continue
            try:
                collect_once(config, session_factory)
            except Exception:
                logger.warning("celery-manager: snapshot collection failed", exc_info=True)
            if stop.wait(config.inspect_snapshot_seconds):
                return

    threading.Thread(target=loop, name="cm-snapshots", daemon=True).start()
    return stop
