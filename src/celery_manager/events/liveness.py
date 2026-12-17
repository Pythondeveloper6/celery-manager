"""Liveness of the events listener: counters, a durable heartbeat row and the
probes a container platform can read without credentials."""
from __future__ import annotations

import hashlib
import json
import logging
import os
import socket
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from sqlalchemy.exc import IntegrityError

# The pre-0.3.0b3 single shared row. Still read by `listener_health` for one
# release, so a listener that has not been upgraded yet stays visible.
HEARTBEAT_KEY = "listener_heartbeat"
# One row per listener process: `listener_heartbeat:<instance id>`.
HEARTBEAT_PREFIX = HEARTBEAT_KEY + ":"
HEARTBEAT_SECONDS = 15
# Neither an event nor a confirmed connection for this long: unhealthy.
SILENT_SECONDS = 120
# Rows of listeners that stopped writing are deleted after this long.
HEARTBEAT_ROW_TTL = timedelta(days=1)
log = logging.getLogger(__name__)
_heartbeat_write_lock = threading.Lock()


class ListenerStats:
    """Counters shared by the capture thread and the heartbeat thread."""

    def __init__(self):
        self.instance_id = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:6]}"
        self.started = time.monotonic()
        self.last_event_mono = self.started
        self.last_event_at: datetime | None = None
        # Last time the broker connection (or, on a standby, the store) was
        # confirmed working, so an idle cluster with no events is healthy.
        self.connected_mono: float | None = None
        self.connected_at: datetime | None = None
        # None: no lease configured (every listener captures).
        self.leader: bool | None = None
        self.processed = 0
        self.failed = 0
        self.reconnects = 0
        self.clock_skew = 0
        self.lag_seconds: float | None = None
        self.write_latency_seconds: float | None = None
        self.buffer_depth = 0
        self.batch_fallbacks = 0

    def mark_connected(self) -> None:
        self.connected_mono = time.monotonic()
        self.connected_at = datetime.now(timezone.utc)

    def healthy(self) -> bool:
        """An event arrived, or the connection was confirmed, within
        SILENT_SECONDS. Workers scaled to zero send no events; that alone
        must not fail the probe."""
        latest = max(self.last_event_mono, self.connected_mono or self.last_event_mono)
        return time.monotonic() - latest < SILENT_SECONDS

    def snapshot(self) -> dict:
        return {
            "at": datetime.now(timezone.utc).isoformat(),
            "instance_id": self.instance_id,
            "last_event_at": self.last_event_at.isoformat() if self.last_event_at else None,
            "events_processed": self.processed,
            "events_failed": self.failed,
            "reconnects": self.reconnects,
            "clock_skew": self.clock_skew,
            "lag_seconds": self.lag_seconds,
            "write_latency_seconds": self.write_latency_seconds,
            "buffer_depth": self.buffer_depth,
            "batch_fallbacks": self.batch_fallbacks,
            "connected_at": self.connected_at.isoformat() if self.connected_at else None,
            "leader": self.leader,
        }


def heartbeat_key(instance_id: str) -> str:
    """This instance's row key. `app_settings.key` is VARCHAR(64), so a long
    instance id (a long hostname) is replaced by a digest of it."""
    key = HEARTBEAT_PREFIX + instance_id
    if len(key) <= 64:
        return key
    return HEARTBEAT_PREFIX + hashlib.sha256(instance_id.encode()).hexdigest()[:64 - len(HEARTBEAT_PREFIX)]


def write_heartbeat(session_factory, stats: ListenerStats) -> None:
    """Upsert this instance's row and delete rows of listeners that have not
    written for a day."""
    from celery_manager.db.models import AppSetting

    now = datetime.now(timezone.utc)
    value = json.dumps(stats.snapshot())
    key = heartbeat_key(stats.instance_id)
    # The capture loop and heartbeat thread can both initialize the row when
    # the first event arrives during startup. Serialize local writers and
    # retry a concurrent first insert from another listener process.
    with _heartbeat_write_lock:
        for attempt in range(2):
            try:
                with session_factory() as session:
                    row = session.get(AppSetting, key)
                    if row is None:
                        row = AppSetting(key=key)
                        session.add(row)
                    row.value, row.updated_at, row.updated_by = value, now, "events"
                    session.query(AppSetting).filter(
                        AppSetting.key.startswith(HEARTBEAT_PREFIX, autoescape=True), AppSetting.key != key,
                        AppSetting.updated_at < now - HEARTBEAT_ROW_TTL).delete(synchronize_session=False)
                    session.commit()
                return
            except IntegrityError:
                if attempt:
                    raise


def _serve_probe(port: int, stats: ListenerStats, host: str = "127.0.0.1") -> ThreadingHTTPServer:
    """Answer 200 while `stats.healthy()`, else 503. Loopback by default; a
    container probe needs `host="0.0.0.0"` (`--health-host`)."""
    class Probe(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200 if stats.healthy() else 503)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer((host, port), Probe)
    threading.Thread(target=server.serve_forever, name="cm-listener-probe", daemon=True).start()
    return server


def start_heartbeat(session_factory, stats: ListenerStats, stop: threading.Event, *,
                    health_file: str | None = None, health_port: int | None = None,
                    health_host: str = "127.0.0.1"):
    """Write the heartbeat every HEARTBEAT_SECONDS on a daemon thread; touch
    `health_file` while healthy; serve `health_port` on `health_host` (200 or
    503). Returns a callable that shuts the probe server down."""
    server = _serve_probe(health_port, stats, health_host) if health_port else None

    def beat():
        while True:
            try:
                write_heartbeat(session_factory, stats)
            except Exception:
                log.warning("celery-manager: could not write the listener heartbeat", exc_info=True)
            if health_file and stats.healthy():
                try:
                    with open(health_file, "a"):
                        os.utime(health_file)
                except OSError:
                    log.warning("celery-manager: could not touch the health file")
            if stop.wait(HEARTBEAT_SECONDS):
                return

    threading.Thread(target=beat, name="cm-listener-heartbeat", daemon=True).start()
    if not server:
        return lambda: None

    def _close_probe():
        server.shutdown()
        server.server_close()

    return _close_probe
