"""Throttled durable beat identity and optional external dead-man pings."""
import hashlib
import json
import logging
import math
import os
import socket
import threading
import time
from collections import deque
from datetime import datetime, timezone
from http.client import HTTPException as HTTPClientException
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

OWNER_PREFIX = "beat_owner:"
logger = logging.getLogger(__name__)


def _bounded(value, default, minimum, maximum):
    try:
        result = float(value)
        return min(maximum, max(minimum, result)) if math.isfinite(result) else default
    except (TypeError, ValueError):
        return default


def owner_key(owner_id):
    # AppSetting.key is VARCHAR(64), including this namespace prefix.
    return OWNER_PREFIX + hashlib.sha256(owner_id.encode()).hexdigest()[:64 - len(OWNER_PREFIX)]


def owner_identity(scheduler):
    explicit = scheduler.app.conf.get("cm_beat_owner_id")
    if explicit:
        return str(explicit)[:500]
    return f"{socket.gethostname()}:{scheduler.app.main}:{type(scheduler).__name__}"


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _send_ping(url, timeout):
    try:
        parsed = urlsplit(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname or parsed.username or parsed.password:
            raise ValueError("Invalid heartbeat URL")
        request = Request(url, headers={"User-Agent": "celery-manager-beat"}, method="GET")
        # Redirects can expose a secret URL to another host. Do not follow them.
        with build_opener(_NoRedirect()).open(request, timeout=timeout) as response:
            if not 200 <= response.status < 300:
                raise ValueError("Unsuccessful heartbeat response")
    except (OSError, ValueError, HTTPClientException):
        # URLs often contain monitor tokens. Never log the URL or exception.
        logger.warning("celery-manager: external beat heartbeat failed")


def _maybe_ping(scheduler, now):
    url = scheduler.app.conf.get("cm_beat_healthcheck_url")
    if not url:
        return None
    interval = _bounded(scheduler.app.conf.get("cm_beat_healthcheck_interval"), 30, 5, 86400)
    previous = getattr(scheduler, "_cm_ping_last_attempt", None)
    if previous is not None and now - previous < interval:
        return interval
    thread = getattr(scheduler, "_cm_ping_thread", None)
    if thread is not None and thread.is_alive():
        return interval
    scheduler._cm_ping_last_attempt = now
    timeout = _bounded(scheduler.app.conf.get("cm_beat_healthcheck_timeout"), 3, 0.1, 10)
    try:
        thread = threading.Thread(target=_send_ping, args=(str(url), timeout), name="cm-beat-ping", daemon=True)
        scheduler._cm_ping_thread = thread
        thread.start()
    except RuntimeError:
        logger.warning("celery-manager: could not start external beat heartbeat")
    return interval


def _sessions(scheduler, db_url):
    if getattr(scheduler, "_cm_health_sessions", None) is None:
        from celery_manager.db.session import create_db_engine, get_session_factory
        from celery_manager.telemetry import engine_events, timeout_options
        seconds = _bounded(scheduler.app.conf.get("celery_manager_telemetry_timeout_seconds"), 2, 0.1, 60)
        engine = create_db_engine(db_url, db_schema=scheduler.app.conf.get("celery_manager_db_schema"),
                                  engine_options=timeout_options(db_url, seconds))
        engine_events(engine, seconds)
        scheduler._cm_health_engine = engine
        scheduler._cm_health_sessions = get_session_factory(engine)
    return scheduler._cm_health_sessions


BATCH_SIZE = 100
FLUSH_INTERVAL = 1.0
MAX_DROPPED_RANGES = 50
RANGE_SLACK_SECONDS = 1


class FiringWriter:
    """Writes beat firings and heartbeats from one daemon thread.

    The scheduler thread only appends to a bounded in-memory queue; it never
    opens a session. The thread drains up to `BATCH_SIZE` firings per
    transaction under the telemetry breaker. A failed batch goes back to the
    front of the queue; when the queue is full the oldest firing is dropped
    and counted, and its schedule and due time are remembered as a dropped
    range so missed-run detection does not report it as never sent."""

    def __init__(self, scheduler, maxsize):
        self.scheduler = scheduler
        self.maxsize = max(1, int(maxsize))
        self.queue: deque = deque()
        self.dropped = 0
        self.dropped_ranges: dict[str, list[str]] = {}
        self._heartbeat = False
        self._cond = threading.Condition()
        self._thread = None
        self._pid = None
        self._closing = False
        self._busy = False
        self._failing = False

    def _drop(self, item):
        self.dropped += 1
        name, occurrence = item[0], item[2]
        current = self.dropped_ranges.get(name)
        if current is None:
            if len(self.dropped_ranges) >= MAX_DROPPED_RANGES:
                # Keep the newest names: forget the oldest-inserted one.
                self.dropped_ranges.pop(next(iter(self.dropped_ranges)))
            self.dropped_ranges[name] = [occurrence.isoformat(), occurrence.isoformat()]
        else:
            current[0] = min(current[0], occurrence.isoformat())
            current[1] = max(current[1], occurrence.isoformat())

    def _start(self):
        # Created lazily and again after a fork: threads do not survive one.
        pid = os.getpid()
        if self._thread is not None and self._pid == pid and self._thread.is_alive():
            return
        self._pid = pid
        self._thread = threading.Thread(target=self._run, name="cm-beat-firings", daemon=True)
        self._thread.start()

    def put(self, item):
        with self._cond:
            if self._closing:
                return
            self.queue.append(item)
            while len(self.queue) > self.maxsize:
                self._drop(self.queue.popleft())
            try:
                self._start()
            except RuntimeError:
                logger.warning("celery-manager: could not start beat firing writer")
                return
            self._cond.notify()

    def request_heartbeat(self):
        with self._cond:
            if self._closing:
                return
            self._heartbeat = True
            try:
                self._start()
            except RuntimeError:
                logger.warning("celery-manager: could not start beat firing writer")
                return
            self._cond.notify()

    def _run(self):
        while True:
            with self._cond:
                while not (self.queue or self._heartbeat or self._closing):
                    self._cond.wait()
                if self._closing and not (self.queue or self._heartbeat):
                    return
                batch = [self.queue.popleft() for _ in range(min(BATCH_SIZE, len(self.queue)))]
                heartbeat, self._heartbeat = self._heartbeat, False
                self._busy = True
            ok = self._write(batch, heartbeat)
            with self._cond:
                self._busy = False
                if not ok:
                    self.queue.extendleft(reversed(batch))
                    self._heartbeat = self._heartbeat or heartbeat
                    while len(self.queue) > self.maxsize:
                        self._drop(self.queue.popleft())
                self._cond.notify_all()
                if not ok:
                    if self._closing:
                        return
                    self._cond.wait(FLUSH_INTERVAL)

    def _write(self, batch, heartbeat):
        db_url = self.scheduler.app.conf.get("celery_manager_db_url")
        try:
            from celery_manager.telemetry import Skipped, guarded
            with guarded(self.scheduler), _sessions(self.scheduler, db_url)() as session:
                self._insert(session, batch)
                if heartbeat:
                    self._store_heartbeat(session)
                session.commit()
        except Skipped:
            return False
        except Exception:
            if not self._failing:
                self._failing = True
                logger.warning("celery-manager: could not write beat firings; will retry", exc_info=True)
            return False
        self._failing = False
        return True

    @staticmethod
    def _insert(session, batch):
        from celery_manager.db.firings import ScheduleFiring
        for name, task_id, occurrence, sent in batch:
            session.add(ScheduleFiring(schedule_name=name, task_id=task_id,
                                       occurrence_at=occurrence, sent_at=sent))

    def _store_heartbeat(self, session):
        from celery_manager.db.models import AppSetting
        scheduler = self.scheduler
        stamp = datetime.now(timezone.utc)
        owner = owner_identity(scheduler)
        with self._cond:
            pending, dropped = len(self.queue), self.dropped
            ranges = {name: list(span) for name, span in self.dropped_ranges.items()}
        data = json.dumps({"at": stamp.isoformat(), "hostname": socket.gethostname(),
                           "scheduler": type(scheduler).__name__, "owner_id": owner,
                           "firings_pending": pending, "firings_dropped": dropped,
                           "dropped_ranges": ranges})
        for setting_key in ("beat_last_tick", owner_key(owner)):
            row = session.get(AppSetting, setting_key)
            if row is None:
                row = AppSetting(key=setting_key)
                session.add(row)
            row.value, row.updated_at, row.updated_by = data, stamp, "beat"

    def flush(self, deadline):
        """Wait up to `deadline` seconds for the queue to empty. True if empty."""
        end = time.monotonic() + deadline
        with self._cond:
            while self.queue or self._heartbeat or self._busy:
                remaining = end - time.monotonic()
                if remaining <= 0 or self._thread is None or not self._thread.is_alive():
                    return False
                self._cond.notify()
                self._cond.wait(min(remaining, 0.05))
            return True

    def close(self, deadline=2.0):
        """Stop accepting items, write what is pending, and stop the thread."""
        self.flush(deadline)
        with self._cond:
            self._closing = True
            self._cond.notify_all()
        thread = self._thread
        if thread is not None and thread.is_alive() and thread is not threading.current_thread():
            thread.join(0.5)


def writer_for(scheduler):
    writer = getattr(scheduler, "_cm_firing_writer", None)
    if writer is None:
        size = scheduler.app.conf.get("celery_manager_firing_queue_size") or 10_000
        try:
            size = int(size)
        except (TypeError, ValueError):
            size = 10_000
        writer = scheduler._cm_firing_writer = FiringWriter(scheduler, size)
    return writer


def flush_writer(scheduler, deadline=5.0):
    """Wait for queued firings and heartbeats to be written (tests, shutdown)."""
    writer = getattr(scheduler, "_cm_firing_writer", None)
    return writer.flush(deadline) if writer is not None else True


def close_writer(scheduler, deadline=2.0):
    writer = getattr(scheduler, "_cm_firing_writer", None)
    if writer is not None:
        writer.close(deadline)


def record_firing(scheduler, headers, task_id):
    """Queue one `schedule_firings` row for a message beat just sent. Never
    raises and never touches the database on the calling thread."""
    if not scheduler.app.conf.get("celery_manager_db_url"):
        return
    try:
        from celery_manager.occurrences import (
            OCCURRENCE_HEADER,
            SCHEDULE_HEADER,
            SENT_AT_HEADER,
            parse_occurrence,
        )
        item = (headers[SCHEDULE_HEADER], task_id, parse_occurrence(headers[OCCURRENCE_HEADER]),
                parse_occurrence(headers[SENT_AT_HEADER]))
        writer_for(scheduler).put(item)
    except Exception:
        logger.warning("celery-manager: could not queue beat firing", exc_info=True)


def record_tick(scheduler):
    now = time.monotonic()
    ping_interval = _maybe_ping(scheduler, now)
    db_url = scheduler.app.conf.get("celery_manager_db_url")
    if not db_url:
        return ping_interval
    interval = _bounded(scheduler.app.conf.get("celery_manager_heartbeat_interval"), 30, 5, 86400)
    wake_interval = min(interval, ping_interval) if ping_interval else interval
    previous = getattr(scheduler, "_cm_last_heartbeat", None)
    if previous is not None and now - previous < interval:
        return wake_interval
    scheduler._cm_last_heartbeat = now
    try:
        writer_for(scheduler).request_heartbeat()
    except Exception:
        logger.warning("celery-manager: could not queue beat heartbeat", exc_info=True)
    return wake_interval
