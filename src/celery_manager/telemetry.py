"""A circuit breaker and time budget for writes made inside tasks and requests.

After `telemetry_breaker_failures` consecutive failures, telemetry writes are
skipped for `telemetry_breaker_seconds`; then one write is let through as a
probe. A write that succeeds but takes longer than `telemetry_slow_seconds`
(by default the `telemetry_timeout_seconds` budget) counts as a failure too,
so a store that answers slowly opens the breaker like one that does not
answer. A slow or unreachable monitoring database then costs a task or a
request nothing instead of one driver timeout per write.

`setup()` installs a `SharedBreaker` before a prefork pool forks, so the
children of one worker share one breaker: one child's failures open it for
all of them. Thread and gevent pools, and processes where shared memory is
not available, use the per-process `Breaker`.

Telemetry writes go through their own engine (`db.session.init_telemetry_engine`),
built with `timeout_options`; migrations, Insights queries and prune batches
use the general engine and never inherit the budget.
"""
from __future__ import annotations

import logging
import os
import socket
import threading
import time
from contextlib import contextmanager

logger = logging.getLogger("celery_manager")

SKIPPED_KEY_PREFIX = "telemetry_skipped:"


class Breaker:
    """Per-process breaker state."""

    shared = False

    def __init__(self, failures: int = 3, seconds: float = 30.0, clock=time.monotonic):
        self.failures, self.seconds, self.clock = failures, seconds, clock
        self.consecutive = 0
        self.opened_at: float | None = None
        self.skipped = 0
        # How many of `skipped` have been written to app_settings.
        self.persisted = 0
        self.owner_pid = os.getpid()
        self.lock = threading.Lock()

    def allow(self) -> bool:
        with self.lock:
            if self.opened_at is None:
                return True
            if self.clock() - self.opened_at >= self.seconds:
                self.opened_at = self.clock()  # one probe per period
                return True
            self.skipped += 1
            return False

    def record(self, ok: bool) -> None:
        with self.lock:
            if ok:
                self.consecutive, self.opened_at = 0, None
                return
            self.consecutive += 1
            if self.failures and self.consecutive >= self.failures:
                if self.opened_at is None:
                    logger.warning("celery-manager: telemetry writes paused for %ss after %s failures",
                                   self.seconds, self.consecutive)
                self.opened_at = self.clock()

    @property
    def open(self) -> bool:
        return self.opened_at is not None

    def unpersisted(self) -> int | None:
        """The running skipped total if part of it is not stored yet."""
        with self.lock:
            return self.skipped if self.skipped > self.persisted else None

    def mark_persisted(self, total: int) -> None:
        with self.lock:
            self.persisted = max(self.persisted, total)


class SharedBreaker(Breaker):
    """Breaker state in shared memory, for the children of a prefork worker.

    Must be created before the pool forks (``setup()`` does). Every field
    lives in one ``multiprocessing.RawArray`` guarded by one
    ``multiprocessing.Lock``; the monotonic clock is system-wide, so a probe
    stamp written by one child is read correctly by its siblings, and a child
    killed while its probe was in flight leaves a stamp that simply ages out
    after ``seconds``."""

    shared = True
    _CONSECUTIVE, _OPENED, _SKIPPED, _PERSISTED = range(4)

    def __init__(self, failures: int = 3, seconds: float = 30.0, clock=time.monotonic, context=None):
        import multiprocessing
        context = context or multiprocessing
        self.failures, self.seconds, self.clock = failures, seconds, clock
        self.lock = context.Lock()
        self._values = context.RawArray("d", [0.0, -1.0, 0.0, 0.0])
        self.owner_pid = os.getpid()

    @property
    def consecutive(self) -> int:
        return int(self._values[self._CONSECUTIVE])

    @property
    def opened_at(self) -> float | None:
        value = self._values[self._OPENED]
        return None if value < 0 else value

    @opened_at.setter
    def opened_at(self, value: float | None) -> None:
        with self.lock:
            self._values[self._OPENED] = -1.0 if value is None else float(value)

    @property
    def skipped(self) -> int:
        return int(self._values[self._SKIPPED])

    @property
    def persisted(self) -> int:
        return int(self._values[self._PERSISTED])

    def allow(self) -> bool:
        with self.lock:
            opened = self._values[self._OPENED]
            if opened < 0:
                return True
            now = self.clock()
            if now - opened >= self.seconds:
                self._values[self._OPENED] = now
                return True
            self._values[self._SKIPPED] += 1
            return False

    def record(self, ok: bool) -> None:
        with self.lock:
            if ok:
                self._values[self._CONSECUTIVE] = 0
                self._values[self._OPENED] = -1.0
                return
            self._values[self._CONSECUTIVE] += 1
            consecutive = int(self._values[self._CONSECUTIVE])
            if self.failures and consecutive >= self.failures:
                if self._values[self._OPENED] < 0:
                    logger.warning("celery-manager: telemetry writes paused for %ss after %s failures",
                                   self.seconds, consecutive)
                self._values[self._OPENED] = self.clock()

    def unpersisted(self) -> int | None:
        with self.lock:
            skipped = int(self._values[self._SKIPPED])
            return skipped if skipped > int(self._values[self._PERSISTED]) else None

    def mark_persisted(self, total: int) -> None:
        with self.lock:
            self._values[self._PERSISTED] = max(self._values[self._PERSISTED], float(total))


_breakers: dict[int, Breaker] = {}
_lock = threading.Lock()


def breaker_for(config) -> Breaker:
    """The breaker for `config` in this process (a shared default without one)."""
    with _lock:
        key = id(config)
        if key not in _breakers:
            _breakers[key] = Breaker(getattr(config, "telemetry_breaker_failures", 3),
                                     getattr(config, "telemetry_breaker_seconds", 30.0))
        return _breakers[key]


def install_shared_breaker(config) -> Breaker:
    """Give `config` a breaker in shared memory, so the processes a prefork
    pool forks from this one share it. Falls back to the per-process
    `Breaker` where shared memory is not available. Keeps an existing shared
    breaker (setup() is idempotent)."""
    with _lock:
        current = _breakers.get(id(config))
        if current is not None and current.shared:
            return current
        try:
            breaker = SharedBreaker(getattr(config, "telemetry_breaker_failures", 3),
                                    getattr(config, "telemetry_breaker_seconds", 30.0))
        except Exception:
            logger.debug("celery-manager: shared telemetry breaker unavailable", exc_info=True)
            breaker = current or Breaker(getattr(config, "telemetry_breaker_failures", 3),
                                         getattr(config, "telemetry_breaker_seconds", 30.0))
        _breakers[id(config)] = breaker
        return breaker


class Skipped(Exception):
    """The breaker is open; the write was not attempted."""


def slow_seconds(config) -> float | None:
    """The duration above which a successful write counts as a failure."""
    slow = getattr(config, "telemetry_slow_seconds", None)
    return slow if slow is not None else getattr(config, "telemetry_timeout_seconds", None)


@contextmanager
def guarded(config):
    """Run a telemetry write under the breaker: raises `Skipped` while open,
    records success or failure otherwise (and re-raises the failure). A
    success slower than `slow_seconds(config)` is recorded as a failure,
    without raising."""
    breaker = breaker_for(config)
    if not breaker.allow():
        raise Skipped
    started = time.monotonic()
    try:
        yield
    except Exception:
        breaker.record(False)
        raise
    limit = slow_seconds(config)
    if limit and time.monotonic() - started > limit:
        breaker.record(False)
        return
    breaker.record(True)
    if breaker.unpersisted() is not None:
        _persist_skipped(config, breaker)


def worker_name() -> str:
    """This worker's name for the skipped-writes counter: the Celery node
    name in a task, else the host name, plus the pid that owns the breaker
    when it is not shared (so two processes on one host do not overwrite
    each other's total)."""
    name = None
    try:
        from celery import current_task
        name = getattr(getattr(current_task, "request", None), "hostname", None)
    except Exception:  # noqa: BLE001, S110 - current_task is a proxy; never trust it
        pass
    return str(name or socket.gethostname())


def skipped_key(breaker: Breaker, name: str | None = None) -> str:
    name = name or worker_name()
    suffix = "" if breaker.shared else f":{breaker.owner_pid}"
    room = 64 - len(SKIPPED_KEY_PREFIX) - len(suffix)
    return SKIPPED_KEY_PREFIX + name[:room] + suffix


def _persist_skipped(config, breaker: Breaker) -> None:
    """Store the running skipped total for this worker in app_settings; runs
    on the first successful write after skips, so the store is known to
    answer. Never raises."""
    total = breaker.unpersisted()
    record = getattr(config, "_cm_telemetry_sessions", None) or getattr(config, "_cm_runtime_record", (None,) * 3)[2]
    if total is None or record is None:
        return
    try:
        import json
        from datetime import datetime, timezone

        from celery_manager.db.models import AppSetting
        key = skipped_key(breaker)
        with record() as session:
            row = session.get(AppSetting, key)
            if row is None:
                row = AppSetting(key=key)
                session.add(row)
            row.value = json.dumps({"skipped": total, "worker": key[len(SKIPPED_KEY_PREFIX):]})
            row.updated_at, row.updated_by = datetime.now(timezone.utc), "telemetry"
            session.commit()
        breaker.mark_persisted(total)
    except Exception:
        logger.debug("celery-manager: could not store the skipped-writes counter", exc_info=True)


def skipped_totals(session) -> dict[str, int]:
    """Stored skipped-write totals per worker (see `_persist_skipped`)."""
    import json

    from celery_manager.db.models import AppSetting
    out = {}
    rows = session.query(AppSetting.key, AppSetting.value).filter(AppSetting.key.like(SKIPPED_KEY_PREFIX + "%")).all()
    for key, value in rows:
        try:
            out[key[len(SKIPPED_KEY_PREFIX):]] = int(json.loads(value or "{}").get("skipped", 0))
        except (TypeError, ValueError):
            continue
    return out


def timeout_options(db_url: str, seconds: float | None) -> dict:
    """Engine options that bound connect, pool wait and statement time to
    `seconds` for the drivers celery-manager supports. Empty when None.

    For ODBC (`mssql+pyodbc`) the `timeout` connect argument bounds the
    login only; `engine_events` adds the per-connection query timeout."""
    if not seconds:
        return {}
    ms = int(seconds * 1000)
    options: dict = {"pool_timeout": seconds}
    if db_url.startswith("sqlite"):
        connect = {"timeout": seconds}
    elif db_url.startswith("postgresql"):
        connect = {"connect_timeout": max(1, int(seconds)), "options": f"-c statement_timeout={ms}"}
    elif db_url.startswith(("mysql", "mariadb")):
        connect = {"connect_timeout": max(1, int(seconds)), "read_timeout": max(1, int(seconds)),
                   "write_timeout": max(1, int(seconds))}
    elif db_url.startswith("mssql"):
        connect = {"timeout": max(1, int(seconds))}
    else:
        connect = {}
    if connect:
        options["connect_args"] = connect
    return options


def engine_events(engine, seconds: float | None) -> None:
    """Per-connection settings `connect_args` cannot express. For the ODBC
    driver, set the query timeout on each new DBAPI connection (pyodbc's
    `Connection.timeout`, in whole seconds). Other drivers: nothing."""
    if not seconds or engine.dialect.name != "mssql" or engine.dialect.driver != "pyodbc":
        return
    from sqlalchemy import event
    limit = max(1, round(seconds))

    @event.listens_for(engine, "connect")
    def _query_timeout(dbapi_connection, connection_record):
        try:
            dbapi_connection.timeout = limit
        except Exception:
            logger.debug("celery-manager: could not set the ODBC query timeout", exc_info=True)
