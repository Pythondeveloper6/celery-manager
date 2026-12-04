"""Record outbound HTTP calls made inside tracked runs.

    from celery_manager.contrib import http
    http.instrument()            # in the worker, after celery_manager.setup()

Per call: target (scheme://host[:port]), method, status, duration, error class
and response size from Content-Length. Never the path, query string, headers
or body.

The patched ``send`` functions never touch the database. Each call is
appended to a buffer bound to the run (a ``ContextVar`` set by `@track`'s run
context) and the buffer is written with the run's outcome, in the same
transaction. A background flush writes what is pending every
``external_calls_flush_seconds`` for long runs, so a killed worker loses at
most one interval. Past ``external_calls_max_per_run`` calls in one attempt,
calls are not stored one by one but summed per target (calls, errors,
total and maximum duration) into one summary row per target and flush.

A thread the task starts does not inherit the run's context; calls made
there are not recorded (run the thread's function through
``contextvars.copy_context().run`` to attribute them to the run).
"""
from __future__ import annotations

import logging
import os
import threading
import time
import weakref
from contextvars import ContextVar
from datetime import datetime, timezone
from urllib.parse import urlsplit

logger = logging.getLogger("celery_manager")
_installed: set[str] = set()
_buffer: ContextVar[RunCalls | None] = ContextVar("cm_external_calls", default=None)
_depth = threading.local()

SUMMARY_SUFFIX = ":summary"


def _target(url) -> str:
    parts = urlsplit(str(url))
    host = parts.hostname or ""
    return f"{parts.scheme}://{host}" + (f":{parts.port}" if parts.port else "")


def _size(headers) -> int | None:
    try:
        value = headers.get("content-length") if headers is not None else None
        return int(value) if value is not None else None
    except (TypeError, ValueError):
        return None


class RunCalls:
    """The calls of one attempt of one run, waiting to be written."""

    def __init__(self, task_id: str, attempt: int, sessions, config):
        self.task_id, self.attempt = task_id, attempt
        self.sessions, self.config = sessions, config
        self.cap = getattr(config, "external_calls_max_per_run", 200)
        self.seen = 0
        self.pending: list[dict] = []
        # target -> [kind, calls, errors, total_ms, max_ms] since the last flush.
        self.summary: dict[str, list] = {}
        self.lock = threading.Lock()
        self.closed = False

    def add(self, kind, target, method, status, duration_ms, error, size) -> None:
        failed = 1 if error is not None or (status is not None and status >= 400) else 0
        with self.lock:
            if self.closed:
                return
            self.seen += 1
            if self.seen <= self.cap:
                self.pending.append({
                    "task_id": self.task_id, "attempt": self.attempt, "kind": kind, "target": target,
                    "method": method, "status": status, "duration_ms": duration_ms, "error": error,
                    "bytes": size, "at": datetime.now(timezone.utc), "calls": 1, "errors": failed,
                    "max_ms": duration_ms,
                })
                return
            entry = self.summary.setdefault(target, [kind, 0, 0, 0.0, 0.0])
            entry[1] += 1
            entry[2] += failed
            entry[3] += duration_ms
            entry[4] = max(entry[4], duration_ms)

    def take(self) -> list[dict]:
        """Everything pending as row mappings (details and summary rows),
        leaving the buffer empty. The attempt's call count is kept, so the
        cap still holds after a flush."""
        with self.lock:
            rows, self.pending = self.pending, []
            summary, self.summary = self.summary, {}
        now = datetime.now(timezone.utc)
        for target, (kind, calls, errors, total, longest) in summary.items():
            rows.append({
                "task_id": self.task_id, "attempt": self.attempt, "kind": (kind + SUMMARY_SUFFIX)[:16],
                "target": target, "method": None, "status": None, "duration_ms": total, "error": None,
                "bytes": None, "at": now, "calls": calls, "errors": errors, "max_ms": longest,
            })
        return rows

    def close(self) -> None:
        with self.lock:
            self.closed = True


_live: weakref.WeakSet = weakref.WeakSet()
_live_lock = threading.Lock()
_flusher: dict = {"pid": None, "thread": None, "wake": None}


def _attempt() -> int:
    try:
        from celery import current_task
        return getattr(getattr(current_task, "request", None), "retries", 0) or 0
    except Exception:  # noqa: BLE001 - current_task is a proxy; never trust it
        return 0


def start_run(task_id: str):
    """Bind a fresh buffer for `task_id` to the current context; returns
    the token for `end_run`. Called by `progress._run_context`."""
    from celery_manager import decorator
    sessions = decorator._sessions()
    if not task_id or sessions is None:
        return _buffer.set(None)
    calls = RunCalls(task_id, _attempt(), sessions, decorator._settings())
    with _live_lock:
        _live.add(calls)
    return _buffer.set(calls)


def end_run(token) -> None:
    """Write what is still pending (nothing, when `@track` wrote it with the
    outcome) and unbind the buffer. Never raises."""
    calls = _buffer.get()
    try:
        if calls is not None:
            calls.close()
            rows = calls.take()
            if rows:
                _write(calls, rows)
            with _live_lock:
                _live.discard(calls)
    finally:
        _buffer.reset(token)


def take_pending():
    """The current run's pending calls as a function that builds
    `ExternalCall` rows, or None. `@track` adds them to the outcome
    transaction (the function can be called again if it is retried)."""
    calls = _buffer.get()
    if calls is None:
        return None
    rows = calls.take()
    if not rows:
        return None
    from celery_manager.db.external import ExternalCall
    return lambda: [ExternalCall(**row) for row in rows]


def flush_calls(task_id: str | None = None, attempt: int | None = None) -> int:
    """Write the current run's pending calls now, in one transaction.
    Returns the number of rows written. Never raises."""
    calls = _buffer.get()
    if calls is None or (task_id is not None and calls.task_id != task_id) or (
            attempt is not None and calls.attempt != attempt):
        return 0
    rows = calls.take()
    return _write(calls, rows) if rows else 0


def _write(calls: RunCalls, rows: list[dict]) -> int:
    try:
        from celery_manager.db.external import ExternalCall
        from celery_manager.telemetry import Skipped, guarded
        try:
            with guarded(calls.config), calls.sessions() as session:
                session.add_all([ExternalCall(**row) for row in rows])
                session.commit()
        except Skipped:
            return 0
        return len(rows)
    except Exception:
        logger.debug("celery-manager: external calls not recorded", exc_info=True)
        return 0


def _flush_live() -> None:
    with _live_lock:
        buffers = list(_live)
    for calls in buffers:
        rows = calls.take()
        if rows:
            _write(calls, rows)


def _ensure_flusher(interval: float) -> None:
    """A daemon thread that writes every live buffer each `interval`
    seconds. Started lazily, and again in a forked child."""
    if not interval or interval <= 0:
        return
    pid = os.getpid()
    if _flusher["pid"] == pid and _flusher["thread"] is not None and _flusher["thread"].is_alive():
        return
    with _live_lock:
        if _flusher["pid"] == pid and _flusher["thread"] is not None and _flusher["thread"].is_alive():
            return
        wake = threading.Event()

        def run():
            while not wake.wait(interval):
                try:
                    _flush_live()
                except Exception:
                    logger.debug("celery-manager: periodic external-call flush failed", exc_info=True)

        thread = threading.Thread(target=run, name="celery-manager-external-calls", daemon=True)
        _flusher.update(pid=pid, thread=thread, wake=wake)
        try:
            thread.start()
        except RuntimeError:
            _flusher.update(pid=None, thread=None, wake=None)


def _stop_flusher() -> None:
    wake = _flusher.get("wake")
    if wake is not None:
        wake.set()
    _flusher.update(pid=None, thread=None, wake=None)


def record_call(url, method, status, started, error=None, size=None, kind="http") -> None:
    """Buffer one call against the current tracked run; a no-op outside
    one. Touches no database. Never raises."""
    try:
        calls = _buffer.get()
        if calls is None:
            return
        calls.add(kind, _target(url)[:255], str(method or "")[:16] or None, status,
                  (time.perf_counter() - started) * 1000,
                  type(error).__name__[:128] if error is not None else None, size)
        _ensure_flusher(getattr(calls.config, "external_calls_flush_seconds", 10.0))
    except Exception:
        logger.debug("celery-manager: external call not recorded", exc_info=True)


def _wrap_sync(owner, name, describe=None):
    """Patch `owner.name`. Re-entrant calls on one thread (requests follows
    each redirect by calling `send` again) are recorded once, by the
    outermost call, with the final status and the whole duration."""
    original = getattr(owner, name)
    describe = describe or (lambda self, request, args, kwargs: (request.url, request.method))

    def send(self, request, *args, **kwargs):
        depth = getattr(_depth, "value", 0)
        _depth.value = depth + 1
        started = time.perf_counter()
        try:
            response = original(self, request, *args, **kwargs)
        except Exception as exc:
            if depth == 0:
                url, method = describe(self, request, args, kwargs)
                record_call(url, method, None, started, error=exc)
            raise
        finally:
            _depth.value = depth
        if depth == 0:
            url, method = describe(self, request, args, kwargs)
            record_call(url, method, getattr(response, "status_code", getattr(response, "status", None)), started,
                        size=_size(getattr(response, "headers", None)))
        return response

    send._cm_original = original
    setattr(owner, name, send)


def _wrap_async(owner, name, describe=None):
    original = getattr(owner, name)
    describe = describe or (lambda self, request, args, kwargs: (request.url, request.method))

    async def send(self, request, *args, **kwargs):
        started = time.perf_counter()
        try:
            response = await original(self, request, *args, **kwargs)
        except Exception as exc:
            url, method = describe(self, request, args, kwargs)
            record_call(url, method, None, started, error=exc)
            raise
        url, method = describe(self, request, args, kwargs)
        record_call(url, method, getattr(response, "status_code", getattr(response, "status", None)), started,
                    size=_size(getattr(response, "headers", None)))
        return response

    send._cm_original = original
    setattr(owner, name, send)


def _urllib3_describe(pool, method, args, kwargs):
    url = args[0] if args else kwargs.get("url", "")
    if "://" not in str(url):
        port = f":{pool.port}" if pool.port else ""
        url = f"{pool.scheme}://{pool.host}{port}"
    return url, method


def _aiohttp_describe(session, method, args, kwargs):
    url = args[0] if args else kwargs.get("str_or_url", "")
    return url, method


_OWNERS = {"requests": ("Session",), "httpx": ("Client", "AsyncClient"),
           "urllib3": ("connectionpool.HTTPConnectionPool",), "aiohttp": ("ClientSession",)}
_METHODS = {"requests": "send", "httpx": "send", "urllib3": "urlopen", "aiohttp": "_request"}


def instrument(requests: bool = True, httpx: bool = True, urllib3: bool = False, aiohttp: bool = False) -> list[str]:
    """Patch the installed clients once per process. Returns what was patched.

    `urllib3` and `aiohttp` are off by default: `requests` runs on urllib3,
    so turning both on records a requests call twice."""
    done = []
    if requests and "requests" not in _installed:
        try:
            import requests as requests_lib
        except ImportError:
            pass
        else:
            _wrap_sync(requests_lib.Session, "send")
            _installed.add("requests")
            done.append("requests")
    if httpx and "httpx" not in _installed:
        try:
            import httpx as httpx_lib
        except ImportError:
            pass
        else:
            _wrap_sync(httpx_lib.Client, "send")
            _wrap_async(httpx_lib.AsyncClient, "send")
            _installed.add("httpx")
            done.append("httpx")
    if urllib3 and "urllib3" not in _installed:
        try:
            import urllib3.connectionpool as pool_lib
        except ImportError:
            pass
        else:
            _wrap_sync(pool_lib.HTTPConnectionPool, "urlopen", _urllib3_describe)
            _installed.add("urllib3")
            done.append("urllib3")
    if aiohttp and "aiohttp" not in _installed:
        try:
            import aiohttp as aiohttp_lib
        except ImportError:
            pass
        else:
            _wrap_async(aiohttp_lib.ClientSession, "_request", _aiohttp_describe)
            _installed.add("aiohttp")
            done.append("aiohttp")
    return done


def uninstrument() -> None:
    """Undo `instrument` (for tests)."""
    import importlib
    for lib, owners in _OWNERS.items():
        if lib not in _installed:
            continue
        module = importlib.import_module(lib)
        for path in owners:
            cls = module
            for part in path.split("."):
                cls = getattr(cls, part) if hasattr(cls, part) else importlib.import_module(f"{lib}.{part}")
            method = _METHODS[lib]
            setattr(cls, method, getattr(cls, method)._cm_original)
        _installed.discard(lib)
