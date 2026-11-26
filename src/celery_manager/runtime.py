from __future__ import annotations

import os
import threading
import weakref

from sqlalchemy.pool import StaticPool

from celery_manager.config import CeleryManagerConfig
from celery_manager.db.session import get_session_factory, init_db

_lock = threading.Lock()
_current: tuple[CeleryManagerConfig, object, object] | None = None
_engines = weakref.WeakSet()


def _drop_inherited_connections() -> None:
    """In a forked child (a prefork Celery worker process), forget the pooled
    connections inherited from the parent. Parent and child would otherwise
    share one database socket, which on Postgres shows up as
    `ResourceClosedError`, wrong rows and slow tasks. `close=False` leaves the
    parent's connections alone; the child opens its own on first use. A
    StaticPool (in-memory SQLite) is the database itself, so it is kept."""
    for engine in list(_engines):
        if not isinstance(engine.pool, StaticPool):
            engine.dispose(close=False)


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_drop_inherited_connections)


def session_factory_for(celery_app):
    """The configured factory for this exact app, or None if not configured."""
    state = getattr(celery_app, "_cm_runtime_state", None)
    return state.sessions if state is not None else None


def telemetry_session_factory_for(celery_app):
    """The factory for telemetry writes for this app (falls back to the
    general factory when the app was configured without one)."""
    state = getattr(celery_app, "_cm_runtime_state", None)
    if state is None:
        return None
    return getattr(state, "telemetry_sessions", None) or state.sessions


class TelemetrySessions:
    """A session factory for telemetry writes whose engine
    (`init_telemetry_engine`) is built on first use, so `setup()` never needs
    the store to answer within the telemetry budget. Callable like a
    `sessionmaker`; `kw` mirrors the general factory's (`info["cm_config"]`)."""

    def __init__(self, config: CeleryManagerConfig, general_engine, general_factory):
        self.config = config
        self.general_engine = general_engine
        self.kw = {"info": dict(general_factory.kw.get("info") or {})}
        self._factory = None
        self._lock = threading.Lock()

    @property
    def engine(self):
        return self._resolve().kw["bind"]

    def _resolve(self):
        if self._factory is None:
            with self._lock:
                if self._factory is None:
                    from celery_manager.db.session import init_telemetry_engine
                    engine = init_telemetry_engine(self.config, self.general_engine)
                    _engines.add(engine)
                    factory = get_session_factory(engine)
                    factory.configure(info={"cm_config": self.config})
                    self._factory = factory
        return self._factory

    def __call__(self, **kwargs):
        return self._resolve()(**kwargs)


def setup(config: CeleryManagerConfig):
    """Wire celery-manager into the current process. Returns the session factory.

    Call this **once per process that touches celery-manager**, which
    critically includes the **Celery worker process** — not just the process
    that builds the API app. `@track`-decorated tasks execute in the worker,
    and the decorator's session factory is process-local module state: if the
    worker never calls this, `@track` degrades to a pass-through and the
    pause/skip feature and log capture silently never engage. That was the
    normal case before this function existed, since `create_app()` (API
    process only) was the sole caller of `decorator.configure()`.

    Typical worker wiring — at import time of the module that defines your
    tasks, so it runs before any task does::

        import celery_manager
        from celery_manager.config import CeleryManagerConfig

        celery_manager.setup(CeleryManagerConfig(
            celery_app=app,
            db_url="sqlite:///celery_manager.db",
            secret_key="...",
        ))

    Idempotent: calling it repeatedly with the *same* config object reuses the
    engine and session factory already built for it rather than opening a
    second engine and re-running migrations. Each Celery app keeps its own
    runtime: configuring another app never changes storage or policies for
    tasks already bound to the first app. Configuring the same app with a
    different config replaces that app's runtime for subsequent invocations.
    The per-task ContextVar keeps nested and concurrent executions isolated.
    """
    global _current
    with _lock:
        record = getattr(config, "_cm_runtime_record", None)
        if record is not None:
            session_factory = record[2]
            _current = record
        else:
            engine = init_db(config)
            session_factory = get_session_factory(engine)
            session_factory.configure(info={"cm_config": config})
            _current = (config, engine, session_factory)
            config._cm_runtime_record = _current
            config._cm_telemetry_sessions = TelemetrySessions(config, engine, session_factory)
            _engines.add(engine)
        # Before a prefork pool forks, so its children share one breaker.
        from celery_manager.telemetry import install_shared_breaker
        install_shared_breaker(config)
        # A monitoring-only runtime must not change an existing Celery app's
        # decorator globals or claim to be a Celery executor.
        if config.celery_app is not None:
            # Imported here: the decorator needs Celery, monitoring-only
            # processes (RunObserver without a Celery app) must not.
            from celery_manager.decorator import configure as _configure_decorator

            _configure_decorator(session_factory, eta_tolerance_seconds=config.eta_tolerance_seconds, config=config,
                                 telemetry_sessions=config._cm_telemetry_sessions)
        return session_factory
