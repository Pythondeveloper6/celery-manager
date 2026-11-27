"""Outbound HTTP calls recorded inside a tracked run."""
from __future__ import annotations

import pytest
from celery import Celery
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from celery_manager import progress, telemetry
from celery_manager.config import CeleryManagerConfig
from celery_manager.db.external import ExternalCall
from celery_manager.db.models import Base
from celery_manager.decorator import configure


@pytest.fixture(autouse=True)
def _fresh_breakers():
    # Breakers are keyed by id(config); a recycled id must not inherit an open breaker.
    telemetry._breakers.clear()
    yield
    telemetry._breakers.clear()


def _eager_app(name):
    app = Celery(name, broker="memory://", backend="cache+memory://",
                 task_cls="celery_manager.task:TrackedTask")
    app.conf.task_always_eager = True
    return app


def _sqlite_sessions():
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine, expire_on_commit=False)


# --- 9. outbound HTTP calls -------------------------------------------------

def test_http_calls_recorded_only_inside_a_tracked_run():
    import httpx

    from celery_manager.contrib import http

    sessions = _sqlite_sessions()
    app = _eager_app("http-calls")
    configure(sessions, config=CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:"))
    assert http.instrument(requests=False, httpx=True) == ["httpx"]
    try:
        transport = httpx.MockTransport(lambda request: httpx.Response(200, json={"ok": True}))
        with httpx.Client(transport=transport) as client:
            with progress._run_context("t-1"):
                client.get("https://api.example.com/v1/items?page=2")
            client.get("https://api.example.com/v1/outside")  # no run: nothing stored
        with sessions() as session:
            calls = session.query(ExternalCall).all()
        assert len(calls) == 1
        call = calls[0]
        assert (call.task_id, call.target, call.method, call.status) == (
            "t-1", "https://api.example.com", "GET", 200)
        assert "/v1" not in call.target
    finally:
        http.uninstrument()
