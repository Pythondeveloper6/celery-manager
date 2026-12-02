"""Outbound-call recording: buffered per run and written with the outcome,
summarised past the per-attempt cap, redirects recorded once, async sends
kept off the database, and the per-target rollup."""
from __future__ import annotations

import asyncio
import threading
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from celery import Celery
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker

from celery_manager import progress, telemetry
from celery_manager.config import CeleryManagerConfig
from celery_manager.contrib import http
from celery_manager.control.external import external_overview, run_summary, target_stats
from celery_manager.db.external import ExternalCall
from celery_manager.db.models import Base
from celery_manager.decorator import configure, track

httpx = pytest.importorskip("httpx")


@pytest.fixture(autouse=True)
def _clean():
    telemetry._breakers.clear()
    yield
    http.uninstrument()
    http._stop_flusher()
    telemetry._breakers.clear()


def _sessions(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'calls.db'}")
    Base.metadata.create_all(engine)
    return engine, sessionmaker(bind=engine, expire_on_commit=False)


def _app(name):
    app = Celery(name, broker="memory://", backend="cache+memory://")
    app.conf.task_always_eager = True
    return app


def _client(status_for=lambda request: 200):
    return httpx.Client(transport=httpx.MockTransport(lambda request: httpx.Response(status_for(request))))


def _rows(sessions, task_id=None):
    with sessions() as session:
        query = session.query(ExternalCall)
        if task_id:
            query = query.filter_by(task_id=task_id)
        return query.order_by(ExternalCall.id).all()


def test_calls_are_flushed_once_with_the_outcome(tmp_path):
    engine, sessions = _sessions(tmp_path)
    app = _app("calls-flush")
    configure(sessions, config=CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:"))
    http.instrument(requests=False, httpx=True)
    commits = []
    event.listen(engine, "commit", lambda conn: commits.append(1))
    seen_during_body = []

    @app.task(name="shop.tasks.sync_catalogue", bind=True)
    @track()
    def sync_catalogue(self, calls):
        with _client() as client:
            for n in range(calls):
                target = "api" if n % 2 else "files"
                client.get(f"https://{target}.example.test/items/{n}")
        seen_during_body.append(len(_rows(sessions)))
        return calls

    sync_catalogue.apply(args=[0], task_id="no-calls")
    without_calls = len(commits)
    commits.clear()
    sync_catalogue.apply(args=[500], task_id="five-hundred-calls")
    assert len(commits) == without_calls  # the rows rode in the outcome transaction
    assert seen_during_body == [0, 0]  # nothing written while the body ran
    rows = _rows(sessions, "five-hundred-calls")
    details = [row for row in rows if row.kind == "http"]
    assert len(details) == 200
    assert all(row.status == 200 and row.calls == 1 for row in details)
    assert {row.target: row.calls for row in rows if row.kind == "http:summary"} == {
        "https://api.example.test": 150, "https://files.example.test": 150,
    }
    assert len(rows) == 202
    with sessions() as session:
        assert sum(row["calls"] for row in run_summary(session, "five-hundred-calls")) == 500


def test_long_runs_are_flushed_periodically(tmp_path):
    _engine, sessions = _sessions(tmp_path)
    app = _app("calls-periodic")
    configure(sessions, config=CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:",
                                                   external_calls_flush_seconds=0.05))
    http.instrument(requests=False, httpx=True)
    with progress._run_context("long-run"), _client() as client:
        client.get("https://api.example.test/a")
        for _ in range(100):
            if _rows(sessions, "long-run"):
                break
            threading.Event().wait(0.02)
        assert len(_rows(sessions, "long-run")) == 1
    assert len(_rows(sessions, "long-run")) == 1  # not written twice


def test_calls_past_the_cap_are_summarised_per_target(tmp_path):
    _engine, sessions = _sessions(tmp_path)
    app = _app("calls-cap")
    configure(sessions, config=CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:",
                                                   external_calls_max_per_run=3))
    http.instrument(requests=False, httpx=True)
    with progress._run_context("capped"), _client(lambda r: 500 if r.url.path == "/fail" else 200) as client:
        for path in ("/a", "/b", "/c", "/d", "/fail", "/fail"):
            client.get(f"https://api.example.test{path}")
        client.get("https://files.example.test/x")
    rows = _rows(sessions, "capped")
    details = [r for r in rows if not r.kind.endswith(":summary")]
    summaries = {r.target: r for r in rows if r.kind.endswith(":summary")}
    assert len(details) == 3
    assert set(summaries) == {"https://api.example.test", "https://files.example.test"}
    api = summaries["https://api.example.test"]
    assert (api.kind, api.calls, api.errors, api.method, api.status) == ("http:summary", 3, 2, None, None)
    assert api.max_ms is not None and api.duration_ms >= api.max_ms
    assert summaries["https://files.example.test"].calls == 1


def test_cap_is_per_attempt(tmp_path, monkeypatch):
    _engine, sessions = _sessions(tmp_path)
    app = _app("calls-attempts")
    configure(sessions, config=CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:",
                                                   external_calls_max_per_run=2))
    http.instrument(requests=False, httpx=True)
    for attempt, calls in ((0, 3), (1, 2)):
        monkeypatch.setattr(http, "_attempt", lambda attempt=attempt: attempt)
        with progress._run_context("retried-run"), _client() as client:
            for n in range(calls):
                client.get(f"https://api.example.test/{n}")
    rows = _rows(sessions, "retried-run")
    by_attempt = {a: [(r.kind, r.calls) for r in rows if r.attempt == a] for a in (0, 1)}
    assert by_attempt[0] == [("http", 1), ("http", 1), ("http:summary", 1)]
    assert by_attempt[1] == [("http", 1), ("http", 1)]  # a fresh allowance for the retry


class _Redirecting(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/start":
            self.send_response(302)
            self.send_header("Location", "/end")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        body = b"done"
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def test_redirect_is_recorded_once(tmp_path):
    requests = pytest.importorskip("requests")
    _engine, sessions = _sessions(tmp_path)
    configure(sessions, config=CeleryManagerConfig(celery_app=_app("calls-redirect"), db_url="sqlite:///:memory:"))
    assert http.instrument(requests=True, httpx=False) == ["requests"]
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Redirecting)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        with progress._run_context("redirected"):
            response = requests.get(f"http://127.0.0.1:{server.server_port}/start", timeout=5)
        assert response.status_code == 200 and len(response.history) == 1
    finally:
        server.shutdown()
        server.server_close()
    rows = _rows(sessions, "redirected")
    assert [(r.status, r.method, r.bytes) for r in rows] == [(200, "GET", 4)]


def test_async_send_does_not_touch_the_database(tmp_path):
    _engine, real = _sessions(tmp_path)
    opened = []

    def sessions(**kwargs):
        opened.append(threading.current_thread().name)
        return real(**kwargs)

    configure(sessions, config=CeleryManagerConfig(celery_app=_app("calls-async"), db_url="sqlite:///:memory:",
                                                   external_calls_flush_seconds=0))
    http.instrument(requests=False, httpx=True)

    async def body():
        transport = httpx.MockTransport(lambda request: httpx.Response(200))
        async with httpx.AsyncClient(transport=transport) as client:
            await asyncio.gather(*(client.get(f"https://api.example.test/{n}") for n in range(5)))
        return list(opened)

    with progress._run_context("async-run"):
        during = asyncio.run(body())
    assert during == []
    assert len(opened) == 1  # one write, after the body
    assert len(_rows(real, "async-run")) == 5


def test_summary_counts_calls_not_rows(tmp_path):
    _engine, sessions = _sessions(tmp_path)
    now = datetime.now(timezone.utc)
    common = {"task_id": "summed", "attempt": 0, "at": now}
    with sessions() as session:
        session.add_all([
            ExternalCall(kind="http", target="https://api.example.test", method="GET", status=200,
                         duration_ms=10, calls=1, errors=0, max_ms=10, **common),
            ExternalCall(kind="http", target="https://api.example.test", method="GET", status=503,
                         duration_ms=30, **common),  # a row from before 0.3.0b3: no calls/errors
            ExternalCall(kind="http:summary", target="https://api.example.test", duration_ms=400,
                         calls=8, errors=3, max_ms=90, **common),
        ])
        session.commit()
        assert run_summary(session, "summed") == [
            {"target": "https://api.example.test", "calls": 10, "total_ms": 440.0, "errors": 4}]
        [stats] = target_stats(session, now - timedelta(hours=1), now + timedelta(seconds=1))
    assert (stats["calls"], stats["errors"], stats["max_ms"], stats["sampled_calls"]) == (10, 4, 90.0, 2)
    assert stats["p50_ms"] == 20.0 and stats["error_rate"] == 0.4


def test_external_analytics_route(tmp_path):
    from fastapi.testclient import TestClient

    from celery_manager.api.app import create_app
    from celery_manager.auth.users import create_user

    config = CeleryManagerConfig(celery_app=Celery("external-route"), db_url=f"sqlite:///{tmp_path / 'api.db'}",
                                 secret_key="test-secret")
    app, session_factory = create_app(config)
    now = datetime.now(timezone.utc)
    with session_factory() as session:
        create_user(session, "alice", "pw")
        for status in (200, 200, 429):
            session.add(ExternalCall(task_id="r", attempt=0, kind="http", target="https://api.example.test",
                                     method="GET", status=status, duration_ms=50, at=now))
        session.add(ExternalCall(task_id="old", attempt=0, kind="http", target="https://old.example.test",
                                 method="GET", status=200, duration_ms=50, at=now - timedelta(days=3)))
        session.commit()
    client = TestClient(app, base_url="https://testserver")
    assert client.get("/api/analytics/external").status_code == 401
    assert client.post("/api/auth/login", json={"username": "alice", "password": "pw"}).status_code == 200
    body = client.get("/api/analytics/external?hours=24").json()
    assert [(t["target"], t["calls"], t["errors"], t["status_429"]) for t in body["targets"]] == [
        ("https://api.example.test", 3, 1, 1)]
    assert client.get("/api/analytics/external?hours=0").status_code == 422
    with session_factory() as session:
        assert len(external_overview(session, hours=24 * 7)["targets"]) == 2
