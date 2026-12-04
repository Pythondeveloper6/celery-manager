"""Runtime snapshots, liveness probes and scoped API tokens through the API."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from celery import Celery
from fastapi.testclient import TestClient

from celery_manager import telemetry
from celery_manager.api.app import create_app
from celery_manager.auth import api_tokens
from celery_manager.auth.users import create_user
from celery_manager.config import CeleryManagerConfig
from celery_manager.control import snapshots


@pytest.fixture(autouse=True)
def _fresh_breakers():
    # Breakers are keyed by id(config); a recycled id must not inherit an open breaker.
    telemetry._breakers.clear()
    yield
    telemetry._breakers.clear()


# --- 10 to 12. API: snapshots, probes, tokens ----------------------------------

def _app(**overrides):
    config = CeleryManagerConfig(celery_app=Celery("test"), db_url="sqlite:///:memory:",
                                 secret_key="test-secret", **overrides)
    app, session_factory = create_app(config)
    with session_factory() as session:
        create_user(session, "alice", "pw")  # admin
    return app, session_factory


def _login(app, username="alice"):
    client = TestClient(app, base_url="https://testserver", raise_server_exceptions=False)
    assert client.post("/api/auth/login", json={"username": username, "password": "pw"}).status_code == 200
    return client


def test_workers_read_serves_snapshot_without_inspecting(monkeypatch):
    from datetime import datetime, timezone

    from celery_manager.api.routes import workers as worker_routes

    app, session_factory = _app(inspect_source="snapshot")
    with session_factory() as session:
        snapshots._store(session, "workers", [{"hostname": "w1@host"}], datetime.now(timezone.utc))

    def no_inspect(*args, **kwargs):
        raise AssertionError("inspect must not run when reads come from a snapshot")

    monkeypatch.setattr(worker_routes, "inspect_workers", no_inspect)
    response = _login(app).get("/api/workers")
    assert response.status_code == 200
    body = response.json()
    assert body["workers"] == [{"hostname": "w1@host"}]
    assert body["snapshot"] is True


def test_collect_once_stores_worker_and_queue_snapshots(monkeypatch):
    from celery_manager.control import queues, workers

    app, session_factory = _app(inspect_source="snapshot")
    monkeypatch.setattr(workers, "inspect_workers", lambda *args: [{"hostname": "w1@host"}])
    monkeypatch.setattr(queues, "list_queues", lambda *args: {"queues": [{"name": "celery", "messages": 4}]})

    snapshots.collect_once(app.state.cm_config, session_factory)

    with session_factory() as session:
        worker_value, worker_at = snapshots.read(session, "workers")
        queue_value, queue_at = snapshots.read(session, "queues")
    assert worker_value == [{"hostname": "w1@host"}] and worker_at is not None
    assert queue_value["queues"] == [{"name": "celery", "messages": 4}] and queue_at is not None
    assert queue_value["rabbitmq"]["configured"] is False


def test_collect_once_keeps_last_snapshot_when_source_fails(monkeypatch):
    from celery_manager.control import queues, workers

    app, session_factory = _app(inspect_source="snapshot")
    old_at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    with session_factory() as session:
        snapshots._store(session, "workers", [{"hostname": "last@host"}], old_at)
        snapshots._store(session, "queues", {"queues": []}, old_at)

    def unavailable(*args):
        raise RuntimeError("worker inspection unavailable")

    monkeypatch.setattr(workers, "inspect_workers", unavailable)
    monkeypatch.setattr(queues, "list_queues", lambda *args: {"queues": [{"name": "celery"}]})
    snapshots.collect_once(app.state.cm_config, session_factory)

    with session_factory() as session:
        worker_value, worker_at = snapshots.read(session, "workers")
        queue_value, queue_at = snapshots.read(session, "queues")
    assert worker_value == [{"hostname": "last@host"}] and worker_at == old_at
    assert queue_value["queues"] == [{"name": "celery"}] and queue_at > old_at


def test_snapshot_background_worker_is_a_noop_or_stops_cleanly(monkeypatch):
    import threading
    from types import SimpleNamespace

    called = threading.Event()
    config = SimpleNamespace(inspect_source="snapshot", celery_app=object(), inspect_snapshot_seconds=60)
    monkeypatch.setattr(snapshots, "collect_once", lambda *_: called.set())
    assert snapshots.start_in_background(SimpleNamespace(inspect_source="live", celery_app=object()), None) is None
    assert snapshots.start_in_background(SimpleNamespace(inspect_source="snapshot", celery_app=None), None) is None
    stop = snapshots.start_in_background(config, None)
    assert called.wait(2)
    stop.set()


def test_livez_and_readyz_need_no_credentials():
    app, _ = _app()
    client = TestClient(app, base_url="https://testserver")
    assert client.get("/livez").status_code == 200
    assert client.get("/readyz").status_code == 200


def test_api_token_lifecycle_and_restrictions():
    app, _ = _app()
    admin = _login(app)
    expires = (datetime.now(timezone.utc) + timedelta(days=30)).isoformat()
    created = admin.post("/api/tokens", json={"name": "ci", "role": "operator", "expires_at": expires})
    assert created.status_code == 200
    token = created.json()["token"]
    assert token.startswith("cmk_")
    bearer = {"Authorization": f"Bearer {token}"}
    script = TestClient(app, base_url="https://testserver", raise_server_exceptions=False)

    assert script.get("/api/tasks", headers=bearer).status_code == 200
    assert script.get("/api/whoami", headers=bearer).json()["username"] == "token:ci"
    assert script.get("/api/tokens", headers=bearer).status_code == 403
    assert script.post("/api/tokens", headers=bearer, json={"name": "x", "role": "viewer", "expires_at": expires}).status_code == 403

    token_id = created.json()["id"]
    assert admin.delete(f"/api/tokens/{token_id}").status_code == 200
    assert script.get("/api/tasks", headers=bearer).status_code == 401


def test_api_token_without_a_tenant_refused_under_tenant_scoping():
    config_kwargs = {"tenant_resolver": lambda request, session: "acme"}
    app, session_factory = _app(**config_kwargs)
    with session_factory() as session:
        _, token = api_tokens.create_token(
            session, "ci", "operator", "alice", datetime.now(timezone.utc) + timedelta(days=5))
    script = TestClient(app, base_url="https://testserver", raise_server_exceptions=False)
    response = script.get("/api/tasks", headers={"Authorization": f"Bearer {token}"})
    assert response.status_code == 403
