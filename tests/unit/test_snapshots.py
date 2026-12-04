"""Snapshot mode beyond workers and queues: delayed, unacked, broker health,
rate limits and the Flower-shaped queue lengths."""
from __future__ import annotations

from datetime import datetime, timezone

from celery import Celery
from fastapi.testclient import TestClient

from celery_manager.api.app import create_app
from celery_manager.auth.users import create_user
from celery_manager.config import CeleryManagerConfig
from celery_manager.control import snapshots


def _app(**overrides):
    config = CeleryManagerConfig(celery_app=Celery("snap"), db_url="sqlite:///:memory:",
                                 secret_key="test-secret", inspect_source="snapshot", **overrides)
    app, session_factory = create_app(config)
    with session_factory() as session:
        create_user(session, "alice", "pw")
    client = TestClient(app, base_url="https://testserver", raise_server_exceptions=False)
    assert client.post("/api/auth/login", json={"username": "alice", "password": "pw"}).status_code == 200
    return client, session_factory


def _store(session_factory, kind, value):
    with session_factory() as session:
        snapshots._store(session, kind, value, datetime(2026, 11, 26, 10, tzinfo=timezone.utc))


def test_delayed_unacked_broker_and_rate_limits_are_served_from_snapshots():
    client, sf = _app()
    _store(sf, "delayed", {"tasks": [{"task_id": "t1", "name": "demo.add"}]})
    _store(sf, "unacked", {"supported": True, "messages": [{"tag": "a"}]})
    _store(sf, "broker", {"reachable": True, "latency_ms": 2.0, "details": None})
    _store(sf, "rate_limits", [{"task_name": "demo.add", "rate_limit": "10/m"}])

    delayed = client.get("/api/delayed").json()
    assert delayed["tasks"] == [{"task_id": "t1", "name": "demo.add"}]
    assert delayed["snapshot"] is True and delayed["snapshot_at"].startswith("2026-11-26T10:00")
    assert delayed["snapshot_stale_at"] == "2026-11-26T10:01:30+00:00"
    unacked = client.get("/api/queues/unacked").json()
    assert unacked["messages"] == [{"tag": "a"}] and unacked["snapshot"] is True
    broker = client.get("/api/broker/health").json()
    assert broker["reachable"] is True and broker["snapshot_at"].startswith("2026-11-26")
    limits = client.get("/api/workers/rate-limits").json()
    assert limits["rate_limits"] == [{"task_name": "demo.add", "rate_limit": "10/m"}]
    assert limits["snapshot"] is True


def test_reveal_args_is_refused_in_snapshot_mode(monkeypatch):
    from celery_manager.api.routes import delayed as delayed_routes

    client, sf = _app()
    _store(sf, "delayed", {"tasks": []})
    response = client.get("/api/delayed", params={"reveal_args": "true"})
    assert response.status_code == 409 and "live=true" in response.json()["detail"]

    monkeypatch.setattr(delayed_routes, "list_delayed_tasks",
                        lambda app, session, timeout, reveal_args=False: {"tasks": [{"task_id": "t9"}]})
    live = client.get("/api/delayed", params={"reveal_args": "true", "live": "true"})
    assert live.status_code == 200 and live.json()["tasks"] == [{"task_id": "t9"}]
    assert "snapshot" not in live.json()


def test_flower_queue_lengths_use_the_snapshot():
    client, sf = _app()
    _store(sf, "queues", {"queues": [{"name": "celery", "depth": 4}, {"name": "slow", "depth": None}]})
    assert client.get("/api/queues").json()["snapshot_stale_at"] == "2026-11-26T10:00:30+00:00"
    body = client.get("/api/flower/queues/length").json()
    assert body["active_queues"] == [{"name": "celery", "messages": 4}, {"name": "slow", "messages": 0}]
    assert body["snapshot"] is True and body["snapshot_at"].startswith("2026-11-26")


def test_a_failing_source_keeps_its_last_snapshot_and_slow_kinds_wait(monkeypatch):
    from celery_manager.control import broker, workers

    client, sf = _app()
    config = client.app.state.cm_config
    _store(sf, "delayed", {"tasks": [{"task_id": "old"}]})

    def boom(*args, **kwargs):
        raise RuntimeError("down")

    monkeypatch.setattr(workers, "list_delayed_tasks", boom)
    monkeypatch.setattr(workers, "inspect_workers", boom)
    monkeypatch.setattr(broker, "broker_health", lambda app: {"reachable": False})
    snapshots.collect_once(config, sf)
    with sf() as session:
        assert snapshots.read(session, "delayed")[0] == {"tasks": [{"task_id": "old"}]}
        assert snapshots.read(session, "broker")[0] == {"reachable": False}


def test_snapshot_reads_do_not_connect_to_broker(monkeypatch):
    from unittest.mock import Mock

    from celery_manager.control import queues, rabbitmq

    client, sf = _app(rabbitmq_management_url="http://localhost:15672")
    _store(sf, "queues", {"queues": [], "recorded_queued_unassigned": 0,
                          "broker": {"transport": "amqp"}, "rabbitmq": {"configured": True}})
    _store(sf, "rabbitmq_overview", {"configured": True, "nodes": []})
    _store(sf, "rabbitmq_dlqs", {"configured": True, "queues": []})
    celery_app = client.app.state.cm_config.celery_app
    connection = Mock(side_effect=AssertionError("snapshot read opened a broker connection"))
    monkeypatch.setattr(celery_app, "connection", connection)
    monkeypatch.setattr(celery_app, "connection_for_read", connection)
    monkeypatch.setattr(celery_app, "connection_for_write", connection)
    monkeypatch.setattr(queues, "_open_connection", connection)
    monkeypatch.setattr(rabbitmq, "_with_deadline", connection)

    for path in (
        "/api/workers",
        "/api/workers/rate-limits",
        "/api/queues",
        "/api/queues/unacked",
        "/api/delayed",
        "/api/broker/health",
        "/api/rabbitmq/overview",
        "/api/rabbitmq/dlqs",
        "/api/flower/queues/length",
    ):
        response = client.get(path)
        assert response.status_code == 200, (path, response.text)
    connection.assert_not_called()
