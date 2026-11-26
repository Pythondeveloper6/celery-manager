"""In snapshot mode no GET route may open a broker connection, except the
explicit allow-list (queue message browsing reads message bodies, which a
snapshot never holds)."""
from __future__ import annotations

import re
import sys

import pytest
from celery import Celery
from fastapi.testclient import TestClient

from celery_manager.api.app import create_app, iter_api_routes
from celery_manager.auth.users import create_user
from celery_manager.config import CeleryManagerConfig

LIVE_GET_ROUTES = {"/api/queues/{name}/messages"}


def test_no_get_route_opens_a_broker_connection_in_snapshot_mode(monkeypatch):
    celery_app = Celery("guard")
    config = CeleryManagerConfig(celery_app=celery_app, db_url="sqlite:///:memory:", secret_key="s",
                                 inspect_source="snapshot")
    app, session_factory = create_app(config)
    with session_factory() as session:
        create_user(session, "alice", "pw")
    opened: list[str] = []

    def refuse(*args, **kwargs):
        opened.append("connection")
        raise ConnectionError("the broker must not be contacted in snapshot mode")

    monkeypatch.setattr(celery_app, "connection", refuse)
    monkeypatch.setattr(celery_app, "connection_or_acquire", refuse, raising=False)
    # Every module that imported the helper holds its own reference.
    for module in list(sys.modules.values()):
        if getattr(module, "__name__", "").startswith("celery_manager") and hasattr(module, "_open_connection"):
            monkeypatch.setattr(module, "_open_connection", refuse)

    client = TestClient(app, base_url="https://testserver", raise_server_exceptions=False)
    assert client.post("/api/auth/login", json={"username": "alice", "password": "pw"}).status_code == 200

    routes = {path: route for path, route, _ in iter_api_routes(app.routes) if "GET" in (route.methods or ())}
    assert routes, "no GET routes found"
    assert LIVE_GET_ROUTES <= set(routes)
    offenders = []
    for path in sorted(routes):
        # `/api/v1/...` is the same route under a versioned prefix.
        if path.replace("/api/v1/", "/api/", 1) in LIVE_GET_ROUTES or path.endswith(("/stream", "/events")):
            continue
        opened.clear()
        client.get(re.sub(r"\{[^}]+\}", "x", path))
        if opened:
            offenders.append(path)
    assert not offenders, f"GET routes that opened a broker connection: {offenders}"


def test_the_live_get_allow_list_is_exactly_message_browsing():
    assert LIVE_GET_ROUTES == {"/api/queues/{name}/messages"}
