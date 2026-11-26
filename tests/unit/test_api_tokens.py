"""API token limits: mandatory bounded expiry, role ceiling, owner binding,
scopes, task allow-list, tenant binding and rotation."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest
from celery import Celery
from fastapi.testclient import TestClient

from celery_manager.api.app import create_app
from celery_manager.auth import api_tokens
from celery_manager.auth.users import create_user
from celery_manager.config import CeleryManagerConfig
from celery_manager.control.policy import DispatchDenied, validate_dispatch
from celery_manager.control.users import change_role, delete_user
from celery_manager.db.api_tokens import ApiToken


def _soon(days=30):
    return datetime.now(timezone.utc) + timedelta(days=days)


@pytest.fixture(scope="module")
def stack():
    config = CeleryManagerConfig(celery_app=Celery("test"), db_url="sqlite:///:memory:", secret_key="test-secret")
    app, session_factory = create_app(config)
    with session_factory() as session:
        create_user(session, "boss", "pw")  # admin
        create_user(session, "boss2", "pw")  # admin, so boss can be deleted/demoted
    return app, session_factory, config


def _admin(app, username="boss"):
    client = TestClient(app, base_url="https://testserver", raise_server_exceptions=False)
    assert client.post("/api/auth/login", json={"username": username, "password": "pw"}).status_code == 200
    return client


def _script(app):
    return TestClient(app, base_url="https://testserver", raise_server_exceptions=False)


def _bearer(token):
    return {"Authorization": f"Bearer {token}"}


def _create(admin, name, **body):
    body = {"name": name, "role": "viewer", "expires_at": _soon().isoformat(), **body}
    response = admin.post("/api/tokens", json=body)
    assert response.status_code == 200, response.text
    return response.json()


def test_token_without_expiry_is_refused(stack):
    app, _, _ = stack
    response = _admin(app).post("/api/tokens", json={"name": "noexp", "role": "viewer"})
    assert response.status_code == 422
    assert "expires_at is required" in response.json()["detail"]


def test_expiry_beyond_the_maximum_is_refused(stack):
    app, _, _ = stack
    admin = _admin(app)
    too_far = (_soon(91)).isoformat()
    response = admin.post("/api/tokens", json={"name": "far", "role": "viewer", "expires_at": too_far})
    assert response.status_code == 422
    assert "90 days" in response.json()["detail"]
    ok = admin.post("/api/tokens", json={"name": "near", "role": "viewer", "expires_at": _soon(89).isoformat()})
    assert ok.status_code == 200


def test_admin_token_needs_the_setting_raised(stack):
    app, session_factory, _ = stack
    response = _admin(app).post("/api/tokens", json={"name": "adm", "role": "admin", "expires_at": _soon().isoformat()})
    assert response.status_code == 422
    assert "api_token_max_role" in response.json()["detail"]
    with session_factory() as session:
        row, _ = api_tokens.create_token(session, "adm2", "admin", "boss", _soon(), max_role="admin")
        assert row.role == "admin"


def test_token_role_is_capped_by_the_owner_role(stack):
    app, session_factory, _ = stack
    with session_factory() as session:
        create_user(session, "ops", "pw", role="admin")
    ops = _admin(app, "ops")
    made = _create(ops, "capped", role="operator")
    script = _script(app)
    headers = _bearer(made["token"])
    assert script.get("/api/whoami", headers=headers).json()["role"] == "operator"
    with session_factory() as session:
        change_role(session, "boss", "ops", "viewer")
    assert script.get("/api/whoami", headers=headers).json()["role"] == "viewer"
    # an operator route is refused on the next request
    assert script.post("/api/tasks/t1/cancel", headers=headers).status_code == 403


def test_deleting_the_owner_revokes_tokens(stack):
    app, session_factory, _ = stack
    with session_factory() as session:
        create_user(session, "leaver", "pw", role="admin")
    made = _create(_admin(app, "leaver"), "leaver-ci")
    script = _script(app)
    assert script.get("/api/whoami", headers=_bearer(made["token"])).status_code == 200
    with session_factory() as session:
        delete_user(session, "boss", "leaver")
        row = session.query(ApiToken).filter_by(name="leaver-ci").one()
        assert row.revoked_at is not None
    assert script.get("/api/whoami", headers=_bearer(made["token"])).status_code == 401


def test_scope_limits_routes(stack):
    app, _, _ = stack
    admin = _admin(app)
    made = _create(admin, "flowerread", scopes=["flower:read"])
    assert made["scopes"] == ["flower:read"]
    script, headers = _script(app), _bearer(made["token"])
    assert script.get("/api/flower/queues/length", headers=headers).status_code == 200
    assert script.post("/api/flower/task/revoke/t1", headers=headers).status_code == 403
    assert script.get("/api/tasks", headers=headers).status_code == 403
    assert script.get("/api/whoami", headers=headers).status_code == 200
    # an unscoped viewer token reads everything its role allows
    plain = _create(admin, "plainviewer")
    assert script.get("/api/tasks", headers=_bearer(plain["token"])).status_code == 200


def test_scope_grants_exactly_the_write_route(stack, monkeypatch):
    from celery_manager.api.routes import tasks as task_routes
    app, _, _ = stack
    monkeypatch.setattr(task_routes, "cancel_task", MagicMock(return_value={}))
    made = _create(_admin(app), "canceller", role="operator", scopes=["tasks:cancel"])
    script, headers = _script(app), _bearer(made["token"])
    # past the scope check: the unknown task id is a 404, not a 403
    assert script.post("/api/tasks/t1/cancel", headers=headers).status_code == 404
    assert script.post("/api/tasks/start", headers=headers, json={"task_name": "demo.echo"}).status_code == 403
    assert script.get("/api/tokens", headers=headers).status_code == 403


def test_unknown_scope_is_refused(stack):
    app, _, _ = stack
    response = _admin(app).post("/api/tokens", json={
        "name": "bad", "role": "viewer", "expires_at": _soon().isoformat(), "scopes": ["root"]})
    assert response.status_code == 422


def test_allowed_tasks_limits_dispatch():
    celery_app = Celery("test")

    @celery_app.task(name="reports.nightly")
    def nightly():
        pass

    @celery_app.task(name="billing.charge")
    def charge():
        pass

    config = CeleryManagerConfig(celery_app=celery_app, db_url="sqlite:///:memory:", secret_key="test-secret")
    token = MagicMock(source="token", allowed_tasks=("reports.*",), username="token:x", subject=None)
    validate_dispatch(config, "reports.nightly", [], {}, principal=token)
    with pytest.raises(DispatchDenied):
        validate_dispatch(config, "billing.charge", [], {}, principal=token)
    # no allow-list, or a human principal, is not limited by it
    validate_dispatch(config, "billing.charge", [], {}, principal=MagicMock(source="token", allowed_tasks=()))
    validate_dispatch(config, "billing.charge", [], {}, principal=MagicMock(source="local", allowed_tasks=("x",)))


def test_allowed_tasks_over_http(stack, monkeypatch):
    app, _, config = stack
    celery_app = Celery("t2")

    @celery_app.task(name="http.reports.nightly")
    def nightly():
        pass

    @celery_app.task(name="http.billing.charge")
    def charge():
        pass

    monkeypatch.setattr(config, "celery_app", celery_app)
    celery_app.conf.task_always_eager = True
    made = _create(_admin(app), "starter", role="operator", allowed_tasks=["http.reports.*"])
    script, headers = _script(app), _bearer(made["token"])
    assert script.post("/api/tasks/start", headers=headers, json={"task_name": "http.billing.charge"}).status_code == 403
    assert script.post("/api/tasks/start", headers=headers, json={"task_name": "http.reports.nightly"}).status_code != 403
    assert script.post("/api/flower/task/async-apply/http.billing.charge", headers=headers, json={}).status_code == 403


def test_token_with_tenant_reads_only_its_tenant():
    config = CeleryManagerConfig(celery_app=Celery("test"), db_url="sqlite:///:memory:", secret_key="test-secret",
                                 tenant_resolver=lambda request, principal: "host-says-other")
    app, session_factory = create_app(config)
    with session_factory() as session:
        _, bound = api_tokens.create_token(session, "bound", "viewer", "x", _soon(), tenant_id="acme")
        _, unbound = api_tokens.create_token(session, "unbound", "viewer", "x", _soon())
    script = _script(app)
    assert script.get("/api/tasks", headers=_bearer(unbound)).status_code == 403
    assert script.get("/api/tasks", headers=_bearer(bound)).status_code == 200
    assert script.post("/api/tasks/start", headers=_bearer(bound), json={"task_name": "x"}).status_code == 403


def test_rotation_keeps_the_old_secret_for_the_overlap(stack):
    app, session_factory, _ = stack
    admin = _admin(app)
    made = _create(admin, "rotating")
    script = _script(app)
    old = made["token"]
    rotated = admin.post(f"/api/tokens/{made['id']}/rotate", json={"overlap_seconds": 600})
    assert rotated.status_code == 200
    new = rotated.json()["token"]
    assert new != old
    assert script.get("/api/whoami", headers=_bearer(new)).status_code == 200
    assert script.get("/api/whoami", headers=_bearer(old)).status_code == 200  # inside the overlap
    with session_factory() as session:
        row = session.get(ApiToken, made["id"])
        row.previous_valid_until = datetime.now(timezone.utc) - timedelta(seconds=1)
        session.commit()
    assert script.get("/api/whoami", headers=_bearer(old)).status_code == 401
    assert script.get("/api/whoami", headers=_bearer(new)).status_code == 200
    assert admin.post("/api/tokens/99999/rotate").status_code == 404
    admin.delete(f"/api/tokens/{made['id']}")
    assert admin.post(f"/api/tokens/{made['id']}/rotate").status_code == 422


def test_token_list_reports_owner_role(stack):
    app, session_factory, _ = stack
    _create(_admin(app), "listed")
    items = {t["name"]: t for t in _admin(app).get("/api/tokens").json()["items"]}
    assert items["listed"]["owner_role"] == "admin"
    with session_factory() as session:
        session.add(ApiToken(name="legacy", token_hash="0" * 64, role="viewer", owner="gone",
                             created_at=datetime.now(timezone.utc), expires_at=_soon()))
        session.commit()
    items = {t["name"]: t for t in _admin(app).get("/api/tokens").json()["items"]}
    assert items["legacy"]["owner_role"] == "unknown"


def test_migration_gives_existing_tokens_an_expiry(tmp_path):
    from alembic import command
    from sqlalchemy import create_engine, text

    from celery_manager.db.migrate import alembic_config
    engine = create_engine(f"sqlite:///{tmp_path}/m.db")
    with engine.begin() as conn:
        command.upgrade(alembic_config(conn), "0031")
        conn.execute(text("INSERT INTO api_tokens (name, token_hash, role, owner, created_at) "
                          "VALUES ('old', :h, 'viewer', 'x', '2026-01-01 00:00:00')"), {"h": "a" * 64})
    with engine.begin() as conn:
        command.upgrade(alembic_config(conn), "0032")
    with engine.connect() as conn:
        row = conn.execute(text("SELECT expires_at, scopes FROM api_tokens WHERE name='old'")).one()
    assert str(row[0]).startswith("2026-04-01")
    assert row[1] is None


def test_doctor_warns_about_tokens_outside_the_limits(tmp_path):
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    from celery_manager.db.models import Base
    from celery_manager.doctor import _token_warning
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add(ApiToken(name="eternal", token_hash="1" * 64, role="viewer", owner="x",
                             created_at=datetime.now(timezone.utc), expires_at=None))
        session.commit()
    assert "eternal has no expiry" in _token_warning(engine, 90, "operator")
