"""Regression tests for the 0.3.0b3 security review: token scopes on every
read route, exception text in failure groups, argument search below
args_view_role, damaged token scope lists, identity provider URL schemes and
API tokens in free text."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest
from celery import Celery
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient

from celery_manager.api.app import create_app, unscoped_read_routes
from celery_manager.api.deps import Principal, get_current_user
from celery_manager.auth import api_tokens
from celery_manager.auth.users import create_user
from celery_manager.config import CeleryManagerConfig
from celery_manager.db.api_tokens import ApiToken
from celery_manager.db.models import TaskRun

NOW = datetime.now(timezone.utc)
SECRET_TEXT = "s3cr3t-db-host.internal"


def _stack(**config_kwargs):
    config = CeleryManagerConfig(celery_app=Celery("test"), db_url="sqlite:///:memory:", secret_key="test-secret",
                                 **config_kwargs)
    app, session_factory = create_app(config)
    with session_factory() as session:
        create_user(session, "boss", "pw")  # admin
        create_user(session, "viewer1", "pw", role="viewer")
        create_user(session, "op1", "pw", role="operator")
        session.add(TaskRun(task_id="run-1", task_name="demo.report", status="failed",
                            started_at=NOW - timedelta(minutes=5), finished_at=NOW - timedelta(minutes=4),
                            args="[]", kwargs=json.dumps({"note": "hunter2-marker"}),
                            exception=f"ConnectionError: could not reach {SECRET_TEXT}",
                            traceback=f'Traceback (most recent call last):\n  File "/srv/{SECRET_TEXT}/job.py", line 3, in run\n'
                                      f"ConnectionError: could not reach {SECRET_TEXT}"))
        session.commit()
    return app, session_factory


def _client(app, username=None):
    client = TestClient(app, base_url="https://testserver", raise_server_exceptions=False)
    if username:
        assert client.post("/api/auth/login", json={"username": username, "password": "pw"}).status_code == 200
    return client


def _token(session_factory, name, role="viewer", scopes=()):
    with session_factory() as session:
        _, token = api_tokens.create_token(session, name, role, "boss", NOW + timedelta(days=5), scopes=scopes,
                                           owner_source="local")
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture(scope="module")
def stack():
    return _stack()


@pytest.mark.parametrize("path", ["/api/tasks/run-1", "/api/tasks/registered", "/api/delayed", "/api/auth/sessions"])
def test_token_without_tasks_read_cannot_use_principal_only_read_routes(stack, path):
    app, session_factory = stack
    headers = _token(session_factory, f"flower-only-{path.replace('/', '-')}", scopes=["flower:read"])
    client = _client(app)
    assert client.get("/api/flower/task/info/run-1", headers=headers).status_code == 200
    response = client.get(path, headers=headers)
    assert response.status_code == 403
    assert "tasks:read" in response.json()["detail"]


def test_token_with_tasks_read_still_reads_task_detail(stack):
    app, session_factory = stack
    headers = _token(session_factory, "reader", scopes=["tasks:read"])
    assert _client(app).get("/api/tasks/run-1", headers=headers).status_code == 200


def test_every_read_route_applies_the_token_scope_check(stack):
    app, _ = stack
    assert unscoped_read_routes(app) == []


def test_read_route_check_catches_a_route_that_skips_the_scope_check():
    app = FastAPI()

    @app.get("/api/leaky")
    def leaky(principal: Principal):
        return {}

    @app.get("/api/fine")
    def fine(username: str = Depends(get_current_user)):
        return {}

    assert unscoped_read_routes(app) == [("GET", "/api/leaky")]


def test_failure_groups_withhold_exception_text_below_exception_view_role():
    app, _ = _stack(exception_view_role="operator", traceback_view_role="operator")
    viewer = _client(app, "viewer1")
    for path in ("/api/analytics/failures?range=24h", "/api/analytics/tasks/demo.report?range=24h"):
        response = viewer.get(path)
        assert response.status_code == 200, response.text
        assert SECRET_TEXT not in response.text
    groups = viewer.get("/api/analytics/failures?range=24h").json()["groups"]
    assert groups and groups[0]["exception_type"] == "ConnectionError"
    assert groups[0]["message"] is None and groups[0]["example"] is None and groups[0]["frame"] is None
    assert groups[0]["task_ids"] == ["run-1"]
    # Roles allowed to see exceptions still get the text.
    assert SECRET_TEXT in _client(app, "op1").get("/api/analytics/failures?range=24h").text


def test_task_search_does_not_match_masked_arguments_below_args_view_role():
    app, _ = _stack(args_view_role="operator")
    viewer, operator = _client(app, "viewer1"), _client(app, "op1")
    assert viewer.get("/api/tasks?q=hunter2&q_mode=contains").json()["total"] == 0
    assert operator.get("/api/tasks?q=hunter2&q_mode=contains").json()["total"] == 1
    # Task name and id still match for everyone.
    assert viewer.get("/api/tasks?q=report&q_mode=contains").json()["total"] == 1
    assert viewer.get("/api/tasks/export?format=json&q=hunter2").headers["X-Export-Total"] == "0"
    assert operator.get("/api/tasks/export?format=json&q=hunter2").headers["X-Export-Total"] == "1"


@pytest.mark.parametrize("column", ["scopes", "allowed_tasks"])
@pytest.mark.parametrize("damaged", ["not json", '{"a": 1}', "[1, 2]"])
def test_token_with_an_unreadable_scope_list_is_refused(stack, column, damaged):
    app, session_factory = stack
    name = f"damaged-{column}-{abs(hash(damaged))}"
    headers = _token(session_factory, name, scopes=["flower:read"])
    with session_factory() as session:
        row = session.query(ApiToken).filter_by(name=name).one()
        setattr(row, column, damaged)
        session.commit()
    assert _client(app).get("/api/tasks", headers=headers).status_code == 401


def test_stored_list_reads_empty_columns_as_no_limit():
    assert api_tokens.stored_list(None) == []
    assert api_tokens.stored_list("") == []
    assert api_tokens.stored_list("[]") == []
    assert api_tokens.stored_list('["tasks:read"]') == ["tasks:read"]
    assert api_tokens.stored_list("garbage") is None


@pytest.mark.parametrize("url", ["file:///etc/passwd", "http://idp.example/token", "ftp://idp.example/x", "/token"])
def test_identity_provider_requests_refuse_non_https_urls(url, monkeypatch):
    from celery_manager.auth import providers

    def no_network(*args, **kwargs):
        raise AssertionError("urlopen must not be reached")

    monkeypatch.setattr(providers, "urlopen", no_network)
    with pytest.raises(ValueError, match="HTTPS"):
        providers._fetch_json(url)
    with pytest.raises(ValueError, match="HTTPS"):
        providers._post_form(url, {"grant_type": "refresh_token", "refresh_token": "rt"}, ("client", "secret"))


def test_scrub_text_removes_celery_manager_api_tokens_anywhere():
    from celery_manager.redaction import PLACEHOLDER, scrub_text
    token = api_tokens.PREFIX + "A" * 43
    scrubbed = scrub_text(f"retrying with {token} after 401")
    assert token not in scrubbed and PLACEHOLDER in scrubbed


@pytest.mark.parametrize("signal", ["SIGKILL", "sigkill", " SIGKILL", "KILL", "9"])
def test_operator_cannot_send_sigkill_through_the_cancel_route_in_any_spelling(stack, signal, monkeypatch):
    from unittest.mock import MagicMock
    app, _ = stack
    revoke = MagicMock()
    monkeypatch.setattr(app.state.cm_config.celery_app.control, "revoke", revoke)
    response = _client(app, "op1").post("/api/tasks/run-1/cancel", params={"mode": "terminate", "signal": signal})
    assert response.status_code in (403, 422)
    revoke.assert_not_called()


def test_a_second_rotation_ends_the_first_secret_at_once(stack):
    app, session_factory = stack
    with session_factory() as session:
        row, first = api_tokens.create_token(session, "rotating", "viewer", "boss", NOW + timedelta(days=5),
                                             owner_source="local")
        token_id = row.id
    with session_factory() as session:
        _, second = api_tokens.rotate_token(session, token_id, overlap_seconds=3600)
    with session_factory() as session:
        _, third = api_tokens.rotate_token(session, token_id, overlap_seconds=3600)
    client = _client(app)
    assert client.get("/api/whoami", headers={"Authorization": f"Bearer {first}"}).status_code == 401
    assert client.get("/api/whoami", headers={"Authorization": f"Bearer {second}"}).status_code == 200
    assert client.get("/api/whoami", headers={"Authorization": f"Bearer {third}"}).status_code == 200
    with pytest.raises(ValueError, match="overlap_seconds"), session_factory() as session:
        api_tokens.rotate_token(session, token_id, overlap_seconds=api_tokens.MAX_OVERLAP_SECONDS + 1)
