"""Flower-shaped read endpoints over celery-manager's stored history."""
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from celery import Celery
from fastapi.testclient import TestClient

from celery_manager.api.app import create_app
from celery_manager.auth.users import create_user
from celery_manager.config import CeleryManagerConfig
from celery_manager.db.models import TaskRun, WorkerState

T0 = datetime(2026, 10, 1, 12, tzinfo=timezone.utc)


def _client(**options):
    app, sessions = create_app(CeleryManagerConfig(celery_app=Celery("flower"), db_url="sqlite:///:memory:",
                                                   secret_key="test-secret", **options))
    with sessions() as session:
        create_user(session, "viewer", "pw", role="viewer")
        create_user(session, "operator", "pw", role="operator")
        create_user(session, "admin", "pw", role="admin")
        session.add_all([
            TaskRun(task_id="ok", task_name="reports.build", status="succeeded", worker="celery@a", queue="reports",
                    args="[1]", kwargs="{}", received_at=T0, started_at=T0 + timedelta(seconds=1),
                    finished_at=T0 + timedelta(seconds=3), runtime_seconds=2.0, result_repr="42", tenant_id="t1"),
            TaskRun(task_id="bad", task_name="billing.charge", status="failed", worker="celery@b", args="[]",
                    kwargs="{}", received_at=T0 + timedelta(minutes=5), started_at=T0 + timedelta(minutes=5),
                    finished_at=T0 + timedelta(minutes=6), exception="ValueError('x')", traceback="tb",
                    tenant_id="t2"),
            WorkerState(hostname="celery@a", state="online", last_seen_at=T0, active=1, processed=10),
            WorkerState(hostname="celery@b", state="offline", last_seen_at=T0),
        ])
        session.commit()
    client = TestClient(app, base_url="https://testserver")
    return client


def _signed_in(role="viewer", **options):
    client = _client(**options)
    client.post("/api/auth/login", json={"username": role, "password": "pw"})
    return client


def test_endpoints_require_sign_in():
    client = _client()
    for path in ("/api/flower/tasks", "/api/flower/task/info/ok", "/api/flower/workers"):
        assert client.get(path).status_code == 401, path


def test_tasks_are_keyed_by_id_with_flower_states_and_epoch_times():
    tasks = _signed_in().get("/api/flower/tasks").json()
    assert list(tasks) == ["bad", "ok"]
    ok = tasks["ok"]
    assert ok["state"] == "SUCCESS" and ok["name"] == "reports.build" and ok["worker"] == "celery@a"
    assert ok["received"] == T0.timestamp() and ok["succeeded"] == (T0 + timedelta(seconds=3)).timestamp()
    assert ok["failed"] is None and ok["runtime"] == 2.0 and ok["result"] == "42" and ok["routing_key"] == "reports"
    assert tasks["bad"]["state"] == "FAILURE" and tasks["bad"]["exception"] == "ValueError('x')"


def test_filters_sorting_and_paging():
    client = _signed_in()
    assert list(client.get("/api/flower/tasks", params={"state": "FAILURE"}).json()) == ["bad"]
    assert list(client.get("/api/flower/tasks", params={"workername": "celery@a"}).json()) == ["ok"]
    assert list(client.get("/api/flower/tasks", params={"taskname": "billing.charge"}).json()) == ["bad"]
    assert list(client.get("/api/flower/tasks", params={"sort_by": "received"}).json()) == ["ok", "bad"]
    assert list(client.get("/api/flower/tasks", params={"sort_by": "-received"}).json()) == ["bad", "ok"]
    since = (T0 + timedelta(minutes=1)).isoformat()
    assert list(client.get("/api/flower/tasks", params={"received_start": since}).json()) == ["bad"]
    assert list(client.get("/api/flower/tasks", params={"received_end": str(T0.timestamp())}).json()) == ["ok"]
    assert list(client.get("/api/flower/tasks", params={"limit": 1, "offset": 1}).json()) == ["ok"]


def test_bad_parameters_are_400_not_500():
    client = _signed_in()
    assert client.get("/api/flower/tasks", params={"state": "WHATEVER"}).status_code == 400
    assert client.get("/api/flower/tasks", params={"sort_by": "args"}).status_code == 400
    assert client.get("/api/flower/tasks", params={"received_start": "yesterday"}).status_code == 400


def test_task_info_and_unknown_task():
    client = _signed_in()
    assert client.get("/api/flower/task/info/bad").json()["traceback"] == "tb"
    assert client.get("/api/flower/task/info/missing").status_code == 404


def test_workers_status_and_detail_forms():
    client = _signed_in()
    assert client.get("/api/flower/workers", params={"status": "true"}).json() == {"celery@a": True, "celery@b": False}
    detail = client.get("/api/flower/workers").json()
    assert detail["celery@a"]["active"] == 1 and detail["celery@b"]["status"] is False


def test_versioned_alias_exists():
    assert _signed_in().get("/api/v1/flower/workers", params={"status": "true"}).status_code == 200


def test_tenant_mode_denies_these_global_views():
    client = _signed_in(tenant_resolver=lambda request, principal: "t1")
    assert client.get("/api/flower/tasks").status_code == 403


# --- Flower-shaped writes read their parameters like Flower ------------------


@pytest.fixture
def cancel(monkeypatch):
    from celery_manager.control import tasks as control_tasks

    mock = MagicMock(return_value={})
    monkeypatch.setattr(control_tasks, "cancel_task", mock)
    return mock


def test_revoke_reads_terminate_from_a_form_body(cancel):
    client = _signed_in("operator")
    response = client.post("/api/flower/task/revoke/ok", content="terminate=true&signal=SIGTERM",
                           headers={"Content-Type": "application/x-www-form-urlencoded"})
    assert response.status_code == 200, response.text
    assert cancel.call_args.kwargs["mode"] == "terminate" and cancel.call_args.kwargs["signal"] == "SIGTERM"


def test_revoke_reads_terminate_from_json(cancel):
    client = _signed_in("operator")
    assert client.post("/api/flower/task/revoke/ok", json={"terminate": True, "signal": "sigterm"}).status_code == 200
    assert cancel.call_args.kwargs["mode"] == "terminate" and cancel.call_args.kwargs["signal"] == "SIGTERM"
    # A body that is neither form nor a JSON object is ignored, as Flower does.
    assert client.post("/api/flower/task/revoke/ok", content="not json",
                       headers={"Content-Type": "text/plain"}).status_code == 200
    assert cancel.call_args.kwargs["mode"] == "revoke"
    assert client.post("/api/flower/task/revoke/ok", json=[1, 2]).status_code == 200
    assert cancel.call_args.kwargs["mode"] == "revoke"


def test_query_wins_over_body(cancel):
    client = _signed_in("operator")
    assert client.post("/api/flower/task/revoke/ok?terminate=false", json={"terminate": True}).status_code == 200
    assert cancel.call_args.kwargs["mode"] == "revoke"


def test_sigkill_in_a_body_still_needs_admin(cancel):
    body = {"terminate": "true", "signal": "sigkill"}
    assert _signed_in("operator").post("/api/flower/task/revoke/ok", data=body).status_code == 403
    cancel.assert_not_called()
    assert _signed_in("admin").post("/api/flower/task/revoke/ok", data=body).status_code == 200
    assert cancel.call_args.kwargs["signal"] == "SIGKILL"


def test_pool_grow_reads_n_from_the_body(monkeypatch):
    from celery_manager.control import workers as control_workers

    resize = MagicMock(return_value={})
    monkeypatch.setattr(control_workers, "resize_pool", resize)
    client = _signed_in("operator")
    assert client.post("/api/flower/worker/pool/grow/celery@a", json={"n": 3}).status_code == 200
    assert resize.call_args.args[4] == 3
    assert client.post("/api/flower/worker/pool/shrink/celery@a", data={"n": "2"}).status_code == 200
    assert resize.call_args.args[4] == -2
    assert client.post("/api/flower/worker/pool/grow/celery@a", json={"n": 0}).status_code == 400
    assert client.post("/api/flower/worker/pool/grow/celery@a", json={"n": "many"}).status_code == 400


def test_task_list_does_not_load_log_output():
    from sqlalchemy import event

    client = _signed_in()
    engine = client.app.state.cm_session_factory.kw["bind"]
    statements = []

    def listener(conn, cursor, statement, *args):
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", listener)
    try:
        assert list(client.get("/api/flower/tasks").json()) == ["bad", "ok"]
    finally:
        event.remove(engine, "before_cursor_execute", listener)
    selects = [s for s in statements if "FROM task_runs" in s]
    assert selects and not any("log_output" in s for s in selects)


def test_task_list_pages_by_before_id():
    client = _signed_in()
    with client.app.state.cm_session_factory() as session:
        newest = session.query(TaskRun).filter_by(task_id="bad").one().id
    assert list(client.get("/api/flower/tasks", params={"before_id": newest}).json()) == ["ok"]


def test_cancelled_and_lost_map_to_celery_states():
    client = _signed_in()
    with client.app.state.cm_session_factory() as session:
        session.add_all([TaskRun(task_id="c", task_name="x", status="cancelled"),
                         TaskRun(task_id="l", task_name="x", status="lost")])
        session.commit()
    assert client.get("/api/flower/task/info/c").json()["state"] == "REVOKED"
    assert client.get("/api/flower/task/info/l").json()["state"] == "FAILURE"
    assert "c" in client.get("/api/flower/tasks", params={"state": "REVOKED"}).json()
    assert "l" in client.get("/api/flower/tasks", params={"state": "FAILURE"}).json()


def test_task_result_endpoint():
    client = _signed_in()
    assert client.get("/api/flower/task/result/ok").json() == {"task-id": "ok", "state": "SUCCESS", "result": "42"}
    assert client.get("/api/flower/task/result/missing").status_code == 404
    hidden = _signed_in(result_view_role="operator")
    assert hidden.get("/api/flower/task/result/ok").json()["result"] is None
    assert hidden.get("/api/flower/task/info/ok").json()["result"] is None


def test_rate_limit_timeout_and_shutdown_endpoints(monkeypatch):
    from celery_manager.control import workers as control_workers

    mocks = {name: MagicMock(return_value={}) for name in ("set_rate_limit", "set_time_limit", "shutdown_worker")}
    for name, mock in mocks.items():
        monkeypatch.setattr(control_workers, name, mock)
    viewer, operator, admin = _signed_in(), _signed_in("operator"), _signed_in("admin")
    assert viewer.post("/api/flower/task/rate-limit/reports.build", data={"ratelimit": "10/m"}).status_code == 403
    response = operator.post("/api/flower/task/rate-limit/reports.build", data={"ratelimit": "10/m"})
    assert response.status_code == 200, response.text
    assert "10/m" in mocks["set_rate_limit"].call_args.args
    assert operator.post("/api/flower/task/rate-limit/reports.build").status_code == 400
    response = operator.post("/api/flower/task/timeout/reports.build", data={"soft": "5", "hard": "10"})
    assert response.status_code == 200, response.text
    call = mocks["set_time_limit"].call_args
    assert 5.0 in call.args + tuple(call.kwargs.values()) and 10.0 in call.args + tuple(call.kwargs.values())
    assert operator.post("/api/flower/task/timeout/reports.build", data={"soft": "x"}).status_code == 400
    assert operator.post("/api/flower/worker/shutdown/celery@a").status_code == 403
    assert admin.post("/api/flower/worker/shutdown/celery@a").status_code == 200
    assert mocks["shutdown_worker"].called


def test_metric_aliases_are_off_by_default(monkeypatch):
    import celery_manager.metrics as metrics_module
    from celery_manager.metrics import compute_snapshot, render

    monkeypatch.setattr(metrics_module, "broker_health",
                        lambda app: {"transport": "memory", "reachable": True, "latency_ms": 1.0, "details": None})
    monkeypatch.setattr(metrics_module, "list_queues",
                        lambda *a, **k: {"broker": {"error": None}, "queues": [{"name": "celery", "depth": 7, "recorded_queued": 0}]})
    monkeypatch.setattr(metrics_module, "_workers_family",
                        lambda *a, **k: metrics_module.Family("celery_manager_workers_online", "w", [({}, 1)]))
    for enabled in (False, True):
        config = CeleryManagerConfig(celery_app=Celery("flower"), db_url="sqlite:///:memory:", secret_key="s",
                                     metrics_flower_names=enabled, inspect_timeout_seconds=0.01)
        _, sessions = create_app(config)
        with sessions() as session:
            session.add_all([TaskRun(task_id="m1", task_name="reports.build", status="succeeded", runtime_seconds=1.0,
                                     finished_at=datetime.now(timezone.utc)),
                             WorkerState(hostname="celery@a", state="online", last_seen_at=T0, active=2)])
            session.commit()
        text = render(compute_snapshot(config, sessions))
        if not enabled:
            assert "flower_" not in text
        else:
            assert 'flower_worker_online{worker="celery@a"} 1' in text
            assert 'flower_worker_number_of_currently_executing_tasks{worker="celery@a"} 2' in text
            assert 'flower_task_runtime_seconds_count{task="reports.build"} 1' in text
            assert "celery_manager_task_runs" in text


@pytest.mark.parametrize("carrier", ["params", "data", "json"])
def test_async_apply_accepts_query_form_and_json(carrier, monkeypatch):
    from celery_manager.control import tasks

    dispatch = MagicMock(return_value="dispatched")
    monkeypatch.setattr(tasks, "start_task", dispatch)
    body = {"args": [7], "kwargs": {"enabled": True}, "countdown": 0}
    encoded = {"args": "[7]", "kwargs": '{"enabled": true}', "countdown": "0"}
    response = _signed_in("operator").post(
        "/api/flower/task/async-apply/reports.build",
        **{carrier: body if carrier == "json" else encoded},
    )
    assert response.status_code == 200, response.text
    assert response.json() == {"task-id": "dispatched", "state": "PENDING"}
    assert dispatch.call_args.args[1:] == ("reports.build", [7], {"enabled": True})
    assert dispatch.call_args.kwargs["countdown"] == 0


def test_every_flower_route_is_in_the_compatibility_page():
    from celery_manager.api.routes.flower import router

    page = (Path(__file__).parents[2] / "docs" / "flower-compat.md").read_text()
    for route in router.routes:
        pattern = re.sub(r"\\\{[^}]*\\\}", "<[^>]+>", re.escape(route.path))
        for method in route.methods:
            assert re.search(rf"\| `{method} {pattern}[?`]", page), f"{method} {route.path} is not documented"
