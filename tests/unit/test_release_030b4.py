"""Regression tests for 0.3.0b4 bug fixes and new features."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest
from celery import Celery
from celery.schedules import crontab
from fastapi.testclient import TestClient

from celery_manager.alerts.evaluator import Observation, _evaluate_rule, _summary
from celery_manager.alerts.senders import AlertMessage
from celery_manager.api.app import create_app
from celery_manager.auth.api_tokens import create_token, effective_role, owner_role
from celery_manager.auth.state import create_session, session_hash
from celery_manager.auth.state import now as auth_now
from celery_manager.auth.users import create_user
from celery_manager.cli import build_parser, start_embedded_workers
from celery_manager.config import CeleryManagerConfig
from celery_manager.control.export import csv_safe
from celery_manager.control.tasks import ArgumentsRedacted, bulk_retry
from celery_manager.control.workers import (
    list_rate_limit_overrides,
    list_task_rate_limits,
    reapply_rate_limits,
    set_rate_limit,
)
from celery_manager.db.auth_state import BrowserSession
from celery_manager.db.models import AlertIncident, AlertRule, TaskRun
from celery_manager.db.session import get_session_factory, init_db
from celery_manager.events.listener import _accepts_status
from celery_manager.logcapture import BoundedBuffer
from celery_manager.mcp.server import McpServer, validate_arguments
from celery_manager.mcp.tools import BY_NAME
from celery_manager.occurrences import (
    as_aware_utc,
    due_occurrence,
    next_occurrence_after,
)


def test_non_utc_crontab_evaluates_in_app_timezone():
    app = Celery("tz-test")
    app.conf.timezone = "America/New_York"
    app.conf.enable_utc = True
    sched = crontab(hour=9, minute=0, app=app)
    # 2026-06-15 10:00 UTC is 06:00 EDT; next 09:00 EDT is 13:00 UTC the same day.
    t = datetime(2026, 6, 15, 10, 0, tzinfo=timezone.utc)
    nxt = as_aware_utc(next_occurrence_after(sched, t))
    assert nxt == datetime(2026, 6, 15, 13, 0, tzinfo=timezone.utc)
    due = due_occurrence(sched, t, datetime(2026, 6, 15, 13, 1, tzinfo=timezone.utc))
    assert due == datetime(2026, 6, 15, 13, 0, tzinfo=timezone.utc)


def test_cooperative_cancelled_is_not_overwritten_by_succeeded():
    assert _accepts_status("cancelled", "succeeded") is False
    assert _accepts_status("cancelled", "failed") is False
    assert _accepts_status("skipped", "succeeded") is False


def test_flower_write_routes_enforce_operator_safeguards_and_unknown_revoke_admin():
    celery_app = Celery("flower-guard")
    celery_app.control = MagicMock()
    config = CeleryManagerConfig(
        celery_app=celery_app,
        db_url="sqlite:///:memory:",
        secret_key="test-secret-key",
        operator_safeguards=True,
        environment_name="production",
        cookie_secure=False,
    )
    app, sessions = create_app(config)
    with sessions() as session:
        create_user(session, "boss", "pw", role="admin")
        create_user(session, "ops", "pw", role="operator")
        session.add(TaskRun(task_id="known-1", task_name="demo.work", status="queued"))
        session.commit()

    ops = TestClient(app)
    assert ops.post("/api/auth/login", json={"username": "ops", "password": "pw"}).status_code == 200
    # Missing safeguard headers -> 428
    assert ops.post("/api/flower/task/revoke/known-1").status_code == 428
    # With headers, unknown task_id is refused for non-admins (404)
    headers = {"X-CM-Action-Reason": "incident", "X-CM-Confirm-Environment": "production"}
    assert ops.post("/api/flower/task/revoke/does-not-exist", headers=headers).status_code == 404

    admin = TestClient(app)
    assert admin.post("/api/auth/login", json={"username": "boss", "password": "pw"}).status_code == 200
    assert admin.post("/api/flower/worker/shutdown/w1").status_code == 428
    assert admin.post("/api/flower/task/revoke/does-not-exist", headers=headers).status_code == 200


def test_monitoring_only_blocks_flower_writes_with_409():
    config = CeleryManagerConfig(celery_app=None, db_url="sqlite:///:memory:", secret_key="test-secret-key", cookie_secure=False)
    app, sessions = create_app(config)
    with sessions() as session:
        create_user(session, "boss", "pw", role="admin")
    client = TestClient(app)
    assert client.post("/api/auth/login", json={"username": "boss", "password": "pw"}).status_code == 200
    assert client.post("/api/flower/worker/shutdown/w1").status_code == 409
    assert client.post("/api/flower/task/rate-limit/demo.work", json={"ratelimit": "10/m"}).status_code == 409


def test_oidc_token_owner_role_respects_revocation_and_ignores_bridge_session():
    config = CeleryManagerConfig(celery_app=Celery("tok"), db_url="sqlite:///:memory:", secret_key="test-secret-key")
    engine = init_db(config)
    sessions = get_session_factory(engine)
    with sessions() as session:
        row, _ = create_token(
            session,
            "oidc-bot",
            "operator",
            "alice",
            datetime.now(timezone.utc) + timedelta(days=7),
            owner_source="external",
            owner_subject="sub-1",
        )
        sid = create_session(session, config, "alice", "external", "sub-1")
        sess_row = session.get(BrowserSession, session_hash(sid))
        sess_row.role = "viewer"
        session.commit()
        # A newer bridge session with role=None must not shadow the viewer demotion.
        create_session(session, config, "alice", "external", "sub-1")
        assert owner_role(session, row) == "viewer"
        assert effective_role(session, row) == "viewer"
        # Revoking the OIDC session revokes the token's effective role.
        sess_row.revoked_at = auth_now()
        session.commit()
        assert owner_role(session, row) is None
        assert effective_role(session, row) is None


def test_tenant_mode_allows_oidc_login_routes():
    config = CeleryManagerConfig(
        celery_app=Celery("t"),
        db_url="sqlite:///:memory:",
        secret_key="test-secret-key",
        tenant_resolver=lambda req, p: "tenant-a",
    )
    app, _ = create_app(config)
    client = TestClient(app)
    # Without OIDC configured, route returns 404/400 from the handler rather than 401 from TenantHistoryMiddleware.
    resp = client.get("/api/auth/oidc/login")
    assert resp.status_code != 401


def test_csv_safe_neutralizes_leading_newlines_and_spaces():
    assert csv_safe("\n=CMD()") == "'\n=CMD()"
    assert csv_safe("  =HYPERLINK(\"http://x\")") == "'  =HYPERLINK(\"http://x\")"
    assert csv_safe("normal text") == "normal text"


def test_alert_long_key_does_not_loop_and_queue_wait_handles_none_threshold():
    config = CeleryManagerConfig(celery_app=Celery("a"), db_url="sqlite:///:memory:", secret_key="test-secret-key")
    engine = init_db(config)
    sessions = get_session_factory(engine)
    long_key = "x" * 300
    qw_rule = AlertRule(name="qw", kind="queue_wait", params="{}", enabled=True)
    assert _summary(qw_rule, "q1", {}, "resolved") == "Queue q1 wait time is back under 0s"
    with sessions() as session:
        rule = AlertRule(name="r1", kind="consecutive_failures", params="{}", enabled=True, created_by="admin",
                         created_at=datetime.now(timezone.utc), updated_at=datetime.now(timezone.utc))
        session.add(rule)
        session.commit()
        from celery_manager.alerts import evaluator
        orig = evaluator._CHECKS["consecutive_failures"]
        evaluator._CHECKS["consecutive_failures"] = lambda r, p, pr: Observation(firing={long_key: {"count": 3}})
        try:
            probe = MagicMock(now=datetime.now(timezone.utc))
            _evaluate_rule(session, rule, probe, config, {}, [])
            _evaluate_rule(session, rule, probe, config, {}, [])
            incidents = session.query(AlertIncident).all()
            assert len(incidents) == 1
            assert incidents[0].state == "firing"
            assert incidents[0].key == long_key[:255]
        finally:
            evaluator._CHECKS["consecutive_failures"] = orig

    msg = AlertMessage(event="firing", summary="line1\nline2", rule={"name": "r1"}, key="broker")
    assert "\n" not in " ".join(msg.subject().splitlines())


def test_bulk_retry_checks_redacted_and_supports_throttled_drip_replay():
    celery_app = Celery("retry-test")
    sent: list[dict] = []

    def fake_send_task(name, args=None, kwargs=None, **options):
        idx = len(sent)
        sent.append({"name": name, "args": args, "kwargs": kwargs, **options})
        return MagicMock(id=f"new-{idx}")

    celery_app.send_task = fake_send_task
    config = CeleryManagerConfig(celery_app=celery_app, db_url="sqlite:///:memory:", secret_key="test-secret-key")
    engine = init_db(config)
    sessions = get_session_factory(engine)
    with sessions() as session:
        session.add_all([
            TaskRun(task_id="r1", task_name="demo.work", status="failed", args="[1]", kwargs="{}"),
            TaskRun(task_id="r2", task_name="demo.work", status="failed", args="[2]", kwargs="{}"),
            TaskRun(task_id="r3", task_name="demo.work", status="failed", args="[3]", kwargs="{}"),
            TaskRun(task_id="redacted-1", task_name="demo.work", status="failed", args="[]", kwargs="{}", args_redacted=True),
        ])
        session.commit()

        # Dry run and real run must both reject redacted runs before dispatching anything.
        with pytest.raises(ArgumentsRedacted):
            bulk_retry(celery_app, session, ["r1", "redacted-1"], "ops", dry_run=True)
        with pytest.raises(ArgumentsRedacted):
            bulk_retry(celery_app, session, ["r1", "redacted-1"], "ops", dry_run=False)
        assert sent == []

        # Throttled drip replay at 30/min = 2.0s spacing.
        ids = bulk_retry(celery_app, session, ["r1", "r2", "r3"], "ops", rate_per_minute=30)
        assert len(ids) == 3
        assert [s.get("countdown") for s in sent] == [None, 2.0, 4.0]


def test_persisted_rate_limits_and_worker_online_reapply():
    celery_app = Celery("rl-test")
    @celery_app.task(name="release030b4.demo.work", rate_limit="5/m", shared=False)
    def work():
        return 1

    celery_app.control = MagicMock()
    celery_app.control.rate_limit.return_value = [{"w1": {"ok": "new rate limit set"}}]
    config = CeleryManagerConfig(celery_app=celery_app, db_url="sqlite:///:memory:", secret_key="test-secret-key")
    engine = init_db(config)
    sessions = get_session_factory(engine)
    with sessions() as session:
        set_rate_limit(celery_app, session, "ops", "release030b4.demo.work", "10/m", timeout=1.0)
        assert list_rate_limit_overrides(session)["release030b4.demo.work"]["rate_limit"] == "10/m"
        listed = {r["task_name"]: r for r in list_task_rate_limits(celery_app, session)}
        assert listed["release030b4.demo.work"]["runtime_override"] == "10/m"

        celery_app.control.rate_limit.reset_mock()
        applied = reapply_rate_limits(celery_app, session, "w2")
        assert applied == 1
        celery_app.control.rate_limit.assert_called_once_with(
            "release030b4.demo.work", "10/m", destination=["w2"], reply=False, timeout=5.0
        )

        # Empty string clears the persisted override.
        set_rate_limit(celery_app, session, "ops", "release030b4.demo.work", "", timeout=1.0)
        assert "release030b4.demo.work" not in list_rate_limit_overrides(session)


def test_mcp_rate_limit_empty_string_and_new_incident_tools():
    args = validate_arguments(BY_NAME["set_rate_limit"], {"task_name": "demo.work", "rate_limit": ""})
    assert args["rate_limit"] == ""
    for expected in (
        "bulk_cancel", "list_delayed_tasks", "list_maintenance_windows",
        "list_schedule_occurrences", "pause_occurrence", "list_dlqs", "browse_dlq", "requeue_dlq",
    ):
        assert expected in BY_NAME
        if BY_NAME[expected].writes:
            assert "reason" in BY_NAME[expected].schema["properties"]
    assert "mode" in BY_NAME["cancel_run"].schema["properties"]
    assert "signal" in BY_NAME["cancel_run"].schema["properties"]
    assert "rate_per_minute" in BY_NAME["retry_runs"].schema["properties"]
    # Verify McpServer boots cleanly with the expanded catalog.
    config = CeleryManagerConfig(celery_app=Celery("mcp"), db_url="sqlite:///:memory:", secret_key="test-secret-key")
    server = McpServer(config, role="operator")
    assert server.config is not None


def test_serve_all_in_one_cli_flags_and_db_schema():
    parser = build_parser()
    parsed = parser.parse_args([
        "serve", "--config", "app:config", "--db-schema", "cm",
        "--with-events", "--with-alerts", "--with-reconcile", "--with-housekeeping",
    ])
    assert parsed.db_schema == "cm"
    assert parsed.with_events and parsed.with_alerts and parsed.with_reconcile and parsed.with_housekeeping
    for cmd in ("events", "alerts", "reconcile", "doctor", "mcp"):
        sub = parser.parse_args([cmd, "--db-schema", "cm"])
        assert sub.db_schema == "cm"
    # Validation error when --with-events is used without a Celery app.
    config = CeleryManagerConfig(celery_app=None, db_url="sqlite:///:memory:", secret_key="test-secret-key", cookie_secure=False)
    with pytest.raises(ValueError, match="Celery app"):
        start_embedded_workers(config, None, with_events=True)


def test_bounded_buffer_deque_preserves_head_and_tail():
    buf = BoundedBuffer(max_bytes=64)
    for i in range(100):
        buf.write(f"line-{i:03d}\n")
    text = buf.getvalue()
    assert buf.truncated is True
    assert text.startswith("line-000\n")
    assert text.endswith("line-099\n")
    assert len(text.encode("utf-8")) <= 64


def test_config_from_env_and_zero_config_serve_bootstrap():
    from celery_manager.cli import bootstrap_admin_user, build_serve_config

    env = {
        "CM_BROKER_URL": "memory://",
        "CM_DB_URL": "sqlite:///:memory:",
        "CM_ENVIRONMENT_NAME": "staging",
        "CM_COOKIE_SECURE": "false",
    }
    cfg = CeleryManagerConfig.from_env(env=env)
    assert cfg.celery_app is not None
    assert cfg.environment_name == "staging"
    assert cfg.cookie_secure is False
    assert cfg.alert_webhook_allow_private_ips is False

    # Loopback quicklaunch generates an ephemeral dev secret.
    dev_cfg, is_dev = build_serve_config(db_url="sqlite:///:memory:", host="127.0.0.1", env={"CM_BROKER_URL": "memory://"})
    assert is_dev is True
    assert dev_cfg.secret_key != "change-me"
    assert dev_cfg.cookie_secure is False

    # Non-loopback refuses to bind without an explicit secret_key.
    with pytest.raises(ValueError, match="secret_key"):
        build_serve_config(db_url="sqlite:///:memory:", host="0.0.0.0", env={"CM_BROKER_URL": "memory://"})

    # Bootstrap admin user from CM_ADMIN_USER / CM_ADMIN_PASSWORD (idempotent).
    engine = init_db(dev_cfg)
    sessions = get_session_factory(engine)
    created = bootstrap_admin_user(sessions, env={"CM_ADMIN_USER": "root", "CM_ADMIN_PASSWORD": "secret-password"})
    assert created == ("root", "secret-password")
    assert bootstrap_admin_user(sessions, auto_dev_admin=True) is None


def test_inferred_args_schema_and_saved_task_presets():
    celery_app = Celery("preset-test")

    @celery_app.task(name="release030b4.billing.charge", shared=False)
    def charge(customer_id: int, amount: float, dry_run: bool = True):
        return customer_id, amount, dry_run

    config = CeleryManagerConfig(
        celery_app=celery_app,
        db_url="sqlite:///:memory:",
        secret_key="test-secret-key",
        cookie_secure=False,
    )
    app, sessions = create_app(config)
    with sessions() as session:
        create_user(session, "ops", "pw", role="operator")
    client = TestClient(app)
    assert client.post("/api/auth/login", json={"username": "ops", "password": "pw"}).status_code == 200

    reg = {item["name"]: item for item in client.get("/api/tasks/registered").json()["items"]}
    inferred = reg["release030b4.billing.charge"]["inferred_args_schema"]
    assert inferred["type"] == "object"
    assert inferred["properties"]["customer_id"]["type"] == "integer"
    assert inferred["properties"]["amount"]["type"] == "number"
    assert inferred["properties"]["dry_run"]["type"] == "boolean"
    assert inferred["properties"]["dry_run"]["default"] is True
    assert inferred["required"] == ["customer_id", "amount"]

    # Create, list, filter, and delete saved presets.
    saved = client.post(
        "/api/tasks/presets",
        json={
            "name": "sandbox-charge",
            "task_name": "release030b4.billing.charge",
            "kwargs": {"customer_id": 42, "amount": 9.99, "dry_run": True},
            "description": "Safe sandbox test charge",
        },
    )
    assert saved.status_code == 200
    assert saved.json()["name"] == "sandbox-charge"
    listed = client.get("/api/tasks/presets?task_name=release030b4.billing.charge").json()["items"]
    assert len(listed) == 1 and listed[0]["kwargs"]["customer_id"] == 42
    assert client.delete("/api/tasks/presets/sandbox-charge").status_code == 200
    assert client.get("/api/tasks/presets").json()["items"] == []


def test_alert_ssrf_guard_blocks_private_ips():
    from celery_manager.alerts.senders import DeliveryError, check_outbound_url

    check_outbound_url("http://127.0.0.1:8080/hook", allow_private_ips=True)
    with pytest.raises(DeliveryError, match="non-public address"):
        check_outbound_url("http://127.0.0.1:8080/hook", allow_private_ips=False)
    with pytest.raises(DeliveryError, match="non-public address"):
        check_outbound_url("http://169.254.169.254/latest/meta-data/", allow_private_ips=False)


def test_broker_unreachable_timer_persists_across_restarts_and_auto_action_pauses_schedule():
    from celery_manager.alerts.evaluator import (
        _broker_down_since,
        _check_broker_unreachable,
    )
    from celery_manager.db.models import PeriodicSchedule

    celery_app = Celery("alert-persist")
    config = CeleryManagerConfig(celery_app=celery_app, db_url="sqlite:///:memory:", secret_key="test-secret-key")
    engine = init_db(config)
    sessions = get_session_factory(engine)
    t0 = datetime(2026, 12, 15, 10, 0, tzinfo=timezone.utc)
    with sessions() as session:
        rule = AlertRule(
            name="broker-down",
            kind="broker_unreachable",
            params='{"minutes": 5}',
            enabled=True,
            created_by="admin",
            created_at=t0,
            updated_at=t0,
        )
        session.add(rule)
        session.commit()

        probe1 = MagicMock(celery_app=celery_app, session=session, now=t0)
        probe1.broker.return_value = {"reachable": False, "error": "refused"}
        assert not _check_broker_unreachable(rule, {"minutes": 5}, probe1).firing

        # Simulate process restart by wiping the in-memory dict.
        _broker_down_since.clear()
        probe2 = MagicMock(celery_app=celery_app, session=session, now=t0 + timedelta(minutes=6))
        probe2.broker.return_value = {"reachable": False, "error": "refused"}
        obs = _check_broker_unreachable(rule, {"minutes": 5}, probe2)
        assert "broker" in obs.firing

        # Auto-action pause_schedule pauses the matching PeriodicSchedule when incident opens.
        sched = PeriodicSchedule(
            name="nightly-sync",
            task_name="demo.sync",
            schedule_spec="every 60s",
        )
        fail_rule = AlertRule(
            name="sync-circuit-breaker",
            kind="consecutive_failures",
            params='{"count": 3, "auto_action": "pause_schedule"}',
            enabled=True,
            created_by="admin",
            created_at=t0,
            updated_at=t0,
        )
        session.add_all([sched, fail_rule])
        session.commit()
        from celery_manager.alerts import evaluator
        orig = evaluator._CHECKS["consecutive_failures"]
        evaluator._CHECKS["consecutive_failures"] = lambda r, p, pr: Observation(firing={"demo.sync": {"count": 3}})
        try:
            _evaluate_rule(session, fail_rule, MagicMock(now=t0, session=session), config, {}, [])
        finally:
            evaluator._CHECKS["consecutive_failures"] = orig
        session.refresh(sched)
        assert sched.paused_at is not None


def test_listener_backpressure_and_write_latency_metrics():
    from celery_manager.events.liveness import ListenerStats, write_heartbeat
    from celery_manager.metrics import compute_snapshot, render

    config = CeleryManagerConfig(celery_app=Celery("m"), db_url="sqlite:///:memory:", secret_key="test-secret-key")
    engine = init_db(config)
    sessions = get_session_factory(engine)
    stats = ListenerStats()
    stats.mark_connected()
    stats.write_latency_seconds = 0.042
    stats.buffer_depth = 7
    stats.batch_fallbacks = 2
    write_heartbeat(sessions, stats)

    body = render(compute_snapshot(config, sessions))
    assert "celery_manager_listener_write_latency_seconds 0.042" in body
    assert "celery_manager_listener_buffer_depth 7" in body
    assert "celery_manager_listener_batch_fallbacks 2" in body


def test_version_matches_pyproject():
    import re
    from pathlib import Path

    import celery_manager

    pyproject = (Path(__file__).resolve().parents[2] / "pyproject.toml").read_text()
    match = re.search(r'^version\s*=\s*"([^"]+)"', pyproject, re.MULTILINE)
    assert match is not None
    assert celery_manager.__version__ == match.group(1)


def test_migration_0040_mssql_uses_sys_key_constraints(monkeypatch):
    from importlib import import_module

    m0040 = import_module("celery_manager.db.migrations.versions.0040_alert_open_key_mssql")
    dropped = []
    created = []

    fake_bind = MagicMock()
    fake_bind.dialect.name = "mssql"
    fake_bind.execute.return_value.mappings.return_value = [
        {"constraint_name": "UQ__alert_in__1234", "column_name": "open_key"},
    ]
    fake_ctx = MagicMock()
    fake_ctx.opts = {"version_table_schema": "cm_schema"}
    fake_inspector = MagicMock()
    fake_inspector.default_schema_name = "dbo"
    fake_inspector.get_indexes.return_value = []
    fake_inspector.get_unique_constraints.side_effect = AssertionError("MSSQL must not call get_unique_constraints")

    monkeypatch.setattr(m0040.op, "get_bind", lambda: fake_bind)
    monkeypatch.setattr(m0040.op, "get_context", lambda: fake_ctx)
    monkeypatch.setattr(m0040.sa, "inspect", lambda b: fake_inspector)
    monkeypatch.setattr(m0040.op, "drop_constraint", lambda name, table, **kw: dropped.append((name, table, kw)))
    monkeypatch.setattr(m0040.op, "create_index", lambda name, table, cols, **kw: created.append((name, table, cols, kw)))

    m0040.upgrade()
    assert dropped == [("UQ__alert_in__1234", "alert_incidents", {"type_": "unique", "schema": "cm_schema"})]
    assert len(created) == 1 and created[0][0] == m0040.INDEX_NAME and created[0][2] == ["open_key"]
