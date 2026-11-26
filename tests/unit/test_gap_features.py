"""Unit tests for the telemetry breaker, cooperative cancel, durable revokes,
attempt history, outbound-call recording, runtime snapshots, probes and
scoped API tokens."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest
from celery import Celery
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

from celery_manager import progress, telemetry
from celery_manager.api.app import create_app
from celery_manager.auth import api_tokens
from celery_manager.auth.users import create_user
from celery_manager.cancel import raise_if_cancelled
from celery_manager.config import CeleryManagerConfig
from celery_manager.control import attempts, revokes, snapshots
from celery_manager.control.tasks import cancel_task
from celery_manager.db.external import ExternalCall
from celery_manager.db.models import Base, TaskRun
from celery_manager.db.run_control import RevokedTask, TaskRunAttempt
from celery_manager.decorator import configure, track
from celery_manager.events.listener import upsert_task_run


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


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


# --- 1. telemetry breaker -------------------------------------------------

def test_breaker_opens_after_failures_probes_once_and_closes_on_success():
    clock = FakeClock()
    breaker = telemetry.Breaker(failures=3, seconds=30, clock=clock)
    for _ in range(3):
        assert breaker.allow()
        breaker.record(False)
    assert breaker.open
    assert breaker.allow() is False and breaker.skipped == 1
    clock.now = 29.9
    assert breaker.allow() is False
    clock.now = 30.0
    assert breaker.allow() is True  # the probe
    assert breaker.allow() is False  # one probe per period
    breaker.record(True)
    assert not breaker.open and breaker.allow()


# --- 2. timeout options ---------------------------------------------------

def test_timeout_options_per_driver():
    assert telemetry.timeout_options("sqlite:///x.db", None) == {}
    sqlite = telemetry.timeout_options("sqlite:///x.db", 5)
    assert sqlite == {"pool_timeout": 5, "connect_args": {"timeout": 5}}
    pg = telemetry.timeout_options("postgresql+psycopg://u@db/app", 5)
    assert pg["pool_timeout"] == 5
    assert "statement_timeout=5000" in pg["connect_args"]["options"]


# --- 3 and 4. decorator behind a failing database -------------------------

def _broken_sessions():
    raise RuntimeError("monitoring database unreachable")


def test_tracked_task_still_returns_result_and_breaker_opens_after_three_runs():
    app = _eager_app("breaker-runs")
    config = CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:")
    configure(_broken_sessions, config=config)

    @app.task(name="shop.tasks.sync_orders", bind=True)
    @track()
    def sync_orders(self, value):
        return value * 2

    for n in range(3):
        assert sync_orders.apply(args=[n], task_id=f"breaker-run-{n}").result == n * 2
    assert telemetry.breaker_for(config).open


def test_skip_scheduled_runs_manual_calls_when_the_check_fails():
    app = _eager_app("skip-scheduled-manual")
    config = CeleryManagerConfig(
        celery_app=app, db_url="sqlite:///:memory:", control_check_on_failure="skip_scheduled"
    )
    configure(_broken_sessions, config=config)
    ran = []

    @app.task(name="shop.tasks.sync_inventory", bind=True)
    @track()
    def sync_inventory(self):
        ran.append(True)
        return "done"

    # A call that is not a beat firing is never skipped on a failed check.
    assert sync_inventory.apply(task_id="skip-scheduled-1").result == "done"
    assert ran == [True]


def test_legacy_skip_value_warns_and_maps_to_skip_scheduled():
    import warnings

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        config = CeleryManagerConfig(
            celery_app=_eager_app("legacy-skip"), db_url="sqlite:///:memory:", control_check_on_failure="skip"
        )
    assert config.control_check_on_failure == "skip_scheduled"
    assert any(issubclass(w.category, DeprecationWarning) for w in caught)


def test_unknown_control_check_policy_is_rejected():
    import pytest

    with pytest.raises(ValueError):
        CeleryManagerConfig(
            celery_app=_eager_app("bad-policy"), db_url="sqlite:///:memory:", control_check_on_failure="ignore"
        )


# --- 5 and 6. cooperative cancel ------------------------------------------

def test_cooperative_cancel_stops_a_tracked_task_at_its_next_check():
    sessions = _sqlite_sessions()
    app = _eager_app("cancel-coop")
    config = CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:", cancel_check_interval_seconds=0)
    configure(sessions, config=config)
    with sessions() as session:
        session.add(TaskRun(task_id="coop-1", task_name="shop.tasks.sync_orders", status="started",
                            args="[]", kwargs="{}"))
        session.commit()
        cancel_task(None, "coop-1", session=session, username="ops", mode="cooperative")
    with sessions() as session:
        row = session.query(TaskRun).filter_by(task_id="coop-1").one()
        assert row.cancel_requested_at is not None and row.cancel_requested_by == "ops"

    events, finalized = [], []

    @app.task(name="shop.tasks.sync_orders", bind=True)
    @track()
    def sync_orders(self):
        try:
            for i in range(10):
                events.append(progress.report_progress(i, 10))  # True once cancelled
                raise_if_cancelled()
        finally:
            finalized.append(True)

    sync_orders.apply(task_id="coop-1")
    assert events == [True]
    assert finalized == [True]
    with sessions() as session:
        assert session.query(TaskRun).filter_by(task_id="coop-1").one().status == "cancelled"


def test_cancel_task_rejects_bad_mode_and_signal_on_non_terminate():
    with pytest.raises(ValueError):
        cancel_task(None, "x-1", mode="bogus")
    with pytest.raises(ValueError):
        cancel_task(None, "x-1", mode="revoke", signal="SIGTERM")


# --- 7. durable revokes ----------------------------------------------------

def test_durable_revokes_store_expire_check_and_resend():
    sessions = _sqlite_sessions()
    now = datetime.now(timezone.utc)
    eta = now + timedelta(hours=100)
    with sessions() as session:
        session.add(TaskRun(task_id="rev-eta", task_name="shop.tasks.sync_orders", status="queued", eta=eta))
        session.commit()
        revokes.remember_revokes(session, ["rev-1", "rev-eta"], username="ops", now=now)
        session.commit()
        # SQLite returns naive datetimes; the stored values are UTC.
        rows = {r.task_id: r.expires_at.replace(tzinfo=timezone.utc) for r in session.query(RevokedTask).all()}
        assert rows["rev-1"] >= now + timedelta(hours=48)
        assert rows["rev-eta"] >= eta
        assert revokes.is_revoked(session, "rev-1", now=now)
        assert not revokes.is_revoked(session, "never-revoked", now=now)

        revokes.remember_revokes(session, ["old-1"], username="ops", retention_hours=1,
                                 now=now - timedelta(hours=100))
        session.commit()
        assert revokes.prune_revokes(session, now=now) == 1
        assert session.get(RevokedTask, "old-1") is None

        app = MagicMock()
        assert revokes.resend_revokes(app, session, "worker@host", now=now) == 2
        app.control.revoke.assert_called_once()
        assert app.control.revoke.call_args.kwargs["destination"] == ["worker@host"]


def test_tracked_task_with_stored_revoke_does_not_run_and_is_recorded_revoked():
    sessions = _sqlite_sessions()
    app = _eager_app("revoked-run")
    configure(sessions, config=CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:"))
    with sessions() as session:
        revokes.remember_revokes(session, ["rev-run-1"], username="ops")
        session.commit()
    ran = []

    @app.task(name="shop.tasks.sync_orders", bind=True)
    @track()
    def sync_orders(self):
        ran.append(True)

    sync_orders.apply(task_id="rev-run-1")
    assert ran == []
    with sessions() as session:
        assert session.query(TaskRun).filter_by(task_id="rev-run-1").one().status == "revoked"


# --- 8. attempt history ----------------------------------------------------

def test_upsert_attempt_merges_without_overwriting_and_is_unique_per_attempt():
    sessions = _sqlite_sessions()
    with sessions() as session:
        attempts.upsert_attempt(session, "att-1", 0, status="failed", worker="w1", exception="boom")
        session.commit()
        attempts.upsert_attempt(session, "att-1", 0, status="retried", exception=None, worker=None)
        session.commit()
        rows = attempts.list_attempts(session, "att-1")
        assert [(r.attempt, r.status, r.worker, r.exception) for r in rows] == [(0, "retried", "w1", "boom")]
        session.add(TaskRunAttempt(task_id="att-1", attempt=0, status="dup"))
        with pytest.raises(IntegrityError):
            session.commit()


def test_listener_attempt_rows_for_retry_then_success():
    sessions = _sqlite_sessions()
    config = CeleryManagerConfig(celery_app=None, db_url="sqlite:///:memory:")
    now = datetime.now(timezone.utc).timestamp()
    name = "shop.tasks.sync_orders"
    events = [
        {"type": "task-received", "uuid": "lis-1", "name": name, "retries": 1, "hostname": "w1", "timestamp": now},
        {"type": "task-retried", "uuid": "lis-1", "name": name, "exception": "boom", "traceback": "tb",
         "hostname": "w1", "timestamp": now},
        {"type": "task-succeeded", "uuid": "lis-1", "name": name, "result": "'ok'", "runtime": 1.0,
         "hostname": "w1", "timestamp": now},
    ]
    with sessions() as session:
        for event in events:
            upsert_task_run(session, event, config=config)
            session.commit()
    with sessions() as session:
        assert session.query(TaskRun).filter_by(task_id="lis-1").one().retry_count == 2
        rows = [(r.attempt, r.status) for r in attempts.list_attempts(session, "lis-1")]
    assert rows == [(1, "retried"), (2, "succeeded")]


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
    assert queue_value == {"queues": [{"name": "celery", "messages": 4}]} and queue_at is not None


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
    assert queue_value == {"queues": [{"name": "celery"}]} and queue_at > old_at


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


# --- cooperative cancel: break path, refusals, result state, escalation ------

def _flagged_run(sessions, task_id, status="started", name="shop.tasks.sync_orders"):
    with sessions() as session:
        session.add(TaskRun(task_id=task_id, task_name=name, status=status, args="[]", kwargs="{}"))
        session.commit()
        cancel_task(None, task_id, session=session, username="ops", mode="cooperative")


def test_break_after_cancel_is_recorded_cancelled():
    sessions = _sqlite_sessions()
    app = _eager_app("cancel-break")
    configure(sessions, config=CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:",
                                                   cancel_check_interval_seconds=0))
    _flagged_run(sessions, "brk-1")
    done = []

    @app.task(name="shop.tasks.sync_orders", bind=True)
    @track()
    def sync_orders(self):
        for i in range(10):
            if progress.report_progress(i, 10):
                break
            done.append(i)
        return "partial"

    sync_orders.apply(task_id="brk-1")
    assert done == []
    with sessions() as session:
        row = session.query(TaskRun).filter_by(task_id="brk-1").one()
        assert row.status == "cancelled"
        assert row.cancel_seen_at is not None
        assert attempts.list_attempts(session, "brk-1") == []  # one attempt: the run row


def test_cancel_refused_for_finished_run():
    from celery_manager.control.policy import DispatchDenied

    sessions = _sqlite_sessions()
    for status in ("succeeded", "failed", "cancelled", "revoked", "skipped", "lost"):
        with sessions() as session:
            session.add(TaskRun(task_id=f"fin-{status}", task_name="shop.tasks.sync_orders", status=status))
            session.commit()
            with pytest.raises(DispatchDenied) as denied:
                cancel_task(None, f"fin-{status}", session=session, username="ops", mode="cooperative")
            assert denied.value.status_code == 409
        with sessions() as session:
            assert session.query(TaskRun).filter_by(task_id=f"fin-{status}").one().cancel_requested_at is None


def test_cancel_writes_revoked_result_state():
    sessions = _sqlite_sessions()
    app = _eager_app("cancel-result-state")
    configure(sessions, config=CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:",
                                                   cancel_check_interval_seconds=0))
    _flagged_run(sessions, "res-1")

    @app.task(name="shop.tasks.sync_orders", bind=True)
    @track()
    def sync_orders(self):
        raise_if_cancelled()

    sync_orders.apply(task_id="res-1")
    assert app.AsyncResult("res-1").state == "REVOKED"


def test_cancel_result_state_failure_never_fails_the_task(monkeypatch):
    sessions = _sqlite_sessions()
    app = _eager_app("cancel-result-broken")
    configure(sessions, config=CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:",
                                                   cancel_check_interval_seconds=0))
    _flagged_run(sessions, "res-2")

    def broken(*args, **kwargs):
        raise RuntimeError("result backend down")

    monkeypatch.setattr(app.backend, "mark_as_revoked", broken)

    @app.task(name="shop.tasks.sync_orders", bind=True)
    @track()
    def sync_orders(self):
        raise_if_cancelled()

    sync_orders.apply(task_id="res-2")
    with sessions() as session:
        assert session.query(TaskRun).filter_by(task_id="res-2").one().status == "cancelled"


def test_progress_write_returns_the_flag_without_a_second_query():
    from sqlalchemy import event

    sessions = _sqlite_sessions()
    engine = sessions.kw["bind"]
    configure(sessions, config=CeleryManagerConfig(celery_app=None, db_url="sqlite:///:memory:",
                                                   cancel_check_interval_seconds=0))
    _flagged_run(sessions, "prog-1")
    statements = []

    def record(conn, cursor, statement, *args):
        statements.append(statement)

    event.listen(engine, "before_cursor_execute", record)
    try:
        with progress._run_context("prog-1"):
            flag = progress.report_progress(1, 10)
    finally:
        event.remove(engine, "before_cursor_execute", record)
    assert flag is True
    assert not [s for s in statements if s.lstrip().upper().startswith("SELECT TASK_RUNS.CANCEL_REQUESTED_AT")]
    with sessions() as session:
        row = session.query(TaskRun).filter_by(task_id="prog-1").one()
        assert row.progress_current == 1 and row.cancel_seen_at is not None


def test_escalation_revokes_then_terminates_after_grace():
    from celery_manager.reconcile import escalate_cancels

    sessions = _sqlite_sessions()
    now = datetime.now(timezone.utc)
    with sessions() as session:
        for task_id, status, asked in (("esc-1", "started", now - timedelta(seconds=61)),
                                       ("esc-young", "started", now - timedelta(seconds=10)),
                                       ("esc-done", "succeeded", now - timedelta(seconds=600)),
                                       ("esc-none", "started", None)):
            session.add(TaskRun(task_id=task_id, task_name="shop.tasks.sync_orders", status=status,
                                cancel_requested_at=asked))
        session.commit()
    app = MagicMock()
    never = CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:")
    assert escalate_cancels(never, sessions, now=now) == 0
    app.control.revoke.assert_not_called()

    config = CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:", cancel_grace_seconds=60)
    assert escalate_cancels(config, sessions, now=now) == 1
    app.control.revoke.assert_called_once_with("esc-1", terminate=False)
    with sessions() as session:
        row = session.get(RevokedTask, "esc-1")
        assert row is not None and not row.terminate

    app.control.revoke.reset_mock()
    assert escalate_cancels(config, sessions, now=now + timedelta(seconds=30)) == 0
    app.control.revoke.assert_not_called()

    # One grace after the revoke: esc-1 is terminated; esc-young reaches its first step.
    assert escalate_cancels(config, sessions, now=now + timedelta(seconds=61)) == 2
    assert {(c.args[0], c.kwargs["terminate"], c.kwargs.get("signal"))
            for c in app.control.revoke.call_args_list} == {("esc-1", True, "SIGTERM"), ("esc-young", False, None)}
    with sessions() as session:
        row = session.get(RevokedTask, "esc-1")
        assert row.terminate and row.signal == "SIGTERM"
        session.query(TaskRun).filter_by(task_id="esc-young").update({"status": "cancelled"})
        session.commit()

    app.control.revoke.reset_mock()
    assert escalate_cancels(config, sessions, now=now + timedelta(seconds=600)) == 0
    app.control.revoke.assert_not_called()


def test_cancel_grace_seconds_must_be_positive():
    with pytest.raises(ValueError):
        CeleryManagerConfig(celery_app=None, db_url="sqlite:///:memory:", cancel_grace_seconds=0)


# --- durable revokes: signal, conflicts, threaded re-send, queued runs -------

def test_resend_uses_the_stored_signal():
    sessions = _sqlite_sessions()
    now = datetime.now(timezone.utc)
    with sessions() as session:
        revokes.remember_revokes(session, ["sig-kill"], terminate=True, signal="SIGKILL", now=now)
        revokes.remember_revokes(session, ["sig-default"], terminate=True, now=now)
        revokes.remember_revokes(session, ["sig-plain"], now=now)
        session.commit()
        app = MagicMock()
        assert revokes.resend_revokes(app, session, "worker@host", now=now) == 3
    calls = {(tuple(c.args[0]), c.kwargs["terminate"], c.kwargs.get("signal")) for c in app.control.revoke.call_args_list}
    assert calls == {(("sig-plain",), False, None), (("sig-default",), True, None),
                     (("sig-kill",), True, "SIGKILL")}


def test_terminate_cancel_stores_its_signal():
    sessions = _sqlite_sessions()
    with sessions() as session:
        session.add(TaskRun(task_id="sig-run", task_name="shop.tasks.sync_orders", status="started"))
        session.commit()
        cancel_task(MagicMock(), "sig-run", session=session, username="ops", mode="terminate", signal="SIGUSR1")
    with sessions() as session:
        row = session.get(RevokedTask, "sig-run")
        assert row.terminate and row.signal == "SIGUSR1"


def test_one_conflict_does_not_lose_the_batch(tmp_path):
    from sqlalchemy import event

    from celery_manager.control.tasks import _remember

    url = f"sqlite:///{tmp_path / 'revokes.db'}"
    ours = create_engine(url, connect_args={"check_same_thread": False})
    theirs = create_engine(url, connect_args={"check_same_thread": False})
    Base.metadata.create_all(ours)
    fired = []

    def competitor(conn, cursor, statement, parameters, context, executemany):
        # The instant our insert of "dup-b" reaches the driver, another writer
        # stores the same id: the row lands after any check we made.
        if not fired and statement.lstrip().upper().startswith("INSERT INTO REVOKED_TASKS") \
                and "dup-b" in str(parameters):
            fired.append(True)
            with sessionmaker(bind=theirs)() as other:
                revokes.remember_revokes(other, ["dup-b"], username="other")
                other.commit()

    event.listen(ours, "before_cursor_execute", competitor)
    try:
        with sessionmaker(bind=ours, expire_on_commit=False)() as session:
            _remember(session, ["dup-a", "dup-b", "dup-c"], True, "ops")
    finally:
        event.remove(ours, "before_cursor_execute", competitor)
    assert fired == [True]
    with sessionmaker(bind=ours)() as session:
        rows = {r.task_id: r for r in session.query(RevokedTask).all()}
    assert set(rows) == {"dup-a", "dup-b", "dup-c"}
    assert rows["dup-b"].terminate and rows["dup-b"].requested_by == "ops"
    ours.dispose()
    theirs.dispose()


def test_resend_does_not_block_event_handling(tmp_path, monkeypatch):
    import contextlib
    import threading
    from types import SimpleNamespace

    from celery_manager.events.listener import EventListener

    engine = create_engine(f"sqlite:///{tmp_path / 'l.db'}", connect_args={"check_same_thread": False})
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine, expire_on_commit=False)
    release, hosts = threading.Event(), []

    def slow_resend(celery_app, session, hostname, now=None):
        hosts.append(hostname)
        release.wait(10)
        return 0

    monkeypatch.setattr(revokes, "resend_revokes", slow_resend)
    stamp = datetime.now(timezone.utc).timestamp()
    script = [{"type": "worker-online", "hostname": "w1", "timestamp": stamp} for _ in range(3)]
    script += [{"type": "task-sent", "uuid": f"ev-{i}", "name": "demo.echo", "timestamp": stamp} for i in range(3)]

    class Receiver:
        should_stop = False

        def __init__(self, connection, handlers):
            self.handler = handlers["*"]

        def capture(self, **kwargs):
            for item in script:
                self.handler(item)

    fake = SimpleNamespace(events=SimpleNamespace(State=lambda: SimpleNamespace(event=lambda e: None),
                                                  Receiver=Receiver),
                           connection=lambda: contextlib.nullcontext())
    config = SimpleNamespace(celery_app=fake, worker_heartbeat_retention_days=0, store_results=True,
                             listener_reconnect_max_seconds=1, listener_max_consecutive_errors=50)
    runner = threading.Thread(target=EventListener(config, sessions).run, kwargs={"enable_events": False},
                              daemon=True)
    try:
        runner.start()
        runner.join(5)
        assert not runner.is_alive(), "event handling waited for the re-send"
        with sessions() as session:
            assert {r.task_id for r in session.query(TaskRun).all()} == {"ev-0", "ev-1", "ev-2"}
    finally:
        release.set()
    # Three worker-online events for one host while a re-send is in flight:
    # one runs, at most one more waits, the rest are dropped.
    assert 1 <= len(hosts) <= 2 and set(hosts) == {"w1"}
    engine.dispose()


def test_cooperative_cancel_of_a_queued_run_stores_a_revoke():
    sessions = _sqlite_sessions()
    _flagged_run(sessions, "q-1", status="queued")
    _flagged_run(sessions, "s-1", status="started")
    with sessions() as session:
        assert revokes.is_revoked(session, "q-1")
        assert session.get(RevokedTask, "s-1") is None


# --- attempt rows only when they add information ----------------------------

def _attempt_env(name):
    from sqlalchemy.pool import StaticPool
    engine = create_engine("sqlite:///:memory:", poolclass=StaticPool,
                           connect_args={"check_same_thread": False})
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine, expire_on_commit=False)
    app = _eager_app(name)
    configure(sessions, config=CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:"))
    return app, sessions, engine


def test_no_attempt_row_for_a_run_that_never_retried():
    app, sessions, _ = _attempt_env("no-attempt")

    @app.task(name="shop.plain", bind=True)
    @track()
    def plain(self):
        return "ok"

    @app.task(name="shop.boom", bind=True)
    @track()
    def boom(self):
        raise ValueError("nope")

    plain.apply(task_id="plain-1")
    boom.apply(task_id="boom-1")
    with sessions() as session:
        assert session.query(TaskRunAttempt).count() == 0
        assert session.query(TaskRun).filter_by(task_id="plain-1").one().status == "succeeded"


def test_first_attempt_is_backfilled_when_a_retry_starts():
    app, sessions, _ = _attempt_env("backfill")

    @app.task(name="shop.sync", bind=True)
    @track()
    def sync(self):
        return "ok"

    with sessions() as session:
        session.add(TaskRun(task_id="bf-1", task_name="shop.sync", status="failed", worker="w1",
                            exception="boom", traceback="tb", runtime_seconds=1.5,
                            started_at=datetime.now(timezone.utc) - timedelta(seconds=5),
                            finished_at=datetime.now(timezone.utc)))
        session.commit()
    sync.apply(task_id="bf-1", retries=1)
    with sessions() as session:
        rows = {r.attempt: r for r in attempts.list_attempts(session, "bf-1")}
        run = session.query(TaskRun).filter_by(task_id="bf-1").one()
    assert run.exception is None and run.status == "succeeded"  # the run row was cleared
    assert rows[0].status == "failed" and rows[0].exception == "boom" and rows[0].worker == "w1"
    assert rows[1].status == "succeeded"


def test_attempt_is_written_in_the_outcome_transaction():
    from sqlalchemy import event
    app, sessions, engine = _attempt_env("same-tx")

    @app.task(name="shop.retrier", bind=True, max_retries=2, default_retry_delay=0)
    @track()
    def retrier(self):
        if self.request.retries < 1:
            raise self.retry(exc=ValueError("transient"))
        return "ok"

    log = []
    event.listen(engine, "before_cursor_execute",
                 lambda c, cur, stmt, p, ctx, many: log.append(stmt.split("(")[0].strip()[:40]))
    event.listen(engine, "commit", lambda c: log.append("COMMIT"))
    retrier.apply(task_id="tx-1")
    # The retried outcome: the run update and the attempt insert share one commit.
    joined = "|".join(log)
    segments = joined.split("COMMIT")
    with_attempt = [s for s in segments if "INSERT INTO task_run_attempts" in s]
    assert len(with_attempt) == 2  # attempt 0 (retried) and attempt 1 (succeeded)
    for segment in with_attempt:
        assert "task_runs" in segment  # same transaction as the run write


# --- concurrent attempt upserts -----------------------------------------------

def test_attempt_upsert_helper_is_dialect_native_where_available():
    from celery_manager.db.runs import insert_if_absent
    values = {"task_id": "x", "attempt": 0, "status": "started"}
    for dialect in ("sqlite", "postgresql", "mysql", "mariadb"):
        assert insert_if_absent(dialect, TaskRunAttempt, values, ("task_id", "attempt")) is not None
    assert insert_if_absent("mssql", TaskRunAttempt, values, ("task_id", "attempt")) is None


def test_migration_0035_deletes_only_redundant_attempt_rows():
    import importlib

    from alembic.operations import Operations
    from alembic.runtime.migration import MigrationContext
    module = importlib.import_module("celery_manager.db.migrations.versions.0035_prune_redundant_attempts")
    sessions = _sqlite_sessions()
    with sessions() as session:
        for task_id, retries in (("plain", 0), ("retried-run", 2), ("pending-retry", 0)):
            session.add(TaskRun(task_id=task_id, task_name="shop.sync", status="succeeded", retry_count=retries))
        session.add_all([
            TaskRunAttempt(task_id="plain", attempt=0, status="succeeded"),
            TaskRunAttempt(task_id="retried-run", attempt=0, status="retried"),
            TaskRunAttempt(task_id="retried-run", attempt=2, status="succeeded"),
            TaskRunAttempt(task_id="pending-retry", attempt=0, status="retried"),
        ])
        session.commit()
        module.BATCH = 1
        connection = session.connection()
        with Operations.context(MigrationContext.configure(connection)):
            module.upgrade()
        left = sorted((a.task_id, a.attempt) for a in session.query(TaskRunAttempt))
    assert left == [("pending-retry", 0), ("retried-run", 0), ("retried-run", 2)]
