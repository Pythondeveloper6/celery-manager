"""Cooperative cancel: the cancel check, break path, refusals, result state and escalation."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest
from celery import Celery
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from celery_manager import progress, telemetry
from celery_manager.cancel import raise_if_cancelled
from celery_manager.config import CeleryManagerConfig
from celery_manager.control import attempts
from celery_manager.control.tasks import cancel_task
from celery_manager.db.models import Base, TaskRun
from celery_manager.db.run_control import RevokedTask
from celery_manager.decorator import configure, track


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
