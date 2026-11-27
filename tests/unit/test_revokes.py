"""Durable revokes: stored revokes, re-send, conflicts and queued runs."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest
from celery import Celery
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from celery_manager import telemetry
from celery_manager.config import CeleryManagerConfig
from celery_manager.control import revokes
from celery_manager.control.tasks import cancel_task
from celery_manager.db.models import Base, TaskRun
from celery_manager.db.run_control import RevokedTask
from celery_manager.decorator import configure, track


def _flagged_run(sessions, task_id, status="started", name="shop.tasks.sync_orders"):
    with sessions() as session:
        session.add(TaskRun(task_id=task_id, task_name=name, status=status, args="[]", kwargs="{}"))
        session.commit()
        cancel_task(None, task_id, session=session, username="ops", mode="cooperative")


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
