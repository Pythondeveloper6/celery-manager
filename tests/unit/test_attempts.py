"""Attempt history: rows written only when they add information, concurrent upserts."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest
from celery import Celery
from sqlalchemy import create_engine
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

from celery_manager import telemetry
from celery_manager.config import CeleryManagerConfig
from celery_manager.control import attempts
from celery_manager.db.models import Base, TaskRun
from celery_manager.db.run_control import TaskRunAttempt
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

    for i in range(10_000):
        plain.apply(task_id=f"plain-{i}")
    boom.apply(task_id="boom-1")
    with sessions() as session:
        assert session.query(TaskRunAttempt).count() == 0
        assert session.query(TaskRun).filter_by(status="succeeded").count() == 10_000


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
    app, _sessions, engine = _attempt_env("same-tx")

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
