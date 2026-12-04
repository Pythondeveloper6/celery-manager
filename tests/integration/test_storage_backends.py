"""Real database release gates. CI supplies an isolated, disposable database."""
import os
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, inspect
from sqlalchemy.schema import CreateSchema, DropSchema

from celery_manager import CeleryManagerConfig
from celery_manager.control.retention import RetentionRules, run_prune
from celery_manager.db.migrate import VERSION_TABLE, migration_status
from celery_manager.db.models import Base, TaskRun
from celery_manager.db.runs import lock_task_run
from celery_manager.db.session import get_session_factory, init_db

pytestmark = pytest.mark.skipif(not os.environ.get("CM_STORAGE_DB_URL"), reason="needs a disposable SQL database")


@pytest.fixture(scope="module")
def database():
    url = os.environ["CM_STORAGE_DB_URL"]
    schema = os.environ.get("CM_STORAGE_SCHEMA") or None
    raw = create_engine(url)
    if schema:
        with raw.begin() as conn:
            if not inspect(conn).has_schema(schema):
                conn.execute(CreateSchema(schema))
    config = CeleryManagerConfig(celery_app=None, db_url=url, db_schema=schema)
    yield config
    engine = create_engine(url, execution_options={"schema_translate_map": {None: schema}} if schema else {})
    Base.metadata.drop_all(engine)
    with engine.begin() as conn:
        preparer = conn.dialect.identifier_preparer
        version = (preparer.quote_schema(schema) + "." if schema else "") + preparer.quote(VERSION_TABLE)
        conn.exec_driver_sql("DROP TABLE " + version)
        if schema:
            conn.execute(DropSchema(schema))
    engine.dispose()
    raw.dispose()


def test_eight_concurrent_migrations_converge(database):
    def migrate(_):
        engine = init_db(database)
        try:
            return migration_status(engine).up_to_date
        finally:
            engine.dispose()
    with ThreadPoolExecutor(max_workers=8) as executor:
        assert all(executor.map(migrate, range(8)))


def test_namespaced_writes_utc_defaults_and_batched_prune(database):
    engine = init_db(database)
    sessions = get_session_factory(engine)
    old = datetime.now(timezone.utc) - timedelta(days=60)
    try:
        assert "task_runs" in inspect(engine).get_table_names(schema=database.db_schema)
        with sessions() as session:
            run = lock_task_run(session, "storage-contract", seed={"task_name": "contract", "status": "succeeded"})
            run.finished_at = old
            run.result_repr = '{"done": true}'
            session.commit()
            summary = run_prune(session, rules=RetentionRules(default_days=30), batch_size=1)
            assert summary["runs_deleted"] == 1
            assert session.query(TaskRun).filter_by(task_id="storage-contract").count() == 0
        # Omit the Python default deliberately: test the database's UTC clock.
        values = {"task_id": "server-default", "task_name": "contract", "status": "queued", "args": "[]",
                  "kwargs": "{}", "retry_count": 0, "log_output_truncated": False, "result_truncated": False}
        with engine.begin() as conn:
            # Inline SQL avoids SQLAlchemy applying its Python-side default.
            preparer = conn.dialect.identifier_preparer
            name = (preparer.quote_schema(database.db_schema) + "." if database.db_schema else "") + preparer.quote("task_runs")
            from sqlalchemy import text
            statement = "INSERT INTO " + name + " (" + ",".join(values) + ") VALUES (" + ",".join(":" + c for c in values) + ")"
            conn.execute(text(statement), values)
        with sessions() as session:
            stamp = session.query(TaskRun).filter_by(task_id="server-default").one().updated_at
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            assert abs((datetime.now(timezone.utc) - stamp).total_seconds()) < 30
    finally:
        engine.dispose()


def test_login_admission_and_revocation_use_shared_server_locks(database):
    from celery_manager.api.deps import CurrentUser
    from celery_manager.auth.state import (
        active_session,
        admit_login,
        create_session,
        revoke_session,
    )
    from celery_manager.db.auth_state import LoginBackoff
    database.secret_key = "storage-contract-private-test-key"
    database.login_backoff_threshold = 100
    engine = init_db(database)
    sessions = get_session_factory(engine)
    try:
        def reserve(_):
            with sessions() as session:
                return admit_login(session, database, "race-account", "contract-peer")[0]
        with ThreadPoolExecutor(max_workers=8) as executor:
            assert list(executor.map(reserve, range(20))) == [0] * 20
        with sessions() as session:
            assert sorted(row.attempts for row in session.query(LoginBackoff)) == [20, 20]
            sid = create_session(session, database, "operator", "local")
            assert active_session(session, sid, "operator", "local")
        with sessions() as session:
            from celery_manager.auth.state import session_hash
            assert revoke_session(session, session_hash(sid), CurrentUser("operator", "operator"))
        with sessions() as session:
            assert not active_session(session, sid, "operator", "local")
    finally:
        engine.dispose()


def test_non_latin_text_round_trips_byte_for_byte(database):
    engine = init_db(database)
    sessions = get_session_factory(engine)
    text = "Ωμέγα привет 日本語 🚀"
    try:
        with sessions() as session:
            run = lock_task_run(session, "unicode-contract", seed={"task_name": "tâche-" + text, "status": "failed"})
            run.args, run.kwargs = f'["{text}"]', f'{{"name": "{text}"}}'
            run.log_output, run.exception = "log " + text, "boom " + text
            session.commit()
        with sessions() as session:
            run = session.query(TaskRun).filter_by(task_id="unicode-contract").one()
            assert (run.task_name, run.args, run.kwargs, run.log_output, run.exception) == (
                "tâche-" + text, f'["{text}"]', f'{{"name": "{text}"}}', "log " + text, "boom " + text)
    finally:
        engine.dispose()


LABEL = "Ωμέγα привет 日本語 🚀"


def test_label_columns_round_trip_non_latin_text(database):
    from celery_manager.db.models import (
        AlertRule,
        PeriodicSchedule,
        QueueDepthSample,
        ScheduleOverride,
        User,
        WorkerState,
    )

    engine = init_db(database)
    sessions = get_session_factory(engine)
    now = datetime.now(timezone.utc)
    try:
        with sessions() as session:
            session.add_all([
                PeriodicSchedule(name="job-" + LABEL, task_name="tâche-" + LABEL, schedule_spec="1d"),
                QueueDepthSample(sampled_at=now, queue="queue-" + LABEL, depth=3),
                User(username="user-" + LABEL, password_hash="x"),
                WorkerState(hostname="host-" + LABEL, state="online", last_seen_at=now),
                AlertRule(name="rule-" + LABEL, kind="queue_backlog", target="queue-" + LABEL, created_by="user-" + LABEL),
            ])
            session.flush()
            session.add(ScheduleOverride(schedule_name="job-" + LABEL, target_time=now, action="skip", created_by="user-" + LABEL))
            session.commit()
        with sessions() as session:
            assert session.query(PeriodicSchedule).filter_by(name="job-" + LABEL).one().task_name == "tâche-" + LABEL
            assert session.query(QueueDepthSample).filter_by(queue="queue-" + LABEL).one().depth == 3
            assert session.query(User).filter_by(username="user-" + LABEL).one() is not None
            assert session.query(WorkerState).filter_by(hostname="host-" + LABEL).one() is not None
            rule = session.query(AlertRule).filter_by(name="rule-" + LABEL).one()
            assert (rule.target, rule.created_by) == ("queue-" + LABEL, "user-" + LABEL)
            assert session.query(ScheduleOverride).filter_by(schedule_name="job-" + LABEL).one() is not None
    finally:
        engine.dispose()


def test_paused_schedule_with_non_latin_name_is_skipped(database):
    from celery_manager.db.models import PeriodicSchedule
    from celery_manager.decorator import _schedule_is_paused

    engine = init_db(database)
    sessions = get_session_factory(engine)
    name = "pausé-" + LABEL
    try:
        with sessions() as session:
            session.add(PeriodicSchedule(name=name, task_name="t", schedule_spec="1d", paused_at=datetime.now(timezone.utc)))
            session.commit()
        with sessions() as session:
            assert _schedule_is_paused(session, name) is True
    finally:
        engine.dispose()


_SLEEP = {"postgresql": "SELECT pg_sleep(3)", "mysql": "SELECT SLEEP(3)", "mariadb": "SELECT SLEEP(3)",
          "mssql": "WAITFOR DELAY '00:00:03'"}


def test_statement_timeout_applies_per_engine(database):
    import dataclasses
    import time

    from sqlalchemy import text

    from celery_manager.db.session import init_telemetry_engine

    config = dataclasses.replace(database, telemetry_timeout_seconds=1.0)
    general = init_db(config)
    telemetry_engine = init_telemetry_engine(config, general)
    statement = _SLEEP.get(general.dialect.name)
    if statement is None:
        pytest.skip(f"no sleeping statement for {general.dialect.name}")
    try:
        started = time.monotonic()
        # Each driver raises its own timeout class.
        with pytest.raises(Exception), telemetry_engine.connect() as connection:  # noqa: B017
            connection.execute(text(statement))
        assert time.monotonic() - started < 2.5
        with general.connect() as connection:
            connection.execute(text(statement))  # the general engine has no budget
    finally:
        telemetry_engine.dispose()
        general.dispose()
