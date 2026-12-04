"""The telemetry time budget: a separate engine for telemetry writes, slow
successes counted by the breaker, a breaker shared by prefork children, the
cached control check and the stored skipped-writes counter."""
from __future__ import annotations

import multiprocessing
import sys
import time
from datetime import datetime, timezone

import pytest
from celery import Celery
from sqlalchemy import create_engine, event, update
from sqlalchemy.orm import sessionmaker

from celery_manager import telemetry
from celery_manager.config import CeleryManagerConfig
from celery_manager.db import session as db_session
from celery_manager.db.models import AppSetting, Base, PeriodicSchedule, TaskRun
from celery_manager.decorator import configure, track

PG_URL = "postgresql+psycopg://monitor@db.example.test/telemetry"


@pytest.fixture(autouse=True)
def _fresh_breakers():
    telemetry._breakers.clear()
    yield
    telemetry._breakers.clear()


def _captured_engines(monkeypatch):
    built = []
    real = db_session.create_db_engine

    def capture(db_url, *, db_schema=None, engine_options=None):
        engine = real(db_url, db_schema=db_schema, engine_options=engine_options)
        built.append((engine, dict(engine_options or {})))
        return engine

    monkeypatch.setattr(db_session, "create_db_engine", capture)
    return built


def test_migrations_do_not_inherit_the_telemetry_timeout(monkeypatch):
    pytest.importorskip("psycopg")
    built = _captured_engines(monkeypatch)
    migrated = []
    monkeypatch.setattr(db_session, "upgrade_database", lambda engine, **kw: migrated.append(engine))
    config = CeleryManagerConfig(celery_app=None, db_url=PG_URL, telemetry_timeout_seconds=2.0)

    general = db_session.init_db(config)
    telemetry_engine = db_session.init_telemetry_engine(config, general)

    assert migrated == [general]
    general_options = next(options for engine, options in built if engine is general)
    assert "connect_args" not in general_options and "pool_timeout" not in general_options
    telemetry_options = next(options for engine, options in built if engine is telemetry_engine)
    assert telemetry_engine is not general
    assert "statement_timeout=2000" in telemetry_options["connect_args"]["options"]
    assert telemetry_options["pool_timeout"] == 2.0


def test_default_budget_is_two_seconds():
    config = CeleryManagerConfig(celery_app=None, db_url="sqlite:///:memory:")
    assert config.telemetry_timeout_seconds == 2.0
    assert telemetry.slow_seconds(config) == 2.0
    assert telemetry.slow_seconds(CeleryManagerConfig(celery_app=None, db_url="sqlite:///:memory:",
                                                      telemetry_slow_seconds=0.5)) == 0.5
    with pytest.raises(ValueError):
        CeleryManagerConfig(celery_app=None, db_url="sqlite:///:memory:", telemetry_slow_seconds=0)
    with pytest.raises(ValueError):
        CeleryManagerConfig(celery_app=None, db_url="sqlite:///:memory:", control_cache_seconds=-1)


def test_host_connect_args_override_telemetry_defaults(monkeypatch):
    pytest.importorskip("psycopg")
    config = CeleryManagerConfig(
        celery_app=None, db_url=PG_URL, telemetry_timeout_seconds=2.0,
        engine_options={"connect_args": {"options": "-c statement_timeout=9000"}, "pool_size": 3},
    )
    options = db_session.telemetry_engine_options(config)
    assert options["connect_args"]["options"] == "-c statement_timeout=9000"
    assert options["connect_args"]["connect_timeout"] == 2  # telemetry default kept where the host is silent
    assert options["pool_size"] == 3 and options["pool_timeout"] == 2.0
    # The general engine gets exactly the host's options.
    built = _captured_engines(monkeypatch)
    monkeypatch.setattr(db_session, "upgrade_database", lambda engine, **kw: None)
    db_session.init_db(config)
    assert built[0][1] == {"connect_args": {"options": "-c statement_timeout=9000"}, "pool_size": 3}


def test_sqlite_telemetry_shares_the_general_engine():
    config = CeleryManagerConfig(celery_app=None, db_url="sqlite:///:memory:")
    general = create_engine("sqlite:///:memory:")
    assert db_session.init_telemetry_engine(config, general) is general


def test_odbc_connections_get_a_query_timeout(monkeypatch):
    pytest.importorskip("pyodbc")
    engine = create_engine("mssql+pyodbc://monitor@dsn")
    listeners = []

    def listen(target, event):
        assert target is engine and event == "connect"
        return listeners.append

    monkeypatch.setattr("sqlalchemy.event.listens_for", listen)
    telemetry.engine_events(engine, 2.0)

    class Connection:
        timeout = 0

    connection = Connection()
    listener, = listeners
    listener(connection, None)
    assert connection.timeout == 2


def test_slow_success_counts_towards_the_breaker():
    config = CeleryManagerConfig(celery_app=None, db_url="sqlite:///:memory:", telemetry_slow_seconds=0.01)
    breaker = telemetry.breaker_for(config)
    for _ in range(3):
        with telemetry.guarded(config):  # succeeds, slowly: no exception reaches the caller
            time.sleep(0.02)
    assert breaker.open
    with pytest.raises(telemetry.Skipped), telemetry.guarded(config):
        pass
    # A fast success after the probe period closes it again.
    breaker.opened_at = breaker.clock() - breaker.seconds
    with telemetry.guarded(config):
        pass
    assert not breaker.open


def _fail_three_times(breaker):
    for _ in range(3):
        breaker.allow()
        breaker.record(False)


def _report(breaker, queue):
    queue.put((breaker.allow(), breaker.open, breaker.skipped))


@pytest.mark.skipif(sys.platform == "win32", reason="needs fork")
def test_shared_breaker_opens_for_sibling_processes():
    context = multiprocessing.get_context("fork")
    breaker = telemetry.SharedBreaker(failures=3, seconds=60, context=context)
    failing = context.Process(target=_fail_three_times, args=(breaker,))
    failing.start()
    failing.join(10)
    assert failing.exitcode == 0

    queue = context.Queue()
    sibling = context.Process(target=_report, args=(breaker, queue))
    sibling.start()
    allowed, is_open, skipped = queue.get(timeout=60)  # generous: children start slowly under load
    sibling.join(60)
    assert (allowed, is_open, skipped) == (False, True, 1)
    assert breaker.open and breaker.skipped == 1  # and the parent sees it too


def test_setup_installs_a_shared_breaker(tmp_path):
    import celery_manager

    config = CeleryManagerConfig(celery_app=Celery("shared-breaker"), db_url=f"sqlite:///{tmp_path / 'cm.db'}")
    celery_manager.setup(config)
    assert telemetry.breaker_for(config).shared
    # The telemetry factory is lazy and, on SQLite, uses the general engine.
    sessions = config._cm_telemetry_sessions
    assert sessions._factory is None
    with sessions() as session:
        assert session.get_bind() is config._cm_runtime_record[1]


def test_skipped_writes_are_stored_per_worker_once_writes_resume(tmp_path):
    import celery_manager

    config = CeleryManagerConfig(celery_app=Celery("skipped-store"), db_url=f"sqlite:///{tmp_path / 'cm.db'}")
    sessions = celery_manager.setup(config)
    breaker = telemetry.breaker_for(config)
    _fail_three_times(breaker)
    for _ in range(4):
        with pytest.raises(telemetry.Skipped), telemetry.guarded(config):
            pass
    breaker.opened_at = breaker.clock() - breaker.seconds - 1
    with telemetry.guarded(config):
        pass
    with sessions() as session:
        totals = telemetry.skipped_totals(session)
        assert list(totals.values()) == [4]
        key = session.query(AppSetting.key).filter(AppSetting.key.like("telemetry_skipped:%")).scalar()
        assert len(key) <= 64

    from celery_manager.metrics import _telemetry_family
    with sessions() as session:
        family = _telemetry_family(session)
    assert family.name == "celery_manager_telemetry_writes_skipped_total"
    assert [value for _, value in family.samples] == [4.0]


# --- control cache ------------------------------------------------------------

def _control_env(cache_seconds):
    app = Celery("control-cache", broker="memory://", backend="cache+memory://")
    app.conf.task_always_eager = True
    engine = create_engine("sqlite:///:memory:")
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine, expire_on_commit=False)
    configure(sessions, config=CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:",
                                                   control_cache_seconds=cache_seconds))
    reads = []

    @event.listens_for(engine, "before_cursor_execute")
    def count(conn, cursor, statement, parameters, context, executemany):
        if statement.lstrip().upper().startswith("SELECT") and any(
                table in statement for table in ("schedule_overrides", "periodic_schedules", "maintenance_windows")):
            reads.append(statement)

    @app.task(name="shop.tasks.refresh_prices", bind=True)
    @track(schedule_name="refresh-prices")
    def refresh_prices(self):
        return "ran"

    return sessions, refresh_prices, reads


def _status(sessions, task_id):
    with sessions() as session:
        return session.query(TaskRun.status).filter_by(task_id=task_id).scalar()


def test_control_state_is_cached_when_nothing_is_configured():
    sessions, task, reads = _control_env(cache_seconds=5)
    task.apply(task_id="cache-1")
    first = len(reads)
    assert first == 3  # overrides, pause, maintenance windows
    task.apply(task_id="cache-2")
    task.apply(task_id="cache-3")
    assert len(reads) == first  # cached: only the per-run revoke lookup remains
    assert _status(sessions, "cache-3") == "succeeded"

    # A pause written through the ORM in this process drops the cache at once.
    with sessions() as session:
        session.add(PeriodicSchedule(name="refresh-prices", task_name="shop.tasks.refresh_prices",
                                     schedule_spec="1h", paused_at=datetime.now(timezone.utc)))
        session.commit()
    task.apply(task_id="cache-4")
    assert _status(sessions, "cache-4") == "skipped"


def test_control_cache_expires():
    sessions, task, _reads = _control_env(cache_seconds=0.2)
    with sessions() as session:
        session.add(PeriodicSchedule(name="refresh-prices", task_name="shop.tasks.refresh_prices", schedule_spec="1h"))
        session.commit()
    task.apply(task_id="expire-1")
    # Another process pauses the schedule: no ORM event reaches this one.
    with sessions() as session:
        session.execute(update(PeriodicSchedule).where(PeriodicSchedule.name == "refresh-prices")
                        .values(paused_at=datetime.now(timezone.utc)))
        session.commit()
    task.apply(task_id="expire-2")
    assert _status(sessions, "expire-2") == "succeeded"  # within the documented delay
    time.sleep(0.25)
    task.apply(task_id="expire-3")
    assert _status(sessions, "expire-3") == "skipped"


def test_control_cache_off_reads_every_run():
    _sessions, task, reads = _control_env(cache_seconds=0)
    task.apply(task_id="off-1")
    task.apply(task_id="off-2")
    assert len(reads) == 6


def test_revoke_check_still_runs_per_run_while_cached():
    from celery_manager.control.revokes import remember_revokes

    sessions, task, _reads = _control_env(cache_seconds=5)
    task.apply(task_id="rev-1")
    with sessions() as session:
        remember_revokes(session, ["rev-2"])
        session.commit()
    task.apply(task_id="rev-2")
    assert _status(sessions, "rev-2") == "revoked"
