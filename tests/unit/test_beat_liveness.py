"""Beat liveness must never dispatch work or block on a monitor request."""
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest
from celery import Celery
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from celery_manager.beat_health import (
    OWNER_PREFIX,
    _maybe_ping,
    _NoRedirect,
    _send_ping,
    flush_writer,
    owner_key,
    record_firing,
    record_tick,
    writer_for,
)
from celery_manager.control.health import beat_health
from celery_manager.db.models import AppSetting, Base, ScheduleFiring


@pytest.fixture(autouse=True)
def _fresh_breakers():
    from celery_manager import telemetry
    telemetry._breakers.clear()
    yield
    telemetry._breakers.clear()


def _engine():
    # The writer thread needs the same in-memory database as the test.
    from sqlalchemy.pool import StaticPool
    return create_engine("sqlite:///:memory:", poolclass=StaticPool, connect_args={"check_same_thread": False})


def scheduler():
    app = Celery("liveness", broker="memory://")
    return SimpleNamespace(app=app)


def test_external_ping_is_throttled_single_flight_and_independent_of_db():
    beat = scheduler()
    beat.app.conf.update(cm_beat_healthcheck_url="https://monitor.test/secret", cm_beat_healthcheck_timeout=999)
    thread = MagicMock()
    thread.is_alive.return_value = True
    with patch("celery_manager.beat_health.threading.Thread", return_value=thread) as factory:
        assert _maybe_ping(beat, 0) == 30
        _maybe_ping(beat, 31)
        assert factory.call_count == 1
        assert factory.call_args.kwargs["daemon"] is True
        assert factory.call_args.kwargs["args"][1] == 10
        thread.is_alive.return_value = False
        _maybe_ping(beat, 32)
        assert factory.call_count == 2
    with patch("celery_manager.beat_health._maybe_ping", return_value=15):
        assert record_tick(beat) == 15


def test_external_ping_does_not_follow_redirects_or_log_token(caplog):
    response = MagicMock(status=204)
    response.__enter__.return_value = response
    opener = MagicMock()
    opener.open.return_value = response
    with patch("celery_manager.beat_health.build_opener", return_value=opener) as build:
        _send_ping("https://monitor.test/very-secret-token", 1)
        assert isinstance(build.call_args.args[0], _NoRedirect)
        assert opener.open.call_args.kwargs["timeout"] == 1
        opener.open.side_effect = OSError("https://monitor.test/very-secret-token")
        _send_ping("https://monitor.test/very-secret-token", 1)
    assert "heartbeat failed" in caplog.text and "very-secret-token" not in caplog.text
    assert _NoRedirect().redirect_request(None, None, 302, "", {}, "https://other.test") is None


def test_bad_monitor_configuration_and_thread_start_do_not_break_tick(caplog):
    with patch("celery_manager.beat_health.build_opener") as build:
        _send_ping("file:///secret", 1)
        _send_ping("https://user:secret@monitor.test", 1)
        build.assert_not_called()
    beat = scheduler()
    beat.app.conf.cm_beat_healthcheck_url = "https://monitor.test/ping"
    with patch("celery_manager.beat_health.threading.Thread", side_effect=RuntimeError("no threads")):
        assert record_tick(beat) == 30
    assert "could not start" in caplog.text


def test_durable_owners_cannot_mask_each_other_and_legacy_shape_remains():
    engine = _engine()
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine)
    beat = scheduler()
    beat.app.conf.update(celery_manager_db_url="configured", cm_beat_owner_id="orders")
    beat._cm_health_sessions = sessions
    with patch("celery_manager.beat_health.time.monotonic", return_value=0):
        assert record_tick(beat) == 30
    assert flush_writer(beat)
    with sessions() as session:
        assert session.get(AppSetting, "beat_last_tick") is not None
        key = owner_key("orders")
        data = json.loads(session.get(AppSetting, key).value)
        assert data["owner_id"] == "orders"
        now = datetime.fromisoformat(data["at"])
        row = AppSetting(key=owner_key("billing"),
                         value=json.dumps({"at": (now - timedelta(seconds=121)).isoformat(), "owner_id": "billing"}),
                         updated_at=now)
        session.add(row)
        session.commit()
        result = beat_health(session, now=now)
        assert result["state"] == "stale" and result["age_seconds"] == 0
        assert len(result["owners"]) == 2
        assert beat_health(session, now=now, owner_id="orders")["state"] == "healthy"
        assert beat_health(session, now=now, owner_id="missing")["state"] == "unknown"
        assert beat_health(session, now=now, stale_seconds=121, owner_id="billing")["state"] == "healthy"
        assert beat_health(session, now=now, stale_seconds=120, owner_id="billing")["state"] == "stale"
    engine.dispose()


def test_malformed_owner_heartbeat_is_unknown():
    engine = _engine()
    Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        session.add(AppSetting(key=OWNER_PREFIX + "bad", value="[]", updated_at=datetime.now(timezone.utc)))
        session.commit()
        assert beat_health(session)["state"] == "unknown"
    engine.dispose()


def test_beat_owner_retirement_is_admin_only_and_audited():
    from fastapi.testclient import TestClient

    from celery_manager import CeleryManagerConfig
    from celery_manager.api.app import create_app
    from celery_manager.auth.external import ExternalUser
    from celery_manager.db.models import AuditLog
    app = Celery("retirement", broker="memory://")
    config = CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:", secret_key="s",
                                authenticate_request=lambda r: ExternalUser("host", r.headers.get("x-role", "admin")))
    api, sessions = create_app(config)
    beat = SimpleNamespace(app=app, _cm_health_sessions=sessions)
    app.conf.update(celery_manager_db_url="configured", cm_beat_owner_id="old-deployment")
    record_tick(beat)
    assert flush_writer(beat)
    client = TestClient(api, base_url="https://testserver")
    path = "/api/health/beat/owner?owner_id=old-deployment"
    assert client.delete(path, headers={"x-role": "viewer"}).status_code == 403
    assert client.get("/api/health/beat?owner_id=old-deployment").json()["state"] == "healthy"
    assert client.delete(path).json()["removed"] is True
    assert client.get("/api/health/beat").json()["state"] == "unknown"
    with sessions() as session:
        assert session.query(AuditLog).filter_by(action="beat.retire_owner").count() == 1


def test_owner_key_fits_every_supported_database_column():
    assert len(owner_key("a" * 500)) <= AppSetting.__table__.c.key.type.length
    assert owner_key("orders") != owner_key("billing")


def test_beat_firing_is_recorded_after_send():
    engine = _engine()
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine)
    beat = scheduler()
    beat._cm_health_sessions = sessions
    beat.app.conf.celery_manager_db_url = "configured"
    at = datetime.now(timezone.utc).isoformat()
    record_firing(beat, {"cm_schedule": "hourly", "cm_occurrence": at, "cm_sent_at": at}, "task-1")
    assert flush_writer(beat)
    with sessions() as session:
        row = session.query(ScheduleFiring).one()
        assert row.schedule_name == "hourly" and row.task_id == "task-1"


def _stamp(name="hourly", offset=0):
    at = (datetime(2026, 1, 1, tzinfo=timezone.utc) + timedelta(minutes=offset)).isoformat()
    return {"cm_schedule": name, "cm_occurrence": at, "cm_sent_at": at}


def _sqlite_beat(**conf):
    from sqlalchemy.pool import StaticPool
    engine = create_engine("sqlite:///:memory:", poolclass=StaticPool, connect_args={"check_same_thread": False})
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine)
    beat = scheduler()
    beat._cm_health_sessions = sessions
    beat.app.conf.update(celery_manager_db_url="configured", **conf)
    return beat, sessions


def test_record_firing_returns_without_touching_the_database():
    import threading
    import time
    release = threading.Event()

    def blocked():
        release.wait(10)
        raise OSError("store unreachable")

    beat = scheduler()
    beat.app.conf.celery_manager_db_url = "configured"
    beat._cm_health_sessions = blocked
    started = time.monotonic()
    for i in range(10):
        record_firing(beat, _stamp(offset=i), f"t{i}")
    record_tick(beat)
    assert time.monotonic() - started < 0.05
    release.set()
    beat._cm_firing_writer.close(0.5)


def test_apply_async_is_not_delayed_by_a_blocked_store():
    import threading
    import time

    from celery_manager.beat import StampOccurrencesMixin
    release = threading.Event()

    class Base_:
        app = Celery("blocked", broker="memory://")

        def reserve(self, entry):
            return SimpleNamespace(last_run_at=datetime.now(timezone.utc))

        def apply_async(self, entry, producer=None, advance=True, **kwargs):
            return SimpleNamespace(id="abc")

    class Beat(StampOccurrencesMixin, Base_):
        pass

    beat = Beat()
    beat.app.conf.celery_manager_db_url = "configured"
    beat._cm_health_sessions = lambda: (release.wait(10), (_ for _ in ()).throw(OSError()))[1]
    entry = SimpleNamespace(name="hourly", options={}, schedule=None, last_run_at=None)
    with patch("celery_manager.beat.occurrence_headers", return_value=_stamp()):
        started = time.monotonic()
        beat.apply_async(entry)
        assert time.monotonic() - started < 0.05
    release.set()
    beat._cm_firing_writer.close(0.5)


def test_firings_are_written_in_batches_and_after_recovery():
    beat, sessions = _sqlite_beat()
    calls = []
    real = sessions

    def factory():
        calls.append(1)
        if len(calls) <= 2:
            raise OSError("down")
        return real()

    beat._cm_health_sessions = factory
    for i in range(250):
        record_firing(beat, _stamp(offset=i), f"t{i}")
    assert flush_writer(beat, 10)
    with real() as session:
        assert session.query(ScheduleFiring).count() == 250
    # 250 rows go in three transactions of at most 100, after the failed tries.
    assert len(calls) <= 2 + 5


def test_full_queue_drops_oldest_and_counts():
    beat, sessions = _sqlite_beat(celery_manager_firing_queue_size=3)
    beat._cm_health_sessions = MagicMock(side_effect=OSError("down"))
    writer = writer_for(beat)
    # Keep the consumer from draining a batch while the queue fills.
    with writer._cond:
        for i in range(6):
            record_firing(beat, _stamp(offset=i), f"t{i}")
        assert [item[1] for item in writer.queue] == ["t3", "t4", "t5"]
        assert writer.dropped == 3
        assert "hourly" in writer.dropped_ranges
    beat._cm_health_sessions = sessions
    writer.close(2)


def test_heartbeat_reports_pending_and_dropped_counters():
    beat, sessions = _sqlite_beat(celery_manager_firing_queue_size=1)
    beat._cm_health_sessions = MagicMock(side_effect=OSError("down"))
    for i in range(3):
        record_firing(beat, _stamp(offset=i), f"t{i}")
    beat._cm_health_sessions = sessions
    record_tick(beat)
    assert flush_writer(beat, 10)
    with sessions() as session:
        data = json.loads(session.get(AppSetting, "beat_last_tick").value)
        assert data["firings_dropped"] >= 2 and data["firings_pending"] == 0
        assert data["dropped_ranges"]["hourly"][0] <= data["dropped_ranges"]["hourly"][1]
        assert beat_health(session)["firings_dropped"] >= 2


def test_close_flushes_pending_firings():
    beat, sessions = _sqlite_beat()
    for i in range(5):
        record_firing(beat, _stamp(offset=i), f"t{i}")
    beat._cm_firing_writer.close(5)
    with sessions() as session:
        assert session.query(ScheduleFiring).count() == 5


def test_open_breaker_keeps_firings_until_it_recovers():
    from celery_manager.telemetry import breaker_for
    beat, sessions = _sqlite_beat()
    breaker = breaker_for(beat)
    for _ in range(3):
        breaker.record(False)
    assert not breaker.allow()
    record_firing(beat, _stamp(), "t0")
    import time
    time.sleep(0.2)
    with sessions() as session:
        assert session.query(ScheduleFiring).count() == 0
    breaker.opened_at = None
    breaker.consecutive = 0
    assert flush_writer(beat, 10)
    with sessions() as session:
        assert session.query(ScheduleFiring).count() == 1
    beat._cm_firing_writer.close(1)


@pytest.mark.parametrize("beat_scheduler,backend,state", [
    ("celery_manager.beat:RedBeatScheduler", object(), "pass"),
    ("celery_manager.schedulers.sqlalchemy_beat:SQLAlchemyDatabaseScheduler", object(), "pass"),
    ("my_project.scheduler:Custom", object(), "warn"),
    (None, object(), "warn"),
    ("my_project.scheduler:Custom", None, "info"),
])
def test_doctor_warns_when_a_backend_is_configured_but_beat_does_not_stamp(tmp_path, beat_scheduler, backend, state):
    from celery_manager import CeleryManagerConfig
    from celery_manager.doctor import doctor

    class Backend:
        def beat_scheduler_class(self):
            return "celery_manager.beat:RedBeatScheduler"

    app = Celery("doc", broker="memory://")
    if beat_scheduler:
        app.conf.beat_scheduler = beat_scheduler
    config = CeleryManagerConfig(celery_app=app, db_url=f"sqlite:///{tmp_path}/d.db", secret_key="s",
                                 scheduler_backend=Backend() if backend is not None else None)
    check = next(c for c in doctor(config)["checks"] if c["name"] == "scheduler_stamping")
    assert check["state"] == state
    if state == "warn":
        assert "celery_manager.beat:RedBeatScheduler" in check["detail"] or "RedBeatScheduler" in str(check)
