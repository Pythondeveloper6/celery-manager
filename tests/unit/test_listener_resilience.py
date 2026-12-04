import contextlib
import json
import threading
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from celery_manager.control.health import listener_health
from celery_manager.db.models import AppSetting, Base, TaskRun
from celery_manager.events import listener as listener_module
from celery_manager.events.listener import EventListener, ListenerGaveUp
from celery_manager.events.liveness import (
    HEARTBEAT_KEY,
    HEARTBEAT_PREFIX,
    ListenerStats,
    _serve_probe,
    heartbeat_key,
    write_heartbeat,
)


def heartbeat_rows(session):
    return session.query(AppSetting).filter(AppSetting.key.startswith(HEARTBEAT_PREFIX)).all()


def only_heartbeat(session):
    rows = heartbeat_rows(session)
    assert len(rows) == 1
    return json.loads(rows[0].value)


@pytest.fixture
def sessions(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'l.db'}")
    Base.metadata.create_all(engine)
    yield sessionmaker(bind=engine, expire_on_commit=False)
    engine.dispose()


def sent(i):
    return {"type": "task-sent", "uuid": f"t{i}", "name": "demo.echo", "timestamp": datetime.now(timezone.utc).timestamp()}


def fake_app(scripts):
    """Each Receiver.capture() call plays the next script: events to deliver,
    optionally ending in an exception to raise (a dropped broker connection)."""
    queue = list(scripts)

    class Receiver:
        should_stop = False

        def __init__(self, connection, handlers):
            self.handler = handlers["*"]

        def capture(self, **kwargs):
            for item in queue.pop(0):
                if isinstance(item, Exception):
                    raise item
                self.handler(item)
            self.should_stop = True  # a clean return, as after SIGTERM

    events = SimpleNamespace(State=lambda: SimpleNamespace(event=lambda e: None), Receiver=Receiver)
    return SimpleNamespace(events=events, connection=lambda: contextlib.nullcontext())


def config(app, **extra):
    return SimpleNamespace(celery_app=app, worker_heartbeat_retention_days=0, store_results=True,
                           listener_reconnect_max_seconds=1, listener_max_consecutive_errors=50, **extra)


def test_survives_broker_restart_and_one_failed_write(sessions, monkeypatch):
    real = listener_module.upsert_task_run

    def flaky(session, event, config=None, stats=None):
        if event["uuid"] == "t3":
            raise RuntimeError("write failed")
        real(session, event, config, stats)

    monkeypatch.setattr(listener_module, "upsert_task_run", flaky)
    # One connection delivers 5 events (one fails to store) then the broker
    # drops; the reconnect delivers 5 more.
    app = fake_app([[sent(i) for i in range(5)] + [ConnectionError("broker restarted")],
                    [sent(i) for i in range(5, 10)]])
    EventListener(config(app), sessions).run(enable_events=False)
    with sessions() as session:
        ids = {r.task_id for r in session.query(TaskRun).all()}
        data = only_heartbeat(session)
        health = listener_health(session)
    assert ids == {f"t{i}" for i in range(10)} - {"t3"}
    assert (data["reconnects"], data["events_failed"], data["events_processed"]) == (1, 1, 9)
    assert health["state"] == "healthy" and health["reconnects"] == 1 and health["events_failed"] == 1


def test_gives_up_after_consecutive_failures(sessions, monkeypatch):
    def broken(*args, **kwargs):
        raise RuntimeError("db down")

    monkeypatch.setattr(listener_module, "upsert_task_run", broken)
    cfg = config(fake_app([[sent(i) for i in range(5)]]))
    cfg.listener_max_consecutive_errors = 3
    with pytest.raises(ListenerGaveUp):
        EventListener(cfg, sessions).run(enable_events=False)
    with sessions() as session:
        assert only_heartbeat(session)["events_failed"] == 3


def test_concurrent_heartbeat_writers_of_one_instance_share_one_row(sessions):
    from celery_manager.events.liveness import write_heartbeat

    stats = ListenerStats()
    start = threading.Barrier(12)

    def write(_):
        start.wait(timeout=5)
        write_heartbeat(sessions, stats)

    with ThreadPoolExecutor(max_workers=12) as pool:
        list(pool.map(write, range(12)))

    with sessions() as session:
        assert only_heartbeat(session)["instance_id"] == stats.instance_id


def _beat(session, now, stats=None, **fields):
    stats = stats or ListenerStats()
    for key, value in fields.items():
        setattr(stats, key, value)
    write_heartbeat(lambda: contextlib.nullcontext(session), stats)
    row = session.get(AppSetting, heartbeat_key(stats.instance_id))
    row.value = json.dumps({**json.loads(row.value), "at": now.isoformat()})
    session.commit()
    return stats


def test_listener_health_states(sessions):
    now = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)
    with sessions() as session:
        assert listener_health(session, now=now)["state"] == "unknown"
        stats = _beat(session, now, last_event_at=now - timedelta(seconds=5))
        assert listener_health(session, now=now)["state"] == "healthy"
        assert listener_health(session, now=now + timedelta(seconds=300))["state"] == "stale"  # no heartbeat
        _beat(session, now, stats, last_event_at=now - timedelta(seconds=500))
        assert listener_health(session, now=now)["state"] == "stale"  # alive but receives nothing
        session.get(AppSetting, heartbeat_key(stats.instance_id)).value = "not json"
        assert listener_health(session, now=now)["state"] == "unknown"


def test_legacy_heartbeat_row_is_still_read(sessions):
    now = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)
    with sessions() as session:
        session.add(AppSetting(key=HEARTBEAT_KEY, value=json.dumps({
            "at": now.isoformat(), "instance_id": "old", "last_event_at": now.isoformat(), "events_failed": 0})))
        session.commit()
        health = listener_health(session, now=now)
    assert health["state"] == "healthy" and [i["instance_id"] for i in health["instances"]] == ["old"]


def test_health_file_is_touched_only_when_healthy(sessions, tmp_path):
    from celery_manager.events.liveness import start_heartbeat
    stop = threading.Event()
    path = tmp_path / "alive"
    start_heartbeat(sessions, ListenerStats(), stop, health_file=str(path))
    for _ in range(100):
        if path.exists():
            break
        stop.wait(0.05)
    stop.set()
    assert path.exists()
    stats, silent = ListenerStats(), tmp_path / "silent"
    stats.last_event_mono -= 1000
    done = threading.Event()
    start_heartbeat(sessions, stats, done, health_file=str(silent))
    done.wait(0.3)
    done.set()
    assert not silent.exists()  # unhealthy: never touched


def test_listener_stale_alert_and_metrics(sessions):
    from celery_manager.alerts.depth import check
    from celery_manager.alerts.evaluator import CheckUnavailable
    from celery_manager.metrics import METRIC_NAMES, _listener_families

    now = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)
    rule = SimpleNamespace(kind="listener_stale", target="*")
    with sessions() as session:
        probe = SimpleNamespace(session=session, now=now)
        with pytest.raises(CheckUnavailable):
            check(rule, {"seconds": 120}, probe)
        assert _listener_families(session, now) == []
        _beat(session, now, last_event_at=now - timedelta(seconds=2), lag_seconds=1.5, failed=4)
        assert not check(rule, {"seconds": 120}, probe).firing
        later = SimpleNamespace(session=session, now=now + timedelta(hours=1))
        assert "listener" in check(rule, {"seconds": 120}, later).firing
        families = {f.name: f.samples for f in _listener_families(session, now)}
    assert set(families) <= set(METRIC_NAMES)
    assert families["celery_manager_listener_events_failed"] == [({}, 4)]
    assert families["celery_manager_listener_lag_seconds"] == [({}, 1.5)]


# --- idle clusters, per-instance rows, the lease, the probe port -------------


def test_probe_is_healthy_when_connected_and_idle():
    stats = ListenerStats()
    stats.last_event_mono -= 1000  # no event for a long time: workers scaled to zero
    assert not stats.healthy()
    stats.mark_connected()
    assert stats.healthy()
    stats.connected_mono -= 1000
    assert not stats.healthy()


def test_health_route_reports_quiet_without_workers():
    from fastapi.testclient import TestClient

    from celery_manager import CeleryManagerConfig
    from celery_manager.api.app import create_app
    from celery_manager.auth.external import ExternalUser
    from celery_manager.db.models import WorkerState

    cm = CeleryManagerConfig(celery_app=None, db_url="sqlite:///:memory:", secret_key="s",
                             authenticate_request=lambda r: ExternalUser("host", "viewer"))
    api, factory = create_app(cm)
    now = datetime.now(timezone.utc)
    stats = ListenerStats()
    stats.mark_connected()
    write_heartbeat(factory, stats)  # connected, never received an event
    client = TestClient(api, base_url="https://testserver")
    body = client.get("/api/health/listener").json()
    assert body["state"] == "quiet" and body["last_event_age_seconds"] is None
    assert [i["instance_id"] for i in body["instances"]] == [stats.instance_id]
    with factory() as session:
        session.add(WorkerState(hostname="w1", state="online", last_seen_at=now))
        session.commit()
    assert client.get("/api/health/listener").json()["state"] == "stale"  # a worker is there, nothing arrives


def test_stale_alert_needs_online_workers(sessions):
    from celery_manager.alerts.depth import check
    from celery_manager.db.models import WorkerState

    now = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)
    rule = SimpleNamespace(kind="listener_stale", target="*")
    with sessions() as session:
        stats = ListenerStats()
        _beat(session, now, stats, connected_at=now - timedelta(seconds=10))
        probe = SimpleNamespace(session=session, now=now)
        assert listener_health(session, now=now)["state"] == "quiet"
        assert not check(rule, {"seconds": 120}, probe).firing
        session.add(WorkerState(hostname="w1", state="online", last_seen_at=now - timedelta(seconds=30)))
        session.commit()
        assert "listener" in check(rule, {"seconds": 120}, probe).firing


def test_heartbeat_rows_are_per_instance(sessions):
    now = datetime(2026, 11, 1, 12, tzinfo=timezone.utc)
    first, second = ListenerStats(), ListenerStats()
    second.instance_id = "h" * 200 + ":1:abcdef"  # too long for the key column: hashed
    with sessions() as session:
        _beat(session, now, first, last_event_at=now - timedelta(seconds=500))
        _beat(session, now, second, last_event_at=now - timedelta(seconds=5))
        keys = {row.key for row in heartbeat_rows(session)}
        assert keys == {heartbeat_key(first.instance_id), heartbeat_key(second.instance_id)}
        assert all(len(key) <= 64 for key in keys)
        health = listener_health(session, now=now)
        # The healthy instance decides; the other is still listed as stale.
        assert health["state"] == "healthy" and health["instance_id"] == second.instance_id
        assert {i["instance_id"]: i["state"] for i in health["instances"]} == {
            first.instance_id: "stale", second.instance_id: "healthy"}
        # A row nobody has written for a day is deleted by the next write.
        session.get(AppSetting, heartbeat_key(first.instance_id)).updated_at = now - timedelta(days=2)
        session.commit()
    write_heartbeat(sessions, second)
    with sessions() as session:
        assert {row.key for row in heartbeat_rows(session)} == {heartbeat_key(second.instance_id)}


def blocking_app(received):
    """A fake app whose Receiver delivers its events, then blocks (like a real
    capture on an idle bus) until asked to stop."""

    class Receiver:
        def __init__(self, connection, handlers):
            self.handler = handlers["*"]
            self.should_stop = False

        def capture(self, **kwargs):
            received.append(self)
            for i in range(3):
                self.handler(sent(f"{len(received)}-{i}"))
            while not self.should_stop:
                threading.Event().wait(0.02)

    events = SimpleNamespace(State=lambda: SimpleNamespace(event=lambda e: None), Receiver=Receiver)
    return SimpleNamespace(events=events, connection=lambda: contextlib.nullcontext())


def _wait_for(predicate, seconds=10.0):
    deadline = threading.Event()
    for _ in range(int(seconds / 0.02)):
        if predicate():
            return True
        deadline.wait(0.02)
    return predicate()


def _stop_all(received):
    for receiver in received:
        receiver.should_stop = True


def test_health_prefers_current_lease_over_a_dead_leaders_recent_heartbeat(sessions):
    from celery_manager.events.lease import LEASE_KEY, acquire, database_now

    old, current = ListenerStats(), ListenerStats()
    old.instance_id, current.instance_id = "a:1:old", "b:2:new"
    old.leader = current.leader = True
    with sessions() as session:
        now = database_now(session)
        assert acquire(session, LEASE_KEY, current.instance_id, 30, now=now)
        _beat(session, now, old, last_event_at=now)
        _beat(session, now, current, last_event_at=now - timedelta(seconds=1))
        health = listener_health(session, now=now)
    assert health["leader"] == health["instance_id"] == current.instance_id
    assert {item["instance_id"]: item["leader"] for item in health["instances"]} == {
        old.instance_id: False, current.instance_id: True,
    }


def test_standby_does_not_capture_until_the_lease_expires(sessions):
    from celery_manager.events.lease import LEASE_KEY, acquire, database_now, holder

    with sessions() as session:
        assert acquire(session, LEASE_KEY, "other-listener", 2)
        taken_at = database_now(session)
    received, leader = [], threading.Event()
    cfg = config(blocking_app(received), listener_lease_seconds=2, event_batch_size=1, event_flush_ms=0)
    listener = EventListener(cfg, sessions)
    thread = threading.Thread(target=lambda: listener.run(enable_events=False, leader=leader), daemon=True)
    thread.start()
    try:
        threading.Event().wait(0.8)
        assert received == [] and not leader.is_set()  # the other owner's lease is still fresh
        assert _wait_for(lambda: received, 10)  # it expired: this instance took over
        assert leader.is_set()
        with sessions() as session:
            owner = holder(session)
            assert owner is not None and owner != "other-listener"
            assert database_now(session) >= taken_at
            assert _wait_for(lambda: session.query(TaskRun).count() == 3)
    finally:
        listener_stop = received[:]
        _stop_all(listener_stop)
        thread.join(timeout=10)
    assert not thread.is_alive()


def test_leader_stops_capturing_when_renewal_fails(sessions):
    from celery_manager.events.lease import LEASE_KEY

    received, leader = [], threading.Event()
    cfg = config(blocking_app(received), listener_lease_seconds=1.5, event_batch_size=1, event_flush_ms=0)
    listener = EventListener(cfg, sessions)
    thread = threading.Thread(target=lambda: listener.run(enable_events=False, leader=leader), daemon=True)
    thread.start()
    try:
        assert _wait_for(lambda: received and leader.is_set())
        # Another owner takes the row (as after a long stall): the next
        # renewal is refused, so this instance must stop capturing.
        with sessions() as session:
            row = session.get(AppSetting, LEASE_KEY)
            row.updated_by, row.updated_at = "thief", datetime.now(timezone.utc) + timedelta(hours=1)
            session.commit()
        assert _wait_for(lambda: not leader.is_set())
        assert _wait_for(lambda: received[0].should_stop)
        threading.Event().wait(0.5)
        assert len(received) == 1  # it did not reconnect while someone else holds the lease
    finally:
        _stop_all(received)
        with sessions() as session:
            session.get(AppSetting, LEASE_KEY).updated_at = datetime(2000, 1, 1, tzinfo=timezone.utc)
            session.commit()
        assert _wait_for(lambda: len(received) >= 2)  # the lease came free: capture resumes
        listener_stop = received[:]
        _stop_all(listener_stop)
        thread.join(timeout=2)


def test_health_port_serves_200_and_503():
    stats = ListenerStats()
    server = _serve_probe(0, stats)
    assert server.server_address[0] == "127.0.0.1"  # loopback unless --health-host says otherwise
    url = f"http://127.0.0.1:{server.server_address[1]}/"
    try:
        assert urllib.request.urlopen(url).status == 200
        stats.last_event_mono -= 1000
        with pytest.raises(urllib.error.HTTPError) as caught:
            urllib.request.urlopen(url)
        assert caught.value.code == 503
        stats.mark_connected()  # idle but connected
        assert urllib.request.urlopen(url).status == 200
    finally:
        server.shutdown()
