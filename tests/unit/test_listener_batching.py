"""Batched listener writes and worker-heartbeat suppression."""
import contextlib
import threading
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from celery_manager.db.models import Base, TaskRun, WorkerState
from celery_manager.events import listener as listener_module
from celery_manager.events import workers as workers_module
from celery_manager.events.listener import EventListener


@pytest.fixture
def sessions(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'b.db'}")
    Base.metadata.create_all(engine)
    yield sessionmaker(bind=engine, expire_on_commit=False)
    engine.dispose()


def sent(i):
    return {"type": "task-sent", "uuid": f"t{i}", "name": "demo.echo",
            "timestamp": datetime.now(timezone.utc).timestamp()}


def fake_app(events, *, block_until=None):
    """Delivers `events`, then (with `block_until`) waits for that event
    before returning, as a capture on an idle bus does."""
    receivers = []

    class Receiver:
        def __init__(self, connection, handlers):
            self.handler = handlers["*"]
            self.should_stop = False

        def capture(self, **kwargs):
            receivers.append(self)
            for event in events:
                self.handler(event)
            if block_until is not None:
                block_until.wait(10)

    bus = SimpleNamespace(State=lambda: SimpleNamespace(event=lambda e: None), Receiver=Receiver)
    return SimpleNamespace(events=bus, connection=lambda: contextlib.nullcontext(), receivers=receivers)


def config(app, **extra):
    values = {"celery_app": app, "worker_heartbeat_retention_days": 0, "store_results": True,
              "listener_reconnect_max_seconds": 1, "listener_max_consecutive_errors": 50,
              "event_batch_size": 200, "event_flush_ms": 60_000, **extra}
    return SimpleNamespace(**values)


def count_commits(monkeypatch):
    sizes = []
    real = listener_module.commit_with_deadlock_retry

    def counting(session, work, *args, **kwargs):
        before = len(session.new) + len(session.dirty)
        result = real(session, work, *args, **kwargs)
        sizes.append(before)
        return result

    monkeypatch.setattr(listener_module, "commit_with_deadlock_retry", counting)
    return sizes


def stored_ids(sessions):
    with sessions() as session:
        return {run.task_id for run in session.query(TaskRun)}


def test_events_are_committed_in_batches(sessions, monkeypatch):
    commits = count_commits(monkeypatch)
    EventListener(config(fake_app([sent(i) for i in range(450)])), sessions).run(enable_events=False)
    assert stored_ids(sessions) == {f"t{i}" for i in range(450)}
    assert len(commits) == 3  # 200 + 200 + the 50 left at stop

    # A batch that has not filled up is committed once it is event_flush_ms old.
    release = threading.Event()
    app = fake_app([sent(i) for i in range(1000, 1005)], block_until=release)
    listener = EventListener(config(app, event_flush_ms=50), sessions)
    thread = threading.Thread(target=lambda: listener.run(enable_events=False), daemon=True)
    thread.start()
    try:
        for _ in range(250):
            if {f"t{i}" for i in range(1000, 1005)} <= stored_ids(sessions):
                break
            threading.Event().wait(0.02)
        assert {f"t{i}" for i in range(1000, 1005)} <= stored_ids(sessions)
        assert thread.is_alive()  # stored while capture was still running
    finally:
        release.set()
        thread.join(timeout=5)


def test_a_failing_event_does_not_lose_the_batch(sessions, monkeypatch):
    real = listener_module.upsert_task_run

    def flaky(session, event, config=None, stats=None):
        if event["uuid"] == "t7":
            raise RuntimeError("bad row")
        real(session, event, config, stats)

    monkeypatch.setattr(listener_module, "upsert_task_run", flaky)
    commits = count_commits(monkeypatch)
    EventListener(config(fake_app([sent(i) for i in range(20)])), sessions).run(enable_events=False)
    assert stored_ids(sessions) == {f"t{i}" for i in range(20)} - {"t7"}
    # The batch failed as a whole, then each event was retried on its own.
    assert len(commits) == 19


def test_buffer_is_flushed_on_stop(sessions, monkeypatch):
    # Far below the batch size and long before the flush time: only the
    # flush when capture stops (SIGTERM, a clean receiver exit) stores them.
    commits = count_commits(monkeypatch)
    EventListener(config(fake_app([sent(i) for i in range(7)])), sessions).run(enable_events=False)
    assert stored_ids(sessions) == {f"t{i}" for i in range(7)}
    assert len(commits) == 1

    # A dropped connection flushes too, before the reconnect.
    calls = []

    class Dropping:
        def __init__(self, connection, handlers):
            self.handler, self.should_stop = handlers["*"], False

        def capture(self, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                self.handler(sent(100))
                raise ConnectionError("broker restarted")
            assert "t100" in stored_ids(sessions)

    app = SimpleNamespace(events=SimpleNamespace(State=lambda: SimpleNamespace(event=lambda e: None), Receiver=Dropping),
                          connection=lambda: contextlib.nullcontext())
    EventListener(config(app), sessions).run(enable_events=False)
    assert len(calls) == 2


def test_heartbeat_write_is_skipped_when_nothing_changed(sessions, monkeypatch):
    writes = []
    real = workers_module.record_worker_event

    def spy(session, event, **kwargs):
        writes.append(event["type"])
        return real(session, event, **kwargs)

    monkeypatch.setattr(workers_module, "record_worker_event", spy)
    minute = datetime(2026, 11, 1, 12, 0, tzinfo=timezone.utc).timestamp()

    def beat(seconds, kind="worker-heartbeat"):
        return {"type": kind, "hostname": "w1", "timestamp": minute + seconds, "active": 0, "processed": 1}

    events = [beat(0, "worker-online"), beat(2), beat(4), beat(6),  # same minute, still online
              beat(62),                                            # next minute: written
              beat(64), beat(66, "worker-offline"),                # a state change is always written
              beat(68)]                                            # online again: written
    cfg = config(fake_app(events), event_batch_size=1, event_flush_ms=0)
    EventListener(cfg, sessions).run(enable_events=False)
    assert writes == ["worker-online", "worker-heartbeat", "worker-offline", "worker-heartbeat"]
    with sessions() as session:
        row = session.get(WorkerState, "w1")
        assert row.state == "online"
        stamp = row.last_seen_at.replace(tzinfo=timezone.utc)
        assert stamp.timestamp() == minute + 68
