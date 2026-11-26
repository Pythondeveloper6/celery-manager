"""The Redis beat adapter against a real Redis. Set CM_TEST_REDIS_URL to run."""
import os
import threading
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest
from celery import Celery
from celery.schedules import schedule
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

pytestmark = pytest.mark.skipif(not os.environ.get("CM_TEST_REDIS_URL"), reason="needs a real Redis (CM_TEST_REDIS_URL)")
pytest.importorskip("redbeat")

from celery_manager.schedulers import RedBeatBackend, ScheduleEntry
from celery_manager.schedulers.base import ScheduleConflict


@pytest.fixture
def app():
    prefix = f"cmtest:{uuid.uuid4().hex}:"
    app = Celery("live-redis", broker="memory://")
    app.conf.timezone = "UTC"
    app.conf.redbeat_redis_url = os.environ["CM_TEST_REDIS_URL"]
    app.conf.redbeat_key_prefix = prefix
    app.conf.redbeat_lock_key = None
    yield app
    from redbeat.schedulers import get_redis
    client = get_redis(app)
    for key in client.scan_iter(prefix + "*"):
        client.delete(key)


@pytest.fixture
def backend(app):
    return RedBeatBackend(app)


def _create(backend, name="live", every=3600):
    return backend.create(ScheduleEntry(name, "live.task", schedule(every), [1], {"x": 1}, {}, source="redbeat"))


def _stored(backend, name):
    entry = backend.Entry.from_key(backend.conf.key_prefix + name, app=backend.app)
    return entry, backend.redis.zscore(backend.conf.schedule_key, entry.key)


def _ran_at(backend, name, when):
    import json

    from redbeat.decoder import RedBeatJSONEncoder
    entry, _ = _stored(backend, name)
    entry.last_run_at = when
    backend.redis.hset(entry.key, "meta", json.dumps({"last_run_at": when}, cls=RedBeatJSONEncoder))
    backend.redis.zadd(backend.conf.schedule_key, {entry.key: entry.score})


def test_edit_preserves_last_run_and_due_time(backend):
    _create(backend)
    when = (datetime.now(timezone.utc) - timedelta(minutes=10)).replace(microsecond=0)
    _ran_at(backend, "live", when)
    before_entry, before_score = _stored(backend, "live")
    assert before_entry.last_run_at is not None
    backend.update("live", args=[2], kwargs={"x": 2})
    after_entry, after_score = _stored(backend, "live")
    assert after_entry.args == [2] and after_entry.kwargs == {"x": 2}
    assert after_entry.last_run_at == before_entry.last_run_at
    assert after_score == before_score
    assert backend.get("live").last_run_at == before_entry.last_run_at


def test_disabled_entry_stays_listed_and_never_fires(app, backend):
    _create(backend, every=1)
    backend.update("live", enabled=False)
    assert [e.enabled for e in backend.list()] == [False]
    from redbeat.schedulers import RedBeatScheduler
    scheduler = RedBeatScheduler(app, lock_key=None)
    with patch.object(RedBeatScheduler, "apply_async") as send:
        scheduler.tick()
    send.assert_not_called()


def test_concurrent_edits_conflict_once(backend):
    _create(backend)
    expected = backend.get("live")
    outcomes, barrier = [], threading.Barrier(2)

    def edit(value):
        barrier.wait()
        try:
            backend.update("live", expected=expected, args=[value])
            outcomes.append("ok")
        except ScheduleConflict:
            outcomes.append("conflict")

    threads = [threading.Thread(target=edit, args=(i,)) for i in (10, 20)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert sorted(outcomes) == ["conflict", "ok"]


def test_only_the_lock_holder_stamps_and_records(app, backend):
    from types import SimpleNamespace

    from redbeat.schedulers import acquire_distributed_beat_lock, get_redis

    from celery_manager.beat import RedBeatScheduler
    from celery_manager.beat_health import flush_writer
    from celery_manager.db.models import Base, ScheduleFiring
    engine = create_engine("sqlite:///:memory:", poolclass=StaticPool, connect_args={"check_same_thread": False})
    Base.metadata.create_all(engine)
    sessions = sessionmaker(bind=engine)
    app.conf.celery_manager_db_url = "configured"
    _create(backend, every=1)
    first = RedBeatScheduler(app, lock_key=app.redbeat_conf.key_prefix + "lock", lock_timeout=30)
    first._cm_health_sessions = sessions
    second = RedBeatScheduler(app, lock_key=first.lock_key, lock_timeout=30)
    acquire_distributed_beat_lock(sender=SimpleNamespace(scheduler=first))
    assert first.lock is not None
    # The second instance cannot take the lock, so it must not send.
    rival = get_redis(app).lock(second.lock_key, timeout=30)
    assert rival.acquire(blocking=False) is False
    sent = []
    with patch("celery.beat.Scheduler.apply_async", side_effect=lambda *a, **k: sent.append(1) or SimpleNamespace(id="t1")):
        first.tick()
    assert sent == [1]
    assert flush_writer(first, 10)
    with sessions() as session:
        assert session.query(ScheduleFiring).count() == 1
    first.close()
