from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from celery_manager import reconcile
from celery_manager.db.models import Base, TaskRun, WorkerState
from celery_manager.events.listener import upsert_task_run

OLD = datetime.now(timezone.utc) - timedelta(hours=1)


@pytest.fixture
def sessions(tmp_path):
    engine = create_engine(f"sqlite:///{tmp_path / 'r.db'}")
    Base.metadata.create_all(engine)
    yield sessionmaker(bind=engine, expire_on_commit=False)
    engine.dispose()


def make_config(app, **extra):
    return SimpleNamespace(celery_app=app, reconcile_after_seconds=120, reconcile_batch_size=20, result_max_bytes=64_000,
                           store_results=True, inspect_timeout_seconds=0.1, **extra)


class Backend:
    def __init__(self, metas):
        self.metas = metas

    def get_task_meta(self, task_id):
        return self.metas.get(task_id, {"status": "PENDING", "result": None})


def add_runs(sessions, n, status="started", prefix="t", **extra):
    with sessions() as session:
        for i in range(n):
            session.add(TaskRun(task_id=f"{prefix}{i}", task_name="demo.echo", status=status, updated_at=OLD, **extra))
        session.commit()


def test_open_runs_get_their_final_status_from_the_backend(sessions):
    add_runs(sessions, 50)
    metas = {f"t{i}": {"status": "SUCCESS", "result": i, "date_done": "2026-11-01T10:00:00+00:00"} for i in range(50)}
    config = make_config(SimpleNamespace(backend=Backend(metas)))
    counts = reconcile.reconcile_once(config, sessions)
    assert counts["checked"] == 50 and counts["from_backend"] == 50
    with sessions() as session:
        runs = session.query(TaskRun).all()
    assert {r.status for r in runs} == {"succeeded"} and {r.status_source for r in runs} == {"backend"}
    assert runs[0].result_repr is not None and runs[0].finished_at is not None


def test_failure_pending_and_recent_runs(sessions):
    add_runs(sessions, 1, prefix="bad")
    add_runs(sessions, 1, prefix="wait")
    with sessions() as session:
        session.add(TaskRun(task_id="fresh", task_name="x", status="started", updated_at=datetime.now(timezone.utc)))
        session.commit()
    metas = {"bad0": {"status": "FAILURE", "result": ValueError("boom"), "traceback": "tb"},
             "fresh": {"status": "SUCCESS", "result": 1}}
    reconcile.reconcile_once(make_config(SimpleNamespace(backend=Backend(metas))), sessions)
    with sessions() as session:
        by_id = {r.task_id: r for r in session.query(TaskRun).all()}
    assert by_id["bad0"].status == "failed" and "boom" in by_id["bad0"].exception and by_id["bad0"].traceback == "tb"
    assert by_id["wait0"].status == "started" and by_id["wait0"].status_source is None
    assert by_id["fresh"].status == "started"  # touched too recently to check


def test_no_result_backend_changes_nothing(sessions):
    from celery import Celery
    add_runs(sessions, 2)
    app = Celery("noback")
    assert reconcile.reconcile_once(make_config(app), sessions)["from_backend"] == 0


def test_lost_only_when_every_source_agrees(sessions, monkeypatch):
    add_runs(sessions, 2)
    config = make_config(SimpleNamespace(backend=Backend({})))
    monkeypatch.setattr(reconcile, "_lost_candidates_held", lambda config, session: None)
    assert reconcile.reconcile_once(config, sessions)["lost"] == 0
    monkeypatch.setattr(reconcile, "_lost_candidates_held", lambda config, session: {"t0"})
    later = datetime.now(timezone.utc) + timedelta(hours=2)  # past the per-run backoff
    assert reconcile.reconcile_once(config, sessions, now=later)["lost"] == 1
    with sessions() as session:
        run = session.query(TaskRun).filter_by(task_id="t1").one()
        assert (run.status, run.status_source) == ("lost", "reconcile") and run.exception
        # A later lifecycle event overwrites `lost` and clears the reason.
        upsert_task_run(session, {"type": "task-succeeded", "uuid": "t1", "runtime": 1.0})
        session.commit()
        assert (run.status, run.status_source, run.exception) == ("succeeded", None, None)


def inspector(ping, **replies):
    class Inspect:
        def __init__(self, destination=None, timeout=None, limit=None):
            pass

        def ping(self):
            return ping

        def active(self):
            return replies.get("active")

        def reserved(self):
            return replies.get("reserved")

        def scheduled(self):
            return replies.get("scheduled")

    return SimpleNamespace(control=SimpleNamespace(inspect=Inspect))


def test_held_task_ids_requires_every_expected_worker_to_answer():
    reply = {"w1": [{"id": "a"}]}
    app = inspector({"w1": {}}, active=reply, reserved={"w1": []}, scheduled={"w1": [{"request": {"id": "s"}}]})
    assert reconcile._held_task_ids(app, 1, {"w1"}) == {"a", "s"}
    assert reconcile._held_task_ids(app, 1, {"w1", "w2"}) is None  # w2 never answered
    assert reconcile._held_task_ids(inspector({}), 1, set()) is None  # nobody answered
    partial = inspector({"w1": {}}, active=reply, reserved={}, scheduled={"w1": []})
    assert reconcile._held_task_ids(partial, 1, set()) is None  # reserved reply missing


def test_seed_inflight_creates_missing_rows_only(sessions):
    add_runs(sessions, 1, prefix="known")
    app = inspector({}, active={"w1": [{"id": "new", "name": "demo.echo", "args": "[1]", "kwargs": "{}", "time_start": 1_700_000_000.0,
                                        "delivery_info": {"routing_key": "q1"}}, {"id": "known0", "name": "demo.echo"}]},
                    reserved={"w1": [{"id": "wait", "name": "demo.slow"}]})
    assert reconcile.seed_inflight(make_config(app), sessions) == 2
    with sessions() as session:
        by_id = {r.task_id: r for r in session.query(TaskRun).all()}
    assert by_id["new"].status == "started" and by_id["new"].status_source == "seed" and by_id["new"].queue == "q1"
    assert by_id["wait"].status == "queued" and by_id["known0"].status_source is None


def test_start_in_background_is_off_by_default():
    assert reconcile.start_in_background(SimpleNamespace(reconcile_interval_seconds=0), None) is None


def test_only_recently_seen_online_workers_are_expected(sessions, monkeypatch):
    monkeypatch.setattr(reconcile, "_broker_task_ids", lambda app, session, timeout: {"b"})
    app = inspector({"w1": {}}, active={"w1": [{"id": "a"}]}, reserved={"w1": []}, scheduled={"w1": []})
    with sessions() as session:
        session.add(WorkerState(hostname="gone", state="online", last_seen_at=OLD))  # silent for an hour: not expected
        session.commit()
        assert reconcile._lost_candidates_held(make_config(app), session) == {"a", "b"}
        session.add(WorkerState(hostname="w2", state="online", last_seen_at=datetime.now(timezone.utc)))
        session.commit()
        assert reconcile._lost_candidates_held(make_config(app), session) is None  # w2 is expected but silent


# --- cost and caution: ETA, backoff, old lost runs, warm-up, two passes -----


class CountingBackend(Backend):
    def __init__(self, metas=None):
        super().__init__(metas or {})
        self.looked_up = []

    def get_task_meta(self, task_id):
        self.looked_up.append(task_id)
        return super().get_task_meta(task_id)


def test_future_eta_runs_are_not_looked_up(sessions):
    now = datetime.now(timezone.utc)
    add_runs(sessions, 10_000, status="queued", prefix="later", eta=now + timedelta(days=1))
    add_runs(sessions, 1, status="queued", prefix="due", eta=now - timedelta(minutes=5))
    backend = CountingBackend()
    counts = reconcile.reconcile_once(make_config(SimpleNamespace(backend=backend)), sessions)
    assert backend.looked_up == ["due0"] and counts["checked"] == 1


def test_checks_back_off_per_run(sessions):
    add_runs(sessions, 1, status="queued")
    backend = CountingBackend()
    config = make_config(SimpleNamespace(backend=backend))
    now = datetime.now(timezone.utc)
    assert reconcile.reconcile_once(config, sessions, now=now)["checked"] == 1
    with sessions() as session:
        run = session.query(TaskRun).one()
        assert run.reconcile_checks == 1 and run.reconcile_checked_at is not None
        assert run.updated_at.replace(tzinfo=timezone.utc) == OLD  # a check is not a change
    # The second check waits after * 2**1 = 240 s, the third 480 s.
    assert reconcile.reconcile_once(config, sessions, now=now + timedelta(seconds=200))["checked"] == 0
    assert reconcile.reconcile_once(config, sessions, now=now + timedelta(seconds=250))["checked"] == 1
    assert reconcile.reconcile_once(config, sessions, now=now + timedelta(seconds=250 + 400))["checked"] == 0
    counts = reconcile.reconcile_once(config, sessions, now=now + timedelta(seconds=250 + 500), count_skipped=True)
    assert counts["checked"] == 1 and counts["skipped_backoff"] == 0
    assert reconcile.reconcile_once(config, sessions, now=now + timedelta(seconds=760),
                                    count_skipped=True)["skipped_backoff"] == 1
    assert len(backend.looked_up) == 3


def test_old_lost_runs_leave_the_scan(sessions):
    now = datetime.now(timezone.utc)
    with sessions() as session:
        session.add(TaskRun(task_id="ancient", task_name="x", status="lost", updated_at=now - timedelta(days=3)))
        session.add(TaskRun(task_id="recent", task_name="x", status="lost", updated_at=now - timedelta(hours=2)))
        session.commit()
    backend = CountingBackend()
    reconcile.reconcile_once(make_config(SimpleNamespace(backend=backend), reconcile_lost_days=1), sessions)
    assert backend.looked_up == ["recent"]


def test_nothing_is_marked_lost_during_warmup(sessions, monkeypatch):
    add_runs(sessions, 2)
    calls = []
    monkeypatch.setattr(reconcile, "_lost_candidates_held", lambda config, session: calls.append(1) or set())
    config = make_config(SimpleNamespace(backend=Backend({})))
    assert reconcile.reconcile_once(config, sessions, warm=False)["lost"] == 0
    assert calls == []  # workers and broker are not even asked
    with sessions() as session:
        assert {r.status for r in session.query(TaskRun)} == {"started"}

    # run_forever passes warm=False until reconcile_warmup_seconds have passed.
    seen, stop = [], __import__("threading").Event()

    def fake_once(config, session_factory, **kwargs):
        seen.append(kwargs["warm"])
        stop.set()
        return {"checked": 0, "from_backend": 0, "lost": 0}

    monkeypatch.setattr(reconcile, "reconcile_once", fake_once)
    reconcile.run_forever(make_config(None, reconcile_interval_seconds=60, reconcile_warmup_seconds=180), sessions, stop)
    assert seen == [False]


def test_lost_needs_two_agreeing_passes(sessions, monkeypatch):
    add_runs(sessions, 2)
    config = make_config(SimpleNamespace(backend=Backend({})))
    held = {"value": {"t0"}}
    monkeypatch.setattr(reconcile, "_lost_candidates_held", lambda config, session: held["value"])
    state, now = {}, datetime.now(timezone.utc)
    assert reconcile.reconcile_once(config, sessions, now=now, state=state)["lost"] == 0  # first absence
    # The next check of t1 cannot decide (a worker did not answer): start over.
    held["value"] = None
    assert reconcile.reconcile_once(config, sessions, now=now + timedelta(seconds=300), state=state)["lost"] == 0
    held["value"] = {"t0"}
    assert reconcile.reconcile_once(config, sessions, now=now + timedelta(seconds=900), state=state)["lost"] == 0
    assert reconcile.reconcile_once(config, sessions, now=now + timedelta(seconds=2000), state=state)["lost"] == 1
    with sessions() as session:
        assert {r.task_id: r.status for r in session.query(TaskRun)} == {"t0": "started", "t1": "lost"}


def test_bulk_backend_read_is_used_when_available(sessions):
    add_runs(sessions, 5)

    class KeyValueBackend:
        def __init__(self):
            self.mget_calls = []

        def get_key_for_task(self, task_id):
            return f"celery-task-meta-{task_id}"

        def mget(self, keys):
            self.mget_calls.append(list(keys))
            return [b"done" if key.endswith(("t0", "t3")) else None for key in keys]

        def decode_result(self, value):
            return {"status": "SUCCESS", "result": 1}

        def get_task_meta(self, task_id):
            raise AssertionError("looked up one by one")

    backend = KeyValueBackend()
    counts = reconcile.reconcile_once(make_config(SimpleNamespace(backend=backend)), sessions)
    assert counts["from_backend"] == 2 and len(backend.mget_calls) == 1 and len(backend.mget_calls[0]) == 5
    with sessions() as session:
        assert {r.task_id for r in session.query(TaskRun).filter_by(status="succeeded")} == {"t0", "t3"}


def test_default_interval_starts_the_thread(monkeypatch):
    import threading

    from celery_manager import CeleryManagerConfig
    started = threading.Event()
    monkeypatch.setattr(reconcile, "run_forever", lambda *args, **kwargs: started.set())
    config = CeleryManagerConfig(db_url="sqlite://")
    assert config.reconcile_interval_seconds == 60
    thread, stop = reconcile.start_in_background(config, None)
    assert started.wait(5)
    stop.set()
    thread.join(timeout=5)
