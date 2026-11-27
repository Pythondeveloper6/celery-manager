"""Rollup and online-index behaviour on a real server engine.

Runs only when CM_TEST_DB_URL points at a disposable PostgreSQL, MySQL or
SQL Server database (its celery-manager tables are dropped and recreated);
without it the module is skipped. SQLite serialises every writer, so neither
a lock held by an index build nor a rollup-row deadlock can show there.
"""
import os
import threading
import time
from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import sessionmaker

from celery_manager.db.migrate import build_indexes_online
from celery_manager.db.models import AppSetting, Base, TaskRun, TaskRunRollup
from celery_manager.db.rollup import COVERED_FROM_KEY, LIVE_FROM_KEY, minute
from celery_manager.db.runs import commit_with_deadlock_retry, lock_task_run
from celery_manager.decorator import _upsert_task_run
from celery_manager.events.listener import upsert_task_run

pytestmark = pytest.mark.skipif(not os.environ.get("CM_TEST_DB_URL"), reason="needs CM_TEST_DB_URL (a server database)")


@pytest.fixture
def engine():
    engine = create_engine(os.environ["CM_TEST_DB_URL"])
    if engine.dialect.name == "sqlite":
        pytest.skip("needs a server engine")
    Base.metadata.drop_all(engine)
    Base.metadata.create_all(engine)
    start = minute(datetime.now(timezone.utc)).replace(hour=0, minute=0)
    with sessionmaker(bind=engine)() as s:
        for key in (LIVE_FROM_KEY, COVERED_FROM_KEY):
            s.add(AppSetting(key=key, value=start.isoformat(), updated_at=datetime.now(timezone.utc)))
        s.commit()
    yield engine
    Base.metadata.drop_all(engine)
    engine.dispose()


def test_online_index_build_does_not_block_writers(engine):
    sessions = sessionmaker(bind=engine, expire_on_commit=False)
    with engine.begin() as conn:
        for name in ("ix_task_runs_finished_at", "ix_task_runs_started_at", "ix_task_runs_task_name_finished_at",
                     "ix_task_runs_status_id", "ix_task_runs_queue_started_at"):
            if engine.dialect.name in ("mysql", "mariadb", "mssql"):
                conn.execute(text(f"DROP INDEX {name} ON task_runs"))
            else:
                conn.execute(text(f"DROP INDEX {name}"))
    with sessions() as s:
        s.bulk_insert_mappings(TaskRun, [{"task_id": f"seed-{i}", "task_name": "demo.seed", "status": "succeeded",
                                          "args": "[]", "kwargs": "{}"} for i in range(200_000)])
        s.commit()
    worst = [0.0]
    done = threading.Event()

    def writer():
        i = 0
        while not done.is_set():
            began = time.monotonic()
            with sessions() as s:
                commit_with_deadlock_retry(s, lambda i=i: lock_task_run(
                    s, f"live-{i}", seed={"task_name": "demo.live", "status": "started"}))
            worst[0] = max(worst[0], time.monotonic() - began)
            i += 1

    thread = threading.Thread(target=writer)
    thread.start()
    try:
        assert len(build_indexes_online(engine)) == 5
    finally:
        done.set()
        thread.join(30)
    assert worst[0] < 1.0


def test_batched_listener_and_decorator_do_not_deadlock(engine):
    sessions = sessionmaker(bind=engine, expire_on_commit=False)
    errors = []
    ids = [f"race-{i}" for i in range(100)]

    def listener():
        try:
            for start in range(0, len(ids), 20):
                with sessions() as s:
                    def work(batch=ids[start:start + 20]):
                        for task_id in batch:
                            now = datetime.now(timezone.utc).timestamp()
                            upsert_task_run(s, {"type": "task-started", "uuid": task_id, "name": "demo.race",
                                                "timestamp": now})
                            upsert_task_run(s, {"type": "task-succeeded", "uuid": task_id, "name": "demo.race",
                                                "timestamp": now, "runtime": 0.01})
                    commit_with_deadlock_retry(s, work)
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    def decorator():
        try:
            for task_id in reversed(ids):
                with sessions() as s:
                    commit_with_deadlock_retry(s, lambda task_id=task_id: _upsert_task_run(
                        s, task_id, task_name="demo.race", status="succeeded", runtime_seconds=0.01,
                        finished_at=datetime.now(timezone.utc)))
        except BaseException as exc:  # noqa: BLE001
            errors.append(exc)

    threads = [threading.Thread(target=listener), threading.Thread(target=decorator)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(120)
    assert errors == []
    with sessions() as s:
        runs = sum(r.runs for r in s.query(TaskRunRollup).filter_by(task_name="demo.race", status="succeeded"))
    assert runs == len(ids)  # each run counted once, whichever writer finished it first
