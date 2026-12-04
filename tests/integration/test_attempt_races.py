"""Concurrent attempt upserts against a real server engine.

Runs only when CM_TEST_DB_URL points at a disposable PostgreSQL or MySQL
database; without it the whole module is skipped (SQLite serialises writers
and cannot show the snapshot-isolation defect, so there is nothing to run).
The same scenario also exists in tests/unit/test_races.py, which uses a
SQLite file by default and this URL when it is set.
"""
import os
import threading

import pytest
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from celery_manager.control.attempts import upsert_attempt
from celery_manager.db.models import Base
from celery_manager.db.run_control import TaskRunAttempt
from celery_manager.db.runs import commit_with_deadlock_retry, lock_task_run

pytestmark = pytest.mark.skipif(not os.environ.get("CM_TEST_DB_URL"), reason="needs CM_TEST_DB_URL")


def test_concurrent_attempt_upserts_leave_one_row():
    url = os.environ["CM_TEST_DB_URL"]
    engines = [create_engine(url), create_engine(url)]
    Base.metadata.drop_all(engines[0])
    Base.metadata.create_all(engines[0])
    try:
        barrier = threading.Barrier(2)
        errors = []

        def writer(engine, **fields):
            try:
                with sessionmaker(bind=engine, expire_on_commit=False)() as session:
                    def work():
                        lock_task_run(session, "att-int", seed={"task_name": "demo.a", "status": "started"})
                        upsert_attempt(session, "att-int", 1, **fields)
                    barrier.wait(timeout=10)
                    commit_with_deadlock_retry(session, work)
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        threads = [threading.Thread(target=writer, args=(engines[0],), kwargs={"status": "retried", "worker": "w1"}),
                   threading.Thread(target=writer, args=(engines[1],), kwargs={"status": "retried", "exception": "x"})]
        for t in threads:
            t.start()
        for t in threads:
            t.join(30)
        assert errors == []
        with sessionmaker(bind=engines[0])() as session:
            assert session.query(TaskRunAttempt).filter_by(task_id="att-int").count() == 1
    finally:
        Base.metadata.drop_all(engines[0])
        for engine in engines:
            engine.dispose()
