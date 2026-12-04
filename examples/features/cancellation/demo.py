"""Cooperative cancel, the 409 rule, escalation with cancel_grace_seconds, and
autoretry_for on a TrackedTask base class.

    python demo.py

Tasks run in-process (`.apply()` on a thread) against a SQLite file; revokes
go to Celery's in-memory transport, so no broker is needed.
"""
import logging
import os
import threading
import time
from datetime import datetime, timedelta, timezone

from celery import Celery

import celery_manager
from celery_manager import (
    CeleryManagerConfig,
    TaskCancelled,
    raise_if_cancelled,
    report_progress,
)

log = logging.getLogger("shop")
DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///cancellation.db")

# Every task is tracked through the base class; no @track needed.
BROKER_URL = os.environ.get("CM_EXAMPLE_BROKER_URL", "memory://")
app = Celery("shop", broker=BROKER_URL, task_cls="celery_manager.task:TrackedTask")

config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    # Re-read the flag often so the demo is quick (default 2 s).
    cancel_check_interval_seconds=0.2,
    # A cooperative cancel still open after 60 s is revoked; after 60 s more
    # it is terminated with SIGTERM. Run by the reconciler next to
    # `celery-manager events`. None (default) never escalates.
    cancel_grace_seconds=60,
)
celery_manager.setup(config)


@app.task(bind=True, name="reports.rebuild")
def rebuild(self, rows=200):
    """Loop style: report_progress() returns True once a stop was asked for."""
    for i in range(1, rows + 1):
        time.sleep(0.05)
        if report_progress(i, rows, f"row {i}"):
            break  # returning normally after the flag is recorded as `cancelled`
    return i


@app.task(bind=True, name="shop.sync_catalog", autoretry_for=(Exception,), max_retries=3, retry_backoff=False)
def sync_catalog(self, pages=200):
    """Raise style. TaskCancelled derives from Celery's Ignore, so autoretry_for
    does not retry a cancel. It is still an Exception: a broad handler must
    re-raise it first."""
    for page in range(pages):
        try:
            raise_if_cancelled()
            time.sleep(0.05)  # ... fetch and store one page ...
        except TaskCancelled:
            raise  # before the broad handler, or the cancel is swallowed
        except Exception:
            log.exception("catalog page %s failed", page)
            raise  # autoretry_for retries a real error
    return pages


def _sessions():
    from celery_manager.db.session import get_session_factory, init_db
    return get_session_factory(init_db(config))


def run_and_cancel(sessions, task, task_id):
    from celery_manager.control.tasks import cancel_task
    from celery_manager.db.models import TaskRun

    worker = threading.Thread(target=lambda: task.apply(task_id=task_id))
    worker.start()
    for _ in range(100):  # wait until the run row says started
        with sessions() as session:
            run = session.query(TaskRun).filter_by(task_id=task_id).first()
            if run is not None and run.status == "started":
                break
        time.sleep(0.05)
    with sessions() as session:
        cancel_task(app, task_id, session=session, username="ops", mode="cooperative")
    worker.join()
    with sessions() as session:
        run = session.query(TaskRun).filter_by(task_id=task_id).one()
        print(f"{task.name:18} status={run.status} retries={run.retry_count} cancel_seen_at set={run.cancel_seen_at is not None}")


def main():
    from celery_manager.control.policy import DispatchDenied
    from celery_manager.control.tasks import cancel_task
    from celery_manager.db.models import TaskRun
    from celery_manager.reconcile import escalate_cancels

    sessions = _sessions()
    stamp = datetime.now(timezone.utc).strftime("%H%M%S%f")
    print("== Cooperative cancel")
    run_and_cancel(sessions, rebuild, f"rebuild-{stamp}")
    run_and_cancel(sessions, sync_catalog, f"sync-{stamp}")

    print("\n== The 409 rule: a finished run cannot be cancelled cooperatively")
    with sessions() as session:
        try:
            cancel_task(app, f"rebuild-{stamp}", session=session, username="ops", mode="cooperative")
        except DispatchDenied as exc:
            print(f"refused ({exc.status_code}): {exc}")

    print("\n== Escalation of a cancel the task never honours")
    stuck = f"stuck-{stamp}"
    asked = datetime.now(timezone.utc) - timedelta(seconds=90)
    with sessions() as session:
        session.add(TaskRun(task_id=stuck, task_name="reports.legacy_export", status="started", source="celery",
                            started_at=asked, cancel_requested_at=asked, cancel_requested_by="ops"))
        session.commit()
    print("after the grace:      revokes sent =", escalate_cancels(config, sessions))
    later = datetime.now(timezone.utc) + timedelta(seconds=61)
    print("after as long again:  revokes sent =", escalate_cancels(config, sessions, now=later), "(terminate, SIGTERM)")
    print("nothing left to do:   revokes sent =", escalate_cancels(config, sessions, now=later))


if __name__ == "__main__":
    main()
