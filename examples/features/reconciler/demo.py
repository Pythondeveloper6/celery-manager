"""The reconciler: repair runs whose final event the listener never stored.

    python demo.py                                          # seed two open runs
    celery-manager reconcile --config demo:config --once    # one pass
    python demo.py show                                     # what it changed
    celery-manager reconcile --config demo:config --once    # again: backoff

`celery-manager events` runs the same pass as a thread every
`reconcile_interval_seconds` (on by default since 0.3.0b3).
"""
import os
import sys
from datetime import datetime, timedelta, timezone

from celery import Celery

from celery_manager import CeleryManagerConfig

DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///reconciler.db")
BROKER_URL = os.environ.get("CM_EXAMPLE_BROKER_URL", "memory://")
# The reconciler reads outcomes from the result backend; a SQLite file here.
BACKEND_URL = os.environ.get("CM_EXAMPLE_BACKEND_URL", "db+sqlite:///reconciler_results.db")

app = Celery("shop", broker=BROKER_URL, backend=BACKEND_URL)
app.conf.result_extended = True  # lets the reconciler recover name and arguments

config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    # The defaults, spelled out.
    reconcile_interval_seconds=60,   # 0 turns the thread off
    reconcile_after_seconds=120,     # a run untouched this long is looked up
    reconcile_batch_size=200,        # runs per transaction
    reconcile_warmup_seconds=180,    # nothing marked lost this long after start
    reconcile_lost_days=1,           # lost runs older than this leave the scan
)


def main():
    from celery_manager.db.models import TaskRun
    from celery_manager.db.session import get_session_factory, init_db

    sessions = get_session_factory(init_db(config))
    if sys.argv[1:] == ["show"]:
        with sessions() as session:
            for run in session.query(TaskRun).order_by(TaskRun.id):
                print(f"{run.task_id:16} {run.status:10} status_source={run.status_source} "
                      f"result={run.result_repr} reconcile_checks={run.reconcile_checks}")
        return
    now = datetime.now(timezone.utc)
    old = now - timedelta(minutes=10)
    stamp = now.strftime("%H%M%S")
    done, unknown = f"done-{stamp}", f"unknown-{stamp}"
    with sessions() as session:
        for task_id in (done, unknown):
            session.add(TaskRun(task_id=task_id, task_name="reports.daily", status="started", source="celery",
                                started_at=old, updated_at=old))
        session.commit()
    # The worker finished `done` and stored its result, but the listener was
    # down when task-succeeded was sent.
    app.backend.store_result(done, {"rows": 42}, "SUCCESS")
    print(f"seeded {done} (succeeded in the backend) and {unknown} (no outcome anywhere)")


if __name__ == "__main__":
    main()
