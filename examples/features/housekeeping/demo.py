"""Housekeeping and retention of the side tables.

    python demo.py                                   # seed old rows, run one pass
    celery-manager events --config demo:config       # the hourly thread (needs a broker)

`celery-manager events` runs a housekeeping thread every
`housekeeping_interval_seconds`. It deletes expired durable revokes, schedule
firings older than `schedule_firing_retention_days`, outbound calls older
than `external_call_retention_days`, and attempt rows whose run is gone,
without waiting for a scheduled prune.
"""
import os
from datetime import datetime, timedelta, timezone

from celery import Celery

from celery_manager import CeleryManagerConfig

DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///housekeeping.db")
BROKER_URL = os.environ.get("CM_EXAMPLE_BROKER_URL", "memory://")

app = Celery("shop", broker=BROKER_URL)

config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    housekeeping_interval_seconds=3600,   # the default; 0 turns the thread off
    schedule_firing_retention_days=14,    # the default; 0 keeps every firing
    external_call_retention_days=7,       # default 30; 0 keeps every call
    revoke_retention_hours=48,            # how long a revoke without an ETA is kept
)


def _seed(session, now):
    from celery_manager.db.external import ExternalCall
    from celery_manager.db.firings import ScheduleFiring
    from celery_manager.db.run_control import RevokedTask, TaskRunAttempt

    old, recent = now - timedelta(days=30), now - timedelta(hours=1)
    for i, at in enumerate((old, old, recent)):
        session.add(ScheduleFiring(schedule_name="nightly-report", occurrence_at=at, sent_at=at, task_id=f"f-{i}-{now:%f}"))
        session.add(ExternalCall(task_id=f"c-{i}-{now:%f}", kind="http", target="https://api.example.test",
                                 method="GET", status=200, duration_ms=12.0, at=at))
    session.add(RevokedTask(task_id=f"r-old-{now:%f}", requested_at=old, expires_at=old + timedelta(hours=48)))
    session.add(RevokedTask(task_id=f"r-new-{now:%f}", requested_at=recent, expires_at=recent + timedelta(hours=48)))
    # An attempt row whose task_runs row was pruned.
    session.add(TaskRunAttempt(task_id=f"gone-{now:%f}", attempt=1, status="failed"))
    session.commit()


def main():
    from celery_manager.control.retention import housekeeping_once
    from celery_manager.db.session import get_session_factory, init_db

    sessions = get_session_factory(init_db(config))
    now = datetime.now(timezone.utc)
    with sessions() as session:
        _seed(session, now)
        print("deleted:", housekeeping_once(session, config, now=now))
        print("again:  ", housekeeping_once(session, config, now=now))


if __name__ == "__main__":
    main()
