"""The telemetry time budget and its breaker.

    python demo.py

Writes made on a task's or a request's own time (run rows, progress, the
publish hook, outbound calls, the control check) go through a separate
telemetry engine bounded by `telemetry_timeout_seconds`. A write that fails,
or succeeds but takes longer than `telemetry_slow_seconds`, counts toward the
breaker; after `telemetry_breaker_failures` in a row the worker skips
telemetry for `telemetry_breaker_seconds`, and the task bodies keep running.
"""
import os
import sys
import time

from celery import Celery

import celery_manager
from celery_manager import CeleryManagerConfig
from celery_manager.telemetry import breaker_for, timeout_options

DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///telemetry_budget.db")
BROKER_URL = os.environ.get("CM_EXAMPLE_BROKER_URL", "memory://")
# `python demo.py slow` makes every write count as slow, to open the breaker.
SLOW = 1e-6 if "slow" in sys.argv else None

app = Celery("shop", broker=BROKER_URL)

config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    telemetry_timeout_seconds=2.0,   # the default; None leaves the driver's own limits
    telemetry_slow_seconds=SLOW,     # None: same as the timeout
    telemetry_breaker_failures=3,    # the default
    telemetry_breaker_seconds=1.0,   # default 30; short so the demo sees it close again
    control_cache_seconds=5.0,       # trust "nothing configured" for 5 s; 0 reads every run
)
celery_manager.setup(config)


@app.task(bind=True, name="shop.ping")
@celery_manager.track()
def ping(self, n):
    return n


def stored_runs():
    from celery_manager.db.models import TaskRun
    from celery_manager.db.session import get_session_factory, init_db
    with get_session_factory(init_db(config))() as session:
        return session.query(TaskRun).filter_by(task_name="shop.ping").count()


def main():
    print("What a 2 s budget sets per driver:")
    for url in ("postgresql+psycopg://db.example.test/ops", "mysql+pymysql://db.example.test/ops",
                "mssql+pyodbc://db.example.test/ops", "sqlite:///telemetry_budget.db"):
        print(f"  {url.split(':')[0]:18} {timeout_options(url, 2.0)}")

    before = stored_runs()
    for i in range(6):
        result = ping.apply(args=(i,))
        print(f"run {i}: body returned {result.result}, breaker open={breaker_for(config).open}")
    print(f"rows stored by these runs: {stored_runs() - before} of 6, writes skipped: {breaker_for(config).skipped}")
    if SLOW:
        config.telemetry_slow_seconds = None  # the store is fast again
        time.sleep(1.1)  # telemetry_breaker_seconds: one probe is let through
        ping.apply(args=(99,))
        print(f"after the pause: breaker open={breaker_for(config).open}, rows stored now: {stored_runs() - before}")


if __name__ == "__main__":
    main()
