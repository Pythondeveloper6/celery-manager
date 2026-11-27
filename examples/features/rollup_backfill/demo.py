"""Fill the per-minute run rollup for history stored before the upgrade.

    python demo.py seed                                         # history from before the rollup
    python demo.py                                              # Insights overview: which source?
    celery-manager rollup-backfill --config demo:config --days 7
    python demo.py                                              # now read from the rollup

Every final status change writes the rollup (`task_run_rollups`) in the same
transaction, from the moment the migration created it. Metrics, the Insights
overview and the `failure_rate` alert read it once it covers the queried
window; `rollup-backfill` fills the minutes before that.
"""
import os
import random
import sys
from datetime import datetime, timedelta, timezone

from celery import Celery

from celery_manager import CeleryManagerConfig

DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///rollup_backfill.db")
BROKER_URL = os.environ.get("CM_EXAMPLE_BROKER_URL", "memory://")

app = Celery("shop", broker=BROKER_URL)

config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    secret_key="local-example-secret-change-me-0123456789",
    cookie_secure=False,
)


def seed(sessions):
    """Runs that finished over the last six days, written as an older version
    (without the rollup) would have left them."""
    from celery_manager.db.models import TaskRun

    rng = random.Random(7)
    now = datetime.now(timezone.utc)
    stamp = now.strftime("%H%M%S")
    with sessions() as session:
        for i in range(600):
            finished = now - timedelta(days=1, minutes=rng.randrange(5 * 24 * 60))
            runtime = rng.uniform(0.2, 8.0)
            name = rng.choice(["reports.daily", "billing.charge", "shop.sync_catalog"])
            failed = name == "billing.charge" and rng.random() < 0.3
            session.add(TaskRun(task_id=f"old-{i}-{stamp}", task_name=name, source="celery",
                                status="failed" if failed else "succeeded",
                                started_at=finished - timedelta(seconds=runtime), finished_at=finished,
                                runtime_seconds=runtime))
        session.commit()
    print("seeded 600 finished runs from 1 to 6 days ago")


def overview(api):
    from fastapi.testclient import TestClient

    from celery_manager.auth.users import create_user, get_user_role

    with api.state.cm_session_factory() as session:
        if get_user_role(session, "admin") is None:
            create_user(session, "admin", "admin-password", role="admin")
    client = TestClient(api, base_url="http://127.0.0.1")
    client.post("/api/auth/login", json={"username": "admin", "password": "admin-password"})
    body = client.get("/api/analytics/overview", params={"range": "7d"}).json()
    totals = body["totals"]
    print(f"GET /api/analytics/overview?range=7d -> source={body['source']} runs={totals['runs']} "
          f"success_rate={totals['success_rate']} runtime_p95={totals['runtime_p95']}")


def main():
    from celery_manager.api.app import create_app

    api, sessions = create_app(config)
    if sys.argv[1:] == ["seed"]:
        seed(sessions)
    else:
        overview(api)


if __name__ == "__main__":
    main()
