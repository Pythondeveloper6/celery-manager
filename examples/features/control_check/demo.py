"""What `@track` does when the pause/skip check cannot read the store.

    python demo.py run              # fail open: always run (the default)
    python demo.py skip_scheduled   # skip beat firings, run manual calls
    python demo.py retry            # requeue, then run after the last retry

The outage is simulated: the stored-revoke read is replaced by a function
that raises, exactly what a timed-out or refused database read looks like to
the decorator. Everything else (the run rows) still goes to SQLite.
"""
import logging
import os
import sys
from datetime import datetime, timezone

from celery import Celery

import celery_manager
from celery_manager import CeleryManagerConfig


class _Short(logging.Formatter):
    def formatException(self, ei):
        return ""


_handler = logging.StreamHandler(sys.stdout)
_handler.setFormatter(_Short("%(levelname)s %(message)s"))
logging.basicConfig(level=logging.WARNING, handlers=[_handler])

POLICY = sys.argv[1] if len(sys.argv) > 1 else os.environ.get("CM_EXAMPLE_POLICY", "run")
DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///control_check.db")

app = Celery("shop", broker="memory://")

config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    control_check_on_failure=POLICY,
    # Short so the demo finishes at once; production defaults are 30 s and 20.
    control_check_retry_seconds=0,
    control_check_max_retries=2,
)
celery_manager.setup(config)


@app.task(bind=True, name="reports.nightly")
@celery_manager.track()
def nightly(self):
    print(f"   body ran (retries={self.request.retries})")
    return "done"


def simulate_outage():
    from celery_manager.control import revokes

    def unreachable(*args, **kwargs):
        raise ConnectionError("monitoring store unreachable (simulated)")

    revokes.is_revoked = unreachable


def main():
    simulate_outage()
    print(f"policy: {config.control_check_on_failure}")
    print("-> manual call (.delay / .apply)")
    result = nightly.apply()
    print(f"   {result.status}: {result.result!r}")
    print("-> beat firing (carries the cm_schedule / cm_occurrence headers beat stamps)")
    stamp = {"cm_schedule": "nightly-report", "cm_occurrence": datetime.now(timezone.utc).isoformat()}
    result = nightly.apply(headers=stamp)
    print(f"   {result.status}: {result.result!r}")
    from celery_manager.db.models import TaskRun
    from celery_manager.db.session import get_session_factory, init_db
    with get_session_factory(init_db(config))() as session:
        print("stored runs:", [(run.schedule_name, run.status) for run in session.query(TaskRun).order_by(TaskRun.id)])


if __name__ == "__main__":
    main()
