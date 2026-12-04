"""Extra tasks for the prefork end-to-end cases, loaded only by the extra
worker those cases start (`celery ... worker -I e2e_tasks`), so the shared
stack's worker and the shipped example stay as they are."""
import logging
import os
import tempfile
import time

from project import app
from sqlalchemy import text

import celery_manager
from celery_manager.runtime import session_factory_for

# Sends of these tasks go to this queue (the API refuses queue overrides),
# which only the extra prefork worker consumes.
QUEUE = "e2e-prefork"
app.conf.task_routes = {"e2e.*": {"queue": QUEUE}}

def pid_file(task_id):
    """Where `e2e.sleepy` records the pid of the child running it (worker and
    test share one machine)."""
    return os.path.join(tempfile.gettempdir(), f"cm-e2e-pid-{task_id}")


_log = logging.getLogger("e2e.chatty")

# One query per dialect that returns the id of the database connection that
# runs it, as the server sees it.
_CONNECTION_ID_SQL = {
    "postgresql": "SELECT pg_backend_pid()",
    "mysql": "SELECT CONNECTION_ID()",
    "mariadb": "SELECT CONNECTION_ID()",
    "mssql": "SELECT @@SPID",
}


@app.task(bind=True, name="e2e.sleepy")
@celery_manager.track()
def sleepy(self, seconds=120):
    """Writes its own process id to `pid_file(task id)`, then sleeps."""
    with open(pid_file(self.request.id), "w") as handle:
        handle.write(str(os.getpid()))
    time.sleep(seconds)
    return seconds


@app.task(bind=True, name="e2e.chatty")
@celery_manager.track()
def chatty(self, lines=30):
    """Writes `lines` numbered log lines and returns the count."""
    for i in range(lines):
        _log.info("e2e line %d", i)
    return lines


@app.task(bind=True, name="e2e.store_connection_id")
@celery_manager.track()
def store_connection_id(self, hold=2.0):
    """Returns `"<os pid>:<database connection id>"` for the store connection
    this child process uses, after holding so two tasks overlap."""
    sessions = session_factory_for(app)
    with sessions() as session:
        dialect = session.get_bind().dialect.name
        sql = _CONNECTION_ID_SQL.get(dialect)
        connection_id = session.execute(text(sql)).scalar() if sql else None
    time.sleep(hold)
    return f"{os.getpid()}:{connection_id}"


@app.task(bind=True, name="e2e.timed", time_limit=30)
@celery_manager.track()
def timed(self, seconds=3):
    """Sleeps for `seconds` under a hard 30 s limit, so a task blocked by the
    store fails the test instead of hanging the job."""
    time.sleep(seconds)
    return seconds
