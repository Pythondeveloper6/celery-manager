"""A Flask app that mounts the dashboard in snapshot mode.

    python app.py                    # in-process walkthrough with Flask's test client
    flask --app app run --port 5000  # serve it; the dashboard is under /ops/

With `inspect_source="snapshot"` the Workers and Queues pages, the delayed
task list, unacknowledged messages, broker health, rate limits and the
Flower-shaped queue lengths are read from snapshots that `celery-manager
events` stores every `inspect_snapshot_seconds`. No dashboard GET opens a
broker connection, so a synchronous WSGI worker never waits on the broker.
"""
import os

from a2wsgi import ASGIMiddleware
from celery import Celery
from flask import Flask
from werkzeug.middleware.dispatcher import DispatcherMiddleware

from celery_manager import CeleryManagerConfig
from celery_manager.api.app import create_app

DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///snapshot_embed.db")
BROKER_URL = os.environ.get("CM_EXAMPLE_BROKER_URL", "memory://")

celery_app = Celery("shop", broker=BROKER_URL)

config = CeleryManagerConfig(
    celery_app=celery_app,
    db_url=DB_URL,
    secret_key="local-example-secret-change-me-0123456789",
    cookie_secure=False,
    inspect_source="snapshot",
    inspect_snapshot_seconds=10,   # workers and queues; the slower sources every 3x
    live_stream="poll",            # no long-lived SSE through WSGI
)

app = Flask(__name__)
dashboard, sessions = create_app(config)
app.wsgi_app = DispatcherMiddleware(app.wsgi_app, {"/ops": ASGIMiddleware(dashboard)})


@app.get("/")
def home():
    return '<a href="/ops/">Background jobs</a>'


def main():
    from celery_manager.auth.users import create_user, get_user_role
    from celery_manager.control.snapshots import collect_once

    with sessions() as session:
        if get_user_role(session, "admin") is None:
            create_user(session, "admin", "admin-password", role="admin")
    client = app.test_client()
    client.post("/ops/api/auth/login", json={"username": "admin", "password": "admin-password"})

    def show(label):
        print(label)
        for path, stamp in (("/ops/api/workers", "inspected_at"), ("/ops/api/queues", "snapshot_at"),
                            ("/ops/api/broker/health", "snapshot_at"), ("/ops/api/flower/queues/length", "snapshot_at")):
            body = client.get(path).get_json()
            print(f"  GET {path:32} {stamp}={body.get(stamp)}")

    show("Before the listener has stored anything:")
    # What `celery-manager events --config app:config` does every interval.
    collect_once(config, sessions)
    show("After one collection:")


if __name__ == "__main__":
    main()
