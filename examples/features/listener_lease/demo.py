"""Two events listeners sharing one lease, and the listener health probe.

    celery-manager migrate --db-url sqlite:///listener_lease.db
    celery-manager events --config demo:config --health-port 8081     # terminal 1
    celery-manager events --config demo:config --health-port 8082     # terminal 2
    python demo.py                                                    # health report

With the default `memory://` broker each listener has a private in-process
broker, so no events arrive: enough to see the lease, `quiet` and `standby`.
Set CM_EXAMPLE_BROKER_URL to a real broker to capture a worker's events.
"""
import json
import os

from celery import Celery

from celery_manager import CeleryManagerConfig

DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///listener_lease.db")
BROKER_URL = os.environ.get("CM_EXAMPLE_BROKER_URL", "memory://")

app = Celery("shop", broker=BROKER_URL)

config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    secret_key="local-example-secret-change-me-0123456789",
    cookie_secure=False,
    # One lease row in app_settings: only the holder captures events and runs
    # the queue sampler, reconciler, snapshot collector and housekeeping.
    # None (default): every listener captures. Short here so a takeover is quick.
    listener_lease_seconds=10,
    # Events are committed together: 200 buffered or the oldest 250 ms old.
    event_batch_size=200,
    event_flush_ms=250,
)


def main():
    from fastapi.testclient import TestClient

    from celery_manager.api.app import create_app
    from celery_manager.auth.users import create_user, get_user_role

    api, sessions = create_app(config)
    with sessions() as session:
        if get_user_role(session, "admin") is None:
            create_user(session, "admin", "admin-password", role="admin")
    client = TestClient(api, base_url="http://127.0.0.1")
    client.post("/api/auth/login", json={"username": "admin", "password": "admin-password"})
    report = client.get("/api/health/listener").json()
    print(json.dumps({key: report.get(key) for key in ("state", "leader", "instance_id")}, indent=2))
    for instance in report.get("instances", []):
        print(f"  {instance['instance_id']:40} {instance['state']:8} leader={instance['leader']}")


if __name__ == "__main__":
    main()
