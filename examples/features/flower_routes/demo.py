"""Flower-shaped write routes accept the query string, a form body or JSON.

    python demo.py

Scripts written for Flower send `terminate=true&signal=SIGTERM` as a form
body (`requests.post(url, data={...})`), some as JSON, some in the query
string. celery-manager reads all three, the query string first, and audits
what it did. Runs in-process with FastAPI's TestClient (needs `httpx`);
revokes go to Celery's in-memory transport, so no broker is needed.
"""
import json
import os
from datetime import datetime, timezone

from celery import Celery
from fastapi.testclient import TestClient

from celery_manager import CeleryManagerConfig
from celery_manager.api.app import create_app
from celery_manager.auth.users import create_user, get_user_role

DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///flower_routes.db")
BROKER_URL = os.environ.get("CM_EXAMPLE_BROKER_URL", "memory://")

app = Celery("shop", broker=BROKER_URL)

config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    secret_key="local-example-secret-change-me-0123456789",
    cookie_secure=False,
)


def main():
    from celery_manager.db.models import AuditLog, TaskRun

    api, sessions = create_app(config)
    stamp = datetime.now(timezone.utc).strftime("%H%M%S%f")
    ids = [f"run-{n}-{stamp}" for n in range(5)]
    with sessions() as session:
        for name, role in (("ops", "operator"), ("admin", "admin")):
            if get_user_role(session, name) is None:
                create_user(session, name, f"{name}-password", role=role)
        for task_id in ids:
            session.add(TaskRun(task_id=task_id, task_name="reports.daily", status="started", source="celery"))
        session.commit()

    ops = TestClient(api, base_url="http://127.0.0.1")
    ops.post("/api/auth/login", json={"username": "ops", "password": "ops-password"})

    def revoke(label, task_id, **request):
        response = ops.post(f"/api/flower/task/revoke/{task_id}", **request)
        print(f"{label:48} -> {response.status_code} {response.json()}")

    revoke("form body terminate=true&signal=sigterm", ids[0], data={"terminate": "true", "signal": "sigterm"})
    revoke("JSON body {terminate: true}", ids[1], json={"terminate": True})
    revoke("query string wins over the body", ids[2], params={"terminate": "false"}, data={"terminate": "true"})
    revoke("a plain-text body is ignored (plain revoke)", ids[3], content="terminate=true",
           headers={"Content-Type": "text/plain"})
    revoke("SIGKILL needs admin, however it is spelled", ids[4], data={"terminate": "1", "signal": "sigkill"})
    revoke("an invalid value is a 400", ids[4], data={"terminate": "maybe"})

    print("\naudit log:")
    with sessions() as session:
        for entry in session.query(AuditLog).filter(AuditLog.target_id.in_(ids)).order_by(AuditLog.id):
            print(f"  {entry.username} {entry.action} {entry.target_id[:5]} {json.loads(entry.details or '{}')}")


if __name__ == "__main__":
    main()
