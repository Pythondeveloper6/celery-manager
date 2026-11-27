"""API token lifecycle: create with expiry, scopes and a task allow-list, use,
rotate with an overlap window, revoke.

    python demo.py

Runs the dashboard API in-process with FastAPI's TestClient (needs `httpx`,
part of the `dev` extra), against a SQLite file. Starting a task publishes to
Celery's in-memory transport, so no broker is needed.
"""
import os
from datetime import datetime, timedelta, timezone

from celery import Celery
from fastapi.testclient import TestClient

from celery_manager import CeleryManagerConfig
from celery_manager.api.app import create_app
from celery_manager.auth.users import create_user, get_user_role

DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///api_tokens.db")

app = Celery("shop", broker="memory://")


@app.task(name="reports.daily")
def daily(day):
    return day


@app.task(name="billing.refund_all")
def refund_all():
    return "everything"


config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    secret_key="local-example-secret-change-me-0123456789",
    cookie_secure=False,
    # Every token must expire within 30 days and hold at most `operator`.
    api_token_max_days=30,
    api_token_max_role="operator",
)


def show(label, response):
    body = response.json()
    detail = body.get("detail", "") if isinstance(body, dict) else ""
    print(f"{label:55} -> {response.status_code} {detail}")
    return body


def main():
    api, sessions = create_app(config)
    with sessions() as session:
        if get_user_role(session, "admin") is None:
            create_user(session, "admin", "admin-password", role="admin")

    admin = TestClient(api, base_url="http://127.0.0.1")
    admin.post("/api/auth/login", json={"username": "admin", "password": "admin-password"})
    for row in admin.get("/api/tokens").json()["items"]:  # a clean slate on re-runs
        if row["revoked_at"] is None:
            admin.delete(f"/api/tokens/{row['id']}")

    soon = (datetime.now(timezone.utc) + timedelta(days=7)).isoformat()
    print("== Create")
    show("no expires_at", admin.post("/api/tokens", json={"name": "ci-a", "role": "operator"}))
    show("expiry past api_token_max_days", admin.post("/api/tokens", json={
        "name": "ci-b", "role": "operator", "expires_at": (datetime.now(timezone.utc) + timedelta(days=60)).isoformat()}))
    show("role above api_token_max_role", admin.post("/api/tokens", json={"name": "ci-c", "role": "admin", "expires_at": soon}))
    name = f"reports-ci-{datetime.now(timezone.utc):%H%M%S}"
    made = show("operator, scopes tasks:start + tasks:read, reports.*", admin.post("/api/tokens", json={
        "name": name, "role": "operator", "expires_at": soon,
        "scopes": ["tasks:start", "tasks:read"], "allowed_tasks": ["reports.*"]}))
    token_id, first = made["id"], made["token"]
    print(f"   token shown once: {first[:8]}...  scopes={made['scopes']} allowed_tasks={made['allowed_tasks']}")

    script = TestClient(api, base_url="http://127.0.0.1")
    bearer = {"Authorization": f"Bearer {first}"}
    print("\n== Use")
    show("GET /api/whoami", script.get("/api/whoami", headers=bearer))
    show("start reports.daily (allowed)", script.post("/api/tasks/start", headers=bearer,
                                                      json={"task_name": "reports.daily", "args": ["2026-11-01"]}))
    show("start billing.refund_all (not in allowed_tasks)", script.post("/api/tasks/start", headers=bearer,
                                                                       json={"task_name": "billing.refund_all"}))
    show("cancel a run (scope tasks:cancel missing)", script.post("/api/tasks/some-id/cancel", headers=bearer))
    show("GET /api/tokens (tokens cannot manage tokens)", script.get("/api/tokens", headers=bearer))

    print("\n== Rotate")
    rotated = show("POST /api/tokens/{id}/rotate overlap 600 s", admin.post(
        f"/api/tokens/{token_id}/rotate", json={"overlap_seconds": 600}))
    second = rotated["token"]
    print(f"   previous secret valid until {rotated['previous_valid_until']}")
    show("old secret, inside the overlap", script.get("/api/whoami", headers=bearer))
    show("new secret", script.get("/api/whoami", headers={"Authorization": f"Bearer {second}"}))

    print("\n== Revoke")
    show("DELETE /api/tokens/{id}", admin.delete(f"/api/tokens/{token_id}"))
    show("new secret after revoke", script.get("/api/whoami", headers={"Authorization": f"Bearer {second}"}))


if __name__ == "__main__":
    main()
