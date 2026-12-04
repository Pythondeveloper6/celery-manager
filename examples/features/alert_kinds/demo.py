"""The retry_rate, external_error_rate and external_latency alert kinds.

    python demo.py                                  # seed history, judge every rule once
    celery-manager alerts --config demo:config --once

The demo seeds the history these kinds read (finished runs with retried
attempts, outbound call rows), creates the rules through the REST API and
runs the evaluator once, printing each message instead of posting it.
"""
import os
from datetime import datetime, timedelta, timezone

from celery import Celery

from celery_manager import CeleryManagerConfig

DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///alert_kinds.db")
BROKER_URL = os.environ.get("CM_EXAMPLE_BROKER_URL", "memory://")

app = Celery("shop", broker=BROKER_URL)

config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    secret_key="local-example-secret-change-me-0123456789",
    cookie_secure=False,
    dashboard_url="https://ops.example.test/celery/",  # messages link to the page
)

RULES = [
    {"name": "billing retries", "kind": "retry_rate", "target": "billing.*",
     "params": {"window_minutes": 15, "threshold": 0.2, "min_runs": 10}},
    {"name": "payments API errors", "kind": "external_error_rate", "target": "https://*.example.test",
     "params": {"window_minutes": 15, "threshold": 0.1, "min_calls": 20}},
    {"name": "payments API latency", "kind": "external_latency", "target": "https://payments.example.test",
     "params": {"window_minutes": 15, "p95_ms": 2000, "min_calls": 20}},
]


def seed(session, now):
    from celery_manager.db.external import ExternalCall
    from celery_manager.db.models import TaskRun
    from celery_manager.db.run_control import TaskRunAttempt

    stamp = now.strftime("%H%M%S%f")
    for i in range(12):  # 12 finished runs, 4 of them retried once
        task_id = f"charge-{i}-{stamp}"
        at = now - timedelta(minutes=5)
        session.add(TaskRun(task_id=task_id, task_name="billing.charge", status="succeeded", source="celery",
                            started_at=at, finished_at=at + timedelta(seconds=2), retry_count=1 if i < 4 else 0))
        if i < 4:
            session.add(TaskRunAttempt(task_id=task_id, attempt=0, status="retried", started_at=at,
                                       finished_at=at + timedelta(seconds=1)))
    for i in range(30):  # 30 calls: 6 answered 503, p95 above two seconds
        failed = i < 6
        session.add(ExternalCall(task_id=f"charge-{i % 12}-{stamp}", kind="http", target="https://payments.example.test",
                                 method="POST", status=503 if failed else 200, duration_ms=2600.0 if i % 3 == 0 else 300.0,
                                 at=now - timedelta(minutes=3)))
    session.commit()


def main():
    from fastapi.testclient import TestClient

    from celery_manager.alerts import evaluate_once
    from celery_manager.api.app import create_app
    from celery_manager.auth.users import create_user, get_user_role

    api, sessions = create_app(config)
    with sessions() as session:
        if get_user_role(session, "admin") is None:
            create_user(session, "admin", "admin-password", role="admin")
        seed(session, datetime.now(timezone.utc))
    admin = TestClient(api, base_url="http://127.0.0.1")
    admin.post("/api/auth/login", json={"username": "admin", "password": "admin-password"})

    channels = {c["name"]: c for c in admin.get("/api/alerts/channels").json()["channels"]}
    channel = channels.get("ops webhook") or admin.post("/api/alerts/channels", json={
        "name": "ops webhook", "kind": "webhook", "config": {"url": "https://hooks.example.test/ops"}}).json()
    existing = {r["name"] for r in admin.get("/api/alerts/rules").json()["rules"]}
    for rule in RULES:
        if rule["name"] not in existing:
            response = admin.post("/api/alerts/rules", json={**rule, "channel_ids": [channel["id"]],
                                                            "quiet_period_minutes": 0})
            print(f"created {rule['kind']:20} -> {response.status_code} params={response.json().get('params')}")

    def print_webhook(channel_config, message, cfg):
        print(f"\n[webhook] {message.event}: {message.summary}\n          {message.url}\n          {message.details}")

    sent = evaluate_once(sessions, app, config, senders={"webhook": print_webhook})
    print(f"\n{len(sent)} message(s) sent")
    for rule in admin.get("/api/alerts/rules").json()["rules"]:
        print(f"  {rule['name']:22} state={rule['state']:8} firing_keys={rule['firing_keys']} "
              f"error={rule['last_check_error']}")


if __name__ == "__main__":
    main()
