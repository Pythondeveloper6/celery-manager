"""Per-task redaction rules in configuration.

    python demo.py                                         # run the walkthrough
    celery-manager redact-history --config demo:config --dry-run

Every process that writes a run (the events listener, the reconciler, the
publish hook, the decorator) reads `redact_tasks`, so a rule here protects a
queued or delayed run before any worker has seen it.
"""
import json
import logging
import os

from celery import Celery

import celery_manager
from celery_manager import CeleryManagerConfig

DB_URL = os.environ.get("CM_EXAMPLE_DB_URL", "sqlite:///redaction.db")

# No broker is contacted: the walkthrough runs tasks in-process with .apply().
app = Celery("shop", broker="memory://")

config = CeleryManagerConfig(
    celery_app=app,
    db_url=DB_URL,
    secret_key="local-example-secret-change-me-0123456789",
    cookie_secure=False,
    redact_tasks={
        # Card details and the charge receipt are never stored.
        "billing.*": {"kwargs": ("card", "customer.email"), "result": True},
        # Nothing of the call is stored: [] and {} with args_redacted.
        "reports.export": {"store_args": False},
        # An empty rule marks the task as known, so redact_unknown_tasks
        # below leaves its arguments readable.
        "shop.add_to_cart": {},
    },
    # Any task name without a rule gets placeholders for every value.
    redact_unknown_tasks="all",
    # Viewers see that a result or an error exists, not what it says.
    result_view_role="operator",
    exception_view_role="operator",
    # Captured log lines are scrubbed of credentials (the default).
    log_scrub=True,
)
celery_manager.setup(config)

log = logging.getLogger("shop")


@app.task(bind=True, name="billing.charge")
@celery_manager.track()
def charge(self, order_id, card=None, customer=None):
    log.warning("charging order %s with token=sk-live-123 for %s", order_id, customer["email"])
    return {"receipt": f"r-{order_id}", "last4": card[-4:]}


@app.task(bind=True, name="reports.export")
@celery_manager.track()
def export(self, tenant, since):
    return f"exported {tenant} since {since}"


@app.task(bind=True, name="shop.add_to_cart")
@celery_manager.track()
def add_to_cart(self, cart_id, sku):
    return cart_id


def _session_factory():
    from celery_manager.db.session import get_session_factory, init_db
    return get_session_factory(init_db(config))


def main():
    from celery_manager.control.retention import redact_history
    from celery_manager.db.models import TaskRun
    from celery_manager.redaction import redact_fields, view_fields

    sessions = _session_factory()
    charge.apply(args=(1001,), kwargs={"card": "4111111111111111", "customer": {"email": "ana@example.test", "tier": "gold"}})
    export.apply(args=("acme", "2026-01-01"))
    add_to_cart.apply(args=(7, "sku-42"))

    print("== Stored rows")
    with sessions() as session:
        for run in session.query(TaskRun).order_by(TaskRun.id):
            print(f"{run.task_name:18} args={run.args} kwargs={run.kwargs} result={run.result_repr} "
                  f"args_redacted={run.args_redacted}")
            if run.log_output:
                print(f"{'':18} log: {run.log_output.strip()}")

    print("\n== A task name with no rule (what the listener stores for it)")
    print(redact_fields(config, "legacy.sync", {"args": json.dumps(["alice", 3]), "kwargs": json.dumps({"note": "x"})}))

    print("\n== What each role sees of a stored result and error")
    for role in ("viewer", "operator"):
        view = view_fields(config, role, "[]", "{}", "Traceback ...", result="42", exception="ValueError('bad')")
        print(role, {k: view[k] for k in ("result", "exception", "result_restricted", "exception_restricted")})

    print("\n== redact-history: a row stored before the rules existed")
    with sessions() as session:
        session.add(TaskRun(task_id="old-1", task_name="billing.refund", status="succeeded",
                            args="[]", kwargs=json.dumps({"card": "5500000000000004"}), result_repr="'refunded'"))
        session.commit()
        print("dry run:", redact_history(session, config, dry_run=True))
        print("applied:", redact_history(session, config))
        old = session.query(TaskRun).filter_by(task_id="old-1").one()
        print("now stored:", old.kwargs, old.result_repr)


if __name__ == "__main__":
    main()
