"""The telemetry breaker, timeout options and the decorator behind a failing database."""
from __future__ import annotations

import pytest
from celery import Celery
from sqlalchemy import create_engine

from celery_manager import telemetry
from celery_manager.config import CeleryManagerConfig
from celery_manager.decorator import configure, track


@pytest.fixture(autouse=True)
def _fresh_breakers():
    # Breakers are keyed by id(config); a recycled id must not inherit an open breaker.
    telemetry._breakers.clear()
    yield
    telemetry._breakers.clear()


def _eager_app(name):
    app = Celery(name, broker="memory://", backend="cache+memory://",
                 task_cls="celery_manager.task:TrackedTask")
    app.conf.task_always_eager = True
    return app


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


# --- 1. telemetry breaker -------------------------------------------------

def test_breaker_opens_after_failures_probes_once_and_closes_on_success():
    clock = FakeClock()
    breaker = telemetry.Breaker(failures=3, seconds=30, clock=clock)
    for _ in range(3):
        assert breaker.allow()
        breaker.record(False)
    assert breaker.open
    assert breaker.allow() is False and breaker.skipped == 1
    clock.now = 29.9
    assert breaker.allow() is False
    clock.now = 30.0
    assert breaker.allow() is True  # the probe
    assert breaker.allow() is False  # one probe per period
    breaker.record(True)
    assert not breaker.open and breaker.allow()


# --- 2. timeout options ---------------------------------------------------

def test_timeout_options_per_driver():
    assert telemetry.timeout_options("sqlite:///x.db", None) == {}
    sqlite = telemetry.timeout_options("sqlite:///x.db", 5)
    assert sqlite == {"pool_timeout": 5, "connect_args": {"timeout": 5}}
    pg = telemetry.timeout_options("postgresql+psycopg://u@db/app", 5)
    assert pg["pool_timeout"] == 5
    assert "statement_timeout=5000" in pg["connect_args"]["options"]


# --- 3 and 4. decorator behind a failing database -------------------------

def _broken_sessions():
    raise RuntimeError("monitoring database unreachable")


def test_tracked_task_still_returns_result_and_breaker_opens_after_three_runs():
    app = _eager_app("breaker-runs")
    config = CeleryManagerConfig(celery_app=app, db_url="sqlite:///:memory:")
    configure(_broken_sessions, config=config)

    @app.task(name="shop.tasks.sync_orders", bind=True)
    @track()
    def sync_orders(self, value):
        return value * 2

    for n in range(3):
        assert sync_orders.apply(args=[n], task_id=f"breaker-run-{n}").result == n * 2
    assert telemetry.breaker_for(config).open


def test_skip_scheduled_runs_manual_calls_when_the_check_fails():
    app = _eager_app("skip-scheduled-manual")
    config = CeleryManagerConfig(
        celery_app=app, db_url="sqlite:///:memory:", control_check_on_failure="skip_scheduled"
    )
    configure(_broken_sessions, config=config)
    ran = []

    @app.task(name="shop.tasks.sync_inventory", bind=True)
    @track()
    def sync_inventory(self):
        ran.append(True)
        return "done"

    # A call that is not a beat firing is never skipped on a failed check.
    assert sync_inventory.apply(task_id="skip-scheduled-1").result == "done"
    assert ran == [True]


def test_legacy_skip_value_warns_and_maps_to_skip_scheduled():
    import warnings

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        config = CeleryManagerConfig(
            celery_app=_eager_app("legacy-skip"), db_url="sqlite:///:memory:", control_check_on_failure="skip"
        )
    assert config.control_check_on_failure == "skip_scheduled"
    assert any(issubclass(w.category, DeprecationWarning) for w in caught)


def test_unknown_control_check_policy_is_rejected():
    import pytest

    with pytest.raises(ValueError):
        CeleryManagerConfig(
            celery_app=_eager_app("bad-policy"), db_url="sqlite:///:memory:", control_check_on_failure="ignore"
        )


def _stamp():
    at = "2026-01-02T03:00:00+00:00"
    return {"cm_schedule": "hourly", "cm_occurrence": at, "cm_sent_at": at}


def test_skip_scheduled_skips_beat_firings_when_the_check_fails():
    app = _eager_app("skip-scheduled-beat")
    config = CeleryManagerConfig(
        celery_app=app, db_url="sqlite:///:memory:", control_check_on_failure="skip_scheduled"
    )
    configure(_broken_sessions, config=config)
    ran = []

    @app.task(name="shop.tasks.nightly_export", bind=True)
    @track()
    def nightly_export(self):
        ran.append(True)

    nightly_export.apply(task_id="skip-beat-1", headers=_stamp())
    assert ran == []


def test_deferred_skipped_rows_are_written_after_recovery(tmp_path):
    from celery_manager.db.models import Base, TaskRun
    from celery_manager.db.session import get_session_factory

    app = _eager_app("skip-deferred")
    url = f"sqlite:///{tmp_path}/deferred.db"
    config = CeleryManagerConfig(celery_app=app, db_url=url, control_check_on_failure="skip_scheduled")
    engine = create_engine(url)
    Base.metadata.create_all(engine)
    sessions = get_session_factory(engine)
    up = []
    configure(lambda: sessions() if up else _broken_sessions(), config=config)

    @app.task(name="shop.tasks.nightly_report", bind=True)
    @track()
    def nightly_report(self):
        return "done"

    nightly_report.apply(task_id="deferred-1", headers=_stamp())
    up.append(True)
    telemetry._breakers.clear()
    nightly_report.apply(task_id="deferred-2")

    with sessions() as session:
        row = session.query(TaskRun).filter(TaskRun.task_id == "deferred-1").one()
        assert (row.status, row.skip_reason) == ("skipped", "control check unavailable")


def test_retry_policy_requeues_the_message():
    app = _eager_app("retry-policy")
    config = CeleryManagerConfig(
        celery_app=app, db_url="sqlite:///:memory:", control_check_on_failure="retry",
        control_check_retry_seconds=0, control_check_max_retries=2,
    )
    configure(_broken_sessions, config=config)
    attempts = []

    @app.task(name="shop.tasks.charge", bind=True)
    @track()
    def charge(self):
        attempts.append(self.request.retries)

    charge.apply(task_id="retry-policy-1")
    # Requeued until the cap, then run (fail open), exactly once.
    assert attempts == [2]
