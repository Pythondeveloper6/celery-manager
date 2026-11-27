"""The per-minute rollup of finished runs: writers, readers and backfill."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

import pytest
from celery import Celery

from celery_manager import cli
from celery_manager.config import CeleryManagerConfig
from celery_manager.control.analytics import overview
from celery_manager.db.models import AppSetting, TaskRun, TaskRunRollup
from celery_manager.db.rollup import (
    COVERED_FROM_KEY,
    LIVE_FROM_KEY,
    RollupNotEnabled,
    backfill,
    histogram_percentile,
    minute,
)
from celery_manager.db.runs import commit_with_deadlock_retry
from celery_manager.db.session import get_session_factory, init_db
from celery_manager.decorator import _upsert_task_run
from celery_manager.events.listener import upsert_task_run


def _sessions(tmp_path, *, live_from=None):
    config = CeleryManagerConfig(celery_app=Celery("t"), db_url=f"sqlite:///{tmp_path / 'r.db'}", secret_key="s")
    engine = init_db(config)
    factory = get_session_factory(engine)
    if live_from is not None:
        _set_markers(factory, live_from)
    return factory


def _set_markers(factory, live_from, covered_from=None):
    with factory() as s:
        for key, value in ((LIVE_FROM_KEY, live_from), (COVERED_FROM_KEY, covered_from or live_from)):
            s.merge(AppSetting(key=key, value=value.isoformat(), updated_at=datetime.now(timezone.utc)))
        s.commit()


def _listen(factory, *events):
    with factory() as s:
        def work():
            for event in events:
                upsert_task_run(s, event)
        commit_with_deadlock_retry(s, work)


def _decorate(factory, task_id, **fields):
    with factory() as s:
        commit_with_deadlock_retry(s, lambda: _upsert_task_run(s, task_id, **fields))


def _rollup(factory):
    with factory() as s:
        totals: dict = {}
        for r in s.query(TaskRunRollup).all():
            if r.runs:
                totals[(r.task_name, r.status)] = totals.get((r.task_name, r.status), 0) + r.runs
        return totals


def _event(kind, uuid, **extra):
    return {"type": kind, "uuid": uuid, "name": "demo.echo",
            "timestamp": datetime.now(timezone.utc).timestamp(), **extra}


def test_migration_records_where_the_rollup_starts(tmp_path):
    factory = _sessions(tmp_path)
    with factory() as s:
        live = datetime.fromisoformat(s.get(AppSetting, LIVE_FROM_KEY).value)
        covered = datetime.fromisoformat(s.get(AppSetting, COVERED_FROM_KEY).value)
    now = datetime.now(timezone.utc)
    assert live == covered
    assert now < live <= now + timedelta(minutes=1)


def test_rollup_counts_each_terminal_transition_once(tmp_path):
    factory = _sessions(tmp_path, live_from=minute(datetime.now(timezone.utc)) - timedelta(hours=1))
    # The listener sees the whole lifecycle, then the decorator reports the
    # same outcome for the same run: one transition, one count.
    _listen(factory, _event("task-sent", "a"), _event("task-started", "a"),
            _event("task-succeeded", "a", runtime=0.3))
    _decorate(factory, "a", task_name="demo.echo", status="succeeded", runtime_seconds=0.3,
              finished_at=datetime.now(timezone.utc))
    _listen(factory, _event("task-succeeded", "a", runtime=0.3))  # a duplicate event
    assert _rollup(factory) == {("demo.echo", "succeeded"): 1}

    # A decorated run whose outcome lands before any event: the seed row is
    # created and finished in one transaction, and still counted once.
    _decorate(factory, "b", task_name="demo.echo", status="failed", finished_at=datetime.now(timezone.utc))
    _listen(factory, _event("task-failed", "b", exception="boom"))
    assert _rollup(factory) == {("demo.echo", "succeeded"): 1, ("demo.echo", "failed"): 1}

    # Leaving a final status takes the run back off; its next outcome counts.
    _listen(factory, _event("task-retried", "b"))
    assert _rollup(factory) == {("demo.echo", "succeeded"): 1}
    _listen(factory, _event("task-started", "b"), _event("task-succeeded", "b", runtime=1.5))
    assert _rollup(factory) == {("demo.echo", "succeeded"): 2}

    with factory() as s:
        row = s.query(TaskRunRollup).filter_by(status="succeeded").one()
        assert sum(json.loads(row.runtime_buckets)) == 2
        assert row.runtime_sum == pytest.approx(1.8)
        stored = s.query(TaskRun.status).order_by(TaskRun.task_id).all()
    assert [r[0] for r in stored] == ["succeeded", "succeeded"]


def test_batched_events_update_each_minute_row_once(tmp_path):
    factory = _sessions(tmp_path, live_from=minute(datetime.now(timezone.utc)) - timedelta(hours=1))
    events = []
    for i in range(20):
        events += [_event("task-started", f"t{i}"), _event("task-succeeded", f"t{i}", runtime=0.05)]
    _listen(factory, *events)
    assert _rollup(factory) == {("demo.echo", "succeeded"): 20}


def test_buckets_before_live_from_are_left_to_the_backfill(tmp_path):
    factory = _sessions(tmp_path, live_from=minute(datetime.now(timezone.utc)) + timedelta(hours=1))
    _listen(factory, _event("task-succeeded", "late"))
    assert _rollup(factory) == {}


def test_no_marker_means_no_rollup_writes(tmp_path):
    factory = _sessions(tmp_path)
    with factory() as s:
        s.query(AppSetting).filter(AppSetting.key.in_((LIVE_FROM_KEY, COVERED_FROM_KEY))).delete()
        s.commit()
    # A different engine, so the per-engine cache starts empty.
    other = get_session_factory(init_db(CeleryManagerConfig(
        celery_app=Celery("t"), db_url=f"sqlite:///{tmp_path / 'r.db'}", secret_key="s")))
    _listen(other, _event("task-succeeded", "x"))
    assert _rollup(other) == {}


def test_backfill_rebuilds_the_window_and_is_idempotent(tmp_path):
    now = datetime.now(timezone.utc)
    live = minute(now)
    factory = _sessions(tmp_path, live_from=live)
    with factory() as s:
        for i in range(3):
            s.add(TaskRun(task_id=f"old{i}", task_name="demo.old", status="succeeded", runtime_seconds=2.0,
                          finished_at=now - timedelta(days=2, minutes=i)))
        s.add(TaskRun(task_id="f", task_name="demo.old", status="failed", finished_at=now - timedelta(days=1)))
        s.add(TaskRun(task_id="ancient", task_name="demo.old", status="succeeded",
                      finished_at=now - timedelta(days=40)))
        s.add(TaskRun(task_id="open", task_name="demo.old", status="started"))
        s.commit()
    with factory() as s:
        first = backfill(s, days=30, now=now)
    with factory() as s:
        second = backfill(s, days=30, now=now)
        covered = datetime.fromisoformat(s.get(AppSetting, COVERED_FROM_KEY).value)
    assert first["runs"] == second["runs"] == 4
    assert first["rows"] == second["rows"]
    assert _rollup(factory) == {("demo.old", "succeeded"): 3, ("demo.old", "failed"): 1}
    assert covered == minute(now - timedelta(days=30))


def test_backfill_refuses_without_the_marker(tmp_path):
    factory = _sessions(tmp_path)
    with factory() as s:
        s.query(AppSetting).filter(AppSetting.key == LIVE_FROM_KEY).delete()
        s.commit()
        with pytest.raises(RollupNotEnabled):
            backfill(s, days=1)


def test_rollup_backfill_cli(tmp_path, capsys):
    url = f"sqlite:///{tmp_path / 'r.db'}"
    factory = _sessions(tmp_path)
    with factory() as s:
        s.add(TaskRun(task_id="x", task_name="demo.cli", status="succeeded",
                      finished_at=datetime.now(timezone.utc) - timedelta(hours=2)))
        s.commit()
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["rollup-backfill", "--db-url", url, "--days", "3"])
    assert exit_info.value.code == 0
    assert "from 1 finished run(s)" in capsys.readouterr().out
    assert _rollup(factory) == {("demo.cli", "succeeded"): 1}


def test_overview_reads_the_rollup_once_it_covers_the_range(tmp_path):
    now = datetime.now(timezone.utc)
    factory = _sessions(tmp_path)
    _set_markers(factory, minute(now) - timedelta(days=2))
    with factory() as s:
        s.add_all([
            TaskRunRollup(bucket_start=minute(now) - timedelta(minutes=30), task_name="demo.r", status="succeeded",
                          runs=8, runtime_sum=4.0, runtime_buckets=json.dumps([0, 8] + [0] * 10)),
            TaskRunRollup(bucket_start=minute(now) - timedelta(minutes=20), task_name="demo.r", status="failed",
                          runs=2, runtime_sum=0.2, runtime_buckets=json.dumps([2] + [0] * 11)),
        ])
        s.add(TaskRun(task_id="q", task_name="demo.r", status="started", started_at=now - timedelta(minutes=5)))
        s.commit()
        result = overview(s, "24h", now=now)
    assert result["source"] == "rollup"
    assert result["totals"]["by_status"] == {"succeeded": 8, "failed": 2, "started": 1}
    assert result["totals"]["success_rate"] == 0.8
    assert 0.1 < result["totals"]["runtime_p50"] <= 0.5
    assert result["top_by_volume"][0]["task_name"] == "demo.r"


def test_histogram_percentile_interpolates_inside_a_bucket():
    counts = [0, 10] + [0] * 10
    assert histogram_percentile(counts, 50) == pytest.approx(0.3)
    assert histogram_percentile([0] * 12, 50) is None
    assert histogram_percentile([0] * 11 + [3], 99) == 3600.0
