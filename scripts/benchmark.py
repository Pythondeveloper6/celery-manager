"""Measure celery-manager's own overhead on your hardware and database.

    python scripts/benchmark.py                       # SQLite in a temp dir
    python scripts/benchmark.py --db-url postgresql+psycopg://... --history-runs 5000000

Two numbers matter when deciding whether celery-manager can keep up:

* listener: how many Celery task events per second the events listener can
  store (each task produces 3-4 events: received, started, succeeded/failed).
* metrics: the duration of an uncached scrape after backfilling rollups.
* dashboard: the latency of the API calls the dashboard makes most often,
  against a seeded history.

The figures depend on the database far more than on celery-manager; run this
against the database you plan to use. Nothing here talks to a broker.
"""
from __future__ import annotations

import argparse
import json
import math
import statistics
import tempfile
import time
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path


def _listener(config, session_factory, events: int) -> dict:
    from celery_manager.db.runs import commit_with_deadlock_retry
    from celery_manager.events.listener import upsert_task_run

    tasks = max(1, events // 3)
    now = time.time() - tasks
    stream = []
    for i in range(tasks):
        task_id = str(uuid.uuid4())
        stream += [
            {"type": "task-received", "uuid": task_id, "name": "bench.task", "args": "[1]", "kwargs": "{}",
             "timestamp": now + i, "hostname": "worker@bench", "routing_key": "default"},
            {"type": "task-started", "uuid": task_id, "timestamp": now + i + 0.01, "hostname": "worker@bench"},
            {"type": "task-succeeded", "uuid": task_id, "timestamp": now + i + 0.05, "runtime": 0.04,
             "result": "'ok'", "hostname": "worker@bench"},
        ]
    started = time.perf_counter()
    for offset in range(0, len(stream), config.event_batch_size):
        batch = stream[offset:offset + config.event_batch_size]
        with session_factory() as session:
            def write_batch(batch=batch):
                for event in batch:
                    upsert_task_run(session, event, config)

            commit_with_deadlock_retry(session, write_batch)
    elapsed = time.perf_counter() - started
    return {"events": len(stream), "seconds": round(elapsed, 3), "events_per_second": round(len(stream) / elapsed)}


def _seed_history(session, count: int) -> None:
    from sqlalchemy import insert

    from celery_manager.db.models import TaskRun

    # Finish before the first live rollup bucket so backfill owns these rows.
    end = datetime.now(timezone.utc) - timedelta(minutes=2)
    batch_size = 1000
    for offset in range(0, count, batch_size):
        rows = []
        for i in range(offset, min(offset + batch_size, count)):
            finished = end - timedelta(seconds=i % 86400)
            rows.append({
                "task_id": f"benchmark-{i}", "task_name": f"bench.history.{i % 40}",
                "status": "failed" if i % 23 == 0 else "succeeded",
                "queue": "default", "started_at": finished - timedelta(seconds=0.1),
                "finished_at": finished, "runtime_seconds": 0.1,
            })
        session.execute(insert(TaskRun), rows)
        session.commit()


def _dashboard(config, requests: int) -> dict:
    from fastapi.testclient import TestClient

    from celery_manager.api.app import create_app
    from celery_manager.demo import DEMO_USER

    app, _ = create_app(config)
    client = TestClient(app, base_url="https://bench")
    login = client.post("/api/auth/login", json={"username": DEMO_USER, "password": config._bench_password})
    login.raise_for_status()
    results = {}
    for path in ("/api/tasks?limit=50", "/api/tasks?q=sync&limit=50", "/api/analytics/overview", "/api/analytics/failures"):
        timings = []
        for _ in range(requests):
            started = time.perf_counter()
            response = client.get(path)
            timings.append((time.perf_counter() - started) * 1000)
            response.raise_for_status()
        timings.sort()
        results[path] = {"p50_ms": round(statistics.median(timings), 1),
                         "p95_ms": round(timings[math.ceil(len(timings) * 0.95) - 1], 1)}
    return results


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--db-url", help="an empty database; default: SQLite in a temporary directory")
    parser.add_argument("--history-runs", type=int, default=0, help="additional stored runs to seed before measuring")
    parser.add_argument("--events", type=int, default=3000)
    parser.add_argument("--requests", type=int, default=50)
    args = parser.parse_args(argv)
    if args.history_runs < 0 or args.events < 3 or args.requests < 1:
        parser.error("--history-runs must be nonnegative, --events at least 3 and --requests positive")

    import secrets

    from celery_manager.auth.users import create_user
    from celery_manager.config import CeleryManagerConfig
    from celery_manager.db.rollup import backfill
    from celery_manager.db.session import get_session_factory, init_db
    from celery_manager.demo import DEMO_USER, demo_celery_app, seed
    from celery_manager.metrics import MetricsCollector

    db_url = args.db_url or f"sqlite:///{Path(tempfile.mkdtemp(prefix='cm-bench-')) / 'bench.db'}"
    config = CeleryManagerConfig(celery_app=demo_celery_app(), db_url=db_url, secret_key=secrets.token_hex(32))
    engine = init_db(config)
    factory = get_session_factory(engine)
    password = secrets.token_urlsafe(12)
    with factory() as session:
        create_user(session, DEMO_USER, password, role="viewer")
        seeded = seed(session)
        _seed_history(session, args.history_runs)
        # A day more than the demo data spans: seeding millions of rows takes long
        # enough that the oldest would otherwise age out of the window.
        rollup = backfill(session, days=8)
    report = {"db": engine.dialect.name, "seeded_runs": seeded + args.history_runs,
              "backfilled_runs": rollup["runs"], "listener": _listener(config, factory, args.events)}
    collector = MetricsCollector(config, factory)
    started = time.perf_counter()
    scrape = collector.render()
    report["metrics"] = {"uncached_ms": round((time.perf_counter() - started) * 1000, 1),
                         "bytes": len(scrape.encode())}
    config._bench_password = password
    report["dashboard"] = _dashboard(config, args.requests)
    engine.dispose()
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
