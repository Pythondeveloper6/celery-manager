"""End-to-end happy path against real worker, beat, events and dashboard processes."""
import json
import re
import subprocess
import sys
from pathlib import Path

import httpx
import pytest

from tests.e2e.conftest import ROOT, _exe, eventually, mcp_session

pytestmark = pytest.mark.e2e


def _runs(client, **params):
    r = client.get("/api/tasks", params={"limit": 200, **params})
    assert r.status_code == 200, r.text
    return r.json()["items"]


def test_dashboard_serves_spa_and_guards_api(stack, client):
    with httpx.Client(base_url=stack.base_url, timeout=20) as anon:
        r = anon.get("/")
        assert r.status_code == 200
        assert "<div id=" in r.text or "<script" in r.text
        assets = re.findall(r'(?:src|href)="([^"]*?/assets/[^"]+\.js)"', r.text)
        assert assets, r.text[:500]
        src = assets[0]
        js = anon.get(src if src.startswith("http") else "/assets/" + src.split("/assets/", 1)[1])
        assert js.status_code == 200
        assert anon.get("/api/tasks").status_code == 401
    me = client.get("/api/whoami").json()
    assert me["username"] == "admin" and me["role"] == "admin"
    spec = client.get("/openapi.json")
    assert spec.status_code == 200 and "/api/llm/usage" in spec.json()["paths"]


def test_successful_task(client, start_task):
    tid = start_task("demo.add", [2, 3])

    def finished_with_worker():
        response = client.get(f"/api/tasks/{tid}")
        response.raise_for_status()
        run = response.json()
        if run["status"] == "succeeded" and run["worker"] and run["runtime_seconds"] is not None:
            return run

    # Completion can be visible before the listener flushes worker metadata.
    run = eventually(finished_with_worker, message=f"completed run {tid} with worker metadata")
    assert "5" in json.dumps(run)
    row = next(r for r in _runs(client) if r["task_id"] == tid)
    assert row["status"] == "succeeded" and row["runtime_seconds"] is not None


def test_failing_task_failure_groups_and_retry(client, start_task, wait_run):
    tid = start_task("demo.explode")
    run = wait_run(tid, "failed")
    assert "demo failure" in (run["exception"] or "")

    def grouped():
        groups = client.get("/api/analytics/failures").json()["groups"]
        return any(tid in g["task_ids"] for g in groups)
    eventually(grouped, message="failure group")

    r = client.post(f"/api/tasks/{tid}/retry")
    assert r.status_code == 200, r.text
    new_id = r.json()["new_task_id"]
    assert new_id != tid
    new_run = wait_run(new_id, "failed")
    assert new_run["retried_from_id"] == tid
    assert new_id in client.get(f"/api/tasks/{tid}").json()["retried_by"]


def test_progress_and_llm_usage(client, start_task, wait_run):
    pid = start_task("demo.import_rows")
    run = wait_run(pid, "succeeded")
    assert run["progress_total"] == 3 and run["progress_current"] == 3
    assert run["progress_message"]

    lid = start_task("demo.summarize")
    wait_run(lid, "succeeded")

    def usage():
        t = client.get("/api/llm/usage", params={"range": "24h"}).json()["totals"]
        return t if t["calls"] >= 1 else None
    totals = eventually(usage, message="llm usage")
    assert totals["input_tokens"] >= 1200 and totals["output_tokens"] >= 300
    assert totals["cost_usd"] and totals["cost_usd"] > 0
    per_run = client.get(f"/api/llm/runs/{lid}")
    assert per_run.status_code == 200
    assert "example-model" in per_run.text


def test_schedule_fires_and_pause_resume(client):
    def listed():
        return [s for s in client.get("/api/schedules").json() if s["name"] == "heartbeat"]
    eventually(listed, message="schedule listed")

    eventually(lambda: _runs(client, task_name="demo.heartbeat"), timeout=45, message="beat-fired run")
    assert any(r["task_name"] == "demo.heartbeat" for r in _runs(client))

    r = client.post("/api/schedules/heartbeat/pause")
    assert r.status_code == 200 and r.json()["paused"] is True
    assert eventually(lambda: [s for s in client.get("/api/schedules").json()
                               if s["name"] == "heartbeat" and s["paused"]], message="paused")
    r = client.post("/api/schedules/heartbeat/resume")
    assert r.status_code == 200 and r.json()["paused"] is False
    assert [s for s in client.get("/api/schedules").json() if s["name"] == "heartbeat" and not s["paused"]]


def test_workers_and_queues(client):
    workers = client.get("/api/workers").json()["workers"]
    assert any(w["online"] and "demo@" in w["name"] for w in workers)
    queues = client.get("/api/queues").json()
    assert any(q["name"] == "celery" for q in queues["queues"])


def test_alert_channel_and_rule_crud(client):
    ch = client.post("/api/alerts/channels", json={
        "name": "e2e-hook", "kind": "webhook", "config": {"url": "http://127.0.0.1:9/hook"}})
    assert ch.status_code == 201, ch.text
    ch_id = ch.json()["id"]
    rule = client.post("/api/alerts/rules", json={
        "name": "e2e-failures", "kind": "failure_rate", "channel_ids": [ch_id]})
    assert rule.status_code == 201, rule.text
    rule_id = rule.json()["id"]
    assert any(r["id"] == rule_id for r in client.get("/api/alerts/rules").json()["rules"])
    assert any(c["id"] == ch_id for c in client.get("/api/alerts/channels").json()["channels"])
    assert client.delete(f"/api/alerts/rules/{rule_id}").status_code == 200
    assert client.delete(f"/api/alerts/channels/{ch_id}").status_code == 200
    assert not any(r["id"] == rule_id for r in client.get("/api/alerts/rules").json()["rules"])
    assert not any(c["id"] == ch_id for c in client.get("/api/alerts/channels").json()["channels"])


def _call(send, name, arguments=None):
    resp = send("tools/call", {"name": name, "arguments": arguments or {}})
    assert "error" not in resp, resp
    result = resp["result"]
    assert not result["isError"], result
    return result.get("structuredContent") or json.loads(result["content"][0]["text"])


def test_mcp_viewer_and_operator(stack, client):
    send, close = mcp_session(stack, "viewer")
    try:
        init = send("initialize", {"protocolVersion": "2025-03-26", "capabilities": {},
                                   "clientInfo": {"name": "e2e", "version": "1"}})
        assert init["result"]["serverInfo"]["name"] == "celery-manager"
        send("notifications/initialized", notify=True)
        names = {t["name"] for t in send("tools/list")["result"]["tools"]}
        assert {"list_runs", "failure_groups"} <= names
        assert "retry_run" not in names and "retry_runs" not in names
        runs = _call(send, "list_runs", {"limit": 100})
        assert runs["total"] >= 1
        assert any(r["task_name"] == "demo.add" for r in runs["items"])
        assert _call(send, "failure_groups")["groups"]
        denied = send("tools/call", {"name": "retry_run", "arguments": {"task_id": "x"}})["result"]
        assert denied["isError"]
    finally:
        close()

    total_before = client.get("/api/tasks", params={"limit": 1}).json()["total"]
    failed = next(r["task_id"] for r in _runs(client, status="failed"))
    send, close = mcp_session(stack, "operator")
    try:
        send("initialize", {"protocolVersion": "2025-03-26", "capabilities": {},
                            "clientInfo": {"name": "e2e", "version": "1"}})
        send("notifications/initialized", notify=True)
        names = {t["name"] for t in send("tools/list")["result"]["tools"]}
        assert "retry_runs" in names
        dry = _call(send, "retry_runs", {"task_ids": [failed]})
        assert dry.get("dry_run") is True and dry["count"] == 1
    finally:
        close()
    after = client.get("/api/tasks", params={"limit": 1}).json()["total"]
    # Beat may add its own tick runs; a dry run must add nothing for the failed task.
    assert len([r for r in _runs(client) if r.get("task_name") == "demo.explode"]) == 2
    assert after >= total_before


def test_cli_commands(stack):
    doc = stack.cli("doctor", "--json", "--config", "project:config", check=False)
    assert isinstance(json.loads(doc.stdout)["checks"], list), doc.stdout + doc.stderr
    spec = json.loads(stack.cli("openapi").stdout)
    assert "/api/llm/usage" in spec["paths"]
    stack.cli("prune", "--dry-run", "--db-url", stack.db_url)
    stack.cli("migrate", "--check", "--db-url", stack.db_url)


def test_packaging_facts():
    import celery_manager
    try:
        import tomllib
    except ImportError:  # Python 3.10
        import tomli as tomllib
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    assert celery_manager.__version__ == version
    assert (ROOT / "docs" / "llms.txt").exists()
    done = subprocess.run([sys.executable, "scripts/build_llms_txt.py", "--check"], check=False, cwd=ROOT,
                          capture_output=True, text=True)
    assert done.returncode == 0, done.stdout + done.stderr
    assert Path(_exe("celery-manager")).name


def test_cooperative_cancel_ends_as_cancelled(stack, client, start_task, wait_run):
    from celery import Celery

    tid = start_task("demo.cancel_with_autoretry")
    wait_run(tid, "started")
    r = client.post(f"/api/tasks/{tid}/cancel", params={"mode": "cooperative"})
    assert r.status_code == 200, r.text
    run = wait_run(tid, "cancelled", timeout=20)
    assert run["cancel_requested_by"] == "admin"
    assert [attempt["status"] for attempt in run["attempts"]] == ["cancelled"]
    results = Celery("e2e-results", backend=stack.broker_url)
    try:
        result = results.AsyncResult(tid)
        eventually(lambda: result.state == "REVOKED", timeout=5, message="cancelled result state")
    finally:
        results.close()


@pytest.mark.skipif(__import__("os").environ.get("CM_E2E_POOL", "threads") != "prefork",
                    reason="terminating a child process needs the prefork pool")
def test_terminate_kills_the_child_and_records_revoked(client, start_task, wait_run):
    tid = start_task("demo.long_import", [120])
    wait_run(tid, "started")
    r = client.post(f"/api/tasks/{tid}/cancel", params={"mode": "terminate", "signal": "SIGTERM"})
    assert r.status_code == 200, r.text
    wait_run(tid, "revoked", timeout=30)


def test_second_listener_takes_over(stack, client, start_task, wait_run):
    primary = stack.procs["events"]
    standby = stack.start_listener("standby")

    def instance(process, *, leader):
        response = client.get("/api/health/listener")
        response.raise_for_status()
        health = response.json()
        return any(
            row["instance_id"].rsplit(":", 2)[-2] == str(process.pid) and row["leader"] is leader
            and row["state"] == ("healthy" if leader else "standby")
            and (not leader or health["leader"] == row["instance_id"])
            for row in health.get("instances", [])
        )

    try:
        eventually(lambda: instance(primary, leader=True) and instance(standby, leader=False),
                   timeout=35, message="one leader and one standby")
        primary.kill()
        stack.stop("events")
        eventually(lambda: instance(standby, leader=True), timeout=35, message="standby taking over")
        tid = start_task("demo.untracked_echo", ["after takeover"])
        assert wait_run(tid, "succeeded")["status_source"] is None
    finally:
        stack.stop("standby")
        if "events" not in stack.procs:
            stack.start_listener()


def test_runs_finished_during_a_listener_gap_are_recovered(stack, client, start_task):
    from celery import Celery

    results = Celery("e2e-results", backend=stack.broker_url)
    stack.stop("events")
    try:
        ids = {start_task("demo.untracked_echo", [i]): i for i in range(50)}
        for task_id, value in ids.items():
            assert results.AsyncResult(task_id).get(timeout=20) == value
        pending = {row["task_id"] for row in _runs(client, status="queued", q="demo.untracked_echo")}
        assert ids.keys() <= pending
    finally:
        stack.start_listener()
        results.close()

    def recovered():
        rows = _runs(client, status="succeeded", q="demo.untracked_echo")
        return ids.keys() <= {row["task_id"] for row in rows}

    eventually(recovered, timeout=120, message="default reconciler recovering all 50 runs")
    for task_id in ids:
        response = client.get(f"/api/tasks/{task_id}")
        response.raise_for_status()
        assert response.json()["status_source"] == "backend"


# --- prefork-specific cases -------------------------------------------------
# They start their own prefork worker on the `e2e-prefork` queue (the
# `prefork_worker` fixture) and skip unless CM_E2E_POOL=prefork.

def _child_pid(task_id):
    """The pid `e2e.sleepy` wrote to its pid file (see tests/e2e/e2e_tasks.py)."""
    import tempfile

    path = Path(tempfile.gettempdir()) / f"cm-e2e-pid-{task_id}"
    return int(eventually(lambda: path.exists() and path.read_text().strip(), timeout=30,
                          message=f"task {task_id} to write its pid"))


def test_child_killed_mid_task_ends_failed_or_lost(client, prefork_worker, start_prefork_task, wait_run):
    """SIGKILL the pool child running a task, from outside the worker. The run
    must leave `started`: it ends `failed` (Celery's WorkerLostError) or
    `lost` (the reconciler), never stays `started` or `queued` forever, the
    worker stays online and a task started afterwards still runs.
    """
    import os
    import signal

    node = prefork_worker()
    tid = start_prefork_task("e2e.sleepy", [120])
    wait_run(tid, "started")
    os.kill(_child_pid(tid), signal.SIGKILL)
    run = wait_run(tid, timeout=60)
    assert run["status"] in ("failed", "lost"), run["status"]
    assert any(w["name"].startswith(node) and w["online"] for w in client.get("/api/workers").json()["workers"])
    after = start_prefork_task("e2e.chatty", [1])
    assert wait_run(after, "succeeded")["status"] == "succeeded"


def test_recycled_child_loses_no_log_lines(client, prefork_worker, start_prefork_task, wait_run):
    """With `--max-tasks-per-child=1` every task runs in a fresh child that
    exits right after it. Each of six tasks writes 30 numbered log lines;
    every run's stored log output contains all 30, first to last, so a
    child that exits before flushing would show as a missing line.
    """
    prefork_worker("--max-tasks-per-child=1")
    ids = [start_prefork_task("e2e.chatty", [30]) for _ in range(6)]
    for tid in ids:
        run = wait_run(tid, "succeeded", timeout=60)
        log = run["log_output"] or ""
        missing = [i for i in range(30) if f"e2e line {i}" not in log]
        assert not missing, f"{tid} lost log lines {missing}"


def test_no_connection_is_shared_across_fork(client, stack, prefork_worker, start_prefork_task, wait_run):
    """Two pool children write to the store at the same time; the database
    connection id each reports (`pg_backend_pid()`, `CONNECTION_ID()`,
    `@@SPID`) is different, so no connection was inherited across the fork.
    Needs a server database (`CM_E2E_DB_URL`); skips on SQLite, which has no
    connection id.
    """
    if stack.db_url.startswith("sqlite"):
        pytest.skip("needs a server database (CM_E2E_DB_URL); SQLite has no connection id")
    prefork_worker(concurrency=2)
    first = start_prefork_task("e2e.store_connection_id", [3.0])
    second = start_prefork_task("e2e.store_connection_id", [3.0])
    results = []
    for tid in (first, second):
        results.append(wait_run(tid, "succeeded", timeout=60)["result_repr"].strip("'\""))
    (pid_a, conn_a), (pid_b, conn_b) = (r.split(":") for r in results)
    assert pid_a != pid_b, "both tasks ran in one child; the test proves nothing"
    assert conn_a != conn_b and "None" not in (conn_a, conn_b), results


def test_tasks_keep_their_runtime_while_the_store_is_paused(stack, prefork_worker, start_prefork_task, wait_run,
                                                           pause_store):
    """Keep task execution bounded during a real store outage."""
    import time

    from celery import Celery

    from tests.e2e.conftest import PREFORK_QUEUE

    prefork_worker(concurrency=4)
    tid = start_prefork_task("e2e.timed", [3])
    wait_run(tid, "started")
    with Celery("outage-publisher", broker=stack.broker_url, backend=stack.broker_url) as publisher, pause_store():
        started = time.monotonic()
        task_ids = [publisher.send_task("e2e.timed", args=[0], queue=PREFORK_QUEUE).id for _ in range(100)]
        remaining = 10 - (time.monotonic() - started)
        assert remaining > 0, "publishing alone exceeded the 10-second budget"
        # Read the result keys in batches so serial result subscriptions do not
        # consume part of the workers' outage budget.
        outcomes = dict(publisher.backend.get_many(task_ids, timeout=remaining, interval=0.05))
        elapsed = time.monotonic() - started
        assert elapsed < 10, f"100 tasks took {elapsed:.2f}s while the store was paused"
        assert len(outcomes) == 100
        assert all(meta["status"] == "SUCCESS" and meta["result"] == 0 for meta in outcomes.values())
        time.sleep(max(0, 8 - (time.monotonic() - started)))
    run = wait_run(tid, "succeeded", timeout=60)
    assert run["runtime_seconds"] < 15, run["runtime_seconds"]


def test_beat_keeps_sending_while_the_store_is_paused(stack, pause_store, tmp_path):
    """Ten entries due together are published at once, and their firing records
    arrive after the store returns."""
    import time

    from celery import Celery
    from sqlalchemy import func, select

    from celery_manager.beat import Scheduler
    from celery_manager.db.models import ScheduleFiring
    from celery_manager.db.session import create_db_engine
    from tests.e2e.conftest import eventually

    names = [f"paused-beat-{time.time_ns()}-{i}" for i in range(10)]
    app = Celery("paused-beat", broker=stack.broker_url)
    app.conf.celery_manager_db_url = stack.db_url
    app.conf.beat_schedule = {
        name: {"task": "e2e.noop", "schedule": 3600.0, "options": {"queue": "e2e.nobody"}} for name in names
    }
    engine = create_db_engine(stack.db_url)

    def stored():
        with engine.connect() as connection:
            return connection.scalar(select(func.count()).select_from(ScheduleFiring)
                                     .where(ScheduleFiring.schedule_name.in_(names))) == len(names)

    scheduler = Scheduler(app=app, schedule_filename=str(tmp_path / "beat"))
    try:
        with pause_store():
            started = time.monotonic()
            for name in names:
                scheduler.apply_async(scheduler.schedule[name])
            elapsed = time.monotonic() - started
            time.sleep(5)  # long enough for the writer to hit its timeout
        assert elapsed < 1, f"ten sends took {elapsed:.2f}s with the store paused"
        eventually(stored, timeout=90, message="firings stored after the store returned")
    finally:
        scheduler.close()
        engine.dispose()
