"""Operational findings are advisory and never rewrite task execution status."""
from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone

from celery_manager.db.models import AppSetting, TaskRun, WorkerState


def aware(value):
    return value.replace(tzinfo=timezone.utc) if value and value.tzinfo is None else value


def _beat_row(row, stale_seconds, now):
    if row is None:
        return {"state": "unknown", "last_tick": None, "age_seconds": None,
                "reason": "Configure celery_manager_db_url on the stamping beat scheduler to record liveness."}
    try:
        data = json.loads(row.value)
        stamp = aware(datetime.fromisoformat(data["at"]))
    except (ValueError, TypeError, KeyError, AttributeError):
        return {"state": "unknown", "last_tick": None, "age_seconds": None, "reason": "Invalid stored beat heartbeat"}
    age = max(0, (now - stamp).total_seconds())
    return {"state": "stale" if age > stale_seconds else "healthy", "last_tick": stamp.isoformat(),
            "age_seconds": age, "scheduler": data.get("scheduler"), "hostname": data.get("hostname"),
            "owner_id": data.get("owner_id"),
            "firings_pending": int(data.get("firings_pending") or 0),
            "firings_dropped": int(data.get("firings_dropped") or 0)}


def beat_health(session, *, stale_seconds=120, now=None, owner_id=None):
    from celery_manager.beat_health import OWNER_PREFIX, owner_key
    now = aware(now or datetime.now(timezone.utc))
    if owner_id is not None:
        key = owner_key(owner_id)
        return _beat_row(session.get(AppSetting, key), stale_seconds, now)
    result = _beat_row(session.get(AppSetting, "beat_last_tick"), stale_seconds, now)
    rows = session.query(AppSetting).filter(AppSetting.key.startswith(OWNER_PREFIX, autoescape=True)).order_by(AppSetting.key).all()
    owners = [_beat_row(row, stale_seconds, now) for row in rows]
    if owners:
        # A healthy owner must not hide another codebase's stopped scheduler.
        result["state"] = ("stale" if any(item["state"] == "stale" for item in owners)
                           else "unknown" if any(item["state"] == "unknown" for item in owners) else "healthy")
    result["owners"] = owners
    return result


def _listener_row(row, stale_seconds, now, workers_fresh):
    try:
        data = json.loads(row.value)
        beat = aware(datetime.fromisoformat(data["at"]))
        last = data.get("last_event_at")
        last = aware(datetime.fromisoformat(last)) if last else None
        connected = data.get("connected_at")
        connected = aware(datetime.fromisoformat(connected)) if connected else None
    except (ValueError, TypeError, KeyError, AttributeError):
        return None
    beat_age = max(0, (now - beat).total_seconds())
    event_age = max(0, (now - last).total_seconds()) if last else None
    connected_age = max(0, (now - connected).total_seconds()) if connected else None
    if beat_age > stale_seconds:
        state = "stale"  # the process stopped writing its heartbeat
    elif event_age is not None and event_age <= stale_seconds:
        state = "healthy"
    elif connected_age is not None and connected_age <= stale_seconds and data.get("leader") is False:
        state = "standby"
    elif connected_age is not None and connected_age <= stale_seconds and not workers_fresh:
        state = "quiet"  # connected, and no worker is around to send anything
    else:
        state = "stale"  # alive but receives nothing while workers are online
    return {**data, "state": state, "heartbeat_age_seconds": beat_age, "last_event_age_seconds": event_age,
            "connected_age_seconds": connected_age}


_STATE_RANK = {"healthy": 0, "quiet": 1, "stale": 2}


def listener_health(session, *, stale_seconds=120, now=None):
    """State of the events listeners from their heartbeat rows.

    Each instance is `healthy` (stored an event within `stale_seconds`),
    `quiet` (connected but no events, and no worker seen online recently),
    `standby` (waiting for the lease) or `stale`. The overall state is the
    best capturing instance's, so an old row of a replaced process does not
    make the deployment stale; `unknown` when no row can be read. The
    top-level fields are those of that instance."""
    from celery_manager.events.lease import holder
    from celery_manager.events.liveness import HEARTBEAT_KEY, HEARTBEAT_PREFIX
    now = aware(now or datetime.now(timezone.utc))
    rows = session.query(AppSetting).filter(
        AppSetting.key.startswith(HEARTBEAT_PREFIX, autoescape=True)).order_by(AppSetting.key).all()
    legacy = session.get(AppSetting, HEARTBEAT_KEY)
    if legacy is not None:
        rows.append(legacy)
    if not rows:
        return {"state": "unknown", "reason": "No listener heartbeat recorded: run `celery-manager events`."}
    # Worker rows only refresh about once a minute (heartbeat suppression),
    # so "recently" is never tighter than 90 seconds.
    fresh_after = now - timedelta(seconds=max(stale_seconds, 90))
    workers_fresh = any(aware(w.last_seen_at) >= fresh_after for w in session.query(WorkerState).filter(
        WorkerState.state == "online").order_by(WorkerState.last_seen_at.desc()).limit(1))
    instances = [item for item in (_listener_row(row, stale_seconds, now, workers_fresh) for row in rows) if item]
    if not instances:
        return {"state": "unknown", "reason": "Invalid stored listener heartbeat"}
    leader = holder(session) if any(item.get("leader") is not None for item in instances) else None
    if leader is None:
        capturing = [item for item in instances if item.get("leader") is None]
    else:
        capturing = [item for item in instances if item.get("instance_id") == leader and item["state"] != "standby"]
    for item in instances:
        if item.get("leader") is not None:
            item["leader"] = item.get("instance_id") == leader
    if capturing:
        best = min(capturing, key=lambda item: (_STATE_RANK[item["state"]], item["heartbeat_age_seconds"]))
        result = {**best}
    else:
        best = min(instances, key=lambda item: item["heartbeat_age_seconds"])
        result = {**best, "state": "stale", "reason": "No capturing listener has reported its health."}
    result["leader"] = leader
    result["instances"] = [{"instance_id": item.get("instance_id"), "state": item["state"],
                            "leader": item.get("leader"), "heartbeat_age_seconds": item["heartbeat_age_seconds"],
                            "last_event_age_seconds": item["last_event_age_seconds"],
                            "connected_age_seconds": item["connected_age_seconds"],
                            "events_processed": item.get("events_processed"),
                            "events_failed": item.get("events_failed"), "reconnects": item.get("reconnects")}
                           for item in instances]
    return result


def attention_runs(session, *, stuck_seconds=3600, worker_stale_seconds=120, now=None, limit=100):
    now = now or datetime.now(timezone.utc)
    workers = {w.hostname: w for w in session.query(WorkerState).all()}
    findings = []
    runs = session.query(TaskRun).filter(TaskRun.status == "started").order_by(TaskRun.started_at).limit(5000).all()
    for run in runs:
        started = aware(run.started_at)
        runtime = max(0, (now - started).total_seconds()) if started else None
        worker = workers.get(run.worker)
        worker_lost = worker is not None and (worker.state == "offline" or (
            now - aware(worker.last_seen_at)).total_seconds() > worker_stale_seconds)
        if worker_lost or (runtime is not None and runtime > stuck_seconds):
            findings.append({"task_id": run.task_id, "task_name": run.task_name, "worker": run.worker,
                             "kind": "worker_lost" if worker_lost else "suspect_stuck", "runtime_seconds": runtime})
            if len(findings) >= limit:
                break
    return findings
