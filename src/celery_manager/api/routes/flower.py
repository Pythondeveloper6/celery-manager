"""Endpoints shaped like Flower's REST API.

Scripts and Grafana JSON data sources written against Flower's
`GET /api/tasks`, `GET /api/task/info/<id>` and `GET /api/workers?status=true`
keep working when pointed at `<celery-manager>/api/flower/...` instead,
with celery-manager's authentication in front (a session cookie or the host's
bearer token, never Flower's basic auth).

Flower's most used writes are mirrored too (queue lengths, revoke,
async-apply, pool grow and shrink, rate limit, time limits, worker shutdown);
they go through celery-manager's roles, dispatch policy and audit log. Like
Flower, the write parameters (`terminate`, `signal`, `n`, ...) may be sent in
the query string, a form body or a JSON object body; the query string wins.
Other Flower control endpoints are not offered.
Data comes from celery-manager's stored history, so tasks older than retention
are absent and `received`/`started` are the recorded timestamps.
"""
from __future__ import annotations

import json
import math
from datetime import datetime, timezone
from typing import Annotated
from urllib.parse import parse_qs

from fastapi import APIRouter, Depends, HTTPException, Query, Request
from sqlalchemy.orm import load_only
from starlette.concurrency import run_in_threadpool

from celery_manager.api.deps import Principal, get_current_user, require_role
from celery_manager.db.models import TaskRun, WorkerState

router = APIRouter(prefix="/api/flower")

MAX_LIMIT = 1000

# celery-manager status -> Celery state name, as Flower reports it.
_STATE = {
    "queued": "PENDING", "received": "RECEIVED", "started": "STARTED", "succeeded": "SUCCESS",
    "failed": "FAILURE", "retried": "RETRY", "revoked": "REVOKED", "skipped": "REVOKED",
    "interrupted": "FAILURE", "cancelled": "REVOKED", "lost": "FAILURE",
}
_STATUS = {}
for _status, _state in _STATE.items():
    _STATUS.setdefault(_state, []).append(_status)

_SORT = {"name": TaskRun.task_name, "state": TaskRun.status, "received": TaskRun.received_at,
         "started": TaskRun.started_at}


def _epoch(value: datetime | None) -> float | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.timestamp()


# The columns `_task` reads: the list loads only these (never log output).
_TASK_COLUMNS = (
    TaskRun.id, TaskRun.task_id, TaskRun.task_name, TaskRun.status, TaskRun.received_at, TaskRun.sent_at,
    TaskRun.started_at, TaskRun.finished_at, TaskRun.args, TaskRun.kwargs, TaskRun.result_repr,
    TaskRun.exception, TaskRun.traceback, TaskRun.retry_count, TaskRun.runtime_seconds, TaskRun.worker,
    TaskRun.queue, TaskRun.eta, TaskRun.parent_id, TaskRun.root_id,
)


def _state(run: TaskRun) -> str:
    return _STATE.get(run.status, run.status.upper())


def _task(run: TaskRun, config, role: str) -> dict:
    from celery_manager.redaction import view_fields
    view = view_fields(config, role, run.args, run.kwargs, run.traceback,
                       result=run.result_repr, exception=run.exception)
    args, kwargs, traceback = view["args"], view["kwargs"], view["traceback"]
    state = _state(run)
    return {
        "uuid": run.task_id,
        "name": run.task_name,
        "state": state,
        "received": _epoch(run.received_at or run.sent_at),
        "sent": _epoch(run.sent_at),
        "started": _epoch(run.started_at),
        "succeeded": _epoch(run.finished_at) if state == "SUCCESS" else None,
        "failed": _epoch(run.finished_at) if state == "FAILURE" else None,
        "revoked": _epoch(run.finished_at) if state == "REVOKED" else None,
        "timestamp": _epoch(run.finished_at or run.started_at or run.received_at or run.sent_at),
        "args": args,
        "kwargs": kwargs,
        "result": view["result"],
        "exception": view["exception"],
        "traceback": traceback,
        "retries": run.retry_count,
        "runtime": run.runtime_seconds,
        "worker": run.worker,
        "routing_key": run.queue,
        "eta": run.eta.isoformat() if run.eta else None,
        "parent_id": run.parent_id,
        "root_id": run.root_id,
    }


def _since(value: str | None, name: str) -> datetime | None:
    if not value:
        return None
    try:
        parsed = datetime.fromisoformat(value.replace(" ", "T"))
    except ValueError:
        try:
            return datetime.fromtimestamp(float(value), tz=timezone.utc)
        except (ValueError, OverflowError, OSError):
            raise HTTPException(status_code=400, detail=f"{name} must be ISO 8601 or a Unix timestamp") from None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


@router.get("/tasks")
def tasks(
    request: Request,
    principal: Principal,
    limit: int = Query(100, ge=1),
    offset: int = Query(0, ge=0),
    before_id: int | None = Query(None, ge=1),
    sort_by: str | None = None,
    workername: str | None = None,
    taskname: str | None = None,
    state: str | None = None,
    received_start: str | None = None,
    received_end: str | None = None,
    username: str = Depends(get_current_user),
):
    """`{task_id: task}`, newest first unless `sort_by` (prefix `-` for descending)."""
    limit = min(limit, MAX_LIMIT)
    with request.app.state.cm_session_factory() as session:
        query = session.query(TaskRun).options(load_only(*_TASK_COLUMNS))
        if before_id is not None:
            query = query.filter(TaskRun.id < before_id)
        if workername:
            query = query.filter(TaskRun.worker == workername)
        if taskname:
            query = query.filter(TaskRun.task_name == taskname)
        if state:
            statuses = _STATUS.get(state.upper())
            if statuses is None:
                raise HTTPException(status_code=400, detail=f"unknown state {state!r}")
            query = query.filter(TaskRun.status.in_(statuses))
        start, end = _since(received_start, "received_start"), _since(received_end, "received_end")
        if start:
            query = query.filter(TaskRun.received_at >= start)
        if end:
            query = query.filter(TaskRun.received_at <= end)
        order = TaskRun.id.desc()
        if sort_by:
            column = _SORT.get(sort_by.lstrip("-"))
            if column is None:
                raise HTTPException(status_code=400, detail=f"sort_by must be one of {', '.join(sorted(_SORT))}")
            order = column.desc() if sort_by.startswith("-") else column.asc()
        runs = query.order_by(order, TaskRun.id.desc()).offset(offset).limit(limit).all()
        return {run.task_id: _task(run, request.app.state.cm_config, principal.role) for run in runs}


@router.get("/task/info/{task_id}")
def task_info(task_id: str, request: Request, principal: Principal, username: str = Depends(get_current_user)):
    with request.app.state.cm_session_factory() as session:
        run = session.query(TaskRun).filter(TaskRun.task_id == task_id).one_or_none()
        if run is None:
            raise HTTPException(status_code=404, detail=f"Unknown task '{task_id}'")
        return _task(run, request.app.state.cm_config, principal.role)


@router.get("/workers")
def workers(request: Request, status: bool = False, username: str = Depends(get_current_user)):
    """`{hostname: online}` with `?status=true` (Flower's cheap form); otherwise
    `{hostname: {...}}` with the last observed state. Live `inspect` data
    (registered tasks, pool stats) is on `/api/v1/workers`."""
    with request.app.state.cm_session_factory() as session:
        rows = session.query(WorkerState).order_by(WorkerState.hostname).all()
        if status:
            return {row.hostname: row.state == "online" for row in rows}
        return {row.hostname: {"status": row.state == "online", "state": row.state, "active": row.active,
                               "processed": row.processed, "last_seen": _epoch(row.last_seen_at)} for row in rows}


# --- Flower-shaped writes ----------------------------------------------------
# Same paths and reply shapes as Flower, mapped onto celery-manager's audited
# operations, roles and dispatch policy, so a script only changes its base URL
# and credential.



@router.get("/queues/length")
def queues_length(request: Request, username: str = Depends(get_current_user)):
    from celery_manager.control.queues import list_queues
    from celery_manager.control.snapshots import snapshot_or
    config = request.app.state.cm_config

    def shape(listing):
        return {"active_queues": [{"name": q["name"], "messages": q.get("depth") or 0} for q in listing["queues"]]}

    def live():
        with request.app.state.cm_session_factory() as session:
            return shape(list_queues(config.celery_app, session, include_workers=False))

    return snapshot_or(request, "queues", live, shape=shape, empty=lambda: {"queues": []})


_TRUE = ("true", "1", "yes", "on")
_FALSE = ("false", "0", "no", "off", "")


async def _params(request: Request) -> dict:
    """Write parameters as Flower reads them: the query string, then a form
    body (`application/x-www-form-urlencoded`) or a JSON object body. The
    query string wins. Any other body is ignored, as Flower ignores it; the
    request body size limit applies before this runs."""
    merged: dict = {}
    body = await request.body()
    if body:
        content_type = request.headers.get("content-type", "").split(";")[0].strip().lower()
        if content_type == "application/x-www-form-urlencoded":
            parsed = parse_qs(body.decode("utf-8", errors="replace"), keep_blank_values=True)
            merged.update({key: values[-1] for key, values in parsed.items()})
        else:
            try:
                value = json.loads(body)
            except ValueError:
                value = None
            if isinstance(value, dict):
                merged.update(value)
    merged.update(request.query_params)
    return merged


def _bool(params: dict, name: str, default: bool) -> bool:
    value = params.get(name, default)
    if isinstance(value, bool):
        return value
    text = str(value).strip().lower()
    if text in _TRUE:
        return True
    if text in _FALSE:
        return False
    raise HTTPException(400, f"{name} must be true or false")


def _int(params: dict, name: str, default: int, low: int, high: int) -> int:
    value = params.get(name, default)
    try:
        if isinstance(value, bool) or (isinstance(value, float) and not value.is_integer()):
            raise ValueError
        number = int(value)
    except (TypeError, ValueError):
        raise HTTPException(400, f"{name} must be an integer") from None
    if not low <= number <= high:
        raise HTTPException(400, f"{name} must be {low}..{high}")
    return number


def _float(params: dict, name: str, *, allow_zero: bool = False) -> float | None:
    value = params.get(name)
    if value is None or value == "":
        return None
    try:
        number = float("nan") if isinstance(value, bool) else float(value)
    except (TypeError, ValueError):
        raise HTTPException(400, f"{name} must be a number of seconds") from None
    if not math.isfinite(number) or number < 0 or (number == 0 and not allow_zero):
        bound = "nonnegative" if allow_zero else "positive"
        raise HTTPException(400, f"{name} must be {bound} seconds")
    return number


def _text(params: dict, name: str, default: str | None = None, max_length: int = 255) -> str | None:
    value = params.get(name, default)
    if value is None:
        return None
    if not isinstance(value, str) or len(value) > max_length:
        raise HTTPException(400, f"{name} must be a string of at most {max_length} characters")
    return value


@router.post("/task/revoke/{task_id}")
async def revoke(task_id: str, request: Request, principal: Principal, username: str = Depends(require_role("operator", scope="tasks:cancel"))):
    from celery_manager.control import tasks as control_tasks
    params = await _params(request)
    terminate = _bool(params, "terminate", False)
    signal = (_text(params, "signal", "SIGTERM", 32) or "SIGTERM").upper()
    # Normalised before the role check, or "sigkill" slips past it.
    if signal == "SIGKILL" and principal.role != "admin":
        raise HTTPException(403, "SIGKILL requires the admin role")

    def run():
        with request.app.state.cm_session_factory() as session:
            if control_tasks.get_task_run(session, task_id) is None and principal.role != "admin":
                raise HTTPException(404, f"Unknown task '{task_id}'")
            control_tasks.cancel_task(request.app.state.cm_config.celery_app, task_id, session=session,
                                      username=username, mode="terminate" if terminate else "revoke",
                                      signal=signal if terminate else None)
    try:
        await run_in_threadpool(run)
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    return {"message": f"Revoked '{task_id}'"}


@router.get("/task/result/{task_id}")
def task_result(task_id: str, request: Request, principal: Principal, username: str = Depends(get_current_user)):
    """`{"task-id", "state", "result"}` from the stored run (Flower asks the
    result backend). A failed run's result is its exception text. Both follow
    `result_view_role` / `exception_view_role`."""
    with request.app.state.cm_session_factory() as session:
        run = session.query(TaskRun).filter(TaskRun.task_id == task_id).one_or_none()
        if run is None:
            raise HTTPException(status_code=404, detail=f"Unknown task '{task_id}'")
        task = _task(run, request.app.state.cm_config, principal.role)
    state = task["state"]
    reply = {"task-id": task_id, "state": state,
             "result": task["exception"] if state == "FAILURE" else task["result"]}
    if state == "FAILURE":
        reply["traceback"] = task["traceback"]
    return reply


@router.post("/task/async-apply/{task_name}")
def async_apply(task_name: str, request: Request, principal: Principal, payload: Annotated[dict, Depends(_params)],
                username: str = Depends(require_role("operator", scope="tasks:start"))):
    from celery_manager.control.tasks import start_task
    args, kwargs = payload.get("args") or [], payload.get("kwargs") or {}
    try:
        args = json.loads(args) if isinstance(args, str) else args
        kwargs = json.loads(kwargs) if isinstance(kwargs, str) else kwargs
    except ValueError:
        raise HTTPException(400, "args and kwargs must contain valid JSON") from None
    if not isinstance(args, list) or not isinstance(kwargs, dict):
        raise HTTPException(400, "args must be a list and kwargs an object")
    countdown = _float(payload, "countdown", allow_zero=True)
    with request.app.state.cm_session_factory() as session:
        session.info["cm_principal"] = principal
        task_id = start_task(request.app.state.cm_config.celery_app, task_name, args, kwargs,
                             session=session, username=username, countdown=countdown)
    return {"task-id": task_id, "state": "PENDING"}


def _worker_name(worker: str) -> str:
    from celery_manager.api.routes.workers import MAX_NAME_LENGTH
    if not worker or len(worker) > MAX_NAME_LENGTH:
        raise HTTPException(status_code=422, detail="Invalid worker name.")
    return worker


async def _control(request: Request, fn, *args):
    from celery_manager.control.workers import WorkerControlError

    def run():
        with request.app.state.cm_session_factory() as session:
            return fn(request.app.state.cm_config.celery_app, session, *args)
    try:
        return await run_in_threadpool(run)
    except WorkerControlError as exc:
        raise HTTPException(503, str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc


async def _flower_pool(request: Request, worker: str, sign: int, username: str):
    from celery_manager.control import workers as control_workers
    n = _int(await _params(request), "n", 1, 1, 100)
    await _control(request, control_workers.resize_pool, username, _worker_name(worker), sign * n,
                   request.app.state.cm_config.inspect_timeout_seconds)
    return {"message": f"{'Growing' if sign > 0 else 'Shrinking'} '{worker}' worker's pool by {n}"}


@router.post("/worker/pool/grow/{worker}")
async def flower_pool_grow(worker: str, request: Request, username: str = Depends(require_role("operator", scope="workers:control"))):
    return await _flower_pool(request, worker, 1, username)


@router.post("/worker/pool/shrink/{worker}")
async def flower_pool_shrink(worker: str, request: Request, username: str = Depends(require_role("operator", scope="workers:control"))):
    return await _flower_pool(request, worker, -1, username)


@router.post("/worker/shutdown/{worker}")
async def flower_worker_shutdown(worker: str, request: Request, username: str = Depends(require_role("admin", scope="workers:control"))):
    from celery_manager.control import workers as control_workers
    await _control(request, control_workers.shutdown_worker, username, _worker_name(worker))
    return {"message": "Shutting down!"}


@router.post("/task/rate-limit/{task_name}")
async def flower_rate_limit(task_name: str, request: Request, username: str = Depends(require_role("operator", scope="workers:control"))):
    """Flower's `ratelimit` (required) and `workername` (optional here: all
    workers when left out)."""
    from celery_manager.control import workers as control_workers
    params = await _params(request)
    rate = _text(params, "ratelimit", None, 32)
    if rate is None:
        raise HTTPException(400, "ratelimit is required ('' removes the limit)")
    worker = _text(params, "workername")
    destination = [_worker_name(worker)] if worker else None
    await _control(request, control_workers.set_rate_limit, username, task_name, rate.strip(),
                   request.app.state.cm_config.inspect_timeout_seconds, destination)
    return {"message": "new rate limit set successfully"}


@router.post("/task/timeout/{task_name}")
async def flower_timeout(task_name: str, request: Request, username: str = Depends(require_role("operator", scope="workers:control"))):
    """Flower's `soft` and `hard` (seconds). celery-manager applies them to
    every worker; `workername` is accepted and ignored."""
    from celery_manager.control import workers as control_workers
    params = await _params(request)
    soft, hard = _float(params, "soft"), _float(params, "hard")
    if soft is None and hard is None:
        raise HTTPException(400, "give soft and/or hard")
    await _control(request, control_workers.set_time_limit, username, task_name, soft, hard,
                   request.app.state.cm_config.inspect_timeout_seconds)
    return {"message": "time limits set successfully"}
