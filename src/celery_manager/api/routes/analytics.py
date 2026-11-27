from __future__ import annotations

from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request

from celery_manager.api.deps import get_current_user
from celery_manager.api.serialization import utc
from celery_manager.control import analytics

router = APIRouter(prefix="/api/analytics")

RangeKey = Literal["1h", "24h", "7d", "30d"]


@router.get("/overview")
def get_overview(
    request: Request,
    time_range: Annotated[RangeKey, Query(alias="range")] = "24h",
    task_name: str | None = None,
    username: str = Depends(get_current_user),
):
    """Time-bucketed runs by status, success rate and runtime percentiles."""
    with request.app.state.cm_session_factory() as session:
        return analytics.overview(session, time_range, task_name)


@router.get("/failures")
def get_failures(
    request: Request,
    time_range: Annotated[RangeKey, Query(alias="range")] = "24h",
    task_name: str | None = None,
    username: str = Depends(get_current_user),
):
    """Failed runs grouped by a normalised exception signature. Exception
    text (`message`, `example` and the text inside `signature`) follows
    `exception_view_role`, the traceback frame `traceback_view_role`."""
    with request.app.state.cm_session_factory() as session:
        result = analytics.failures(session, time_range, task_name)
    return restrict_failure_groups(result, request.app.state.cm_config, username.role)


def restrict_failure_groups(result: dict, config, role: str) -> dict:
    """`result` from `analytics.failures` with what `role` may not see
    withheld. A withheld signature is replaced by the exception type and a
    digest of the real one, so groups stay distinct and stable."""
    import hashlib

    from celery_manager.redaction import view_fields
    view = view_fields(config, role, None, None, "", exception="")
    hide_exception, hide_trace = view["exception_restricted"], view["traceback_restricted"]
    if not (hide_exception or hide_trace):
        return result
    for group in result.get("groups", []):
        digest = hashlib.sha256(str(group.get("signature")).encode()).hexdigest()[:12]
        group["signature"] = f"{group.get('exception_type')} #{digest}"
        if hide_exception:
            group["message"] = group["example"] = None
        if hide_trace:
            group["frame"] = None
        group["exception_restricted"], group["traceback_restricted"] = hide_exception, hide_trace
    return result


@router.get("/external")
def get_external(
    request: Request,
    hours: Annotated[int, Query(ge=1, le=720)] = 24,
    username: str = Depends(get_current_user),
):
    """Outbound calls per target (celery_manager.contrib.http): calls,
    errors, 429 responses and p50/p95 latency over the last `hours`."""
    from celery_manager.control.external import external_overview
    with request.app.state.cm_session_factory() as session:
        return external_overview(session, hours)


@router.get("/tasks/{task_name}")
def get_task_stats(
    task_name: str,
    request: Request,
    time_range: Annotated[RangeKey, Query(alias="range")] = "30d",
    username: str = Depends(get_current_user),
):
    """Stats for one task name; 404 if it has never run."""
    with request.app.state.cm_session_factory() as session:
        stats = analytics.task_stats(session, task_name, time_range)
        if stats is None:
            raise HTTPException(status_code=404, detail="not found")
        stats["recent_runs"] = [
            {
                "task_id": r.task_id,
                "task_name": r.task_name,
                "status": r.status,
                "started_at": utc(r.started_at),
                "finished_at": utc(r.finished_at),
                "runtime_seconds": r.runtime_seconds,
                "progress_current": r.progress_current,
                "progress_total": r.progress_total,
                "progress_message": r.progress_message,
                "progress_updated_at": utc(r.progress_updated_at),
            }
            for r in stats["recent_runs"]
        ]
        restrict_failure_groups({"groups": stats["top_errors"]}, request.app.state.cm_config, username.role)
        return stats
