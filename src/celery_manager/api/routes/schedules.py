from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Annotated, Literal

from fastapi import APIRouter, Body, Depends, HTTPException, Request
from pydantic import BaseModel

from celery_manager.api.deps import get_current_user, require_role
from celery_manager.api.serialization import utc
from celery_manager.auth.scopes import NO_SCOPE
from celery_manager.control.maintenance import (
    applies_to_schedule,
    enabled_windows,
    window_span_at,
)
from celery_manager.control.missed import (
    first_stamped_occurrence,
    list_missed_runs,
    missed_run_counts,
)
from celery_manager.control.schedules import (
    edit_schedule,
    is_paused,
    list_periodic_schedules,
    list_upcoming_with_overrides,
    pause_occurrence,
    pause_schedule,
    preview_schedule,
    resume_schedule,
    revert_schedule,
    schedule_edit_fields,
    set_backend_pause,
)
from celery_manager.db.models import PeriodicSchedule
from celery_manager.schedule_specs import ScheduleSpecError


def refresh_backend(request: Request, username: str = Depends(get_current_user)):
    config = request.app.state.cm_config
    try:
        config._schedule_service.refresh()
    except Exception as exc:
        raise HTTPException(503, "The scheduler backend could not be read; stored schedules were kept.") from exc


require_viewer = require_role("viewer")

router = APIRouter(prefix="/api/schedules", dependencies=[Depends(refresh_backend)])


class PauseRequest(BaseModel):
    target_time: datetime
    # Deliberately narrower than ScheduleOverride.action's column, which also
    # permits "reschedule". Nothing downstream implements reschedule — the
    # decorator only ever acts on "skip"/"cancel" — so accepting the value
    # here persisted an override that silently did nothing while the
    # dashboard cheerfully displayed the occurrence as paused. Rejecting it
    # at the boundary (Pydantic returns 422) is honest; storing a lie is not.
    # Widen this the day reschedule is actually implemented, not before.
    action: Literal["skip", "cancel"]


@router.post("/{name}/occurrences/pause")
def pause(name: str, payload: PauseRequest, request: Request, username: str = Depends(require_role("operator", scope="schedules:write"))):
    session_factory = request.app.state.cm_session_factory
    eta_tolerance_seconds = request.app.state.cm_config.eta_tolerance_seconds
    with session_factory() as session:
        override = pause_occurrence(
            session, name, payload.target_time, payload.action,
            created_by=username, eta_tolerance_seconds=eta_tolerance_seconds,
        )
    return {"id": override.id, "action": override.action, "target_time": override.target_time}


@router.get("/{name}/occurrences")
def occurrences(name: str, request: Request, username: str = Depends(get_current_user)):
    """Every upcoming occurrence for this schedule (not just already-paused
    ones) so the dashboard has something to act on — see
    list_upcoming_with_overrides in Task 6.

    Interval-schedule occurrences are anchored to the schedule's last
    observed run, so they are stable across requests once it has run at
    least once (before that they are estimates relative to "now"). Either
    way a `target_time` a user paused earlier need not be byte-identical
    to the same logical occurrence recomputed on this request;
    `list_upcoming_with_overrides` handles that itself via
    `eta_tolerance_seconds`-window matching (same concept as the
    decorator's own skip-check window) rather than exact equality — we
    just need to pass the configured tolerance through.
    """
    celery_app = request.app.state.cm_config.celery_app
    session_factory = request.app.state.cm_session_factory
    eta_tolerance_seconds = request.app.state.cm_config.eta_tolerance_seconds
    with session_factory() as session:
        return list_upcoming_with_overrides(
            session, celery_app, name,
            eta_tolerance_seconds=eta_tolerance_seconds,
            apply_edits=request.app.state.cm_config.schedule_editing,
        )


@router.get("/{name}/missed")
def missed(name: str, request: Request, username: str = Depends(get_current_user)):
    """Scheduled runs of this schedule that were due but never arrived (last
    7 days, newest detection rules in `control/missed.py`). `active` is false
    until beat has stamped a run for it, i.e. detection is not yet possible."""
    config = request.app.state.cm_config
    if name not in config._schedule_service.entries:
        raise HTTPException(status_code=404, detail="Unknown schedule.")
    with request.app.state.cm_session_factory() as session:
        tracking_since = first_stamped_occurrence(session, name)
        runs = list_missed_runs(
            session, config.celery_app, name, grace_seconds=config.missed_run_grace_seconds,
            apply_edits=config.schedule_editing,
        )
    return {
        "active": tracking_since is not None,
        "tracking_since": utc(tracking_since),
        "grace_seconds": config.missed_run_grace_seconds,
        "missed": [{"due_at": utc(r["due_at"]), "kind": r["kind"]} for r in runs],
    }


def _schedule_summary(s, config) -> dict:
    edit = schedule_edit_fields(s, config.celery_app, apply_edits=config.schedule_editing)
    definition = __import__("json").loads(s.definition) if s.definition else None
    # A backend entry whose schedule type (solar, custom classes) has no spec
    # form is shown by its own text and cannot be edited here.
    unsupported = definition is not None and definition.get("schedule") is None
    editing = config.schedule_editing or config._schedule_service.backend.writable
    return {
        "name": s.name,
        "source": s.source,
        "backend_writable": config._schedule_service.backend.writable,
        "definition": definition,
        "editable": editing and not unsupported,
        "reason": "read-only: this schedule type cannot be edited here" if unsupported else None,
        "task_name": s.task_name,
        "schedule_spec": edit["schedule_spec"],
        "enabled": s.enabled,
        "paused": is_paused(s),
        "paused_at": utc(s.paused_at),
        "paused_by": s.paused_by,
        "paused_until": utc(s.paused_until),
        "code_schedule_spec": edit["code_schedule_spec"],
        "code_schedule": edit["code_schedule"],
        "schedule_override": edit["schedule_override"],
        "edited_by": edit["edited_by"],
        "edited_at": utc(edit["edited_at"]),
        # Repeated per item so the dashboard needs no extra request to know
        # whether to offer the editor; see `CeleryManagerConfig.schedule_editing`.
        "schedule_editing": config.schedule_editing or config._schedule_service.backend.writable,
    }


def _refresh_after_backend_pause(config, session, row):
    # The backend entry's `enabled` changed; resync now so the list, skip-next
    # and missed-run checks don't read the old state for a sync interval.
    if config.pause_mode == "backend" and config._schedule_service.backend.writable:
        config._schedule_service.refresh(force=True)
        session.refresh(row)


class PauseScheduleRequest(BaseModel):
    # Optional auto-resume time. Naive = UTC. Must be in the future (422 otherwise).
    until: datetime | None = None


@router.post("/{name}/pause")
def pause_whole_schedule(
    name: str,
    request: Request,
    payload: PauseScheduleRequest | None = None,
    username: str = Depends(require_role("operator", scope="schedules:write")),
):
    """Pause every firing of this schedule until resumed, or until the
    optional body `{"until": <iso>}`. Idempotent: repeating the pause keeps
    the original `paused_at`/`paused_by`; a different `until` only moves the
    end time."""
    session_factory = request.app.state.cm_session_factory
    config = request.app.state.cm_config
    if payload and payload.until and config.pause_mode == "backend":
        raise HTTPException(status_code=422, detail="Timed pauses are not supported with pause_mode='backend'.")
    with session_factory() as session:
        if session.query(PeriodicSchedule.id).filter_by(name=name).first() is None:
            raise HTTPException(status_code=404, detail="Unknown schedule.")
        try:
            set_backend_pause(config, name, True)
            row = pause_schedule(session, name, username, until=payload.until if payload else None)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail="`until` must be a time in the future.") from exc
        if row is None:
            raise HTTPException(status_code=404, detail="Unknown schedule.")
        _refresh_after_backend_pause(config, session, row)
        return _schedule_summary(row, request.app.state.cm_config)


@router.post("/{name}/resume")
def resume_whole_schedule(name: str, request: Request, username: str = Depends(require_role("operator", scope="schedules:write"))):
    """Resume a paused schedule. The next regular beat firing runs; nothing
    runs immediately and missed firings are not caught up. Idempotent."""
    session_factory = request.app.state.cm_session_factory
    with session_factory() as session:
        if session.query(PeriodicSchedule.id).filter_by(name=name).first() is None:
            raise HTTPException(status_code=404, detail="Unknown schedule.")
        config = request.app.state.cm_config
        # Only re-enable an entry this pause disabled: resuming a schedule
        # that is not paused must not turn on an entry disabled elsewhere.
        if session.query(PeriodicSchedule.paused_at).filter_by(name=name).scalar() is not None:
            set_backend_pause(config, name, False)
        row = resume_schedule(session, name, username)
        if row is not None:
            _refresh_after_backend_pause(config, session, row)
        if row is None:
            raise HTTPException(status_code=404, detail="Unknown schedule.")
        return _schedule_summary(row, request.app.state.cm_config)


@router.get("")
def list_schedules(request: Request, username: str = Depends(get_current_user)):
    session_factory = request.app.state.cm_session_factory
    config = request.app.state.cm_config
    with session_factory() as session:
        counts = missed_run_counts(
            session,
            config.celery_app,
            datetime.now(timezone.utc) - timedelta(hours=24),
            grace_seconds=config.missed_run_grace_seconds,
            apply_edits=config.schedule_editing,
        )
        windows = enabled_windows(session)
        now = datetime.now(timezone.utc)
        return [
            {
                **_schedule_summary(s, config),
                "missed_count": counts.get(s.name, 0),
                # Enabled maintenance windows that apply to this schedule,
                # for the list's chip; `active` is true while one is in progress.
                "maintenance_windows": [
                    {"id": w.id, "name": w.name, "active": window_span_at(w, now) is not None}
                    for w in windows
                    if applies_to_schedule(w, s.name)
                ],
            }
            for s in list_periodic_schedules(session)
        ]


# Shown by the dashboard as-is when an edit is refused because beat would
# not apply it.
EDITING_DISABLED = (
    "Schedule editing is off. Edits only take effect when beat runs "
    "celery_manager.beat:DatabaseScheduler; once it does, set "
    "schedule_editing=True in the celery-manager config."
)


@router.post("/{name}/preview")
def preview(name: str, request: Request, spec: Annotated[dict, Body()], username: str = Depends(require_role("viewer", scope=NO_SCOPE))):
    """The next five runs under the schedule in the body (a spec, see
    `celery_manager.schedule_specs`), without saving it. A POST only because
    the spec is a JSON body; it changes nothing, so any signed-in account
    may call it, and it answers whether or not editing is enabled.
    422 with a sentence in `detail` for a spec Celery rejects."""
    config = request.app.state.cm_config
    with request.app.state.cm_session_factory() as session:
        try:
            times = preview_schedule(session, config.celery_app, name, spec)
        except ScheduleSpecError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
    if times is None:
        raise HTTPException(status_code=404, detail="Unknown schedule.")
    return {"occurrences": [utc(t) for t in times]}


@router.put("/{name}/schedule")
def save_schedule(name: str, request: Request, spec: Annotated[dict, Body()], username: str = Depends(require_role("operator", scope="schedules:write"))):
    """Save an edit of when this schedule runs (operator). 409 while
    `schedule_editing` is off, 422 for an invalid spec, 404 for an unknown
    schedule. The response is the schedule's summary plus
    `unmatched_overrides`: future skips/cancels the new schedule has no run
    for (kept, but they will not apply)."""
    config = request.app.state.cm_config
    if config._schedule_service.backend.writable:
        from celery_manager.api.routes.schedule_backend import UpdateSchedule, update
        update(name, UpdateSchedule(schedule=spec), request, username)
        with request.app.state.cm_session_factory() as session:
            row = session.query(PeriodicSchedule).filter_by(name=name).one()
            return {**_schedule_summary(row, config), "unmatched_overrides": []}
    if not config.schedule_editing:
        raise HTTPException(status_code=409, detail=EDITING_DISABLED)
    with request.app.state.cm_session_factory() as session:
        try:
            result = edit_schedule(
                session, config.celery_app, name, spec, username,
                eta_tolerance_seconds=config.eta_tolerance_seconds,
            )
        except ScheduleSpecError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        if result is None:
            raise HTTPException(status_code=404, detail="Unknown schedule.")
        row, unmatched = result
        return {**_schedule_summary(row, config), "unmatched_overrides": [utc(t) for t in unmatched]}


@router.delete("/{name}/schedule")
def revert_to_code(name: str, request: Request, username: str = Depends(require_role("operator", scope="schedules:write"))):
    """Drop the edit; the schedule runs as the code says (operator).
    Idempotent. Allowed even while `schedule_editing` is off, so an edit
    left behind after turning editing off can still be cleared."""
    config = request.app.state.cm_config
    with request.app.state.cm_session_factory() as session:
        row = revert_schedule(session, name, username)
        if row is None:
            raise HTTPException(status_code=404, detail="Unknown schedule.")
        return _schedule_summary(row, config)
