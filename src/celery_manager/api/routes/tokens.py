"""Admin management of scoped API tokens for scripts."""
from __future__ import annotations

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, Field

from celery_manager.api.deps import Principal, require_role
from celery_manager.api.serialization import utc
from celery_manager.auth.api_tokens import (
    _UNKNOWN,
    MAX_OVERLAP_SECONDS,
    create_token,
    json_list,
    owner_role,
    revoke_token,
    rotate_token,
)
from celery_manager.auth.scopes import NO_SCOPE
from celery_manager.control.audit import record as record_audit
from celery_manager.db.api_tokens import ApiToken

router = APIRouter(prefix="/api/tokens")


def _human(principal):
    if principal.source == "token":
        raise HTTPException(403, "API tokens cannot manage API tokens")


def _row(t: ApiToken) -> dict:
    return {"id": t.id, "name": t.name, "role": t.role, "owner": t.owner, "created_at": utc(t.created_at),
            "expires_at": utc(t.expires_at), "last_used_at": utc(t.last_used_at), "revoked_at": utc(t.revoked_at),
            "scopes": json_list(t.scopes), "allowed_tasks": json_list(t.allowed_tasks), "tenant_id": t.tenant_id,
            "owner_source": t.owner_source,
            "owner_role": "unknown" if t.owner_source is None else None,
            "previous_valid_until": utc(t.previous_valid_until)}


def _with_owner_role(session, t: ApiToken) -> dict:
    row = _row(t)
    if t.owner_source is not None:
        role = owner_role(session, t)
        row["owner_role"] = "unknown" if role is _UNKNOWN else role
    return row


@router.get("")
def list_tokens(request: Request, principal: Principal, username: str = Depends(require_role("admin", scope=NO_SCOPE))):
    _human(principal)
    with request.app.state.cm_session_factory() as session:
        return {"items": [_with_owner_role(session, t) for t in session.query(ApiToken).order_by(ApiToken.id).all()]}


class CreateToken(BaseModel):
    name: str = Field(min_length=1, max_length=64)
    role: str = Field(min_length=1, max_length=16)
    expires_at: datetime | None = None
    scopes: list[str] = Field(default_factory=list)
    allowed_tasks: list[str] = Field(default_factory=list)
    tenant_id: str | None = Field(default=None, max_length=255)


def _aware(value):
    return value if value is None or value.tzinfo is not None else value.replace(tzinfo=timezone.utc)


@router.post("")
def create(payload: CreateToken, request: Request, response: Response, principal: Principal,
           username: str = Depends(require_role("admin", scope=NO_SCOPE))):
    """Create a token. `expires_at` is required and must be within
    `api_token_max_days`; the role may not exceed `api_token_max_role`. The
    token is in this response only; store it now."""
    _human(principal)
    expires = _aware(payload.expires_at)
    config = request.app.state.cm_config
    with request.app.state.cm_session_factory() as session:
        if session.query(ApiToken.id).filter_by(name=payload.name).first() is not None:
            raise HTTPException(409, "A token with this name already exists")
        try:
            row, token = create_token(
                session, payload.name, payload.role, str(username), expires, scopes=payload.scopes,
                allowed_tasks=payload.allowed_tasks, tenant_id=payload.tenant_id,
                owner_source=principal.source, owner_subject=principal.subject,
                max_days=config.api_token_max_days, max_role=config.api_token_max_role)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        record_audit(session, username, "api_token_create", "api_token", payload.name,
                     {"role": payload.role, "expires_at": row.expires_at and utc(row.expires_at).isoformat(), "scopes": payload.scopes,
                      "allowed_tasks": payload.allowed_tasks, "tenant_id": payload.tenant_id})
        response.headers["Cache-Control"] = "no-store"
        return {**_row(row), "token": token}


class RotateToken(BaseModel):
    overlap_seconds: int = Field(default=3600, ge=0, le=MAX_OVERLAP_SECONDS)
    expires_at: datetime | None = None


@router.post("/{token_id}/rotate")
def rotate(token_id: int, request: Request, response: Response, principal: Principal, payload: RotateToken | None = None,
           username: str = Depends(require_role("admin", scope=NO_SCOPE))):
    """Issue a new secret. The old secret keeps working for `overlap_seconds`
    (default one hour) so a deployment can switch without a gap. The new
    token is in this response only."""
    _human(principal)
    payload = payload or RotateToken()
    config = request.app.state.cm_config
    with request.app.state.cm_session_factory() as session:
        try:
            rotated = rotate_token(session, token_id, overlap_seconds=payload.overlap_seconds,
                                   expires_at=_aware(payload.expires_at), max_days=config.api_token_max_days,
                                   max_role=config.api_token_max_role)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        if rotated is None:
            raise HTTPException(404, "Unknown token")
        row, token = rotated
        record_audit(session, username, "api_token_rotate", "api_token", row.name,
                     {"overlap_seconds": payload.overlap_seconds, "expires_at": utc(row.expires_at).isoformat()})
        response.headers["Cache-Control"] = "no-store"
        return {**_row(row), "token": token}


@router.delete("/{token_id}")
def revoke(token_id: int, request: Request, principal: Principal,
           username: str = Depends(require_role("admin", scope=NO_SCOPE))):
    _human(principal)
    with request.app.state.cm_session_factory() as session:
        row = revoke_token(session, token_id)
        if row is None:
            raise HTTPException(404, "Unknown token")
        record_audit(session, username, "api_token_revoke", "api_token", row.name)
        return _row(row)
