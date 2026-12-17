"""Create, check and revoke scoped API tokens. Only a SHA-256 of each token
is stored (tokens are 256 random bits, so a fast hash is enough); the token
itself is shown once, at creation."""
from __future__ import annotations

import hashlib
import json
import secrets
from datetime import datetime, timedelta, timezone

from celery_manager.db.api_tokens import ApiToken

PREFIX = "cmk_"
LAST_USED_RESOLUTION = timedelta(minutes=1)
MAX_OVERLAP_SECONDS = 7 * 24 * 3600


def _hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def _aware(value):
    return value if value is None or value.tzinfo else value.replace(tzinfo=timezone.utc)


def json_list(value) -> list[str]:
    try:
        parsed = json.loads(value) if value else []
    except ValueError:
        return []
    return [str(item) for item in parsed] if isinstance(parsed, list) else []


def stored_list(value) -> list[str] | None:
    """A stored scope or task list for authentication: ``[]`` for none
    (NULL or empty), None when the column holds something that is not a JSON
    list of strings. Unlike `json_list`, a damaged value never reads as "no
    limit": the caller refuses the token instead."""
    if value is None or value == "":
        return []
    try:
        parsed = json.loads(value)
    except ValueError:
        return None
    if not isinstance(parsed, list) or not all(isinstance(item, str) for item in parsed):
        return None
    return parsed


def validate_allowed_tasks(patterns) -> list[str]:
    if isinstance(patterns, str) or not isinstance(patterns, (list, tuple)):
        raise ValueError("allowed_tasks must be a list of task names or patterns")  # noqa: TRY004
    if len(patterns) > 100 or any(not isinstance(p, str) or not 0 < len(p) <= 255 for p in patterns):
        raise ValueError("allowed_tasks holds at most 100 patterns of 1..255 characters")
    return list(dict.fromkeys(patterns))


def check_limits(role: str, expires_at: datetime | None, *, max_days: int, max_role: str) -> datetime:
    """The bounded expiry and the role ceiling every token must respect."""
    from celery_manager.auth.roles import role_allows
    if expires_at is None:
        raise ValueError("expires_at is required: every API token must expire")
    now = datetime.now(timezone.utc)
    expires_at = _aware(expires_at)
    if expires_at <= now:
        raise ValueError("expires_at must be in the future")
    if expires_at > now + timedelta(days=max_days):
        raise ValueError(f"expires_at must be within {max_days} days (api_token_max_days)")
    if not role_allows(max_role, role):
        raise ValueError(f"role {role!r} is above the maximum token role {max_role!r} (api_token_max_role)")
    return expires_at


def create_token(session, name: str, role: str, owner: str, expires_at: datetime | None = None, *,
                 scopes=(), allowed_tasks=(), tenant_id: str | None = None,
                 owner_source: str | None = None, owner_subject: str | None = None,
                 max_days: int = 90, max_role: str = "operator") -> tuple[ApiToken, str]:
    from celery_manager.auth.roles import validate_role
    from celery_manager.auth.scopes import validate_scopes
    validate_role(role)
    if not name or len(name) > 64:
        raise ValueError("name must be 1..64 characters")
    expires_at = check_limits(role, expires_at, max_days=max_days, max_role=max_role)
    scopes = validate_scopes(scopes)
    allowed_tasks = validate_allowed_tasks(allowed_tasks)
    if tenant_id is not None and not (tenant_id.strip() and len(tenant_id) <= 255 and tenant_id.isprintable()):
        raise ValueError("tenant_id must be 1..255 printable characters")
    token = PREFIX + secrets.token_urlsafe(32)
    row = ApiToken(name=name, token_hash=_hash(token), role=role, owner=owner,
                   created_at=datetime.now(timezone.utc), expires_at=expires_at,
                   scopes=json.dumps(scopes), allowed_tasks=json.dumps(allowed_tasks), tenant_id=tenant_id,
                   owner_source=owner_source, owner_subject=owner_subject)
    session.add(row)
    session.commit()
    return row, token


def authenticate(session, token: str) -> ApiToken | None:
    """The live token row for `token`, or None. Records the use (at most
    once a minute per token). A rotated token's previous secret is accepted
    until its overlap window ends."""
    if not token.startswith(PREFIX):
        return None
    digest = _hash(token)
    row = session.query(ApiToken).filter_by(token_hash=digest).one_or_none()
    now = datetime.now(timezone.utc)
    if row is None:
        row = session.query(ApiToken).filter_by(previous_hash=digest).first()
        if row is None or row.previous_valid_until is None or _aware(row.previous_valid_until) <= now:
            return None
    if row.revoked_at is not None or (row.expires_at is not None and _aware(row.expires_at) <= now):
        return None
    if row.last_used_at is None or now - _aware(row.last_used_at) >= LAST_USED_RESOLUTION:
        row.last_used_at = now
        session.commit()
    return row


_UNKNOWN = object()


def owner_role(session, row: ApiToken):
    """The owner's current role: a role, None if the owner no longer exists
    (the token is refused), or _UNKNOWN when none is on record."""
    if row.owner_source is None:
        return _UNKNOWN  # made before owner binding
    if row.owner_source == "local":
        from celery_manager.auth.users import get_user_role
        return get_user_role(session, row.owner)
    from celery_manager.auth.state import now
    from celery_manager.db.auth_state import BrowserSession
    base = session.query(BrowserSession.role).filter(
        BrowserSession.username == row.owner,
        BrowserSession.source == row.owner_source,
        BrowserSession.role.isnot(None),
    )
    if row.owner_subject is not None:
        base = base.filter(BrowserSession.subject == row.owner_subject)
    current_time = now()
    active = (
        base.filter(BrowserSession.revoked_at.is_(None), BrowserSession.expires_at > current_time)
        .order_by(BrowserSession.created_at.desc())
        .first()
    )
    if active and active[0]:
        return active[0]
    revoked = (
        base.filter(BrowserSession.revoked_at.isnot(None))
        .order_by(BrowserSession.revoked_at.desc())
        .first()
    )
    if revoked is not None:
        return None
    return _UNKNOWN


def effective_role(session, row: ApiToken) -> str | None:
    """The lower of the token's role and its owner's current role, or None
    when the owner is gone. A demotion applies on the next request."""
    from celery_manager.auth.roles import ROLES, role_allows
    current = owner_role(session, row)
    if current is None:
        return None
    if current is _UNKNOWN:
        return row.role
    if current not in ROLES:
        return ROLES[0]
    return row.role if role_allows(current, row.role) else current


def owner_role_known(session, row: ApiToken) -> bool:
    return owner_role(session, row) is not _UNKNOWN


def revoke_owner_tokens(session, owner: str, source: str = "local") -> int:
    """Revoke every live token owned by `owner`. Does not commit, so the
    caller can do it in the same transaction as deleting the account."""
    from sqlalchemy import or_
    now = datetime.now(timezone.utc)
    rows = session.query(ApiToken).filter(
        ApiToken.owner == owner, ApiToken.revoked_at.is_(None),
        or_(ApiToken.owner_source == source, ApiToken.owner_source.is_(None) if source == "local" else False)).all()
    for row in rows:
        row.revoked_at = now
    return len(rows)


def rotate_token(session, token_id: int, *, overlap_seconds: int = 3600, expires_at: datetime | None = None,
                 max_days: int = 90, max_role: str = "operator") -> tuple[ApiToken, str] | None:
    """Issue a new secret for a live token; the old one keeps working for
    `overlap_seconds`. Returns None for an unknown token."""
    row = session.get(ApiToken, token_id)
    if row is None:
        return None
    now = datetime.now(timezone.utc)
    if row.revoked_at is not None:
        raise ValueError("a revoked token cannot be rotated")
    if not 0 <= overlap_seconds <= MAX_OVERLAP_SECONDS:
        raise ValueError(f"overlap_seconds must be 0..{MAX_OVERLAP_SECONDS}")
    expiry = _aware(expires_at) if expires_at is not None else _aware(row.expires_at)
    if expiry is None or expiry <= now:
        raise ValueError("the token has expired; pass a new expires_at")
    # A grandfathered role above today's ceiling is refused here too.
    expiry = check_limits(row.role, expiry, max_days=max_days, max_role=max_role)
    token = PREFIX + secrets.token_urlsafe(32)
    row.previous_hash = row.token_hash
    row.previous_valid_until = now + timedelta(seconds=overlap_seconds)
    row.token_hash = _hash(token)
    row.expires_at = expiry
    session.commit()
    return row, token


def revoke_token(session, token_id: int) -> ApiToken | None:
    row = session.get(ApiToken, token_id)
    if row is not None and row.revoked_at is None:
        row.revoked_at = datetime.now(timezone.utc)
        session.commit()
    return row
