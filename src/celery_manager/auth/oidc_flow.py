"""Built-in OIDC sign-in: authorization code with PKCE, then a tracked session.

The provider (an ``OIDCBearerProvider`` in ``principal_providers``) supplies
issuer, audience, algorithms and the role map; the access token it issues is
validated exactly like a bearer token. The session row keeps the provider's
refresh token, sealed with a key derived from ``secret_key``, and the role last
read with it. Every ``oidc_role_refresh_seconds`` the role is read again under
a row lock, so parallel requests make one call to the token endpoint. A refusal
(HTTP 400/401 from the token endpoint, a token that does not validate, no role)
ends the session; an unreachable provider keeps the role for
``oidc_refresh_grace_seconds`` past the due time.
"""
from __future__ import annotations

import base64
import hashlib
import logging
import secrets
from datetime import timedelta
from urllib.parse import urlencode

from fastapi import HTTPException
from itsdangerous import BadData, URLSafeTimedSerializer
from sqlalchemy import select
from sqlalchemy.exc import OperationalError

from celery_manager.auth.state import now, session_hash, utc
from celery_manager.db.auth_state import BrowserSession

STATE_COOKIE = "cm_oidc_state"
STATE_MAX_AGE = 600
_STATE_SALT = "celery-manager-oidc-state"
_SEAL_INFO = b"celery-manager oidc refresh token v1"
_SEAL_PREFIX = "v1."

logger = logging.getLogger(__name__)


def find_provider(config):
    return next((p for p in config.principal_providers if hasattr(p, "validate") and hasattr(p, "discovery")), None)


def redirect_uri(config, request) -> str:
    base = (config.dashboard_url or str(request.base_url)).rstrip("/")
    return base + config.oidc_redirect_path


def start(config, request):
    """``(authorization_url, signed_state_cookie)``."""
    state, verifier = secrets.token_urlsafe(24), secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    query = urlencode({"response_type": "code", "client_id": config.oidc_client_id,
                       "redirect_uri": redirect_uri(config, request), "scope": " ".join(config.oidc_scopes),
                       "state": state, "code_challenge": challenge, "code_challenge_method": "S256"})
    endpoint = find_provider(config).discovery()["authorization_endpoint"]
    url = endpoint + ("&" if "?" in endpoint else "?") + query
    cookie = URLSafeTimedSerializer(config.secret_key, salt=_STATE_SALT).dumps({"state": state, "verifier": verifier})
    return url, cookie


def read_state(config, cookie, state):
    """The PKCE verifier when ``state`` matches the signed cookie, else None."""
    try:
        data = URLSafeTimedSerializer(config.secret_key, salt=_STATE_SALT).loads(cookie or "", max_age=STATE_MAX_AGE)
    except BadData:
        return None
    if not state or not secrets.compare_digest(str(data.get("state")), state):
        return None
    return data.get("verifier")


def _token_request(config, provider, data):
    auth = None
    data = {**data, "client_id": config.oidc_client_id}
    if config.oidc_client_secret:
        auth = (config.oidc_client_id, config.oidc_client_secret)
    return provider.post_form(provider.discovery()["token_endpoint"], data, auth)


def exchange_code(config, request, code, verifier):
    """``(ExternalUser, refresh_token)`` for an authorization code; HTTP 401 on any failure."""
    provider = find_provider(config)
    try:
        tokens = _token_request(config, provider, {"grant_type": "authorization_code", "code": code,
                                                   "redirect_uri": redirect_uri(config, request),
                                                   "code_verifier": verifier})
        access = tokens["access_token"]
    except Exception as exc:
        raise HTTPException(401, "The identity provider refused the sign-in") from exc
    return provider.validate(access), tokens.get("refresh_token")


def _seal_key(config) -> bytes:
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.kdf.hkdf import HKDF
    return HKDF(algorithm=hashes.SHA256(), length=32, salt=None, info=_SEAL_INFO).derive(config.secret_key.encode())


def seal(config, token: str | None, context: str) -> str | None:
    """``token`` encrypted with AES-256-GCM under a key derived from ``secret_key``.

    ``context`` (the session row's key) is bound as associated data, so a
    sealed value copied to another row does not open there."""
    if not token:
        return None
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    nonce = secrets.token_bytes(12)
    sealed = AESGCM(_seal_key(config)).encrypt(nonce, token.encode(), context.encode())
    return _SEAL_PREFIX + base64.urlsafe_b64encode(nonce + sealed).decode()


def unseal(config, value: str | None, context: str) -> str | None:
    """The token ``seal`` stored, or None when it is missing, altered, from
    another row, or sealed under a different ``secret_key``."""
    if not value or not value.startswith(_SEAL_PREFIX):
        return None
    from cryptography.exceptions import InvalidTag
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM
    try:
        raw = base64.urlsafe_b64decode(value[len(_SEAL_PREFIX):].encode())
        if len(raw) < 12 + 16:
            return None
        return AESGCM(_seal_key(config)).decrypt(raw[:12], raw[12:], context.encode()).decode()
    except (InvalidTag, ValueError, UnicodeDecodeError):
        return None


def stored_refresh_token(config, token: str | None, context: str) -> str | None:
    """What the session row keeps for a refresh token from the provider."""
    return seal(config, token, context) if config.oidc_store_refresh_token else None


# Outcomes of a refresh attempt.
REFUSED, UNREACHABLE = "refused", "unreachable"


def _classify(exc) -> str:
    """``REFUSED`` when the provider answered no, ``UNREACHABLE`` when it could not be asked."""
    from urllib.error import HTTPError
    if isinstance(exc, HTTPError):
        return REFUSED if exc.code in (400, 401) else UNREACHABLE
    if isinstance(exc, HTTPException):
        # validate() wraps every failure in a 401; a JWKS fetch that could not
        # connect is the provider being unreachable, not a bad token.
        cause = exc.__cause__
        try:
            import jwt
            if isinstance(cause, jwt.PyJWKClientConnectionError):
                return UNREACHABLE
        except ImportError:  # pragma: no cover - validate() needs jwt
            pass
        return REFUSED
    if isinstance(exc, (KeyError, TypeError)):
        return REFUSED  # an answer without an access token
    return UNREACHABLE  # URLError, timeouts, resets, a body that is not JSON


def refresh_role(config, db_session, row):
    """Re-read the role with the stored refresh token.

    ``(role, None)`` on success, ``(None, REFUSED)`` when the session must
    end, ``(None, UNREACHABLE)`` when the provider could not be asked."""
    provider = find_provider(config)
    refresh_token = unseal(config, row.refresh_token, row.session_id)
    if not refresh_token:
        return None, REFUSED  # none issued, not stored, or secret_key rotated
    try:
        tokens = _token_request(config, provider, {"grant_type": "refresh_token", "refresh_token": refresh_token})
        user = provider.validate(tokens["access_token"])
    except Exception as exc:  # noqa: BLE001 - classified below
        outcome = _classify(exc)
        logger.warning("celery-manager: OIDC role refresh failed (%s): %s", outcome, type(exc).__name__)
        return None, outcome
    if user.subject != row.subject or user.role is None:
        return None, REFUSED
    rotated = tokens.get("refresh_token")
    if rotated:
        row.refresh_token = stored_refresh_token(config, rotated, row.session_id)
    row.role, row.roles_checked_at = user.role, now()
    db_session.commit()
    return user.role, None


def _lock_row(db_session, key):
    """The session row, locked for this transaction.

    ``SELECT ... FOR UPDATE`` on PostgreSQL, MySQL and SQL Server; SQLite
    ignores it, so a no-op UPDATE takes the database write lock instead,
    which serialises refreshes the same way."""
    # End any read transaction first: on SQLite a reader that later asks for
    # the write lock can deadlock against the writer it is waiting for.
    db_session.rollback()
    if db_session.get_bind().dialect.name == "sqlite":
        table = BrowserSession.__table__
        db_session.execute(table.update().where(table.c.session_id == key).values(session_id=table.c.session_id))
    return db_session.execute(select(BrowserSession).where(BrowserSession.session_id == key)
                              .with_for_update().execution_options(populate_existing=True)).scalar_one_or_none()


def _usable(row, username, subject) -> bool:
    return not (row is None or row.username != username or row.subject != subject or row.revoked_at is not None
                or utc(row.expires_at) <= now() or row.role is None)


def session_role(config, db_session, sid, username, subject) -> str | None:
    """The role of a live OIDC session, refreshed when due; None when unusable.

    HTTP 503 when the store cannot be locked; the session is left alone."""
    key = session_hash(sid)
    row = db_session.get(BrowserSession, key)
    if not _usable(row, username, subject):
        return None
    refresh_after = timedelta(seconds=config.oidc_role_refresh_seconds)
    if utc(row.roles_checked_at) + refresh_after > now():
        return row.role
    try:
        row = _lock_row(db_session, key)
    except OperationalError as exc:
        db_session.rollback()
        raise HTTPException(503, "The session store is busy; try again", headers={"Retry-After": "2"}) from exc
    if not _usable(row, username, subject):
        db_session.rollback()
        return None
    due = utc(row.roles_checked_at) + refresh_after
    if due > now():
        # Another request refreshed while this one waited for the lock.
        role = row.role
        db_session.rollback()
        return role
    role, outcome = refresh_role(config, db_session, row)
    if role is not None:
        return role
    if outcome == UNREACHABLE:
        keep = due + timedelta(seconds=config.oidc_refresh_grace_seconds) > now()
        role = row.role if keep else None
        db_session.rollback()
        return role  # past the grace: refused for now, retried on the next request
    row.revoked_at, row.refresh_token = now(), None
    db_session.commit()
    return None
