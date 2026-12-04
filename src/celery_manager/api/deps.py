from __future__ import annotations

import hmac
from dataclasses import dataclass
from typing import Annotated

from fastapi import Cookie, Depends, HTTPException, Request

from celery_manager.auth.external import (
    SOURCE_EXTERNAL,
    SOURCE_LOCAL,
    authenticate_external,
)
from celery_manager.auth.roles import role_allows, validate_role
from celery_manager.auth.scopes import NO_SCOPE, SCOPES
from celery_manager.auth.sessions import verify_session_claims
from celery_manager.auth.users import get_user_auth, session_fingerprint

# Not plain `session`: celery-manager is usually mounted inside a host app,
# and Flask's and Starlette's own session cookies are both called `session`
# — two cookies of the same name on overlapping paths clobber each other.
SESSION_COOKIE = "cm_session"


def cookie_path(request: Request) -> str:
    """Scope the session cookie to wherever this app is mounted, so a
    dashboard under `/celery` doesn't send its credential to every other
    path on the host. Must be identical on set and delete — a browser only
    removes a cookie whose path matches the one it was set with."""
    return request.scope.get("root_path") or "/"


@dataclass(frozen=True)
class CurrentUser:
    username: str
    role: str
    # SOURCE_LOCAL for celery-manager's own accounts, SOURCE_EXTERNAL for a
    # user the host app vouched for (`CeleryManagerConfig.authenticate_request`).
    source: str = SOURCE_LOCAL
    subject: str | None = None
    session_id: str | None = None
    # API tokens only: the scope list (empty = all the role allows), the task
    # allow-list (empty = no extra limit) and the tenant the token is bound to.
    scopes: tuple[str, ...] = ()
    allowed_tasks: tuple[str, ...] = ()
    tenant_id: str | None = None


def get_current_principal(
    request: Request, session: str | None = Cookie(default=None, alias=SESSION_COOKIE)
) -> CurrentUser:
    """The signed-in account and its role, or a 401.

    A sync dependency on purpose: FastAPI runs it in its threadpool, which is
    what lets a host authenticator do a blocking ORM query. Every route that
    needs the principal shares one call per request (FastAPI caches a
    dependency within a request), so the host is asked once, not per use.
    """
    cached = getattr(request.state, "cm_tenant_principal", None)
    if cached is not None:
        return cached
    config = request.app.state.cm_config
    # A scoped API token (scripts): checked before the host and any OIDC
    # provider, which would reject its non-JWT bearer value.
    bearer = request.headers.get("authorization", "")
    if bearer[:7].lower() == "bearer " and bearer[7:].strip().startswith("cmk_"):
        from celery_manager.auth.api_tokens import (
            authenticate,
            effective_role,
            stored_list,
        )
        with request.app.state.cm_session_factory() as db_session:
            token = authenticate(db_session, bearer[7:].strip())
            role = effective_role(db_session, token) if token is not None else None
            if token is not None and role is not None:
                # A scope or task list that cannot be read fails closed: it
                # must never widen the token to everything its role allows.
                scopes, allowed = stored_list(token.scopes), stored_list(token.allowed_tasks)
                if scopes is None or allowed is None:
                    role = None
                else:
                    principal = CurrentUser(
                        username=f"token:{token.name}", role=role, source="token",
                        scopes=tuple(scopes), allowed_tasks=tuple(allowed), tenant_id=token.tenant_id)
        if token is None or role is None:
            raise HTTPException(status_code=401, detail="invalid or expired API token")
        if config.tenant_resolver is not None and principal.tenant_id is None:
            # Never let a token without a tenant read across tenants.
            raise HTTPException(status_code=403, detail="This API token carries no tenant; create one with tenant_id")
        return principal
    # The host app first. Its answer is authoritative whenever it has one:
    # someone signed in to the host is that person here too, whatever stale
    # cm_session cookie the browser still holds, and a host user refused
    # access (role None) is refused outright rather than allowed to fall
    # back to a local account through the same browser.
    external = authenticate_external(config, request)
    if external is not None:
        if external.role is None:
            raise HTTPException(
                status_code=403,
                # Shown as-is by the dashboard's "no access" page.
                detail=f"Your {config.login_provider_name} account ({external.username}) has no access to this dashboard.",
            )
        return CurrentUser(username=external.username, role=external.role, source=SOURCE_EXTERNAL, subject=external.subject)
    if session is not None and config.session_bridge_enabled:
        from celery_manager.auth.sessions import verify_bridge
        bridge = verify_bridge(config.secret_key, session, config.bridge_max_age_seconds)
        if bridge is not None:
            from celery_manager.auth.sessions import browser_session_id
            from celery_manager.auth.state import active_session
            sid = browser_session_id(config.secret_key, session, config.bridge_max_age_seconds, bridge=True)
            if sid is not None:
                with request.app.state.cm_session_factory() as db_session:
                    if not active_session(db_session, sid, bridge["username"], SOURCE_EXTERNAL, bridge["subject"]):
                        raise HTTPException(401, "invalid or expired session")
            return CurrentUser(**bridge, source=SOURCE_EXTERNAL, session_id=sid)
    if session is not None and config.oidc_client_id:
        from celery_manager.auth.oidc_flow import session_role
        from celery_manager.auth.sessions import (
            OIDC_SALT,
            browser_session_id,
            verify_bridge,
        )
        claims = verify_bridge(config.secret_key, session, config.session_max_age_seconds, OIDC_SALT)
        if claims is not None:
            sid = browser_session_id(config.secret_key, session, config.session_max_age_seconds, salt=OIDC_SALT)
            with request.app.state.cm_session_factory() as db_session:
                role = sid and session_role(config, db_session, sid, claims["username"], claims["subject"])
            if not role:
                raise HTTPException(401, "invalid or expired session")
            return CurrentUser(claims["username"], role, SOURCE_EXTERNAL, claims["subject"], sid)
    if not config.local_login_enabled:
        # Ignore cm_session cookies outright: turning local login off must
        # end the sessions it already issued, not only stop new ones.
        raise HTTPException(status_code=401, detail="not authenticated")
    if session is None:
        raise HTTPException(status_code=401, detail="not authenticated")
    claims = verify_session_claims(config.secret_key, session, config.session_max_age_seconds)
    if claims is None:
        raise HTTPException(status_code=401, detail="invalid or expired session")
    username, fingerprint = claims
    # Sessions are stateless signed tokens, so a valid signature alone would
    # keep a deleted account working for the rest of its 7 days. The role is
    # read here on every request for the same reason: a demotion takes
    # effect on the very next request, not when the cookie expires. The
    # password hash is read for the same reason: the cookie carries a
    # fingerprint of it, so a password reset ends every older session.
    with request.app.state.cm_session_factory() as db_session:
        auth = get_user_auth(db_session, username)
    if auth is None:
        raise HTTPException(status_code=401, detail="invalid or expired session")
    role, password_hash = auth
    if not hmac.compare_digest(fingerprint, session_fingerprint(config.secret_key, password_hash)):
        raise HTTPException(status_code=401, detail="invalid or expired session")
    from celery_manager.auth.sessions import browser_session_id
    from celery_manager.auth.state import active_session
    sid = browser_session_id(config.secret_key, session, config.session_max_age_seconds)
    if sid is not None:
        with request.app.state.cm_session_factory() as db_session:
            if not active_session(db_session, sid, username, SOURCE_LOCAL):
                raise HTTPException(401, "invalid or expired session")
    return CurrentUser(username=username, role=role, session_id=sid)


# The signed-in account as a dependency-injected parameter type.
Principal = Annotated[CurrentUser, Depends(get_current_principal)]


class Actor(str):
    def __new__(cls, principal):
        actor = super().__new__(cls, principal.username)
        actor.subject = principal.subject
        actor.role = principal.role
        return actor


def _enforce_scope(principal, request: Request, scope: str | None) -> None:
    """A token with a scope list may only use routes that declare one of its
    scopes. `scope` None means a read route: Flower reads need flower:read,
    other reads tasks:read (whoami is always allowed)."""
    if principal.source != "token" or not principal.scopes:
        return
    from celery_manager.auth.scopes import NO_SCOPE, read_scope_for
    route = request.scope.get("route")
    path = getattr(route, "path", None) or request.url.path
    if scope is None:
        if path.rstrip("/").endswith("/whoami"):
            return
        scope = read_scope_for(path)
    if scope == NO_SCOPE or scope not in principal.scopes:
        needed = "no token scope grants it" if scope == NO_SCOPE else f"it needs the {scope} scope"
        raise HTTPException(status_code=403, detail=f"Not allowed: {needed} (this token has: {', '.join(principal.scopes)}).")


def get_current_user(principal: Principal, request: Request) -> str:
    """Any signed-in account, whatever its role. For read-only routes."""
    _enforce_scope(principal, request, None)
    return Actor(principal)


# Attribute set on every dependency `require_role` builds, so the app can
# check at startup that each state-changing route declares a role.
REQUIRED_ROLE_ATTR = "__cm_required_role__"
REQUIRED_SCOPE_ATTR = "__cm_required_scope__"


def require_role(role: str, scope: str | None = None):
    """A dependency that admits only accounts with at least ``role`` and
    yields the username (a drop-in for ``get_current_user``), so routes keep
    attributing audit entries to the acting user.

    ``scope`` is the API-token scope the route needs (NO_SCOPE: none grants
    it). Anyone signed in but below ``role`` gets a 403; not signed in is still a
    401, from ``get_current_principal``."""
    validate_role(role)
    if scope is not None and scope != NO_SCOPE and scope not in SCOPES:
        raise ValueError(f"unknown scope {scope!r}")

    def dependency(principal: Principal, request: Request) -> str:
        if not role_allows(principal.role, role):
            raise HTTPException(
                status_code=403,
                # Shown as-is by the dashboard, so written for a person.
                detail=f"Not allowed: this action needs the {role} role (you are {principal.role}).",
            )
        _enforce_scope(principal, request, scope)
        from celery_manager.safeguards import enforce_sensitive_action
        enforce_sensitive_action(request, principal)
        return Actor(principal)

    setattr(dependency, REQUIRED_ROLE_ATTR, role)
    setattr(dependency, REQUIRED_SCOPE_ATTR, scope)
    dependency.__name__ = f"require_{role}"
    return dependency


require_operator = require_role("operator")
require_admin = require_role("admin")
