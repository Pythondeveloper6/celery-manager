from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.responses import RedirectResponse
from pydantic import BaseModel

from celery_manager.api.deps import (
    SESSION_COOKIE,
    Principal,
    cookie_path,
    get_current_user,
    require_role,
)
from celery_manager.auth.external import SOURCE_EXTERNAL, SOURCE_LOCAL
from celery_manager.auth.scopes import NO_SCOPE
from celery_manager.auth.sessions import sign_session
from celery_manager.auth.users import session_fingerprint, verify_password

require_viewer = require_role("viewer", scope=NO_SCOPE)

router = APIRouter(prefix="/api")


class LoginRequest(BaseModel):
    username: str
    password: str


@router.get("/auth/options")
def auth_options(request: Request):
    """How to sign in, for the login screen, so unauthenticated like
    `GET /api/settings`. Nothing here is a secret: the login and logout URLs
    are links the host app shows to everyone anyway.

    ``local_login``: whether the username/password form works.
    ``external``: whether the host app can sign people in
    (``authenticate_request`` is set); the dashboard then labels its own
    accounts "local". ``login_url`` may contain ``{next}`` for the dashboard
    to fill in with its own address. ``trusted_origins`` and
    ``renew_after`` are set in bearer mode only."""
    config = request.app.state.cm_config
    from celery_manager.safeguards import action_contract
    bearer = config.auth_mode == "bearer"
    return {
        "environment": config.environment_name,
        "sensitive_actions": action_contract() if config.operator_safeguards else [],
        "monitoring_only": config.celery_app is None,
        "local_login": config.local_login_enabled,
        "external": config.authenticate_request is not None or bool(config.principal_providers),
        "live_stream": "poll" if config.tenant_resolver is not None else config.live_stream,
        "tenant_scoped": config.tenant_resolver is not None,
        "read_only": config.tenant_resolver is not None,
        "allow_queue_override": config.allow_queue_override,
        "retry_edit_args": config.retry_edit_args,
        "provider_name": config.login_provider_name,
        "auth_mode": config.auth_mode,
        "oidc_login_url": "api/auth/oidc/login" if config.oidc_client_id else None,
        # Bearer mode only: the page origins whose token messages the
        # dashboard accepts (validated by SecurityMiddleware at start-up), and
        # when to ask the host page for a fresh token.
        "trusted_origins": [o.rstrip("/") for o in config.trusted_origins] if bearer else [],
        "renew_after": int(config.bridge_max_age_seconds * 0.8) if bearer else None,
        "login_url": config.login_url,
        "logout_url": config.logout_url,
    }


@router.post("/auth/login")
def login(payload: LoginRequest, request: Request, response: Response):
    config = request.app.state.cm_config
    if not config.local_login_enabled:
        # Refused before the password is even looked at: a local account
        # that still exists must not become a way in once the host app is
        # meant to be the only one.
        raise HTTPException(
            status_code=403,
            detail=f"Sign-in with a dashboard password is turned off. Sign in with {config.login_provider_name}.",
        )
    session_factory = request.app.state.cm_session_factory
    from celery_manager.auth.state import admit_login, create_session, login_succeeded
    with session_factory() as db_session:
        wait, keys = admit_login(db_session, config, payload.username,
                                request.client.host if request.client else "unknown")
        if wait:
            raise HTTPException(429, "Too many sign-in attempts; try again later", headers={"Retry-After": str(wait)})
        user = verify_password(db_session, payload.username, payload.password)
        if user is None:
            raise HTTPException(status_code=401, detail="invalid credentials")
        login_succeeded(db_session, keys, config)
        sid = create_session(db_session, config, user.username, SOURCE_LOCAL)
    token = sign_session(
        config.secret_key, user.username, session_fingerprint(config.secret_key, user.password_hash), session_id=sid
    )
    response.set_cookie(
        SESSION_COOKIE,
        token,
        path=cookie_path(request),
        httponly=True,
        samesite="lax",
        secure=config.cookie_secure,
        max_age=config.session_max_age_seconds,
    )
    return {"username": user.username, "role": user.role, "source": SOURCE_LOCAL}


@router.post("/auth/logout")
def logout(request: Request, response: Response):
    config = request.app.state.cm_config
    # Logout remains public/idempotent, but a stolen copy of a newly issued
    # cookie must stop authenticating once its browser session is revoked.
    token = request.cookies.get(SESSION_COOKIE)
    if token:
        from celery_manager.api.deps import CurrentUser
        from celery_manager.auth.sessions import (
            OIDC_SALT,
            browser_session_id,
            verify_bridge,
            verify_session_claims,
        )
        from celery_manager.auth.state import revoke_session, session_hash
        claims = verify_session_claims(config.secret_key, token, config.session_max_age_seconds)
        bridge_claims = verify_bridge(config.secret_key, token, config.bridge_max_age_seconds)
        oidc_claims = verify_bridge(config.secret_key, token, config.session_max_age_seconds, OIDC_SALT)
        if oidc_claims is not None:
            sid = browser_session_id(config.secret_key, token, config.session_max_age_seconds, salt=OIDC_SALT)
            if sid:
                with request.app.state.cm_session_factory() as db_session:
                    revoke_session(db_session, session_hash(sid),
                                   CurrentUser(oidc_claims["username"], oidc_claims["role"], SOURCE_EXTERNAL,
                                               oidc_claims["subject"]))
        if claims is not None or bridge_claims is not None:
            is_bridge = bridge_claims is not None
            age = config.bridge_max_age_seconds if is_bridge else config.session_max_age_seconds
            sid = browser_session_id(config.secret_key, token, age, bridge=is_bridge)
            if sid:
                principal = (CurrentUser(**bridge_claims, source=SOURCE_EXTERNAL) if is_bridge
                             else CurrentUser(claims[0], "viewer"))
                with request.app.state.cm_session_factory() as db_session:
                    revoke_session(db_session, session_hash(sid), principal)
    # Same attributes as the login cookie: some browsers ignore a deletion
    # whose Secure/SameSite don't match, and a mismatched path deletes nothing.
    response.delete_cookie(
        SESSION_COOKIE,
        path=cookie_path(request),
        httponly=True,
        samesite="lax",
        secure=config.cookie_secure,
    )
    return {"ok": True}


@router.get("/whoami")
def whoami(principal: Principal, request: Request):
    """The signed-in account and its role. The dashboard uses the role only
    to hide controls the account can't use; the server checks it again on
    every state-changing request. ``source`` is ``"local"`` for
    celery-manager's own accounts and ``"external"`` for someone the host
    app signed in, whose password and sign-out belong to the host."""
    return {"username": principal.username, "role": principal.role, "source": principal.source, **({"tenant_id": request.state.cm_tenant_id} if hasattr(request.state, "cm_tenant_id") else {}), **({"subject": principal.subject} if principal.subject else {})}


@router.post("/auth/bridge")
def bridge(request: Request, response: Response, principal: Principal, username: str = Depends(require_viewer)):
    """Opt-in, short-lived dashboard session. Role changes apply on expiry."""
    config = request.app.state.cm_config
    if not config.session_bridge_enabled:
        raise HTTPException(404, "Session bridge is disabled")
    if principal.source == SOURCE_LOCAL:
        raise HTTPException(403, "The bridge requires external authentication")
    # Do not let a bridge cookie renew itself indefinitely.
    from celery_manager.auth.external import authenticate_external
    external = authenticate_external(config, request)
    if external is None or external.role is None:
        raise HTTPException(401, "Fresh external authentication is required")
    from celery_manager.auth.sessions import sign_bridge
    from celery_manager.auth.state import create_session
    with request.app.state.cm_session_factory() as db_session:
        sid = create_session(db_session, config, external.username, SOURCE_EXTERNAL, external.subject,
                             lifetime=config.bridge_max_age_seconds)
    response.set_cookie(SESSION_COOKIE, sign_bridge(config.secret_key, external.username, external.role, external.subject,
                                                  session_id=sid),
                        max_age=config.bridge_max_age_seconds, path=cookie_path(request),
                        httponly=True, secure=config.cookie_secure, samesite="lax")
    return {"username": external.username, "role": external.role, "expires_in": config.bridge_max_age_seconds,
            # The dashboard calls the bridge again at this point, while its bearer token is still valid.
            "renew_after": int(config.bridge_max_age_seconds * 0.8)}


@router.get("/auth/oidc/login")
def oidc_login(request: Request):
    config = request.app.state.cm_config
    if not config.oidc_client_id:
        raise HTTPException(404, "OIDC sign-in is not configured")
    from celery_manager.auth import oidc_flow
    try:
        url, state = oidc_flow.start(config, request)
    except Exception as exc:
        raise HTTPException(502, "The identity provider could not be reached") from exc
    response = RedirectResponse(url, status_code=303)
    response.set_cookie(oidc_flow.STATE_COOKIE, state, max_age=oidc_flow.STATE_MAX_AGE, path=cookie_path(request),
                        httponly=True, secure=config.cookie_secure, samesite="lax")
    return response


@router.get("/auth/oidc/callback")
def oidc_callback(request: Request, code: str = "", state: str = "", error: str = ""):
    config = request.app.state.cm_config
    if not config.oidc_client_id:
        raise HTTPException(404, "OIDC sign-in is not configured")
    from celery_manager.auth import oidc_flow
    from celery_manager.auth.sessions import OIDC_SALT, sign_bridge
    from celery_manager.auth.state import create_session, now
    verifier = oidc_flow.read_state(config, request.cookies.get(oidc_flow.STATE_COOKIE), state)
    if error or not code or verifier is None:
        raise HTTPException(400, "Sign-in was cancelled or the response did not match this browser")
    user, refresh_token = oidc_flow.exchange_code(config, request, code, verifier)
    if user.role is None:
        raise HTTPException(403, f"Your {config.login_provider_name} account ({user.username}) has no access to this dashboard.")
    from celery_manager.auth.state import session_hash
    from celery_manager.db.auth_state import BrowserSession
    with request.app.state.cm_session_factory() as db_session:
        sid = create_session(db_session, config, user.username, SOURCE_EXTERNAL, user.subject)
        key = session_hash(sid)
        row = db_session.get(BrowserSession, key)
        # Sealed with a key derived from secret_key; a dump of the table alone
        # holds nothing the provider would accept.
        row.refresh_token = oidc_flow.stored_refresh_token(config, refresh_token, key)
        row.role, row.roles_checked_at = user.role, now()
        db_session.commit()
    response = RedirectResponse(cookie_path(request).rstrip("/") + "/", status_code=303)
    response.set_cookie(SESSION_COOKIE, sign_bridge(config.secret_key, user.username, user.role, user.subject,
                                                    session_id=sid, salt=OIDC_SALT),
                        max_age=config.session_max_age_seconds, path=cookie_path(request),
                        httponly=True, secure=config.cookie_secure, samesite="lax")
    response.delete_cookie(oidc_flow.STATE_COOKIE, path=cookie_path(request),
                           httponly=True, secure=config.cookie_secure, samesite="lax")
    return response


@router.get("/auth/sessions")
def own_sessions(request: Request, principal: Principal, username: str = Depends(get_current_user)):
    from sqlalchemy import select

    from celery_manager.auth.state import now, session_hash, utc
    from celery_manager.db.auth_state import BrowserSession
    with request.app.state.cm_session_factory() as session:
        rows = session.scalars(select(BrowserSession).where(
            BrowserSession.username == principal.username, BrowserSession.source == principal.source,
            BrowserSession.subject == principal.subject, BrowserSession.expires_at > now(),
            BrowserSession.revoked_at.is_(None)
        ).order_by(BrowserSession.created_at.desc()).limit(100)).all()
        return {"sessions": [{"session_id": row.session_id, "created_at": utc(row.created_at).isoformat(),
                              "expires_at": utc(row.expires_at).isoformat(),
                              "current": bool(principal.session_id and row.session_id == session_hash(principal.session_id))}
                             for row in rows]}


@router.post("/auth/sessions/{session_id}/revoke")
def revoke_own_session(session_id: str, request: Request, principal: Principal,
                       username: str = Depends(require_viewer)):
    from celery_manager.auth.state import revoke_session
    from celery_manager.control.audit import record
    with request.app.state.cm_session_factory() as session:
        if not revoke_session(session, session_id, principal):
            raise HTTPException(404, "Unknown active session")
        record(session, username, "revoke_session", "browser_session", session_id)
    return {"revoked": True}
