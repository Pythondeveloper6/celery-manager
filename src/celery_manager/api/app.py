from __future__ import annotations

from pathlib import Path
from urllib.parse import urlsplit

from fastapi import Depends, FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.routing import APIRoute
from fastapi.staticfiles import StaticFiles

from celery_manager.api.deps import (
    REQUIRED_ROLE_ATTR,
    REQUIRED_SCOPE_ATTR,
    get_current_user,
)
from celery_manager.api.routes import (
    alerts as alert_routes,
)
from celery_manager.api.routes import (
    analytics as analytics_routes,
)
from celery_manager.api.routes import (
    audit as audit_routes,
)
from celery_manager.api.routes import (
    auth as auth_routes,
)
from celery_manager.api.routes import (
    broker as broker_routes,
)
from celery_manager.api.routes import (
    deadletters as deadletter_routes,
)
from celery_manager.api.routes import (
    delayed as delayed_routes,
)
from celery_manager.api.routes import (
    export as export_routes,
)
from celery_manager.api.routes import (
    maintenance as maintenance_routes,
)
from celery_manager.api.routes import (
    metrics as metrics_routes,
)
from celery_manager.api.routes import (
    queues as queue_routes,
)
from celery_manager.api.routes import (
    rabbitmq as rabbitmq_routes,
)
from celery_manager.api.routes import (
    retention as retention_routes,
)
from celery_manager.api.routes import (
    schedules as schedule_routes,
)
from celery_manager.api.routes import (
    settings as settings_routes,
)
from celery_manager.api.routes import (
    tasks as task_routes,
)
from celery_manager.api.routes import (
    unacked as unacked_routes,
)
from celery_manager.api.routes import (
    users as user_routes,
)
from celery_manager.api.routes import (
    workers as worker_routes,
)
from celery_manager.api.routes import (
    workflows as workflow_routes,
)
from celery_manager.api.security import SecurityMiddleware
from celery_manager.api.sse import EventBus, sse_stream
from celery_manager.config import CeleryManagerConfig
from celery_manager.metrics import MetricsCollector
from celery_manager.runtime import setup as setup_runtime

# The placeholder `CeleryManagerConfig.secret_key` ships with. It is public —
# it's in this file and the docs — so a session cookie signed with it can be
# forged for any username by anyone.
_DEFAULT_SECRET_KEY = "change-me"

# Methods a route may serve without declaring a role (any signed-in account
# may read). Everything else changes state and must use `require_role`.
_READ_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})

# The only state-changing routes that need no role: they run before (login)
# or regardless of (logout) a session.
PUBLIC_WRITE_ROUTES = frozenset({("POST", "/api/auth/login"), ("POST", "/api/auth/logout"), ("POST", "/api/v1/auth/login"), ("POST", "/api/v1/auth/logout")})


def _role_of(call) -> str | None:
    return getattr(call, REQUIRED_ROLE_ATTR, None)


def route_required_role(route: APIRoute, extra_dependencies=()) -> str | None:
    """The minimum role a route declares via `require_role`, or None.
    `extra_dependencies` are `Depends(...)` added where its router was
    included."""
    for dep in extra_dependencies:
        role = _role_of(getattr(dep, "dependency", None))
        if role is not None:
            return role
    pending = list(route.dependant.dependencies)
    while pending:
        dependant = pending.pop()
        role = _role_of(dependant.call)
        if role is not None:
            return role
        pending.extend(dependant.dependencies)
    return None


def route_required_scope(route: APIRoute, extra_dependencies=()) -> str | None:
    """The API-token scope a route declares via `require_role(scope=...)`
    (NO_SCOPE when no scope grants it), or None if it declares none."""
    for dep in extra_dependencies:
        call = getattr(dep, "dependency", None)
        if _role_of(call) is not None:
            return getattr(call, REQUIRED_SCOPE_ATTR, None)
    pending = list(route.dependant.dependencies)
    while pending:
        dependant = pending.pop()
        if _role_of(dependant.call) is not None:
            return getattr(dependant.call, REQUIRED_SCOPE_ATTR, None)
        pending.extend(dependant.dependencies)
    return None


def iter_api_routes(routes, prefix: str = "", dependencies=()):
    """Yield (full path, APIRoute, include-level dependencies) for every API
    route, however deeply its router was included.

    Older FastAPI copies an included router's routes into the parent;
    newer releases (0.16x) keep the included router whole behind a wrapper
    exposing `original_router` and `include_context`. Both are walked.
    """
    for route in routes:
        if isinstance(route, APIRoute):
            yield prefix + route.path, route, tuple(dependencies)
        elif hasattr(route, "original_router"):
            context = getattr(route, "include_context", None)
            yield from iter_api_routes(
                route.original_router.routes,
                prefix + (getattr(context, "prefix", "") or ""),
                (*dependencies, *(getattr(context, "dependencies", None) or ())),
            )


def unclassified_write_routes(app: FastAPI) -> list[tuple[str, str]]:
    """Every (method, path) that can change state but declares no role."""
    missing = []
    found = False
    for path, route, dependencies in iter_api_routes(app.routes):
        found = True
        for method in sorted(route.methods - _READ_METHODS):
            if (method, path) in PUBLIC_WRITE_ROUTES:
                continue
            if route_required_role(route, dependencies) is None:
                missing.append((method, path))
    if not found and app.routes:
        # A FastAPI release that hides routes some new way must not turn
        # this check into a silent pass.
        raise RuntimeError("could not enumerate the app's API routes to check their roles")
    return missing


def unscoped_write_routes(app: FastAPI) -> list[tuple[str, str]]:
    """Every (method, path) that can change state, declares a role, but
    declares no API-token scope (use a scope or NO_SCOPE)."""
    missing = []
    for path, route, dependencies in iter_api_routes(app.routes):
        for method in sorted(route.methods - _READ_METHODS):
            if (method, path) in PUBLIC_WRITE_ROUTES or route_required_role(route, dependencies) is None:
                continue
            if route_required_scope(route, dependencies) is None:
                missing.append((method, path))
    return missing


# Read routes that run before or without a dashboard sign-in, or that answer
# every principal the same way (whoami). Every other read route must go
# through `get_current_user` or `require_role`, which apply API token scopes.
PUBLIC_READ_ROUTES = frozenset({
    "/api/auth/options", "/api/whoami", "/api/auth/oidc/login", "/api/auth/oidc/callback",
    "/api/settings", "/metrics", "/livez", "/readyz",
})


def unscoped_read_routes(app: FastAPI) -> list[tuple[str, str]]:
    """Every (method, path) of a read route that skips the API token scope
    check: neither `get_current_user` nor a `require_role` dependency."""
    missing = []
    for path, route, dependencies in iter_api_routes(app.routes):
        methods = route.methods & _READ_METHODS
        if not methods or path.replace("/api/v1/", "/api/", 1) in PUBLIC_READ_ROUTES:
            continue
        calls = {getattr(dep, "dependency", None) for dep in dependencies}
        pending = list(route.dependant.dependencies)
        while pending:
            dependant = pending.pop()
            calls.add(dependant.call)
            pending.extend(dependant.dependencies)
        if get_current_user in calls or any(_role_of(call) is not None for call in calls if call is not None):
            continue
        missing.extend((method, path) for method in sorted(methods))
    return missing


def _check_link(name: str, url: str | None) -> None:
    """`login_url` / `logout_url` end up in an `<a href>`. Only a same-site
    path or an http(s) URL: a `javascript:` URL there would run in the
    dashboard's origin for everyone who clicks it."""
    if url is None:
        return
    # Browsers read `\` as `/` (so `/\evil.example` is another host) and
    # drop tabs and newlines inside URLs, so neither may appear at all.
    if isinstance(url, str) and url.isprintable() and "\\" not in url and " " not in url:
        parts = urlsplit(url)
        if (parts.scheme in ("http", "https") and parts.netloc) or (
            # A path, but not `//evil.example` (scheme-relative: another host).
            not parts.scheme and not parts.netloc and url.startswith("/") and not url.startswith("//")
        ):
            return
    raise ValueError(f"CeleryManagerConfig.{name} must be a path starting with '/' or an http(s) URL, not {url!r}")


def _check_sign_in_options(config: CeleryManagerConfig) -> None:
    if config.authenticate_request is not None and not callable(config.authenticate_request):
        raise ValueError("CeleryManagerConfig.authenticate_request must be a callable taking the request")
    if not config.local_login_enabled and config.authenticate_request is None and not config.principal_providers:
        raise ValueError(
            "CeleryManagerConfig.local_login_enabled is False but no authenticate_request is set, "
            "so nobody could sign in. Set authenticate_request (see celery_manager.integrations) "
            "or leave local login on."
        )
    _check_link("login_url", config.login_url)
    _check_link("logout_url", config.logout_url)


def create_asgi_app(config: CeleryManagerConfig) -> FastAPI:
    """Only the app from `create_app`, for an ASGI server's factory option."""
    return create_app(config)[0]


def create_app(config: CeleryManagerConfig):
    """Build the celery-manager FastAPI app. Returns (app, session_factory)
    — callers that need direct DB access (tests, the events listener CLI)
    use the session_factory; HTTP consumers just use the app."""
    # Checked here rather than in CeleryManagerConfig: worker and listener
    # processes build the same config but never sign or verify a session, so
    # they're free to leave secret_key alone. Only a process serving HTTP is
    # a forgery risk, and it should refuse to start, not start insecurely.
    if not config.secret_key or not config.secret_key.strip() or config.secret_key == _DEFAULT_SECRET_KEY:
        raise ValueError(
            "CeleryManagerConfig.secret_key is unset or still the default "
            f"{_DEFAULT_SECRET_KEY!r}; anyone could forge a dashboard session with it. "
            "Set it to a private random value, e.g. the output of "
            '`python -c "import secrets; print(secrets.token_urlsafe(32))"`.'
        )

    _check_sign_in_options(config)

    # Single shared entry point for "wire celery-manager into this process"
    # (init_db + session factory + decorator configure) rather than an inline
    # copy of it, so the API process and the worker process — which must call
    # `celery_manager.setup(config)` itself, see runtime.setup's docstring —
    # can never drift out of sync.
    session_factory = setup_runtime(config)

    from celery_manager.schedulers.service import ScheduleService
    config._schedule_service = ScheduleService(config, session_factory)
    if config.celery_app is not None:
        config._schedule_service.refresh(force=True)

    from celery_manager import __version__

    # No public schema or interactive docs: the route list is served only to
    # signed-in users (below), and Swagger/ReDoc would load third-party
    # scripts into the dashboard's origin.
    app = FastAPI(title="celery-manager", version=__version__, openapi_url=None, docs_url=None, redoc_url=None)
    from celery_manager.control.policy import DispatchDenied

    @app.exception_handler(DispatchDenied)
    async def denied(request, exc):
        return JSONResponse({"detail": str(exc)}, status_code=exc.status_code)

    from celery_manager.api.monitoring import MonitoringOnlyMiddleware
    app.add_middleware(MonitoringOnlyMiddleware, config=config)
    app.state.cm_config = config
    app.state.cm_session_factory = session_factory
    from celery_manager.tenancy import install_tenant_isolation
    install_tenant_isolation(app, session_factory, config)
    # The bus polls the DB change feed for writes made by other processes
    # (events listener, workers); see api/sse.py.
    app.state.cm_event_bus = EventBus(session_factory, poll_interval=config.live_poll_interval_seconds)
    # Shared by /metrics and the optional OpenTelemetry export, so both read
    # one cached snapshot. Built even when metrics are disabled: it does no
    # work until something asks.
    app.state.cm_metrics = MetricsCollector(config, session_factory)
    if config.live_stream not in ("sse", "poll"):
        raise ValueError("live_stream must be 'sse' or 'poll'")
    from celery_manager.auth.roles import validate_role
    validate_role(config.log_view_role)
    from celery_manager.api.security import inline_script_hashes
    app.add_middleware(SecurityMiddleware, trusted_origins=config.trusted_origins, frame_ancestors=config.frame_ancestors,
                       script_hashes=inline_script_hashes(Path(__file__).parent.parent / "dashboard" / "static" / "index.html"),
                       max_body_bytes=config.max_request_body_bytes)
    if config.trusted_origins:
        from starlette.middleware.cors import CORSMiddleware
        app.add_middleware(CORSMiddleware, allow_origins=list(config.trusted_origins),
                           allow_credentials=True, allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE"],
                           allow_headers=["Authorization", "Content-Type", "X-CM-Action-Reason", "X-CM-Confirm-Environment"])

    from celery_manager.api.routes.health import router as health_router
    from celery_manager.api.routes.locks import router as locks_router
    app.include_router(locks_router)
    app.include_router(health_router)
    from celery_manager.api.routes.custom_health import router as custom_health_router
    from celery_manager.api.routes.operations import router as operations_router
    app.include_router(custom_health_router)
    app.include_router(operations_router)
    app.include_router(auth_routes.router)
    # Before task_routes: /api/tasks/export must win over /api/tasks/{task_id}.
    app.include_router(export_routes.router)
    app.include_router(task_routes.router)
    app.include_router(deadletter_routes.router)
    from celery_manager.api.routes.schedule_backend import (
        router as schedule_backend_router,
    )
    app.include_router(schedule_backend_router)
    from celery_manager.api.routes.schedule_reconcile import router as reconcile_router
    app.include_router(reconcile_router)
    app.include_router(schedule_routes.router)
    app.include_router(maintenance_routes.router)
    app.include_router(audit_routes.router)
    app.include_router(settings_routes.router)
    app.include_router(retention_routes.router)
    app.include_router(metrics_routes.router)

    # Container probes: no credentials, no broker. /readyz checks the
    # database within one second.
    @app.get("/livez", include_in_schema=False)
    def livez():
        return {"status": "ok"}

    @app.get("/readyz", include_in_schema=False)
    def readyz():
        from sqlalchemy import text

        from celery_manager.doctor import _bounded

        def ping():
            with session_factory() as session:
                session.execute(text("SELECT 1"))
        ok, _ = _bounded(config, "readyz", ping, 1.0)
        return JSONResponse({"status": "ok" if ok else "unavailable"}, status_code=200 if ok else 503)
    app.include_router(user_routes.router)
    app.include_router(analytics_routes.router)
    from celery_manager.api.routes.llm import router as llm_router
    app.include_router(llm_router)
    app.include_router(worker_routes.router)
    app.include_router(delayed_routes.router)
    app.include_router(unacked_routes.router)
    app.include_router(queue_routes.router)
    app.include_router(broker_routes.router)
    app.include_router(rabbitmq_routes.router)
    app.include_router(workflow_routes.router)
    app.include_router(alert_routes.router)
    from celery_manager.api.routes.flower import router as flower_router
    app.include_router(flower_router)
    from celery_manager.api.routes.tokens import router as token_router
    app.include_router(token_router)

    if config.live_stream == "sse":
        @app.get("/api/stream")
        def stream(request: Request, username: str = Depends(get_current_user)):
            from fastapi import HTTPException as FastAPIHTTPException
            from starlette.concurrency import run_in_threadpool

            from celery_manager.api.deps import SESSION_COOKIE, get_current_principal
            cookie = request.cookies.get(SESSION_COOKIE)

            async def _still_authenticated() -> bool:
                try:
                    await run_in_threadpool(get_current_principal, request, cookie)
                except FastAPIHTTPException:
                    return False
                return True

            return StreamingResponse(
                sse_stream(app.state.cm_event_bus, check_auth=_still_authenticated),
                media_type="text/event-stream",
                headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
            )

    from celery_manager.api.versioning import install_v1
    install_v1(app, list(iter_api_routes(app.routes)))

    @app.get("/openapi.json", include_in_schema=False)
    def openapi_document(username: str = Depends(get_current_user)):
        return JSONResponse(app.openapi())

    # Fail closed: a new state-changing route that forgot `require_role`
    # would otherwise be open to every signed-in viewer. Refuse to build the
    # app instead, so the mistake surfaces in the first test run.
    missing = unclassified_write_routes(app)
    if missing:
        listed = ", ".join(f"{method} {path}" for method, path in missing)
        raise RuntimeError(f"state-changing routes without a role (use require_role): {listed}")
    unscoped = unscoped_write_routes(app)
    if unscoped:
        listed = ", ".join(f"{method} {path}" for method, path in unscoped)
        raise RuntimeError(f"state-changing routes without an API token scope (use require_role(role, scope=...)): {listed}")
    unchecked = unscoped_read_routes(app)
    if unchecked:
        listed = ", ".join(f"{method} {path}" for method, path in unchecked)
        raise RuntimeError(f"read routes that skip the API token scope check (use get_current_user): {listed}")

    static_dir = Path(__file__).parent.parent / "dashboard" / "static"
    if static_dir.exists():
        app.mount("/", StaticFiles(directory=static_dir, html=True), name="dashboard")

    return app, session_factory
