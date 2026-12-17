from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from celery_manager.db.identity import portable_text_fits

if TYPE_CHECKING:
    from celery import Celery
    from starlette.requests import Request

    from celery_manager.auth.external import ExternalUser


@dataclass
class CeleryManagerConfig:
    """Runtime configuration for celery-manager.

    celery_app: the host application's Celery instance. Used for task
        introspection (registered task names) and control calls
        (revoke/terminate).
    db_url: SQLAlchemy connection URL for celery-manager's own storage.
        Defaults to a local SQLite file; swap to any SQLAlchemy-supported
        DB (Postgres, MySQL, ...) for production use.
    secret_key: used to sign session cookies for the built-in auth. The
        default is a public placeholder: `create_app()` refuses to start
        with it (or an empty key), since anyone could forge a session from
        it. Processes that don't serve HTTP (workers, the events listener)
        never sign sessions and may leave it as-is.
    eta_tolerance_seconds: how far apart two timestamps of the same
        interval-schedule occurrence may be and still match. With beat
        running the stamping scheduler (`celery_manager.beat:Scheduler`) the
        decorator matches a skip/cancel by the occurrence beat stamped on the
        message: crontab/solar exactly, interval schedules within this
        window (capped at half the interval). The dashboard also uses it to
        match saved overrides to listed occurrences. Only for messages with
        no occurrence headers from a beat that has never stamped one (an
        older beat during an upgrade) is it still compared with "now", the
        previous behaviour.
    missed_run_grace_seconds: how long after a scheduled run was due it may
        still arrive before the dashboard reports it as missed. Detection
        needs beat to run the stamping scheduler
        (`celery_manager.beat:Scheduler`); see the decorator docs. Raise it
        if your broker or workers are routinely slow to start a run.
    export_max_rows: hard cap on rows in one `GET /api/tasks/export` download.
        Larger results are cut off (newest first) and flagged with an
        `X-Export-Truncated: true` header.
    cookie_secure: sets the `Secure` flag on the session cookie, so the
        browser only ever sends it over HTTPS. Defaults to True — the
        session cookie is a bearer credential for the whole dashboard, and
        a default of False would silently ship every deployment that never
        thought about it with a cookie leakable over plain HTTP. Set it to
        False only for local HTTP development, where there is no HTTPS to
        send it over.
    auto_migrate: when True (the default), `init_db()` upgrades the
        database schema to the latest revision at startup, in every process
        that calls it (API, workers, events listener; concurrent upgrades
        are serialised by a lock). Set it to False to run migrations as a
        separate deploy step with `celery-manager migrate`; `init_db()`
        then leaves the database untouched and only logs a warning if the
        schema isn't current.
    inspect_timeout_seconds: how long the Workers page (and the worker
        control endpoints) wait for workers to answer a broadcast
        (`inspect()`, `pool_grow`, `rate_limit`, ...). Kept short because
        the request blocks for it: a worker that hasn't answered within a
        second is, for an operator, effectively offline.
    live_poll_interval_seconds: how often, while at least one dashboard
        has the live stream (`/api/stream`) open, each API process polls
        `task_runs` for rows other processes changed (the events listener,
        workers) and pushes them to the browser. Lower is snappier and
        costs one small indexed query per interval per API process; nothing
        is polled while nobody is watching.
    schedule_editing: allow operators to change a schedule's crontab or
        interval from the dashboard. Off by default because an edit only
        takes effect when beat runs celery-manager's database-backed
        scheduler (`celery -A app beat -S celery_manager.beat:DatabaseScheduler`,
        with `app.conf.celery_manager_db_url` pointing at this `db_url`);
        with the plain `Scheduler`, or any other, beat never reads the edit
        and the dashboard would promise runs that don't happen. While False
        the edit route answers 409, saved edits are ignored when listing
        upcoming runs, and the dashboard shows the editor disabled with the
        reason. Turn it on in the API process once beat runs that scheduler.
    metrics_token: bearer token for `GET /metrics` (Prometheus). None, the
        default, disables the endpoint entirely: it answers 404. When set,
        scrapers must send `Authorization: Bearer <token>`. Treat it like a
        password; unlike the dashboard session it is not tied to a user.
    metrics_cache_seconds: how long the computed metrics snapshot is reused,
        so many scrapers (or a scrape storm) cost one database pass and one
        broker round trip per interval. 0 disables the cache.
    dashboard_url: the dashboard's public address, e.g.
        `https://ops.example.com/celery/`. Alert messages link to the
        relevant page under it (the task, queue, worker or schedule). None,
        the default, sends messages without links: a process outside the
        web server cannot work out the URL people reach the dashboard on.
    smtp_host: SMTP server for email alert channels. None (the default)
        disables email delivery: an email channel's messages then fail
        with an explanation, recorded on the channel. SMTP settings live
        here, never in the database, so the password is never part of an
        API response or a database dump.
    smtp_port: SMTP port. 587 (submission with STARTTLS) by default.
    smtp_username: SMTP login. None sends without authenticating.
    smtp_password: SMTP password, used only with `smtp_username`.
    smtp_use_tls: upgrade the SMTP connection with STARTTLS before
        logging in. True by default; turn it off only for a local relay.
    alert_email_from: the From address of alert emails. Required for
        email channels; there is no safe default.
    alert_send_timeout_seconds: the time limit for each outbound alert
        delivery (one Slack post, one webhook call, one SMTP session). A
        channel that doesn't answer in time is recorded as failed and the
        other channels are still tried.
    alert_interval_seconds: how often the alerts evaluator
        (`celery-manager alerts`, or `events --with-alerts`) checks every
        rule. Each check costs one worker ping (only with worker_offline
        rules), one broker queue listing (only with queue_backlog rules)
        and a few indexed `task_runs` queries.
    queue_sample_interval_seconds: how often the events listener
        (`celery-manager events`) records every queue's broker depth for the
        depth history charts and the `queue_growing` alert. 0 turns sampling
        off. Each sample is one queue listing (the same deadline-bounded
        broker call the Queues page makes) and one small insert per queue.
        With several listener processes only one samples per interval
        (best-effort; see docs/queues.md).
    queue_sample_retention_days: how long depth samples are kept. Older ones
        are deleted by the retention prune and, hourly, by the sampler
        itself. 0 keeps them forever.
    authenticate_request: sign in with the host application's own users
        instead of (or as well as) celery-manager's accounts. A callable
        taking the Starlette ``Request`` and returning
        ``celery_manager.integrations.ExternalUser(username, role)``, or None
        when the request isn't signed in to the host. It is asked first, on
        every request, so the host's answer (including a demotion or a
        removed user) applies immediately; None falls back to the local
        ``cm_session`` accounts. ``role=None`` means "a host user with no
        access" and is a 403; an unknown role, a wrong return type or an
        exception is a 500 (fail closed, never a fallback). Called from a
        worker thread, so it may block on an ORM query; an ``async def``
        works too. Ready-made ones for Django and Flask live in
        ``celery_manager.integrations``; see docs/integrations.md.
    local_login_enabled: whether celery-manager's own accounts can still
        sign in. Set it to False with ``authenticate_request`` to make the
        host app the only way in: the login form is replaced by a "Sign in
        with ..." link, ``POST /api/auth/login`` is refused and existing
        ``cm_session`` cookies stop working. ``create_app()`` refuses False
        without an authenticator, since nobody could sign in.
    login_url: where the dashboard sends people to sign in to the host app
        (a path like ``/accounts/login/?next={next}`` or an http(s) URL).
        ``{next}`` is replaced with the dashboard's own address, URL-encoded,
        so the host can send them back. Without it the dashboard can only
        say "sign in to <host> first".
    logout_url: where "Sign out" goes for someone signed in through the host
        (a plain link, so a GET). Without it, those users get no sign-out
        button in the dashboard: clearing celery-manager's cookie would not
        sign them out of the host, and they would be straight back in.
    login_provider_name: what the dashboard calls the host app on the sign-in
        screen and in the sidebar ("Sign in with Acme Admin").
    queue_browser_show_args: show task arguments when browsing the messages
        waiting in a queue (`GET /api/queues/{name}/messages`). True by
        default, matching task runs, where every role sees arguments (see
        docs/roles.md). Set it to False if your task arguments carry secrets
        you don't want read off the broker: the arguments are then left out
        of the response for every role, not just hidden in the dashboard.
    queue_browser_amqp: allow browsing RabbitMQ queues. Off by default
        because RabbitMQ can't show a message without handing it out: each
        message looked at is taken without acknowledgement and rejected back
        onto the queue, which marks it redelivered and may move it to the
        front. While False the endpoint answers `supported: false` with the
        reason. Redis browsing is read-only and needs no switch.
    rabbitmq_management_url: the RabbitMQ management API, e.g.
        ``http://rabbit:15672``. Turns on the RabbitMQ panel on the Queues
        page (consumers, unacknowledged messages, rates, queue type, node
        alarms), the rabbitmq metrics, the ``rabbitmq_alarm`` alert kind and
        the dead-letter queue view. None (the default) leaves them off; so
        does a broker that isn't RabbitMQ. The vhost is the broker URL's.
        Redirects are never followed (they would resend the credentials).
    rabbitmq_management_username: the management API login. A user with the
        ``monitoring`` tag is enough to read; browsing
        a dead-letter queue also needs read permission on it (requeue uses
        the broker URL's user)
        (see docs/rabbitmq.md).
    rabbitmq_management_password: its password. Like ``smtp_password`` it
        lives only here: never in the database, an API response, a log line
        or the config's repr().
    rabbitmq_management_verify_tls: verify the management API's TLS
        certificate (https URLs). Turn it off only for a test broker with a
        self-signed certificate.
    rabbitmq_management_timeout_seconds: the time limit for one management
        API operation (all of its HTTP calls together). Short on purpose:
        the Queues page polls it every few seconds.
    rabbitmq_dlq_patterns: queue-name patterns (fnmatch) that count as
        dead-letter queues even when no queue's dead-letter exchange points
        at them. Queues that are the target of some queue's
        ``x-dead-letter-exchange`` are found without a pattern.
    """

    celery_app: Celery | None = None
    db_url: str = "sqlite:///celery_manager.db"
    secret_key: str = "change-me"
    eta_tolerance_seconds: int = 60
    missed_run_grace_seconds: int = 300
    cookie_secure: bool = True
    export_max_rows: int = 50_000
    auto_migrate: bool = True
    inspect_timeout_seconds: float = 1.0
    live_poll_interval_seconds: float = 1.0
    schedule_editing: bool = False
    metrics_token: str | None = None
    metrics_cache_seconds: float = 5.0
    # Also emit Flower's metric names (flower_worker_online,
    # flower_task_runtime_seconds, ...) beside celery-manager's own.
    metrics_flower_names: bool = False
    dashboard_url: str | None = None
    smtp_host: str | None = None
    smtp_port: int = 587
    smtp_username: str | None = None
    # Kept out of repr() so a logged or printed config doesn't carry it.
    smtp_password: str | None = field(default=None, repr=False)
    smtp_use_tls: bool = True
    alert_email_from: str | None = None
    alert_send_timeout_seconds: float = 10.0
    alert_interval_seconds: float = 60.0
    # When False, outbound alert webhooks/Slack/Teams/PagerDuty refuse loopback,
    # RFC1918, link-local and cloud metadata IPs after DNS resolution.
    alert_webhook_allow_private_ips: bool = True
    queue_sample_interval_seconds: float = 60.0
    queue_sample_retention_days: int = 14
    authenticate_request: Callable[[Request], ExternalUser | None | Awaitable[ExternalUser | None]] | None = None
    local_login_enabled: bool = True
    login_url: str | None = None
    logout_url: str | None = None
    login_provider_name: str = "your app"
    queue_browser_show_args: bool = True
    queue_browser_amqp: bool = False
    rabbitmq_management_url: str | None = None
    rabbitmq_management_username: str | None = None
    # Kept out of repr() so a logged or printed config doesn't carry it.
    rabbitmq_management_password: str | None = field(default=None, repr=False)
    rabbitmq_management_verify_tls: bool = True
    rabbitmq_management_timeout_seconds: float = 3.0
    rabbitmq_dlq_patterns: list[str] = field(default_factory=lambda: ["*.dlq", "*.dead", "dlq.*"])

    # Production controls. None allows registered user tasks; an empty collection
    # disables dashboard dispatch. Callable receives (task_name, principal).
    startable_tasks: object = None
    # API tokens: every token must expire within this many days and may not
    # hold a role above api_token_max_role (raise it to "admin" on purpose).
    api_token_max_days: int = 90
    api_token_max_role: str = "operator"
    allow_queue_override: bool = False
    retry_edit_args: bool = True
    args_schemas: dict = field(default_factory=dict)
    log_capture: bool = True
    log_capture_level: int = 0
    log_capture_max_bytes: int = 256_000
    log_capture_loggers: tuple[str, ...] = ()
    log_redactor: Callable[[str], str] | None = None
    # Captured log lines pass through redaction.scrub_text (same keys and
    # credential patterns as arguments) before log_redactor sees them.
    log_scrub: bool = True
    log_view_role: str = "viewer"
    # Redaction of stored arguments, results, exceptions and tracebacks; see
    # celery_manager.redaction. `sensitive_keys` are regexes matched anywhere
    # in a key; () turns key redaction off. `payload_redactor(kind, task_name,
    # value)` runs last; kind is args, kwargs, result, exception or traceback.
    sensitive_keys: tuple[str, ...] = (
        "password", "passwd", "secret", "token", "authorization", "cookie", "api.?key", "credential", "signature",
    )
    payload_redactor: Callable[[str, str, object], object] | None = None
    args_view_role: str = "viewer"
    traceback_view_role: str = "viewer"
    result_view_role: str = "viewer"
    exception_view_role: str = "viewer"
    # Per-task rules that every process sees (listener, reconciler, publish
    # hook), keyed by fnmatch glob: {"reports.*": {"args": True, "kwargs":
    # ("token", "payload.email"), "result": True, "store_args": False}}.
    # Merged with @track(redact_args=..., redact_kwargs=...).
    redact_tasks: dict = field(default_factory=dict)
    # "global": a task with no rule gets the global rules only. "all": a task
    # name with no rule here and no @track rule in this process is stored
    # with placeholders for every argument value.
    redact_unknown_tasks: str = "global"
    store_results: bool = True
    result_max_bytes: int = 64_000
    live_stream: str = "sse"
    trusted_origins: tuple[str, ...] = ()
    frame_ancestors: tuple[str, ...] = ()
    principal_providers: tuple = ()
    session_max_age_seconds: int = 604800
    bridge_max_age_seconds: int = 300
    session_bridge_enabled: bool = False
    # Built-in sign-in with an OIDC provider (authorization code + PKCE). Needs
    # an OIDCBearerProvider in principal_providers for issuer, audience and
    # roles; sessions last session_max_age_seconds.
    oidc_client_id: str | None = None
    oidc_client_secret: str | None = field(default=None, repr=False)
    oidc_scopes: tuple[str, ...] = ("openid", "profile", "offline_access")
    oidc_redirect_path: str = "/api/auth/oidc/callback"
    oidc_role_refresh_seconds: int = 900
    # A refresh that cannot reach the provider (timeout, reset, 5xx) keeps the
    # role this long past the due time; a refusal (HTTP 400/401) ends the
    # session at once.
    oidc_refresh_grace_seconds: int = 300
    # Keep the provider's refresh token (sealed with secret_key) to re-read
    # the role. False stores none: the session ends at the first refresh,
    # oidc_role_refresh_seconds after sign-in.
    oidc_store_refresh_token: bool = True
    # What the dashboard sends: "cookie" or "bearer" (host keeps the token).
    auth_mode: str = "cookie"
    db_schema: str | None = None
    engine_options: dict = field(default_factory=dict)
    scheduler_backend: object = None
    schedule_sync_interval_seconds: float = 30.0
    # Tasks wrapped by celery_manager.task:TrackedTask: fnmatch globs, minus
    # track_exclude. "task" pause only skips the body; "backend" also disables
    # the beat entry on a writable scheduler_backend (no timed pauses).
    track_tasks: str | tuple[str, ...] = "*"
    track_exclude: str | tuple[str, ...] = ()
    pause_mode: str = "task"
    # `doctor` warns when no retention rule is set past this many task_runs
    # rows (None turns the check off).
    doctor_retention_warn_rows: int | None = 1_000_000
    # Writes made inside tasks and requests (decorator, progress, publish
    # hook, outbound calls) go through their own engine. The timeout bounds
    # its connect, pool wait and statement time (None: the driver's own);
    # migrations and dashboard reads use the general engine and are not
    # bounded by it. A write that succeeds but takes longer than
    # `telemetry_slow_seconds` (None: the timeout) counts as a failure.
    # After `telemetry_breaker_failures` consecutive failures the worker
    # (all children of a prefork pool together) skips them for
    # `telemetry_breaker_seconds`.
    telemetry_timeout_seconds: float | None = 2.0
    telemetry_slow_seconds: float | None = None
    telemetry_breaker_failures: int = 3
    telemetry_breaker_seconds: float = 30.0
    # When the skip/pause/maintenance check cannot be read:
    #   "run"            run the body (fail open, the default);
    #   "skip_scheduled" skip beat firings only, run every other call;
    #   "retry"          requeue the message after control_check_retry_seconds,
    #                    up to control_check_max_retries times, then run.
    # The legacy value "skip" maps to "skip_scheduled" with a DeprecationWarning.
    control_check_on_failure: str = "run"
    control_check_retry_seconds: float = 30.0
    control_check_max_retries: int = 20
    # How long @track trusts a read that found nothing configured for a
    # schedule (no override, pause or maintenance window) before reading
    # again. A pause set from another process takes effect within this
    # delay; 0 reads on every run. The stored-revoke check is always per run.
    control_cache_seconds: float = 5.0
    # "thread" records published tasks from a bounded background queue, so a
    # publishing request never waits on the monitoring database.
    publish_hook_mode: str = "sync"
    # How long a stored revoke is re-sent and honoured when the task's ETA is
    # unknown (with an ETA: until the ETA plus an hour, if later).
    revoke_retention_hours: int = 48
    # "snapshot": the Workers and Queues pages read what `celery-manager
    # events` stored every `inspect_snapshot_seconds` instead of asking the
    # broker per request (for a dashboard mounted in a synchronous WSGI host).
    inspect_source: str = "live"
    # celery_manager.contrib.http: calls stored per run, and how long kept.
    external_calls_max_per_run: int = 200
    external_call_retention_days: int = 30
    # Hourly housekeeping thread of `celery-manager events`: expired revokes,
    # schedule firings and outbound calls past their retention, attempt rows
    # whose run is gone. 0 turns the thread off.
    housekeeping_interval_seconds: float = 3600.0
    schedule_firing_retention_days: int = 14
    # Pending calls of a long run are written this often (0: only with the
    # run's outcome).
    external_calls_flush_seconds: float = 10.0
    inspect_snapshot_seconds: float = 10.0
    # How often `cancel_requested()` re-reads the flag per run.
    cancel_check_interval_seconds: float = 2.0
    # Escalation for a cooperative cancel the task does not honour: once this
    # many seconds pass, the reconciler revokes the run; after as many again,
    # it terminates it with SIGTERM. None (default): never escalate.
    cancel_grace_seconds: float | None = None
    cron_parser: object = None
    tenant_resolver: Callable[[Request, object], str | None | Awaitable[str | None]] | None = None
    lock_provider: object = None  # LockProvider; Redis is inferred only for a Redis broker
    observer_fail_open: bool = True
    observer_context_max_bytes: int = 16_384
    observer_metadata_keys: tuple[str, ...] | None = ("integration", "request_id", "trace_id", "environment", "deployment_id", "resource_id")
    observer_error_callback: Callable[[dict], None] | None = None
    observer_store_results: bool = False
    login_backoff_threshold: int = 5
    login_backoff_max_seconds: int = 300
    login_backoff_reset_seconds: int = 3600

    worker_heartbeat_retention_days: int = 7
    # Events listener: longest wait between broker reconnect attempts, and how
    # many events in a row may fail to be stored before the process gives up.
    listener_reconnect_max_seconds: float = 30.0
    listener_max_consecutive_errors: int = 50
    # A task event whose own timestamp is further than this from the listener's
    # clock is assumed to come from a wrong worker clock; arrival time is used.
    event_clock_skew_seconds: float = 300.0
    # Reconciler (`celery-manager reconcile`, or a thread of `events`): how
    # often it runs (0 turns the thread off), how long a run must have been
    # untouched before it is checked, and how many runs one transaction covers.
    reconcile_interval_seconds: float = 60.0
    reconcile_after_seconds: float = 60.0
    reconcile_batch_size: int = 200
    # After the reconciler thread starts (or its listener takes the lease) it
    # marks nothing `lost` for this long, so a worker list left stale by an
    # outage is refreshed first. `lost` runs older than `reconcile_lost_days`
    # (by their last update) are no longer looked up; 0 stops looking them up.
    reconcile_warmup_seconds: float = 180.0
    reconcile_lost_days: int = 1
    # Events listener batching: events are committed together once this many
    # are buffered or the oldest has waited `event_flush_ms`. 1 (or a flush
    # time of 0) commits each event on its own, as before.
    event_batch_size: int = 200
    event_flush_ms: int = 250
    # The automatic upgrade (init_db with auto_migrate) refuses a revision
    # that blocks writes to task_runs (plain index builds, column rewrites)
    # when the table has more rows than this; run `celery-manager migrate
    # --allow-blocking` in a maintenance window instead. None disables it.
    auto_migrate_max_rows: int | None = 1_000_000
    # Seconds of a store-backed lease (one app_settings row) that lets only
    # one `celery-manager events` process capture and run the sampler,
    # reconciler, snapshots and housekeeping. None: every listener captures (no lease).
    listener_lease_seconds: float | None = None
    # LLM usage rows (record_llm_usage) are kept this many days; 0 keeps them.
    llm_call_retention_days: int = 90
    # Optional prices in USD per million tokens, used when a call does not
    # report its own cost: {"model-id": {"input": 3.0, "output": 15.0,
    # "cache_read": 0.3, "cache_write": 3.75}}. Only "input" and "output" are
    # required. Longest matching model-id prefix wins. Nothing is built in,
    # because prices change.
    llm_prices: dict = field(default_factory=dict)
    environment_name: str = ""
    operator_safeguards: bool = False
    # Destructive bulk endpoints (queue purge, bulk retry) refuse requests that
    # do not echo the scope back: the queue name, or the number of runs.
    require_typed_confirmation: bool = False
    health_probes: tuple = ()
    probe_timeout_seconds: float = 3.0
    probe_freshness_seconds: float = 120.0
    health_observation_retention_days: int = 7
    # Requests with a larger body get 413 before anything parses them. The
    # biggest legitimate body is a schedule CSV import (1 MB of text).
    max_request_body_bytes: int = 4 * 1024 * 1024


    def __post_init__(self):
        if not isinstance(self.max_request_body_bytes, int) or self.max_request_body_bytes < 1:
            raise ValueError("max_request_body_bytes must be a positive integer")
        if self.tenant_resolver is not None and not callable(self.tenant_resolver):
            raise TypeError("tenant_resolver must be a trusted host callable")
        if isinstance(self.api_token_max_days, bool) or not isinstance(self.api_token_max_days, int) or not 1 <= self.api_token_max_days <= 3650:
            raise ValueError("api_token_max_days must be an integer from 1 to 3650")
        from celery_manager.auth.roles import validate_role
        validate_role(self.api_token_max_role)
        if not portable_text_fits(self.environment_name, 100) or (self.environment_name and not self.environment_name.isprintable()):
            raise ValueError("environment_name must contain at most 100 printable UTF-16 code units")
        if self.operator_safeguards and not self.environment_name.strip():
            raise ValueError("operator_safeguards requires an explicit environment_name")
        import math
        for name in ("probe_timeout_seconds", "probe_freshness_seconds"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be finite positive seconds")
        grace = self.cancel_grace_seconds
        if grace is not None and (isinstance(grace, bool) or not isinstance(grace, (int, float))
                                  or not math.isfinite(grace) or grace <= 0):
            raise ValueError("cancel_grace_seconds must be None or finite positive seconds")
        if not 0.01 <= self.probe_timeout_seconds <= 30 or not 1 <= self.probe_freshness_seconds <= 86400:
            raise ValueError("Probe timeout must be 0.01..30 and freshness 1..86400 seconds")
        from celery_manager.health_probes import validate_probes
        validate_probes(self.health_probes)
        if isinstance(self.health_observation_retention_days, bool) or not isinstance(self.health_observation_retention_days, int) or not 1 <= self.health_observation_retention_days <= 3650:
            raise ValueError("health_observation_retention_days must be 1..3650")

        if isinstance(self.observer_context_max_bytes, bool) or not isinstance(self.observer_context_max_bytes, int) or self.observer_context_max_bytes < 64:
            raise ValueError("observer_context_max_bytes must be an integer of at least 64")

        if (isinstance(self.worker_heartbeat_retention_days, bool) or not isinstance(self.worker_heartbeat_retention_days, int)
                or not 0 <= self.worker_heartbeat_retention_days <= 3650):
            raise ValueError("worker_heartbeat_retention_days must be 0..3650 (0 disables history)")
        if (isinstance(self.listener_reconnect_max_seconds, bool) or not isinstance(self.listener_reconnect_max_seconds, (int, float))
                or not 1 <= self.listener_reconnect_max_seconds <= 3600):
            raise ValueError("listener_reconnect_max_seconds must be 1..3600")
        if (isinstance(self.listener_max_consecutive_errors, bool) or not isinstance(self.listener_max_consecutive_errors, int)
                or self.listener_max_consecutive_errors < 1):
            raise ValueError("listener_max_consecutive_errors must be a positive integer")
        if (isinstance(self.event_clock_skew_seconds, bool) or not isinstance(self.event_clock_skew_seconds, (int, float))
                or not 1 <= self.event_clock_skew_seconds <= 86400):
            raise ValueError("event_clock_skew_seconds must be 1..86400")
        for name, low in (("reconcile_interval_seconds", 0), ("reconcile_after_seconds", 1)):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not low <= value <= 86400:
                raise ValueError(f"{name} must be {low}..86400")
        if isinstance(self.reconcile_batch_size, bool) or not isinstance(self.reconcile_batch_size, int) or not 1 <= self.reconcile_batch_size <= 10000:
            raise ValueError("reconcile_batch_size must be 1..10000")
        if (isinstance(self.reconcile_warmup_seconds, bool) or not isinstance(self.reconcile_warmup_seconds, (int, float))
                or not 0 <= self.reconcile_warmup_seconds <= 86400):
            raise ValueError("reconcile_warmup_seconds must be 0..86400")
        if isinstance(self.reconcile_lost_days, bool) or not isinstance(self.reconcile_lost_days, int) or not 0 <= self.reconcile_lost_days <= 3650:
            raise ValueError("reconcile_lost_days must be 0..3650")
        if isinstance(self.event_batch_size, bool) or not isinstance(self.event_batch_size, int) or not 1 <= self.event_batch_size <= 10000:
            raise ValueError("event_batch_size must be 1..10000")
        if isinstance(self.event_flush_ms, bool) or not isinstance(self.event_flush_ms, int) or not 0 <= self.event_flush_ms <= 60000:
            raise ValueError("event_flush_ms must be 0..60000")
        if self.auto_migrate_max_rows is not None and (
                isinstance(self.auto_migrate_max_rows, bool) or not isinstance(self.auto_migrate_max_rows, int)
                or self.auto_migrate_max_rows < 0):
            raise ValueError("auto_migrate_max_rows must be None or a non-negative int")
        if self.listener_lease_seconds is not None and (
                isinstance(self.listener_lease_seconds, bool) or not isinstance(self.listener_lease_seconds, (int, float))
                or not 5 <= self.listener_lease_seconds <= 3600):
            raise ValueError("listener_lease_seconds must be None or 5..3600")
        value = self.housekeeping_interval_seconds
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= 86400:
            raise ValueError("housekeeping_interval_seconds must be 0..86400 (0 disables)")
        for name in ("schedule_firing_retention_days", "external_call_retention_days"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= 3650:
                raise ValueError(f"{name} must be 0..3650 (0 keeps all)")
        if isinstance(self.llm_call_retention_days, bool) or not isinstance(self.llm_call_retention_days, int) or not 0 <= self.llm_call_retention_days <= 3650:
            raise ValueError("llm_call_retention_days must be 0..3650 (0 keeps all)")
        from celery_manager.llm import validate_prices
        validate_prices(self.llm_prices)
        for name in ("login_backoff_threshold", "login_backoff_max_seconds", "login_backoff_reset_seconds"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be a positive integer")
        from celery_manager.auth.roles import validate_role
        validate_role(self.log_view_role)
        validate_role(self.args_view_role)
        validate_role(self.traceback_view_role)
        validate_role(self.result_view_role)
        validate_role(self.exception_view_role)
        from celery_manager.redaction import validate_task_rules
        validate_task_rules(self.redact_tasks)
        if self.redact_unknown_tasks not in ("global", "all"):
            raise ValueError("redact_unknown_tasks must be 'global' or 'all'")
        if isinstance(self.sensitive_keys, str) or not all(isinstance(k, str) for k in self.sensitive_keys):
            raise ValueError("sensitive_keys must be a sequence of regular expression strings")
        import re
        for pattern in self.sensitive_keys:
            try:
                re.compile(pattern)
            except re.error as exc:
                raise ValueError(f"sensitive_keys has an invalid pattern {pattern!r}: {exc}") from exc
        if self.live_stream not in ("sse", "poll"):
            raise ValueError("live_stream must be 'sse' or 'poll'")
        for name in ("log_capture_max_bytes", "result_max_bytes"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f"{name} must be a nonnegative byte count")
        for name in ("session_max_age_seconds", "bridge_max_age_seconds"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be positive seconds")
        if self.auth_mode not in ("cookie", "bearer"):
            raise ValueError("auth_mode must be 'cookie' or 'bearer'")
        if isinstance(self.oidc_role_refresh_seconds, bool) or not isinstance(self.oidc_role_refresh_seconds, int) or self.oidc_role_refresh_seconds <= 0:
            raise ValueError("oidc_role_refresh_seconds must be positive seconds")
        if self.oidc_client_id and not any(hasattr(p, "validate") and hasattr(p, "discovery") for p in self.principal_providers):
            raise ValueError("oidc_client_id needs an OIDCBearerProvider in principal_providers")
        if (isinstance(self.oidc_refresh_grace_seconds, bool) or not isinstance(self.oidc_refresh_grace_seconds, int)
                or self.oidc_refresh_grace_seconds < 0):
            raise ValueError("oidc_refresh_grace_seconds must be zero or positive seconds")
        if not isinstance(self.oidc_store_refresh_token, bool):
            raise TypeError("oidc_store_refresh_token must be True or False")
        if self.oidc_client_id and not self.dashboard_url:
            # A warning for this release; an error in the next one.
            import logging

            logging.getLogger("celery_manager.config").warning(
                "celery-manager: oidc_client_id is set but dashboard_url is not; the OIDC redirect URI is "
                "built from each request's Host header. Set dashboard_url to the dashboard's public address; "
                "the next release refuses to start without it."
            )
        if self.inspect_source not in ("live", "snapshot"):
            raise ValueError("inspect_source must be 'live' or 'snapshot'")
        if self.control_check_on_failure == "skip":
            import warnings

            warnings.warn(
                "control_check_on_failure='skip' is deprecated; use 'skip_scheduled'",
                DeprecationWarning,
                stacklevel=2,
            )
            self.control_check_on_failure = "skip_scheduled"
        if self.control_check_on_failure not in ("run", "skip_scheduled", "retry"):
            raise ValueError("control_check_on_failure must be 'run', 'skip_scheduled' or 'retry'")
        if isinstance(self.control_check_max_retries, bool) or not isinstance(self.control_check_max_retries, int) or self.control_check_max_retries < 0:
            raise ValueError("control_check_max_retries must be a non-negative integer")
        if not self.control_check_retry_seconds >= 0:
            raise ValueError("control_check_retry_seconds must be zero or positive")
        if self.publish_hook_mode not in ("sync", "thread"):
            raise ValueError("publish_hook_mode must be 'sync' or 'thread'")
        if self.telemetry_timeout_seconds is not None and not self.telemetry_timeout_seconds > 0:
            raise ValueError("telemetry_timeout_seconds must be positive or None")
        if self.telemetry_slow_seconds is not None and not self.telemetry_slow_seconds > 0:
            raise ValueError("telemetry_slow_seconds must be positive or None")
        if not self.control_cache_seconds >= 0:
            raise ValueError("control_cache_seconds must be zero or positive")
        if not self.external_calls_flush_seconds >= 0:
            raise ValueError("external_calls_flush_seconds must be zero or positive")
        if self.pause_mode not in ("task", "backend"):
            raise ValueError("pause_mode must be 'task' or 'backend'")
        if self.schedule_sync_interval_seconds < 0:
            raise ValueError("schedule_sync_interval_seconds cannot be negative")
        if isinstance(self.startable_tasks, str):
            raise ValueError("startable_tasks must be a collection of names or a callable, not a string")  # noqa: TRY004

    @classmethod
    def from_env(
        cls,
        celery_app: Celery | None = None,
        *,
        env: dict[str, str] | None = None,
        **overrides,
    ) -> CeleryManagerConfig:
        """Build a config from ``CM_*`` environment variables (for Docker
        sidecars, Kubernetes manifests, and zero-config CLI runs).

        Supported variables: ``CM_DB_URL``, ``CM_DB_SCHEMA``, ``CM_SECRET_KEY``,
        ``CM_BROKER_URL`` (fallback ``CELERY_BROKER_URL``), ``CM_RESULT_BACKEND``
        (fallback ``CELERY_RESULT_BACKEND``), ``CM_DASHBOARD_URL``,
        ``CM_ENVIRONMENT_NAME``, ``CM_COOKIE_SECURE``,
        ``CM_OPERATOR_SAFEGUARDS``, ``CM_METRICS_TOKEN``,
        ``CM_ALERT_WEBHOOK_ALLOW_PRIVATE_IPS`` (defaults to ``false`` here),
        ``CM_RABBITMQ_MANAGEMENT_URL``, ``CM_RABBITMQ_MANAGEMENT_USERNAME``,
        ``CM_RABBITMQ_MANAGEMENT_PASSWORD``.
        """
        import os

        source = os.environ if env is None else env

        def _bool(key: str, default: bool) -> bool:
            raw = source.get(key)
            if raw is None or raw == "":
                return default
            return raw.strip().lower() in ("1", "true", "yes", "on")

        app = celery_app
        if app is None:
            broker = source.get("CM_BROKER_URL") or source.get("CELERY_BROKER_URL")
            backend = source.get("CM_RESULT_BACKEND") or source.get("CELERY_RESULT_BACKEND")
            if broker:
                from celery import Celery as CeleryCls
                app = CeleryCls("celery-manager", broker=broker, backend=backend)

        kwargs: dict[str, object] = {
            "celery_app": app,
            "db_url": source.get("CM_DB_URL") or "sqlite:///celery_manager.db",
            "db_schema": source.get("CM_DB_SCHEMA") or None,
            "secret_key": source.get("CM_SECRET_KEY") or "change-me",
            "dashboard_url": source.get("CM_DASHBOARD_URL") or None,
            "environment_name": source.get("CM_ENVIRONMENT_NAME") or "",
            "cookie_secure": _bool("CM_COOKIE_SECURE", True),
            "operator_safeguards": _bool("CM_OPERATOR_SAFEGUARDS", False),
            "metrics_token": source.get("CM_METRICS_TOKEN") or None,
            "alert_webhook_allow_private_ips": _bool("CM_ALERT_WEBHOOK_ALLOW_PRIVATE_IPS", False),
            "rabbitmq_management_url": source.get("CM_RABBITMQ_MANAGEMENT_URL") or None,
            "rabbitmq_management_username": source.get("CM_RABBITMQ_MANAGEMENT_USERNAME") or None,
            "rabbitmq_management_password": source.get("CM_RABBITMQ_MANAGEMENT_PASSWORD") or None,
        }
        kwargs.update({k: v for k, v in overrides.items() if v is not None})
        return cls(**kwargs)
