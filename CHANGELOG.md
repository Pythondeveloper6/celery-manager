# Changelog

All notable changes to celery-manager are recorded here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0b4] — 2026-12-17

### Added
- **Zero-config Flower-style launch & `CM_*` env config**:
  `celery-manager serve --app myproject.celery:app --with-events` starts the
  dashboard and events listener on `127.0.0.1` with a local SQLite database and
  a printed one-time admin password (while refusing non-loopback hosts without
  an explicit `secret_key`). Added `CeleryManagerConfig.from_env()` supporting
  `CM_BROKER_URL`, `CM_DB_URL`, `CM_DB_SCHEMA`, `CM_SECRET_KEY`,
  `CM_ADMIN_USER`/`CM_ADMIN_PASSWORD`, `CM_ENVIRONMENT_NAME`,
  `CM_ALERT_WEBHOOK_ALLOW_PRIVATE_IPS`, and more.
- **Official sidecar `Dockerfile` & `compose.sidecar.yaml`**: drop-in container
  deployment driven purely by `CM_*` environment variables, with non-root user
  and built-in `HEALTHCHECK`.
- **Drop-in Django helpers** (`celery_manager.integrations.django`): added
  `django_db_url()`, `django_config()`, and `mount_django_wsgi()` to reuse
  Django's `DATABASES`, `SECRET_KEY`, and staff/superuser auth inside a single
  WSGI process (no separate `uvicorn` process required).
- **All-in-one `celery-manager serve` mode**: `celery-manager serve` now accepts
  `--with-events`, `--with-alerts`, `--with-reconcile`, and `--with-housekeeping`
  to run the dashboard and background workers in a single process.
- **Typed task schemas & Saved Task Presets**: `GET /api/tasks/registered` now
  includes `inferred_args_schema` synthesized from Python type annotations and
  defaults, and new `GET/POST/DELETE /api/tasks/presets` endpoints store
  reusable task dispatch presets.
- **Alert auto-actions (circuit breaker) & restart-safe broker outage timer**:
  `consecutive_failures` and `failure_rate` rules accept opt-in
  `auto_action` (`"pause_schedule"` or `"rate_limit_zero"`), and
  `broker_unreachable` now persists its outage start timestamp in `app_settings`
  so restarts do not reset the timer.
- **SSRF / private-IP guard on alert webhooks**: added
  `alert_webhook_allow_private_ips` (default `False` in `from_env()` / Docker)
  to block loopback, RFC1918, link-local, and cloud metadata IPs after DNS
  resolution.
- **Listener backpressure & write-latency metrics**: exposed
  `write_latency_seconds`, `buffer_depth`, and `batch_fallbacks` on
  `/api/health/listener` and Prometheus `/metrics`
  (`celery_manager_listener_write_latency_seconds`,
  `celery_manager_listener_buffer_depth`,
  `celery_manager_listener_batch_fallbacks`).
- **Throttled ("drip") bulk retry**: `POST /api/tasks/retry-bulk` and
  `bulk_retry(..., rate_per_minute=...)` stagger retries using Celery's native
  `countdown` and report `estimated_duration_seconds`.
- **Persistent cluster-wide runtime rate limits**: `set_rate_limit` persists
  cluster-wide overrides in `app_settings`, surfaces `runtime_override` on
  `/api/workers/rate-limits`, and automatically re-applies them when workers
  come online (`worker-online`).
- **MCP incident-response parity**: added `mode`/`signal` to `cancel_run`,
  `rate_per_minute` to `retry_runs`, and new tools `bulk_cancel`,
  `list_delayed_tasks`, `list_maintenance_windows`, `list_schedule_occurrences`,
  `pause_occurrence`, `list_dlqs`, `browse_dlq`, and `requeue_dlq`.
- **CLI `--db-schema` consistency**: added `--db-schema` to `events`, `alerts`,
  `reconcile`, `rollup-backfill`, `doctor`, `mcp`, `import-pauses`, `serve`, and
  `copy-schedules`, and honored it alongside `--config` in `prune`.

### Changed
- Releases publish when CI passes on `main` with a version that is not on PyPI;
  the version tag and GitHub release are created after the upload.

### Security
- The publish workflow ignores CI runs from pull requests and forks, and only
  the final tagging job can write to the repository.
- Enforced `operator_safeguards` on `/api/flower/*` write endpoints
  (`async-apply`, `revoke`, `worker/shutdown`), and required admin `force=true`
  for revoking unknown task IDs via `/api/flower/task/revoke/{task_id}`.
- Fixed `owner_role()` in `auth/api_tokens.py` to ignore revoked/expired
  `BrowserSession` rows and revoke token privileges when an external/OIDC
  owner's session has been revoked.
- Applied `redact_call` to `list_delayed_tasks(..., reveal_args=True)`.
- Added `Cache-Control: no-store` to API token create/rotate responses, matched
  cookie attributes when clearing the OIDC state cookie, hardened CSV formula
  injection neutralization for leading newlines/spaces, and added periodic
  auth re-validation on long-lived SSE streams.

### Fixed
- **Non-UTC `crontab` schedules**: `next_occurrence_after` now converts aware
  datetimes into `schedule.tz` before evaluating `remaining_estimate()`.
- **Cooperative `cancelled` status**: added `"cancelled"` to
  `_DECORATOR_OWNED_STATUSES` so `EventListener` no longer overwrites clean
  cooperative cancellations to `"succeeded"`.
- **Singleton failure redaction**: `_singleton_wrapper` no longer double-persists
  task body exceptions or overwrites redacted `exception` text.
- **Events listener shutdown & throughput**: `EventListener` now uses a 1s
  capture timeout so `SIGTERM` and lease loss exit promptly on an idle broker,
  and drops unused `app.events.State()` tracking.
- **DatabaseScheduler**: passes `celery_manager_db_schema` and DB timeouts,
  disposes `_cm_engine` on `close()`, and avoids 4 Hz spinning on a stalled DB.
- **SQL Server (MSSQL) compatibility**: migration `0040` uses a filtered unique
  index (`WHERE open_key IS NOT NULL`) for `alert_incidents.open_key`, and
  retention/worker `.in_()` queries are chunked to ≤1,000 parameters.
- **Concurrency & scalability**: atomic conditional `UPDATE` for
  `ScheduleOverride` consumption, select-before-insert in `db/rollup.py` to stop
  burning 32-bit PK sequence values, `deque`-backed `BoundedBuffer` in
  `logcapture.py`, bounded `EventBus` queues, batched `purge_queue` updates,
  reconciler deadlock-retry and `seed_inflight` race fixes, and probe socket
  cleanup in `events/liveness.py`.
- **Alerts, retention, RabbitMQ, MCP, tenancy**: fixed >255-char alert incident
  key fire/resolve loop, multiline email Subject sanitization, `queue_wait`
  resolve formatting, `run_prune` firing retention & `external_calls` dry-run
  double-counting, `bulk_retry` `args_redacted` pre-check, MCP `set_rate_limit`
  empty-string clearing, `TenantHistoryMiddleware` OIDC login/callback access,
  and `MonitoringOnlyMiddleware` blocking `/api/flower/*` writes with 409.

## [0.3.0b3] — 2026-12-04

### Security
- API tokens now require a bounded expiry: `expires_at` is mandatory and must
  fall within the new `api_token_max_days` setting (default 90), and a token's
  role may not exceed `api_token_max_role` (default `operator`). Existing
  tokens without an expiry receive `created_at + 90 days` in migration
  `0032`, and `celery-manager doctor` warns about tokens outside the limits.
- A token's effective role is the lower of its role and its owner's current
  role, so demoting an owner limits their tokens on the next request, and
  deleting a dashboard user revokes their tokens in the same transaction.
- Tokens accept optional scopes (`flower:read`, `tasks:read`, `tasks:start`,
  `tasks:cancel`, `workers:control`, `schedules:write`), a task allow-list
  (glob patterns applied to start, retry and rerun) and a tenant binding. With
  `tenant_resolver` configured a token must carry a tenant instead of being
  refused outright. `require_role` takes a `scope`, and `create_app()` refuses
  a write route that declares none (`NO_SCOPE` for routes no scope grants).
- New `POST /api/tokens/{id}/rotate` issues a new secret and keeps the old one
  valid for an overlap window.
- Fixed: creating a token with an expiry failed while recording the audit
  entry.
- Security review of this release. Threat model: the assets are task
  payloads (arguments, results, exceptions, tracebacks, logs), API token and
  OIDC refresh token secrets, `secret_key`, and the control plane (start,
  cancel, SIGKILL, worker control). The adversaries considered are a
  signed-in user below the view roles, a leaked or narrowly scoped API
  token, a page that frames or messages the dashboard, a read-only copy of
  the database, and a misconfigured or hostile identity provider document.
  Trust boundaries: browser to API (cookie, bearer bridge, CSRF origin
  check), API token to route (role, scope, task allow-list, tenant), API to
  store (sealed refresh tokens, hashed API tokens) and API to identity
  provider. Reviewed and found sound: the bearer bridge (trusted origins
  only, `null` origins refused), SIGKILL needing admin in the query, form
  and JSON parameters of both cancel routes, rotation overlap bounded by
  `overlap_seconds` (at most 7 days, never past `expires_at`, cut short by a
  second rotation or a revoke), the sealed refresh token (AES-256-GCM, key
  from HKDF over `secret_key`, bound to its session row), the listener
  lease, the health port (127.0.0.1 unless `--health-host`), and no token,
  refresh token or `secret_key` in logs, audit rows, exports or responses
  other than the one-time token on create and rotate. Fixed:
  - (Medium) `GET /api/tasks/{task_id}`, `GET /api/tasks/registered`,
    `GET /api/delayed` and `GET /api/auth/sessions` skipped the API token
    scope check, so a token scoped to, say, `flower:read` or `tasks:start`
    could read full task detail. They now need `tasks:read`, and
    `create_app()` refuses a read route that neither uses `get_current_user`
    nor `require_role` (`unscoped_read_routes`).
  - (Medium) `GET /api/analytics/failures`, the `top_errors` of
    `GET /api/analytics/tasks/{name}` and the MCP `failure_groups` tool
    returned exception text and the traceback frame whatever
    `exception_view_role` and `traceback_view_role` said. Below those roles
    `message`, `example` and `frame` are now `null`, and `signature` is the
    exception type plus a digest.
  - (Low) A `q_mode=contains` search matched args and kwargs for roles below
    `args_view_role`, which see only the masked shape, so repeated searches
    could recover argument values. For those roles the search covers task
    name and id only (task list, export and bulk cancel filter).
  - (Low) A token whose stored scope or task list could not be read as a
    JSON list of strings was treated as unrestricted. It is now refused.
  - (Low) The identity provider's discovery, JWKS and token endpoint
    requests opened any URL scheme (`file:`, plain `http:`). The client
    secret and the refresh token are posted to the token endpoint, so these
    requests now need HTTPS, like the issuer.
  - (Low) celery-manager API tokens (`cmk_...`) in free text (captured logs,
    exception messages) were scrubbed only after a sensitive key or
    `Bearer`; they are now scrubbed wherever they appear.
  Tooling: `ruff check` clean; `bandit -r src` reports no high-severity
  issue (the two `urlopen` findings are the provider requests fixed above;
  the `0034` migration's SQL is built from constant table and column names).
- The bundled dashboard now ships `react-router` 7.18.7, which clears the
  advisories `npm audit` reports against 7.18.2.

### Added
- `celery_manager.api.app.create_asgi_app(config)` returns only the app, for an
  ASGI server's factory option.
- Feature examples under `examples/features/`, one small runnable directory per
  0.3.0b3 area with a README on how to run it and what to look at: per-task
  redaction and `redact-history`, control-check policies, API token lifecycle,
  OIDC sign-in and bearer-mode embedding, cooperative cancel and escalation,
  housekeeping, outbound call and LLM recording, the telemetry budget, the
  listener lease and health, the reconciler, snapshot mode in a Flask host,
  `celery-manager serve`, Flower-shaped form and JSON bodies, and the
  `retry_rate`, `external_error_rate` and `external_latency` alert kinds, and
  `rollup-backfill`. Most run without a broker against a SQLite file.
- Documentation pages: API tokens (choosing scopes, creating, rotating and
  revoking), Cancelling runs (the three modes, cooperative semantics, the `409`
  rule, escalation) and Listener operations (sizing, the lease, probes, what to
  do for each health state).
- Test tiers: a smoke test for every `celery-manager` subcommand that fails
  when a new one has none; four prefork-only end-to-end cases (child killed
  mid-task, recycled child keeps its log lines, no store connection shared
  across the fork, tasks keep their runtime while the store is paused) with a
  `pause_store` fixture; live listener takeover and recovery after downtime;
  an `e2e-database` CI job that runs the prefork pool
  on PostgreSQL, MySQL and SQL Server through `CM_E2E_DB_URL`; and the
  tested-combinations table in the stability page, generated from the CI file
  by `scripts/build_matrix_table.py` and checked by a unit test.
- The tests of the former `test_gap_features.py` now live in topic files
  (`test_cancel.py`, `test_revokes.py`, `test_attempts.py`, ...).
- `GET /api/analytics/external?hours=24`: outbound calls per target (calls,
  errors, `429` responses, total and longest time, p50/p95 latency), and the
  `external_error_rate` and `external_latency` alert rule kinds, one incident
  per target.
- `contrib.http.instrument(urllib3=..., aiohttp=...)` (both off by default),
  and `contrib.llm` records token counts for streamed calls (`stream=True`)
  once the stream is exhausted, closed or collected.
- Metric `celery_manager_telemetry_writes_skipped_total{worker}` and a
  `celery-manager doctor` line from skipped-write totals each worker stores
  in `app_settings` on its first successful write after skipping.
- The shipped login page offers the built-in OIDC sign-in: a "Sign in with
  ..." button for `oidc_login_url`, and a direct redirect to the provider when
  local login is off (not repeated if the browser comes back without a session
  within a minute).
- `oidc_refresh_grace_seconds` (default 300) and `oidc_store_refresh_token`
  (default `True`).
- Dashboard bearer mode (`auth_mode="bearer"`): every API call goes through
  one `request()` helper that sends `Authorization: Bearer <token>` and no
  cookies. The embedding page posts `{type: "cm-token", token}` to the frame;
  the dashboard accepts it only from an origin listed in `trusted_origins`,
  and asks the sender for a fresh token with `{type: "cm-token-request"}` at
  `renew_after` seconds. In bearer mode the live task list polls, since
  `EventSource` cannot send the header. `GET /api/auth/options` returns
  `trusted_origins` and `renew_after` in bearer mode (empty and `null`
  otherwise).
- Alerts page: the `external_error_rate`, `external_latency` and
  `listener_stale` rule kinds, with the server's parameters and defaults;
  `beat_stale` and `listener_stale` no longer ask for a target.
- Insights page: an "Outbound calls" panel (calls, errors, error rate, `429`
  responses, p50/p95 and slowest call per target over 24 hours).
- Task detail: when the task saw a stop request (`cancel_seen_at`), and which
  of arguments, traceback, result and error message the viewer's role
  withholds.

- The OIDC provider's refresh token is stored sealed with AES-256-GCM under a
  key derived from `secret_key` (HKDF-SHA256) and bound to its session row,
  instead of in clear. Migration 0033 clears refresh tokens stored in clear by
  earlier versions; each OIDC user signs in once more at the next role refresh.
  Rotating `secret_key` ends OIDC sessions at their next refresh.
- The OIDC role refresh runs under a lock on the session row (`SELECT ... FOR
  UPDATE`; the write lock on SQLite) and re-checks after the lock, so parallel
  requests make one call to the token endpoint. Providers that detect refresh
  token reuse no longer revoke the session family at every refresh interval.
- A refresh failure is classified: an HTTP 400/401 from the token endpoint, an
  access token that does not validate or a missing role revokes the session;
  a transport error keeps the role for `oidc_refresh_grace_seconds` past the
  due time, and past it refuses requests without revoking. A session store that
  cannot be locked answers 503.
- Setting `oidc_client_id` without `dashboard_url` logs a warning: the
  redirect URI would come from the request's `Host` header. The next release
  refuses to start without it.
- A per-minute rollup of finished runs (`task_run_rollups`, migration `0039`:
  bucket, task, final status, runs, runtime sum and a runtime histogram). The
  events listener, the `@track` decorator, the reconciler, native
  observations and the revoke paths update it in the same transaction as the
  status change, only when the status read from the locked row actually
  changes, so a run reported by both the listener and the decorator counts
  once, and a run that leaves a final status (a retry) is taken back off.
- `celery-manager rollup-backfill --config ... --days 30` rebuilds the rollup
  for the window before the upgrade from `task_runs`. It deletes and rebuilds
  that window in one transaction, so running it again gives the same rows.
- `auto_migrate_max_rows` (default 1,000,000; `None` disables it): the
  automatic upgrade refuses a revision marked `BLOCKING = True` (the `0028`
  index builds, the `0023` column rewrite on SQL Server) while `task_runs`
  holds more rows than that, naming `celery-manager migrate --allow-blocking`.
  `celery-manager migrate` gets `--allow-blocking` and `--online-indexes`
  (build the missing `0028` indexes with `CREATE INDEX CONCURRENTLY`,
  `ALGORITHM=INPLACE, LOCK=NONE` or `ONLINE = ON` first).
- `q_mode` on `GET /api/tasks`, `GET /api/tasks/export` and the bulk cancel
  filter: `contains` (substring of task name, id, args or kwargs) or
  `prefix` (start of the task id or task name, which an index can serve).

- Alert kind `retry_rate` (`window_minutes`, `threshold`, `min_runs`): fires
  per task when retried attempts per finished run in the window exceed the
  threshold. Metric `celery_manager_task_retries_window{task}`, and a retried
  count in the Insights task table. No migration.

### Changed
- Search default: `q_mode` stays `contains` in this release, so `q` matches
  exactly as before. **The next release changes the default to `prefix`**;
  pass `q_mode=contains` explicitly to keep substring search over args and
  kwargs (see [Upgrading](docs/upgrading.md)).
- Metrics, the Insights overview and the `failure_rate` alert read the minute
  rollup once it covers the queried window, and fall back to scanning
  `task_runs` otherwise (for instance right after the upgrade, until the
  window passes or `rollup-backfill` has run). The stored-runs gauge sums the
  rollup instead of a `GROUP BY` over the whole table once the rollup reaches
  back to the oldest stored run; open runs are counted by status. Windows are
  read at minute granularity, and Insights runtime percentiles from the
  rollup are histogram estimates. The overview response adds `source`
  (`rollup` or `rows`). The failure groups and the per-task page still read
  `task_runs`. Retention prunes rollup rows with the same rules as runs.
- The events listener commits events in batches (`event_batch_size`, default
  200, or after `event_flush_ms`, default 250) instead of one transaction per
  event. A failing batch is retried one event at a time, so one bad event no
  longer costs the others, and the buffer is flushed on `SIGTERM`, on a dropped
  broker connection and on a lost lease. A worker heartbeat is written only
  when the worker's state or minute changed. `event_batch_size=1` restores the
  previous behaviour.
- Listener liveness: a connected listener with no events is healthy, so an
  idle cluster no longer fails the health probe. `GET /api/health/listener`
  adds the `quiet` state (connected, no events, no worker online) and the
  `standby` instance state, lists every instance under `instances` and names
  the lease holder in `leader`; `listener_stale` fires only for `stale`. Each
  listener writes its own heartbeat row (`listener_heartbeat:<instance id>`,
  deleted after a day without writes); the legacy single row is still read
  for one release.
- New `listener_lease_seconds` (default `None`, every listener captures as
  before): listeners share a lease row in `app_settings`, taken with a
  conditional `UPDATE` against the database clock, and only the holder
  captures and runs the queue sampler, reconciler, snapshot collector and
  housekeeping. A holder that cannot renew stops capturing before its lease
  can expire.
- `--health-port` binds to `127.0.0.1` by default; the new `--health-host`
  overrides it (containers need `0.0.0.0`).
- The reconciler runs by default (`reconcile_interval_seconds=60`; `0` turns
  it off). Each open run backs off (`reconcile_after_seconds * 2**checks`, at
  most an hour; migration `0037` adds `reconcile_checked_at` and
  `reconcile_checks`), runs waiting on a future ETA are not looked up, `lost`
  runs older than `reconcile_lost_days` (1) leave the scan, nothing is marked
  `lost` during `reconcile_warmup_seconds` (180) after start, and the thread
  marks a run `lost` only when two consecutive checks agree. Backends with
  `mget` are read in one call per batch. `celery-manager reconcile --once`
  prints how many runs backoff skipped.
- **Cooperative cancel is final.** `TaskCancelled` derives from Celery's
  `Ignore` (and so is still an `Exception`; a broad `except Exception` must
  re-raise it), so a task declared with `autoretry_for` no longer retries a
  cancel, through `@track` or the `TrackedTask` base class. A tracked run
  that returns normally after it saw the flag, such as the
  `if report_progress(i, n): break` loop, is recorded as `cancelled` instead
  of `succeeded`. The result backend gets `REVOKED` before the run stops, so a
  waiting caller or chord no longer waits for ever.
- A cooperative cancel of a finished run answers `409`; one of a `queued` run
  also stores a revoke.
- `report_progress()` reads the cancel flag from the row it writes, saving a
  query per call; the first read stamps the new `task_runs.cancel_seen_at`
  (migration `0036`), returned in the task detail.
- New `cancel_grace_seconds` (default `None`, never): the reconciler revokes a
  cooperative cancel still open after the grace, then terminates it with
  `SIGTERM` after as long again.
- Durable revokes keep the terminate signal (`revoked_tasks.signal`, migration
  `0036`) and re-send it; each id is stored in its own savepoint, so a
  concurrent cancel of one id no longer loses the whole batch; and the
  `worker-online` re-send runs on its own thread instead of the event capture
  thread.
- **Attempt rows only when they add information.** `task_run_attempts` gets a
  row for a retried attempt or an attempt after the first, no longer for every
  tracked run, and the decorator writes it in the same transaction as the run
  outcome (a plain run is two write transactions and no attempt row). The
  listener writes one only for `task-retried` or a run with `retry_count` above
  zero. Task detail keeps its `attempts` list and builds the one entry of a
  run without rows from the run itself. When a retry starts, the previous
  attempt is copied from the run row if no row holds it. Migration `0035`
  deletes the redundant attempt-0 rows of runs that never retried, in batches.
- Pruning a run deletes its attempts and outbound calls in the same batch, and
  the whole-table anti-join over attempts is gone from `prune`.
- **Housekeeping thread in `celery-manager events`.** Every
  `housekeeping_interval_seconds` (3600, `0` disables) it deletes expired
  revokes, schedule firings older than the new `schedule_firing_retention_days`
  (14), outbound calls older than `external_call_retention_days`, and attempt
  rows whose run is gone, without a scheduled prune. `prune` still removes
  firings by `queue_sample_retention_days`. `celery-manager doctor` reports the
  row counts of these tables and the age of the last prune.
- **Telemetry time budget on by default, on its own engine.**
  `telemetry_timeout_seconds` defaults to `2.0` (was `None`) and applies only
  to writes made inside tasks and requests, which now use a separate,
  lazily created engine (`db.session.init_telemetry_engine`). Migrations, the
  migration lock wait, Insights queries and prune batches run on the general
  engine and no longer inherit a statement timeout. On SQL Server with pyodbc
  the query timeout is set on each connection (the `timeout` connect argument
  only bounded the login). The host's `engine_options["connect_args"]` still
  win. SQLite shares one engine.
- A telemetry write that succeeds but takes longer than the new
  `telemetry_slow_seconds` (default: the timeout) counts as a breaker
  failure, and `setup()` puts the breaker in shared memory before a prefork
  pool forks, so the children of one worker open it together.
- `@track` caches a control read that found nothing configured for a
  schedule for the new `control_cache_seconds` (default 5; `0` disables);
  the stored-revoke check still runs per run. A pause set from another
  process applies within that delay.
- Outbound HTTP calls are buffered per run and written with the run's outcome
  in one transaction (and every `external_calls_flush_seconds`, default 10,
  for long runs) instead of one commit per call inside `send`. The cap is per
  attempt, calls past it are summed per target into `http:summary` rows
  (migration `0037` adds nullable `calls`, `errors` and `max_ms`), and a
  redirected `requests` call is recorded once. The run summary sums calls
  instead of counting rows.
- Columns that hold human-chosen names (schedule, queue, user, worker, actor
  and alert names, and the keys built from them) use the Unicode-safe label type
  on every dialect, and migration `0034` converts existing SQL Server columns
  to `NVARCHAR` (a no-op elsewhere). Before this, a name outside the database
  code page was altered on write and no longer matched its Unicode counterpart
  in run history. The migration drops and recreates the affected indexes,
  keys and the `schedule_overrides` foreign key, rewrites `audit_log` and
  `queue_depth_samples` in place (schedule a window for large tables), and
  stops with a clear message if a unique column holds values that would
  collide. `celery-manager doctor` warns when label columns are not yet
  converted.
- With `inspect_source = "snapshot"`, the delayed-task list, unacknowledged
  messages, broker health, registered rate limits and the Flower-shaped queue
  lengths are served from stored snapshots (`snapshot`, `snapshot_at`)
  through one helper; each source is collected on its own and a failing one
  keeps its last snapshot. `reveal_args=true` answers 409 in snapshot mode
  unless an operator passes `live=true`. Queue message browsing answers with
  `"live": true`. A guard test fails if any other `GET` route opens a broker
  connection in snapshot mode.
- **Per-task redaction rules in configuration.** `redact_tasks` maps task-name
  globs (matched with `fnmatchcase`) to `{"args": True, "kwargs": (paths...),
  "result": True, "store_args": False}`. Every process that writes a run (the
  events listener, the reconciler, the publish hook, the decorator) sees them,
  so a queued or delayed run of a sensitive task no longer keeps its raw
  arguments until a worker starts it. They merge with `@track(redact_args=...,
  redact_kwargs=...)`, which is only visible where the task is registered.
- `redact_unknown_tasks="all"` stores placeholders for every argument value of
  a task name with no rule in `redact_tasks` and no `@track` rule in that
  process. The default, `"global"`, keeps today's behaviour.
- `result_view_role` and `exception_view_role` (default `viewer`, as before)
  gate `result_repr` and `exception` in task detail (with attempts), dead
  letters (including `last_line`), CSV/JSON export, the MCP tools and the
  Flower-shaped routes. Task detail adds `result_restricted` and
  `exception_restricted` beside `args_restricted`, and the dashboard says when
  a value is hidden by role.
- **Captured logs are scrubbed by default** (`log_scrub=True`): log lines pass
  through the same key and credential patterns as arguments (`token=...`,
  `Authorization: Bearer ...`, signed-URL parameters) before `log_redactor`.
  Set `log_scrub=False` for the old behaviour.
- `progress_message` is scrubbed like exception text.
- An unparseable (truncated) argument repr under a rule that redacts the whole
  value is replaced by a placeholder instead of scrubbed as text.
- New `celery-manager redact-history --config pkg:config [--since DATE]
  [--dry-run] [--batch-size N] [--restart]` applies the current rules to rows
  stored before them. It is resumable (the last id is kept in `app_settings`),
  locks rows the way live writers do, and records an audit row.
- `redaction.view_payload` is deprecated in favour of `redaction.view_fields`,
  which returns a dict; the tuple form stays for one release.

- **Flower-shaped routes read write parameters like Flower.** `terminate`,
  `signal` and `n` come from the query string, a form body
  (`application/x-www-form-urlencoded`, parsed without new dependencies) or a
  JSON object body; the query string wins and any other body is ignored. The
  `SIGKILL` admin check runs after normalising, wherever the value came from.
  Invalid values are `400`.
- `GET /api/flower/tasks` loads only the columns it returns (never captured
  logs) and accepts `before_id` for keyset paging.
- Flower state map: `cancelled` is `REVOKED` and `lost` is `FAILURE`
  (previously the non-Celery `CANCELLED` and `LOST`).
- New Flower-shaped endpoints: `GET /api/flower/task/result/<id>`,
  `POST /api/flower/task/rate-limit/<name>` (operator),
  `POST /api/flower/task/timeout/<name>` (operator) and
  `POST /api/flower/worker/shutdown/<name>` (admin), all audited.
- `metrics_flower_names=True` (default `False`) also emits Flower's metric
  names: `flower_worker_online`,
  `flower_worker_number_of_currently_executing_tasks` and
  `flower_task_runtime_seconds_bucket`/`_sum`/`_count`.
- Beat no longer writes to the monitoring database on the scheduler thread.
  Firings and heartbeats go to a bounded in-memory queue (default 10,000,
  `celery_manager_firing_queue_size`) written in batches by one daemon thread
  through the telemetry breaker and `celery_manager_telemetry_timeout_seconds`
  (default 2). Pending firings are flushed on close. The beat heartbeat and
  `GET /api/health/beat` report `firings_pending` and `firings_dropped`, and
  missed-run detection skips firings whose records were dropped.
- `celery-manager doctor` warns, instead of reporting info, when a scheduler
  backend is configured and beat is not set to a celery-manager scheduler.
- Added real-Redis contract tests for the RedBeat adapter (skipped unless
  `CM_TEST_REDIS_URL` is set); editing an entry is verified to keep its last
  run time and due time.
- `control_check_on_failure` accepts three policies: `"run"` (default, fail
  open), `"skip_scheduled"` (skip beat-fired runs only; manual calls run) and
  `"retry"` (requeue after `control_check_retry_seconds`, default 30.0, up to
  `control_check_max_retries`, default 20, then run). A warning is logged when
  the check fails. The value `"skip"` is deprecated: it maps to
  `"skip_scheduled"` and emits a `DeprecationWarning`.

### Fixed
- SQL Server: `GET /api/schedules` answered 500 and alert evaluation failed,
  because the enabled-flag filters compiled to `IS 1`. Present in 0.3.0b1 and
  0.3.0b2.
- SQL Server: the attempt cleanup migration (`0035`) now honours the configured
  schema and stays under the bound-parameter limit, and the OIDC role refresh
  takes its row lock with the dialect's locking hint.
- The metrics scrape and the Queues page no longer walk every stored run to
  list queue names; they seek the queue index once per queue.
- Snapshot views show when the listener collected their data and warn after
  three missed refresh intervals. Revealing delayed task arguments uses a
  one-off live request in snapshot mode.
- Workers buffer up to 1,000 skipped run records per process during a store
  outage and retry them after a successful run write.
- The attempt upsert no longer fails under snapshot isolation (MySQL
  `REPEATABLE READ`, for one): it inserts if absent with the dialect's native
  statement (`ON CONFLICT DO NOTHING`, `ON DUPLICATE KEY UPDATE`; a savepoint
  on SQL Server), then reads the row with `FOR UPDATE` and merges into it, as
  `task_runs` writes do. Before, the decorator and the listener writing the
  same attempt could make the listener drop the event.
- `celery-manager serve` passes the FastAPI app to uvicorn instead of the
  `(app, handle)` tuple returned by `create_app`, so it now serves requests.
- Zoned crontab projections now calculate elapsed time across daylight-saving
  transitions from UTC instants while retaining Celery's calendar schedule
  calculation, so the displayed next occurrence matches the scheduled local
  wall time.
- The events listener serializes concurrent first heartbeat writes and retries
  a competing insert, preventing a startup race from being counted as a task
  event failure.
- Deployment annotation labels and revisions validate their portable UTF-16
  storage bound at the API boundary, including strings containing emoji.
- The minimum Pydantic version is 2.1.1. Older 2.0 releases accumulated JSON
  schema hooks as the dashboard app was rebuilt, eventually breaking OpenAPI
  generation.

## [0.3.0b2] — 2026-11-26

### Changed
- **SQL Server stores free text as Unicode.** Arguments, results, exceptions,
  tracebacks, logs, task, queue, worker and schedule names, and alert and audit
  details are `NVARCHAR`, so non-Latin text and emoji are no longer replaced
  under a non-UTF-8 collation. Migration `0023` converts existing columns on
  SQL Server only (other databases are untouched); `celery-manager doctor` notes
  a non-UTF-8 collation until it has run.
- The events listener stamps `started_at` and `finished_at` from the event's own
  timestamp (and `finished_at` as `started_at` plus the reported runtime)
  instead of its own clock, so a lagging or reconnecting listener no longer
  shifts start times or overstates queue wait. An event more than
  `event_clock_skew_seconds` (default 300) away from the listener's clock keeps
  the arrival time and is counted as `clock_skew` on `GET /api/health/listener`.

### Fixed
- A beat firing of a task with no explicit schedule name (the `TrackedTask`
  base class, bare `@track()`) was recorded under the task name instead of the
  beat entry, so its runs and pause skips were not matched to the schedule
  and missed-run detection never saw them arrive.
- With `pause_mode = "backend"`, resuming a schedule that was not paused
  turned on a backend entry disabled elsewhere, and the schedule list kept the
  old enabled state until the next sync.

### Security
- **SIGKILL stays admin-only on the Flower-shaped revoke route.** `POST /api/flower/task/revoke/{id}` compared the signal before upper-casing it, so an operator (or operator API token) could send `signal=sigkill` and hard-kill a task. The signal is now normalised before the role check.
- **Redaction of arguments, results, exceptions and tracebacks.** Values under
  `sensitive_keys` (default: password, secret, token, authorization, cookie,
  API key, credential, signature), bearer credentials, `key=value` text and
  signed-URL parameters are stored as `[redacted]` by every writer: the
  decorator, events listener, publish hook, reconciler, dashboard and API
  dispatch, retries, dead-letter reruns, audit details and the queue browser
  preview. Existing rows are not rewritten. `args_view_role` and
  `traceback_view_role` give lower roles the masked shape instead of values in
  task detail, the Flower-shaped API, dead letters, export and the MCP tools.

### Added
- **Track every task without a decorator**: `Celery(..., task_cls="celery_manager.task:TrackedTask")`
  runs each task through the `@track()` wrapper, limited by `track_tasks` and
  `track_exclude` globs; a task that also has `@track(...)` keeps its options.
  The stamping beat records each send in `schedule_firings` (migration `0026`),
  so missed-run detection reports `never_sent` and `never_arrived` separately
  and judges a schedule that never fired from when it was first seen.
  `pause_mode = "backend"` also disables the beat entry on a writable scheduler
  backend. `celery-manager doctor` lists scheduled tasks that are not tracked.
- **Wider CI matrix.** The end-to-end stack runs on the prefork, threads and
  solo pools (gevent allowed to fail), with prefork-only checks for
  terminate, and a lowest-versions job runs the unit and end-to-end tiers on
  Python 3.10 with Celery 5.3 and the lowest allowed SQLAlchemy. The tested
  combinations are listed in `docs/stability.md`.
- **Closer to Flower.** Audited worker controls for pool restart, autoscale
  bounds and runtime task time limits. Flower-shaped `queues/length`,
  `task/revoke`, `task/async-apply` and `worker/pool/grow|shrink` under
  `/api/flower/`, through the same roles, dispatch policy and audit log.
  Scoped API tokens for scripts (`/api/tokens`, admin only; hashed, with role,
  owner, expiry and last use; migration `0031`), audited as `token:<name>`.
- **Outbound calls without hand-written code.** `celery_manager.contrib.http.instrument()`
  records requests and httpx calls made inside tracked runs (target, method,
  status, duration, error class, size; never paths, query strings, headers or
  bodies) in `external_calls` (migration `0030`), shown on the run page as
  time per target. `celery_manager.contrib.llm.instrument()` records
  Anthropic and OpenAI SDK `create` calls through the existing LLM usage path.
- **Dashboard reads without the broker.** `inspect_source = "snapshot"` makes
  `celery-manager events` store worker replies and the queue listing every
  `inspect_snapshot_seconds` (10); the Workers and Queues pages then read only
  the database and show the snapshot's time. `celery-manager serve --config
  module:attr --host --port --root-path` serves the dashboard on its own.
  Unauthenticated `GET /livez` and `GET /readyz` (database within one second)
  for container probes.
- **Cooperative cancel.** `POST /api/tasks/{id}/cancel?mode=cooperative`
  flags a running run; the task stops itself through `cancel_requested()`,
  `raise_if_cancelled()` (raises `TaskCancelled`) or the new boolean return of
  `report_progress()`, so its `finally` blocks run. Such a run is recorded as
  `cancelled`, not failed. `mode=terminate` takes `signal` (`SIGTERM`,
  `SIGUSR1`, or `SIGKILL` for admins). The dashboard has an "Ask to stop"
  button. Migration `0029` adds `task_runs.cancel_requested_at` and
  `cancel_requested_by`.
- **Revokes survive a worker restart.** Every single, bulk and delayed cancel
  is stored in `revoked_tasks` until the task's ETA plus an hour, or
  `revoke_retention_hours` (48). The events listener re-sends live revokes to
  each worker that comes online, and a tracked task checks the table before
  its body runs. Expired rows are pruned.
- **Attempt history.** Each attempt of a retried run is kept in
  `task_run_attempts` (status, worker, times, redacted exception and
  traceback), written by the decorator and the events listener. `retry_count`
  is now filled in, so the export and the Flower-shaped `retries` field are
  correct, and the run page lists the attempts.
- **A slow monitoring database no longer slows tasks and requests.** Writes
  made by the decorator, progress and the publish hook go through a
  per-process circuit breaker: after `telemetry_breaker_failures` (3)
  consecutive failures they are skipped for `telemetry_breaker_seconds` (30),
  then one probe write is tried. `telemetry_timeout_seconds` bounds connect,
  pool wait and statement time per driver (off by default).
  `control_check_on_failure = "skip"` skips the body when the pause,
  skip and maintenance check cannot be read (default `"run"`).
  `publish_hook_mode = "thread"` records published tasks from a bounded
  background queue. `doctor` reports skipped writes in its own process.
- **Lighter reads on a large history.** Five `task_runs` indexes for time
  ranges (migration `0028`; an index built by hand beforehand is kept). The
  task list no longer loads logs, results, tracebacks or arguments, counts at
  most 10,000 matches (`total_capped`), and pages by key with `before_id` /
  `next_before_id`. The Insights overview no longer reads exceptions and
  tracebacks. `celery-manager prune --config` applies every retention setting,
  and `doctor` warns when no retention rule is set past
  `doctor_retention_warn_rows` (default 1,000,000) runs.
- **Redis-backed schedules outside the API process.** A disabled entry has no
  missed runs, and a re-enabled one is judged from when it was re-enabled
  (`periodic_schedules.enabled_changed_at`, migration `0027`). Entries that exist
  only in the scheduler backend get a `celery_manager_schedule_missed_runs_24h`
  sample and can be named in a maintenance window. The alerts and metrics
  processes keep a cached schedule snapshot, so one evaluation lists the
  backend once. RedBeat edits and deletes take the same Redis lock as creates
  and answer `409` when the entry changed since it was read. Schedule list
  items carry `editable` and `reason` for schedule types the editor cannot
  express.
- `payload_redactor(kind, task_name, value)` for custom redaction (a failing
  one withholds the value), `@track(redact_args=True, redact_kwargs=(...))` for
  per-task rules, and `task_runs.args_redacted` (migration `0025`). Retrying or
  re-running such a run needs `args` and `kwargs` in the request (`409`
  otherwise); `sensitive_keys=()` turns key redaction off.
- **Browser sign-in with an OIDC provider**: `oidc_client_id` turns on
  `GET /api/auth/oidc/login` and `/callback` (authorization code with PKCE) using
  the `OIDCBearerProvider` already configured. The session lasts
  `session_max_age_seconds`; the role is re-read with the refresh token every
  `oidc_role_refresh_seconds` and a failed refresh revokes the session.
  `auth_mode` and `oidc_login_url` appear in `GET /api/auth/options`, and the
  bridge response reports `renew_after`. Migration `0024` adds the refresh
  token, role and check time to `browser_sessions`. The OIDC network calls are
  injectable on the provider (`fetch_json`, `post_form`).
- **Reconciler** for runs left open while the events listener was down:
  `celery-manager reconcile --once`, or a thread of `celery-manager events`
  (`reconcile_interval_seconds`, `reconcile_after_seconds`,
  `reconcile_batch_size`). It reads final states from the result backend
  (`status_source = "backend"`), marks a `started` run `lost` only when every
  worker and the Redis unacknowledged set agree nothing holds it, and seeds
  rows for tasks workers report in flight at listener start. A later event
  replaces `lost`. Migration `0022` adds `task_runs.status_source`. See
  [Reconciling after a listener gap](docs/production.md#reconciling-after-a-listener-gap).
- **Events listener resilience and liveness**: the listener reconnects to the
  broker with exponential backoff (`listener_reconnect_max_seconds`), survives
  an event it cannot store (`listener_max_consecutive_errors`) and handles
  `SIGTERM`. It writes a heartbeat every 15 seconds, served by
  `GET /api/health/listener`, the `listener_stale` alert and the
  `celery_manager_listener_last_event_age_seconds`,
  `celery_manager_listener_events_failed` and
  `celery_manager_listener_lag_seconds` metrics. `celery-manager events
  --health-file` and `--health-port` give container platforms a probe that
  needs no credentials. No schema change.

## [0.3.0b1] — 2026-11-11

First beta. The `Development Status` classifier moves from Alpha to Beta;
the 0.3.0a1 candidate was never published, so its notes below are part of
this release.

### Added
- **Model Context Protocol server**: `celery-manager mcp` serves 33 tools over
  stdio to AI agents, with no extra dependency. Read-only by default
  (`--role viewer`); `operator` adds retry, cancel, start, pause and rate
  limits, `admin` adds queue purge and `run_doctor`. Tools call the dashboard's own routes
  in-process as `mcp:<agent-name>`, so roles, safeguards and the audit log
  apply, bulk tools default to a dry run (a real bulk retry needs a matching
  `confirm_count`), and unlisted tools cannot be called. The stdio loop survives
  malformed, non-finite, deeply nested and oversized input.
  See [Building with AI agents](docs/agents.md).
- **LLM-usage tracking**: `record_llm_usage(response=...)` and
  `llm_call(...)` record model, tokens, cached tokens, tool calls, cost and
  latency per call from inside a task (prompts and completions are never
  stored). Migration `0021` adds `llm_calls`; `llm_prices` and
  `llm_call_retention_days` are new settings. Shown on Insights and the run
  page, served by `GET /api/llm/usage` and `GET /api/llm/runs/{task_id}`, and
  alertable with the new `llm_cost` rule. See [LLM usage](docs/llm-usage.md).
- **Agent-readable docs**: `docs/llms.txt`, a generated `docs/llms-full.txt`
  (`scripts/build_llms_txt.py`, checked by a test), and
  `celery-manager doctor --json`.
- The schedule editor has a **Preset** menu (every minute, every 5/15
  minutes, hourly, daily, weekdays, weekly, monthly) that fills the crontab
  fields. The fields stay editable and show "Custom" when they match no
  preset; the next-five-runs preview is unchanged.
- The **Run now** dialog renders a form from the task's `args_schemas`
  model (scalars and enums), and `GET /api/tasks/registered` returns the
  model's JSON Schema as `args_schema`. The server still validates on start.
- [Troubleshooting and incident runbook](docs/troubleshooting.md).
- `scripts/benchmark.py` measures listener throughput and dashboard API
  latency against your own database; results and the live validation matrix
  are in [Performance and validation](docs/validation.md).
- SECURITY.md documents the threat model: assets, roles and trust
  boundaries, controls, and operator responsibilities.
- CI checks the licenses and advisories of the dashboard's production
  JavaScript dependencies.
- [Flower-compatible read endpoints](docs/flower-compat.md):
  `/api/flower/tasks`, `/api/flower/task/info/{id}` and
  `/api/flower/workers` answer in Flower's shapes, so scripts and dashboards
  built on Flower keep working behind celery-manager's authentication.
- `examples/docker/`: a Docker Compose deployment (dashboard, worker, one
  beat, events listener with alerts, PostgreSQL, Redis, one-shot migration),
  built and smoke-tested in CI.
- `celery-manager openapi [-o FILE]` writes the REST API's OpenAPI document
  offline, for generating clients.
- PagerDuty alert channel (Events API v2): incidents trigger and resolve with
  a stable dedup key; the integration key is never returned by the API.
- `doctor` reviews Celery settings behind lost or duplicated tasks (acks
  late, prefetch, visibility timeout, result expiry, time limits, events,
  single beat) with a fix for each; `--fix-suggestions` prints a Markdown
  production checklist.
- `run_late` alert rule: a scheduled occurrence that started more than N
  seconds after it was due, or has not started yet (cron-monitor "late"
  semantics alongside `missed_run`, `run_stuck` and `duration_regression`).
- Alert notifications link to the run for per-run rules and to the task
  overview for per-task rules, instead of the alerts page.
- Safe bulk actions: `POST /api/queues/{name}/purge` accepts `dry_run`
  (current depth and runs that would be marked, nothing purged) and a
  `confirm` queue name checked server-side; `POST /api/tasks/retry-bulk`
  accepts `dry_run` and `confirm_count`. `require_typed_confirmation=True`
  makes the confirmations mandatory. The dashboard sends both.
- `examples/monitoring/`: an importable Grafana dashboard and ten Prometheus
  alerting rules for `/metrics`, tested against the exported metric names.
- `celery-manager demo`: a dashboard seeded with a week of sample history on
  SQLite, with a random-password admin account; no broker or worker needed.
- [Is celery-manager the right tool?](docs/choosing.md): a decision guide
  against Flower, Sentry Crons, Grafana and orchestrators, plus short
  FastAPI, Flask, Django and observe-only quickstarts.
- `celery-manager copy-schedules --from redbeat|code|sql --to sql|redbeat`
  and `schedulers.reconcile.copy_schedules`: a dry-run-first migration of
  schedule definitions between scheduler backends.
- [Other task runners](docs/other-runners.md): `celery_manager.adapters` records
  runs from plain asyncio/thread loops (`run_every`, `run_every_in_thread`,
  `observed_job`), Dramatiq and Taskiq (middleware) and arq (job wrapper) via
  `RunObserver`. Observe-only; the runners are not dependencies.
- Monitoring-only processes no longer import Celery, FastAPI, Starlette,
  bcrypt or pydantic: package-root names resolve on first use.
- `py.typed` marker and the `Typing :: Typed` classifier: type checkers now use
  the package's annotations.
- [Stability and upgrade policy](docs/stability.md): the API, CLI, metrics,
  header and schema surfaces now covered by a deprecation promise, enforced by
  `tests/unit/test_stability_contract.py`.
- Test tiers: `pytest -m unit` (no services) and `pytest -m integration`;
  `pytest-xdist` and `pytest-cov` in the `dev` extra.
- CI: runs on pull requests and manual dispatch, a coverage floor on the unit
  tier, and a live Redis 7 + RabbitMQ 3 broker job behind the release gate.
- `celery_manager.cli.build_parser()`; `main()` accepts an optional `argv`.

### Changed
- `POST /api/tasks/retry-bulk` refuses more than 500 ids or repeated ids
  with 400 instead of dispatching them.
- Publishing runs only for pushed `v*` tags that match the package version,
  re-runs the unit tier on the tagged commit and uploads PEP 740
  attestations. Pushing to `main` no longer publishes.

### Security
- MCP server (reviewed before release): `retry_runs` needs `confirm_count`
  for a real run, `run_doctor` is admin-only and runs on the real
  configuration, tool path arguments are validated and cannot reach another
  route, the environment-confirmation header is encoded, stdio input is bounded
  (deep nesting, huge lines, NaN/Infinity), host principal providers cannot
  override the agent's identity, and every write tool is marked destructive for
  clients that gate on that hint.
- LLM-usage recording never raises into a task (`llm_call` included), clamps
  absurd token counts, costs and durations, and aggregates in 64-bit so a
  month of heavy use cannot break the usage page on SQL Server or overflow
  32-bit columns.
- Request bodies are capped (`max_request_body_bytes`, 4 MiB by default):
  an unauthenticated client could previously post an arbitrarily large JSON
  body to the login route and have it read into memory.
- GitHub Actions are pinned to commit SHAs (Dependabot keeps them current),
  checkouts no longer persist the token, and every elevated permission is
  documented; `zizmor` and `actionlint` report no findings.
- `celery-manager create-user` now applies the dashboard's rules: passwords
  of at least 8 characters and the same username format. It used to accept a
  one-character password and any username.
- Every response now carries a Content-Security-Policy that only allows
  scripts from the dashboard's own origin plus its hashed inline theme
  bootstrap (`object-src 'none'`, `base-uri 'self'`, `form-action 'self'`),
  and `X-Content-Type-Options: nosniff` and `Referrer-Policy: same-origin`.
  Injected markup can no longer run script even if a rendering bug let it in.
- `/openapi.json` now requires a signed-in user, and the Swagger UI and ReDoc
  pages (which loaded third-party scripts into the dashboard's origin) are no
  longer served. Previously anyone who could reach the app could read the full
  route list.

### Fixed
- MySQL/MariaDB: concurrent `task_runs` writers (the events listener, the
  `@track` decorator and a retry) could be killed by InnoDB with error 1213
  (deadlock) because every write bumps the indexed `updated_at`, losing an
  event or a run's final state. These writes now restart the transaction on a
  database-chosen deadlock (up to five attempts, jittered); a retry restarts
  only its lineage write, never the dispatch.
- Tenant-scoped dead letters: on SQLAlchemy 2.0.x (the only line that supports
  Python 3.10) a retry made by another tenant could hide this tenant's failed
  run, because the tenant criteria were not applied to the aliased retry-lineage
  subquery. The subquery now states the tenant explicitly.
- Celery 5.7 compatibility: an impossible crontab (31 February) is refused
  with the same "never fires" sentence as on earlier versions, although 5.7
  now rejects it while building the schedule.
- `celery-manager demo` registered its sample tasks from lambdas, which
  Celery cannot build a signature for (`SyntaxError` in
  `celery/utils/functional.py` when a task was finalized). They are now a named
  function. This also removes the order-dependent unit-test failures seen in CI.
- Importing a table module (for example through `CeleryManagerConfig`'s
  probe validation) before `celery_manager.db.models` no longer fails with a
  circular import.
- SQL Server: concurrent login attempts could lose backoff increments because
  the locked read returned a row cached by the earlier unlocked read. Found by
  the live SQL Server 2022 storage gate.
- RabbitMQ integration tests used a session stand-in without `info`.

## [0.3.0a1] — 2026-10-29

One operations-focused release candidate. Monitoring migrations now reach `0020`.
See the [release guide](docs/release-0.3.md) for deployment, compatibility and
explicit remaining work. Live database/Redis and deployment gates
must pass before treating this candidate as production-validated.

### Added

- Host-owned synchronous/async job observations through `RunObserver`, including
  queued/start/success/failure/skip/interruption lifecycle, default fail-open
  telemetry health, sanitized bounded metadata and explicit result opt-in.
  `celery_app=None` supports observation-only deployments without inventing a
  broker or replacing the host executor.
- Trusted tenant-resolved, SQL-scoped read-only task history, counts, exports,
  workflow/related attempts and failure review reads. Missing scope fails closed;
  admin cannot bypass global-view/write/event restrictions.
- Correlation and operation-key metadata, trusted Celery publish context, and
  same-tenant related/duplicate attempt visibility without duplicate suppression
  or an exactly-once guarantee. Operator retries/reruns preserve original
  business/tenant context while identifying the acting operator separately.
- Explicit host-collected numeric health probes, outbox aggregate helper,
  freshness/timeout handling and custom-probe alerts. Independent scheduler
  registrations track heartbeat and expected commands before first observation.
- Read-only `doctor` CLI/Python preflight with optional outbound checks, and an
  admin dashboard preflight view. No automatic repair or schema initialization.
- Environment-scoped deployment/planned-maintenance annotations and Operations
  health UI. Annotations do not pause jobs or suppress alerts.
- Opt-in audited sensitive-action reason/environment preconditions, enforced
  after roles and surfaced by dashboard prompts and capability metadata.


- Optional SQLAlchemy Celery Beat backend and stamping scheduler, explicit SQL
  authority/initialization, lossless export, reviewed adoption/repair plans,
  stale-snapshot conflicts and non-destructive reconciliation UI.
- Deterministic weekday lists/ranges, multiple daily times with a shared minute,
  exact supported time windows, readable descriptions and per-entry IANA
  timezones with preview/editor support. Unsupported meanings are refused.
- JSON arguments, keyword arguments and delivery options in schedule forms.
- Redis singleton execution leases with ownership tokens, renewal, explicit
  conflict policy, inspection and audited conditional administrative release.
- Individual/consecutive failure, stuck/lost, stale beat, SLA, regression and
  daily digest alert kinds with bounded evidence and unknown-data behavior.
- Failure acknowledgement/ignore/reopen, notes and durable review history.
- Owner-aware beat health, owner retirement and throttled external health pings.
- Minute-bucket worker heartbeat history, bounded retention, history API and UI.
- Shared-database login backoff and individually revocable local/bridge browser
  sessions, including password-change session reissue and session controls.
- “Started by me” task filtering across list/count/export/bulk cancellation,
  dispatch actor stamping, and worker-child initiator propagation.
- Validated atomic CSV import of legacy pauses, dry-run by default, via CLI/API.
- Read-only definition/history drift and opt-in observed-consumer diagnostics.
- Versioned `/api/v1` aliases, OpenAPI operations and an authenticated JavaScript
  status widget with bounded polling and safe text rendering.

### Fixed

- Windowed scheduling respects interval steps and refuses inexact boundaries.
  Per-entry zones now become due correctly, survive serialization and project
  across UTC offsets and DST changes using Celery's calendar behavior.
- Alert safety caps apply after task/time scoping, so unrelated retained history
  cannot disable a specific rule. Failure review state/history/audit commit together.
- SQL scheduler startup preserves operator-edited authoritative rows; intervals
  unsupported by upstream integer storage are refused instead of truncated.
- Login success and admission acquire locks in one order; cleanup rechecks
  expiry before deleting rows refreshed concurrently.

- Task exports preserve initiator/started-by-me filters; failure review ignores
  stale responses after switching tasks; refreshed schedule forms require an
  explicit reload before replacing newer backend arguments.
- Already-blocked login requests cannot create unlimited counterpart throttle
  rows. Singleton key callables receive consumed-metadata-free task arguments,
  and lock inspection stays inside its exact namespace.
- Beat-owner keys fit the monitoring database's 64-character key column on
  strict SQL servers. Malformed OIDC identity/role claims fail cleanly.
- Required adapter/storage CI gates reject skipped tests, cover optional
  adapters on Python 3.10 and 3.12, and verify previous-release data survives
  upgrade, rollback and repeated deployment.

### Previous release follow-up fixes


- Publishing checks whether the tested version exists on PyPI, so an unchanged
  version can publish after CI fixes. Registry errors fail the check explicitly.

- Django schedule creation consistently reports duplicate names, including
  pre-save validation failures, while preserving unrelated storage errors.
- MySQL/MariaDB task-run creation uses insert-first upserts to avoid the
  missing-key gap-lock deadlock between concurrent writers.
- Development installs include Celery's Redis transport dependencies so
  broker-related tests collect on clean Python environments.
- Django scheduler adapter tests now exercise the scheduler-owned entry cache
  that the real beat tick/sync lifecycle persists.

## [0.2.0a1] — 2026-10-28

One combined production-adoption alpha. Run migrations through `0014` before
starting application processes, or leave automatic migrations enabled. See
[production adoption](docs/production.md) and the
[requirements roadmap](docs/roadmap.md) for configuration and remaining gaps.

### Added

- Pluggable schedule discovery and CRUD: static, RedBeat and Django Celery Beat
  backends, lazy optional extras, runtime refresh, preserved removed-entry
  history, and before/after change audits. Create with natural-language or cron
  preview in the dashboard; edit timing, delete with confirmation, skip-next
  and run-now. Advanced argument/options edits are available through PATCH.
- Stamping schedulers for RedBeat and Django Celery Beat, plus `schedule_from`
  and `consume_kwargs` for migration from host-provided identity arguments.
- Deterministic English schedule parsing and optional host-provided AI parsing,
  with strict schedule validation and preview.
- OIDC bearer/JWKS authentication, a provider chain alongside existing host
  authenticators, stable audit subjects, an opt-in short session bridge,
  configurable session lifetimes, explicit trusted origins and frame ancestors.
- Configurable dispatch allowlists, strict Pydantic argument schemas, queue
  override restrictions and retry argument-edit policy shared by task starts,
  retries, failed-run reruns and schedule run-now. Denials are audited.
- Bounded log capture with head/tail retention, explicit truncation, logger and
  level filters, redaction, task-context/thread isolation and log read roles.
- Bounded task results, result opt-out, listener fallback and task-detail display.
- Public task-link helper and optional producer hook with after-publish queued
  recording and initiator headers. Unrecorded deep links wait and recover.
- Explicit polling mode for WSGI; no stream endpoint or EventSource loop in that mode.
- Worker event enabling at listener startup and every minute, with an opt-out.
- SQLAlchemy schema isolation and engine options, SQL Server migration/range
  locking and UTC server defaults. Schema-aware migration, prune and user CLI.
- Durable last-seen worker state, advisory stuck/lost-run health, optional beat
  heartbeat health, and Microsoft Teams Workflows alert channels.
- Optional-adapter CI and live PostgreSQL/MySQL/SQL Server storage contracts.
  These integrations require their CI and deployment gates; local SQL
  compilation alone does not establish live backend compatibility.

### Changed

- Only registered user tasks can be dispatched by default. Queue overrides now
  require `allow_queue_override=True`. An empty `startable_tasks` disables dispatch.
- Cancelling an unknown task ID returns 404; explicit forced cancellation is admin-only.
- Reversed `@track` / `@app.task` placement raises a clear import-time error.
- CI and docs run after changes reach main. Publishing follows successful main CI,
  checks the exact tested commit and publishes versions absent from PyPI. PR, manual and
  release-event triggers are removed.
- Existing `celery_manager.beat:DatabaseScheduler` keeps its static-editing meaning;
  the Django integration is `celery_manager.beat:DjangoDatabaseScheduler`.


## [0.1.0a5] — 2026-10-28

Run the migrations after upgrading (`0006` to `0011`; automatic unless
`auto_migrate=False`). To get exact skip matching, run beat with
`-S celery_manager.beat:Scheduler`. Everyone is signed out once: session
cookies now carry a password fingerprint, and older cookies have none.

### Added

- **Alerts.** Rules for a task's failure rate, a queue backlog, a worker
  going offline or a periodic task missing its run, each sent to Slack, a
  webhook (signed with `X-Celery-Manager-Signature` when it has a secret) or
  email. One message per incident, a quiet period, and an optional
  "resolved" message; safe with several evaluators on one database. Run the
  evaluator with `celery-manager alerts` or `celery-manager events
  --with-alerts`. New Alerts page, `/api/alerts/*` routes (writes are
  admin), migration `0009`, and config options `dashboard_url`, `smtp_*`,
  `alert_email_from`, `alert_send_timeout_seconds` and
  `alert_interval_seconds`. See `docs/alerts.md`.
- **Missed-run detection.** Scheduled runs that were due but never arrived,
  judged from beat's occurrence stamps: a "Missed runs" section on each
  schedule, a count on the schedule list, `GET /api/schedules/{name}/missed`
  and `missed_count` on `GET /api/schedules`. New
  `missed_run_grace_seconds` (default 300).
- **Prometheus metrics and OpenTelemetry.** `GET /metrics`, off until
  `metrics_token` is set, then behind `Authorization: Bearer`. Stored runs by
  task and status, a 15-minute runtime histogram and failure ratio, queue
  depth, workers online and missed runs. Optional `otel` extra with
  `celery_manager.metrics.otel.register()`. See `docs/metrics.md`.
- **Sign in with your app's users.** `authenticate_request` on the config,
  with ready-made `django_authenticator()` and `flask_authenticator()` in
  `celery_manager.integrations` that map host users to roles. Also
  `local_login_enabled`, `login_url`, `logout_url` and
  `login_provider_name`, and `GET /api/auth/options`. See
  `docs/integrations.md`.
- **User management in the dashboard.** An admin-only Users page and
  `/api/users` routes to add users, change roles, reset passwords and delete
  accounts, with the last admin protected. Every account can change its own
  password (`POST /api/me/password`). A password change ends that account's
  other sessions.
- **Edit schedules from the dashboard.** Change a crontab or interval, with
  the next five runs previewed before saving, and revert to the code's
  schedule. Opt in with `schedule_editing=True` and run beat with
  `-S celery_manager.beat:DatabaseScheduler` (it reads
  `celery_manager_db_url` from the Celery config). Migration `0008`. See
  `docs/schedules.md`.
- **Maintenance windows.** Skip chosen schedules (or all) on a recurring
  window, e.g. Sundays 02:00 for two hours, in any IANA timezone. Runs inside
  a window are recorded as skipped with a reason; nothing needs resuming.
  Migration `0010` (also adds `task_runs.skip_reason`, now set for pauses and
  single-run skips too).
- **Dead-letter view.** Failed runs nobody has retried, grouped by task and
  exception, with "edit arguments and run again" for one run or many
  (`GET /api/dead-letters`, `POST /api/dead-letters/rerun`, operator).
- **Data retention.** Delete runs after a number of days, with per-task
  overrides, a longer period for failed runs and an optional audit-log
  period, set on the Settings page. Nothing is deleted until you set it.
  Prune with `celery-manager prune [--dry-run]` or the opt-in task from
  `celery_manager.tasks.register_prune_task()`. See `docs/retention.md`.
- **Explicit occurrence identity for skips.** New beat scheduler
  `celery_manager.beat:Scheduler` (and `StampOccurrencesMixin` for custom
  schedulers) stamps each beat message with `cm_schedule` and
  `cm_occurrence` (the scheduled time of the firing, the same value the
  dashboard lists). New `task_runs.occurrence_at` and `beat_sent_at`
  columns (migration `0006`).
- **Roles: `viewer`, `operator`, `admin`.** Each account has a role, and
  every state-changing route declares the minimum it needs, checked on the
  server (`403` below it). Viewers can read everything (including task
  arguments, logs and export) and change nothing. Operators can retry,
  cancel, terminate and start tasks, pause and resume schedules and single
  runs, and use the reversible worker controls (pool grow/shrink, queue
  consume/cancel, rate limits). Admins can also purge queues, shut down
  workers and change branding. See `docs/roles.md`.
- `GET /api/whoami` and `POST /api/auth/login` return `role`. The dashboard
  hides controls the role can't use, shows the role next to the username,
  and shows the server's message when an action is refused.
- CLI: `celery-manager create-user NAME [--role ROLE] [--password-stdin]`,
  `celery-manager set-role NAME ROLE` and `celery-manager list-users`, all
  with `--db-url`. `create-user` defaults to `viewer`.
- `celery_manager.auth.users.create_user(..., role="admin")` (the default
  stays `admin` so existing setup scripts keep working),
  `set_user_role()` and `get_user_role()`; `celery_manager.api.deps`
  gains `require_role()`, `require_operator` and `require_admin`.
- `create_app()` refuses to start if a `POST`/`PUT`/`PATCH`/`DELETE`
  route doesn't declare a role, so a new route can't be left open to
  viewers by accident.

- **Broker health.** A Broker panel on the Queues page and
  `GET /api/broker/health`: on Redis, latency, version, memory against
  `maxmemory`, the eviction policy (a warning for anything but
  `noeviction`, which can silently drop queued tasks), clients, evicted
  keys and persistence; on RabbitMQ, latency and server version. The URL's
  password is masked. New metrics and two alert kinds, `broker_unreachable`
  and `broker_memory`.
- **Queue wait time.** How long runs waited in the queue before a worker
  started them (time waiting for an ETA or countdown left out), as p50/p95
  per queue on the Queues page, "waited Xs" on a run, a line on a task's
  Insights page, `celery_manager_queue_wait_seconds`, and a `queue_wait`
  alert kind. The events listener now records `sent_at`, `received_at` and
  `eta` (migration `0011`).
- **Queue depth history.** The events listener samples queue depth every
  `queue_sample_interval_seconds` (60 by default) into
  `queue_depth_samples`, kept `queue_sample_retention_days` (14). Queue
  sparklines show the last 24 hours, with a larger chart on click;
  `GET /api/queues/{name}/history`; a `queue_growing` alert kind.
- **Look inside a queue.** Click a queue's name to see the messages waiting
  in it, in the order workers will take them, without taking them off.
  Exact on Redis. On RabbitMQ it is approximate and off unless
  `queue_browser_amqp=True`, because looking marks messages redelivered.
  `queue_browser_show_args=False` hides arguments. On Redis an admin can
  delete one waiting message or move it to another known queue (audited;
  409 if a worker took it meanwhile).
- **Held tasks.** A new page with two tabs. *Delayed*: every task workers
  hold with an ETA or countdown, with a countdown, cancel and bulk cancel
  (operator; the run is marked revoked and audited). *Stuck (Redis)*:
  messages a worker took but never acknowledged, for example after a crash,
  classed as running, held by a live worker or orphaned, with how long until
  kombu redelivers them, and a restore (operator, audited) that refuses a
  task a live worker is running. `GET /api/delayed`,
  `POST /api/delayed/cancel`, `GET /api/queues/unacked`,
  `POST /api/queues/unacked/restore`.
- **RabbitMQ management integration.** Set `rabbitmq_management_url` (and
  a user with the `monitoring` tag) to get consumers, ready and
  unacknowledged messages, publish and deliver rates, queue type, max
  priority and dead-letter settings per queue, plus node memory, disk and
  alarms, on the Queues page and in `/metrics`. A `rabbitmq_alarm` alert
  kind fires while any node has a memory or disk alarm. Credentials stay in
  config and never appear in responses or logs.
- **RabbitMQ dead-letter queues.** A page listing the queues things are
  dead-lettered into (from queue arguments, policies and
  `rabbitmq_dlq_patterns`), their messages with the `x-death` reason and
  original queue (approximate: looking marks them redelivered), and an
  admin-only requeue back to where each came from. A message is acked off
  the dead-letter queue only after the broker confirmed the copy; one that
  has died more than 3 times is refused unless forced. Audited as
  `requeue_dead_letters`.
- **Docker Compose demo.** `examples/django_demo` runs the whole stack with
  `docker compose up`: Postgres, Redis (or RabbitMQ with a profile), worker,
  beat, events listener, dashboard, Mailpit, a webhook sink, Prometheus
  (profile) and generated traffic, with demo users, alert rules and a
  maintenance window.

### Fixed

- A skip or cancel no longer misses a firing that starts more than
  `eta_tolerance_seconds` late, and a manual `.delay()` near the target
  time no longer consumes it. `@track` matches the override to the stamped
  occurrence: exactly for crontab/solar, within `eta_tolerance_seconds`
  (capped at half the interval) for interval schedules. Messages without
  the headers never consume an override.
- Interval-schedule occurrences are anchored to beat's own send time when
  available, not the last run's start time, so queue delay and manual calls
  no longer shift them.

- Prefork worker processes no longer share the database connection their
  parent opened in `celery_manager.setup()`; on Postgres that caused
  `ResourceClosedError`, wrong rows and slow tasks.
- `register_prune_task(schedule=...)` no longer loses its beat entry when
  Celery settings come from Django (`CELERY_BEAT_SCHEDULE`).
- Queue depth on the filesystem transport shows as unavailable instead of
  0, and purge there is refused with the reason.

### Changed

- `eta_tolerance_seconds` is no longer compared with the task's start time,
  except as a fallback for messages without occurrence headers while beat
  has never stamped any (an older beat during a rolling upgrade). The
  worker logs a warning once when it uses that fallback.

- Migration `0007` adds `users.role`. **Every existing account becomes
  `admin`**, so nobody loses access on upgrade; demote with `set-role`.
  Rows inserted without a role get `viewer`.
- A role change or account deletion applies on the next request; the role is
  read from the database on every request, not stored in the cookie.

## [0.1.0a4] — 2026-10-26

### Added

- **Pause and resume a whole schedule.** `POST /api/schedules/{name}/pause`
  and `POST /api/schedules/{name}/resume` (also
  `celery_manager.control.schedules.pause_schedule` / `resume_schedule`).
  While a schedule is paused, every firing is recorded as a `skipped` run and
  the task body does not run — the same mechanism as an occurrence skip.
  Both endpoints are idempotent, return `404` for an unknown schedule, and
  write `pause_schedule` / `resume_schedule` audit rows. `GET /api/schedules`
  items gain `paused`, `paused_at` and `paused_by`; each occurrence from
  `GET /api/schedules/{name}/occurrences` gains `paused`. The frontend API
  client gains `pauseSchedule()` / `resumeSchedule()`. Limitations:
    - only `@track`-decorated tasks are affected — celery-manager does not
      own beat, so beat keeps firing and an undecorated task still runs;
    - resume waits for the next regular beat firing. It doesn't run the task
      now, doesn't reset beat's interval clock, and doesn't catch up firings
      missed while paused (they were recorded as `skipped`).

  The pause survives restarts: the startup sync from `beat_schedule` leaves
  it alone.

- **Pause/Resume in the dashboard.** Each schedule on the Schedules page has
  a Pause button (with a confirm step) or a Resume button and a Paused badge.
  A paused schedule's page shows who paused it and when, and marks upcoming
  runs as "Will be skipped".

- **Task list filters in the URL, saved views, copy link.** Status tab,
  search, group-by, date range and history-mode page are reflected in the
  hash-route query string (`#/?status=failed&q=smtp`), restored on load and
  on back/forward. Discrete choices push a history entry; typing in search
  replaces. **Copy link** copies the view URL. **Views** saves named filter
  sets per browser in `localStorage` (rename/delete supported; no backend).
  Filter state moved into `useTaskFilters`.

- **Export task runs.** `GET /api/tasks/export?format=csv|json` streams every
  run matching the list filters, capped at the new
  `CeleryManagerConfig.export_max_rows` (default 50000) with an
  `X-Export-Truncated` header, CSV formula-injection escaping, a timestamped
  filename, and an `export_tasks` audit row. The task list gains an Export
  menu.

- **Insights: trends, per-task pages and grouped failures.** New Insights page
  with 1h/24h/7d/30d ranges, KPIs, SVG charts (runs by status, p50/p95
  runtime, each with a text summary and table fallback) and a Failures tab
  that groups failed runs by a normalised exception signature, with open,
  show-runs and retry-all-in-group actions. A task page at
  `/task-types/:taskName` (linked from the task detail title and the Insights
  top-task lists) shows the same trends for one task plus recent runs and top
  errors. Backed by `GET /api/analytics/overview`, `/api/analytics/failures`
  and `/api/analytics/tasks/{task_name}`, computed at query time (no schema
  change; scans are capped, see [Insights](insights.md)).

- **Start a task from the dashboard.** A **Start task** button on the Task
  runs page opens a sheet with a searchable task picker, args/kwargs JSON
  editors prefilled from the task's signature with live validation, and an
  optional queue and countdown/ETA; submitting opens the new run. New
  `GET /api/tasks/registered` lists registered tasks (excluding `celery.*`)
  with best-effort signature, queue and docstring summary.
  `POST /api/tasks/start` now accepts optional `queue`, `countdown` and `eta`,
  and seeds a `queued` run row so the run's page exists straight away.
- **Retry with changed arguments.** `POST /api/tasks/{id}/retry` takes an
  optional `{"args", "kwargs"}` body (no body behaves as before); retry
  lineage is recorded as usual and the audit row notes the edit and the
  arguments sent. The task detail page gains **Retry with changes**.
- **Workflow tree for chains, groups and chords.** Runs now record Celery's
  `parent_id`, `root_id` and group id (schema revision `0003`; captured from
  task events and from `@track`'s request). `GET /api/tasks/{id}/workflow`
  returns the whole tree (capped at 500 nodes), the task detail payload gains
  `parent_id`/`root_id`/`group_id`, and the task detail page shows a
  **Workflow** card: an indented, collapsible tree with a status summary.

- **Workers page.** A new Workers page lists every worker that answers the
  broker: status, PID, uptime, pool, processed count, active/reserved/
  scheduled counts (active tasks link to their run), and consumed queues. It
  refreshes every 10 seconds while the tab is visible. From each worker card
  you can shut the worker down (with a confirm step), add or remove a pool
  process, and start or stop consuming a queue. Backed by `GET /api/workers`
  and `POST /api/workers/{worker}/shutdown`, `.../pool/grow`,
  `.../pool/shrink`, `.../queues/add` and `.../queues/cancel` (also
  `celery_manager.control.workers`). Every control is audited. If the broker
  can't be reached the endpoints answer `503` with a readable message, not a
  500. New config field `inspect_timeout_seconds` (default `1.0`) caps how
  long each broadcast waits for replies. See [Workers](docs/workers.md).

- **Runtime rate limits.** `POST /api/tasks/rate-limit` changes a task's rate
  limit on running workers (all, or a `destination` list) through
  `control.rate_limit`. The rate format (`10/s`, `10/m`, `100/h`, or `""` to
  remove the limit) is checked before anything is sent, and the change is
  audited. `GET /api/workers/rate-limits` lists registered tasks with the
  limit declared in code. On the Workers page a Rate limits table lets you
  edit a limit inline and shows which workers confirmed it. These limits are
  **not persisted**: a worker that restarts goes back to the limit declared
  in code.

- **Queue depth.** `GET /api/queues` lists every queue celery-manager knows
  of (default, `task_queues`, `task_routes`, queues seen on runs, and
  queues live workers consume). For each one it gives the broker's message
  count and consumer count, read with a passive `queue_declare`, next to the
  number of runs recorded as `queued` there. It always answers `200`: an
  unreachable or slow broker (3s deadline) or a `memory://` broker gives
  `depth: null` and a reason. A new **Queues** page in the dashboard shows
  this, refreshes every 5 seconds (paused while the tab is hidden) and draws
  a sparkline of depth over the session. See `docs/queues.md`.

- **Purge a queue.** `POST /api/queues/{name}/purge` removes the ready
  messages from one queue and returns how many. If it removed any, runs
  recorded as `queued` in that queue without an ETA are marked `revoked`,
  since no event will ever arrive for them. Audited as `purge` with both
  counts. In the dashboard you confirm by typing the queue name.

- **Bulk cancel.** `POST /api/tasks/cancel-bulk` revokes a list of
  `task_ids`, or every `queued`/`started`/`retried` run matching the task
  list's filters. It is capped at 1,000 (above that it's refused, not cut
  short), has a `dry_run` count and an opt-in `terminate`, and writes one
  `cancel_bulk` audit row. The task list gains **Cancel N selected** on the
  Queued, Started and Retried tabs, and **Cancel all matching…** with the
  count shown before you confirm.

- **Pause a schedule until a set time.** `POST /api/schedules/{name}/pause`
  takes an optional `{"until"}` (future, UTC; past is a `422`) and the
  schedule resumes by itself afterwards, with no background job: readers
  clear the stale pause lazily and write one automatic `resume_schedule`
  audit row. Re-pausing with a new `until` updates it. `paused_until` joins
  the schedule payloads, and each occurrence's `paused` is now per occurrence.
  The dashboard's pause button becomes a menu (indefinitely, 1 hour, until
  tomorrow 9:00, custom time). Schema revision `0004`.

### Changed

- **Dashboard redesign.** shadcn/ui-style look (zinc theme, Geist fonts) in
  light and dark. The sidebar collapses to icons (Ctrl/Cmd+B, remembered per
  browser) and slides in over the page on phones. The task list gains a run
  strip (one bar per run, coloured by status), status tabs and a search and
  filter bar. Task detail puts the failure and logs first with execution
  details alongside. Tables stack on narrow screens.
- **Schema migrations with Alembic.** celery-manager's tables are now
  versioned, and the migrations ship inside the package (no `alembic.ini`
  needed). By default `init_db()` upgrades the database at startup, under a
  lock so the API, workers and listener can start together. Databases from
  0.1.0a1–0.1.0a3 are adopted automatically and keep their data. The new
  `auto_migrate` config field (default `True`) turns this off for teams that
  migrate as a deploy step with the new `celery-manager migrate --db-url ...`
  command (`--check` reports status and exits 1 if an upgrade is needed).
  The version is kept in `celery_manager_alembic_version`, so it doesn't
  clash with a host app's own Alembic history. New dependency: `alembic`.
  This release's schema changes are migrations `0002`–`0005`: schedule pause
  (`paused_at`, `paused_by`), workflow lineage (`parent_id`, `root_id`,
  `group_id`), `paused_until`, and `task_runs.updated_at`. The database user needs DDL
  rights when a release includes a migration, or run `migrate` with a user
  that has them. See [Schema and upgrades](docs/configuration.md#schema-and-upgrades).
- **Live updates now work when the events listener runs as a separate
  process.** Previously `/api/stream` connected and then sent nothing in the
  documented deployment, and the dashboard only kept up by polling. Each API
  process now polls a change feed in the database: a new indexed
  `task_runs.updated_at` column that every write path bumps (migration
  `0005`, backfilled from each run's latest timestamp). Changes made by the
  listener, `@track`, `report_progress()` and retry/start reach the browser
  within about a second, with several API processes too, and no new
  infrastructure. Polling happens only while a dashboard is connected; the
  new `live_poll_interval_seconds` config field (default `1.0`) sets the
  interval. Stream events are now `{"type": "task-updated", "task_id",
  "status", "updated_at"}`, one per changed run. The task list and task
  detail pages poll only while the stream is down, and the header indicator
  shows **Live** only while it is actually connected (**Reconnecting**
  otherwise). `EventListener` no longer publishes events itself; its
  `event_bus` argument is ignored.

## [0.1.0a3] — 2026-10-25

### Fixed

- **Interval-schedule occurrences** (`run_every` / seconds / `timedelta`) are
  now anchored to the schedule's last observed run instead of "now + interval".
  Skips on interval schedules display stably across page loads and actually
  fire against beat's real run times.
- **Race-free `task_runs` writes.** The events listener, the `@track`
  decorator, `report_progress()` and the retry button used to check-then-insert
  the same row. They now share one race-safe get-or-create (native upsert on
  SQLite/PostgreSQL/MySQL, SAVEPOINT fallback elsewhere), so:
    - retry no longer returns a 500 or loses its lineage when the worker's row
      lands first;
    - the listener no longer leaves `worker`/`queue` empty when it loses the race;
    - late or out-of-order events can no longer downgrade a run's status;
    - the producer's hostname from `task-sent` is no longer recorded as the worker;
    - event arguments are stored as JSON, so retries from listener-created rows
      decode correctly.

### Added

- Documentation site: <https://pythondeveloper6.github.io/celery-manager/>.
- Dashboard screenshots in the README and docs, and an "Interval schedules"
  section in the dashboard guide.
- The race tests run against PostgreSQL in CI (`CM_TEST_DB_URL`).

### Changed

- README and docs no longer say tasks can be started from the UI; starting is
  API-only (`POST /api/tasks/start`).

## [0.1.0a2] — 2026-10-25

The first release published to PyPI (`pip install --pre celery-manager`).
There are no code changes since 0.1.0a1 apart from the version string.

### Changed

- README and package metadata are PyPI-ready: every link and image in the
  README is now absolute, so it renders on pypi.org.
- Install instructions lead with `pip install --pre celery-manager`; the git-tag
  install remains as an alternative.
- Added a `Changelog` project URL; the GitHub account casing is now
  `Pythondeveloper6` everywhere.
- `SECURITY.md` updated for the now-public repository.

## [0.1.0a1] — 2026-10-25

The initial release. Before this alpha, celery-manager had never been published, so everything
below is new rather than changed — with a few exceptions, called out first
because anyone who pinned a git SHA during development *will* hit them.

### Breaking

- **`GET /api/tasks` now returns an envelope, not a bare array.** It used to
  return a JSON array of runs, hard-capped at 50 rows, with no `offset` — so
  older history was unreachable and a client could not tell "50 results" from
  "the first 50 of 1,284". It now returns:

  ```json
  {"items": [ ... ], "total": 1284, "limit": 50, "offset": 0}
  ```

  Callers must change `res.json()` to `res.json().items`. The items also
  gained `runtime_seconds` and the four `progress_*` fields. There is no
  compatibility shim and no version negotiation: the change was taken
  deliberately while the package was unreleased and its only consumers were
  the bundled dashboard and `docs/rest-api.md`. See
  [the REST API reference](docs/rest-api.md#tasks).
- **The session cookie is now `cm_session`, and `create_app()` refuses a
  default `secret_key`.** Both are security fixes; see [Security](#security)
  below for what changed and what you need to do.

### Added

**Task history, search and filtering**

- `GET /api/tasks` gained `q`, `date_from`, `date_to`, `limit` and `offset`
  alongside the existing `status` and `task_name`. `limit` is clamped into
  `1..500` (`control.tasks.MAX_PAGE_SIZE`) rather than rejected, and the
  clamped values are echoed back in the envelope.
- `q` is a case-insensitive substring search OR-ed across `task_name`,
  `task_id`, `args` and `kwargs`. Because args/kwargs are stored as
  serialized JSON text, this searches that text — there is no way to express
  `kwargs.user == "alice"`. LIKE wildcards in the search term are escaped, so
  `q=100%` finds a literal `100%` instead of matching every row.
- Both date bounds apply to `started_at` and are inclusive, which means a
  queued run (no `started_at`) is excluded by either bound, and `date_to` is
  an instant rather than a calendar day.
- `control.count_task_runs()` — the total behind "showing 50 of 1,284". It
  shares one filter builder with `list_task_runs()`, so a total can never be
  a count of a different query than the page it labels.

**Live progress**

- `celery_manager.report_progress(current, total=None, message=None)`, called
  from inside a task body. Writes `progress_current`, `progress_total`,
  `progress_message` and `progress_updated_at` on the run's `task_runs` row
  while the task is still in flight; all four are served raw by both task
  endpoints so the client decides how to render them.
- Database writes are throttled to one per 0.5 s per run
  (`progress.MIN_WRITE_INTERVAL_SECONDS`), so it is safe in a tight loop. The
  completing call (`current >= total`) bypasses the throttle, so a finished
  task never sits at 99%.
- Omitting `total` means open-ended progress: a count and a message, no
  percentage. A `total` of 0, negative, or non-int-able is treated the same
  way — celery-manager never invents a denominator.
- Never raises into the calling task, and never blocks it: bad arguments are
  ignored, a missing task context or an unwired process each log one WARNING
  per process and return.
- Works on undecorated tasks too, via `celery.current_task`.

**Retry lineage**

- `task_runs.retried_from_id`, stamped by `retry_task()` on the run it
  dispatches, so the chain is visible immediately rather than whenever the
  events listener catches up.
- `control.list_retries_of()` and the `retried_from_id` / `retried_by` fields
  on `GET /api/tasks/{task_id}`. `retried_by` is a list — retrying the same
  failed run more than once is normal, and each attempt is its own run.

**Branding settings**

- `GET` / `PUT /api/settings` and the `app_settings` table, holding exactly
  three keys: `brand_name`, `brand_accent`, `brand_logo_url`. Deployment-wide,
  not per-browser.
- **`GET /api/settings` is deliberately unauthenticated** — the login screen
  has to render the deployment's branding, and the login screen is pre-auth.
  That is safe only because `DEFAULT_SETTINGS` is a closed allowlist of
  non-sensitive values; `updated_by`/`updated_at` are deliberately not
  returned. Treat adding a key to that dict as a security decision.
- Values are validated strictly and rejected with a `422` carrying a
  human-readable reason: the accent is an anchored hex allowlist (it lands in
  a CSS custom property), and the logo URL is a scheme allowlist that refuses
  SVG data URIs (it lands in an `<img src>`).
- Any authenticated user can rebrand — there is no role system in v1 — but
  every changed key writes an audit row with old and new values.
- `control.get_settings()` / `control.update_settings()` for the same
  operations from Python.

**Task detail depth**

- `GET /api/tasks/{task_id}` gained `queue`, `worker`, `eta`, `started_at`,
  `finished_at`, `runtime_seconds` and the four `progress_*` fields. (`eta`
  is served but nothing currently writes it — see the note in the REST API
  reference.)

**Dashboard**

- Task list rebuilt around a left filter panel (search, status, group-by,
  collapsible date range) with removable active-filter chips, repeated in the
  empty state so an empty table says which filter emptied it. The panel
  collapses behind a **Filters** toggle below ~1024px.
- Two explicit modes: **live** (polls every 5 s, **Load more** widens the
  page up to the 500-row ceiling) and **history** (explicit offset paging
  through the full filtered total, polling switched off so rows can't shift
  under you between clicks), with a **Back to live** bar.
- Per-row progress bars with percentage, message and a projected time
  remaining; a run that has stopped reporting says how long it has been quiet
  and drops the estimate rather than counting down as if nothing were wrong.
- Task detail gained a Run panel (progress, live elapsed, estimated finish),
  an Execution panel (worker, queue, ETA, timings, each with a reason rather
  than a blank cell), and a retry-lineage panel walking the chain in both
  directions.
- Light / dark / **system** theming as an explicit per-browser choice, stored
  in local storage, applied before first paint and synced across tabs.
- A branding settings screen with a live preview and a measured contrast
  readout for the accent colour.
- Dashboard: sign-out control in the nav.
- Dashboard: Cancel and Terminate controls on the task detail page (terminate asks for inline confirmation)

**Framework integration**

- Mount the dashboard under a prefix inside a FastAPI app
  (`app.mount("/celery-manager", dashboard)`) or a Flask app (via `a2wsgi`
  and werkzeug's `DispatcherMiddleware`, new `flask` extra).
- The SPA now uses relative asset and API URLs, so it works under any mount
  prefix.
- Runnable `examples/fastapi_demo` and `examples/flask_demo`.
- New docs page `docs/integrations.md`.

**Packaging and docs**

- MkDocs Material documentation site under `docs/`.
- Root `README.md`, PyPI classifiers, keywords and project URLs; `uvicorn`
  moved into a `standalone` extra since mounting the ASGI app into a server
  you already run needs no server of its own.
- MIT license.

### Changed

- **`@track` now writes a `started` row before calling your task body**, not
  only a terminal row afterwards. This is what makes an in-flight task
  visible with no events-listener process running, and what gives
  `report_progress()` a row to write to. **Cost: one extra INSERT/UPDATE and
  commit per tracked run.** As with every other write in the decorator, a
  failure is logged and dropped and can never change the task's outcome.
- `POST /api/schedules/{name}/occurrences/pause` now rejects
  `action="reschedule"` with a `422`. It used to accept and store it, which
  displayed the occurrence as paused while doing nothing — the decorator only
  ever acted on `skip`/`cancel`. The column still permits the value; the
  endpoint no longer does.
- The session cookie is now `Secure` by default (`cookie_secure=True`). Set
  it to `False` only for local plain-HTTP development, where otherwise you
  will log in successfully and then immediately appear logged out.
- `beat_schedule` entries are normalized through
  `celery.schedules.maybe_schedule()`, so a bare number of seconds or a
  `timedelta` works the same as an explicit `schedule()`/`crontab()`.
- `self.retry()` is now recorded as `retried` rather than `failed`. It raises
  `celery.exceptions.Retry`, an ordinary `Exception` subclass, which used to
  land in the decorator's failure branch and give a run Celery considers
  RETRY a `failed` status, a "Retry in 30s: …" exception message and a finish
  time it did not have.
- A retry attempt now clears what the previous attempt left on the shared row
  (`exception`, `traceback`, `finished_at`, `runtime_seconds`, the four
  `progress_*` columns). A task that failed once and then succeeded used to
  render as `succeeded` with a stale traceback and a stale progress bar.
- `POST /api/tasks/{id}/retry` returns `404` for an unknown task id instead of
  an unhandled `ValueError` (a `500`); `retry-bulk` does the same.
  `control.TaskRunNotFound` is a `ValueError` subclass, so Python callers
  already catching `ValueError` are unaffected.

### Fixed

- The events listener no longer downgrades a decorator-owned `skipped` status.
  A skipped occurrence returns normally, so the worker emits an ordinary
  `task-succeeded` for the same uuid — which used to flip the row back to
  `succeeded`, making a paused occurrence look as if it had run.
- `EventBus.publish()` is thread-safe: subscribers are stored with the event
  loop that owns their queue, and publishes are handed back to that loop via
  `call_soon_threadsafe`.
- The decorator upserts `task_runs` instead of inserting, so it can't raise
  `IntegrityError` when the events listener has already written a row for the
  same uuid.
- Schedule overrides are matched by an `eta_tolerance_seconds` window rather
  than exact timestamp equality, and each override is claimed by at most one
  occurrence — so a paused occurrence keeps showing as paused, and can't show
  as paused twice on a tightly-spaced schedule.
- Task timestamps are stamped back to UTC at the API boundary. SQLite drops
  `tzinfo` on a `DateTime(timezone=True)` round-trip, so they used to reach
  JSON unmarked and be parsed as *local* time by `new Date(...)`. The
  `date_from`/`date_to` query parameters are normalized the same way on the
  way in — an offset-carrying bound used to be compared by its wall-clock
  fields, shifting the window by the caller's offset. `GET /api/audit`'s
  `created_at` is stamped the same way.
- `GET /api/audit` clamps `limit` into `1..500`. SQLite reads `LIMIT -1` as
  *no limit*, so `?limit=-1` returned the entire audit log in one response.
- The decorator no longer fails a task whose args it cannot JSON-encode. It
  serializes args/kwargs *before* running the body, and a `datetime` kwarg —
  supported by Celery's own serializer, rejected by stdlib `json.dumps` —
  used to raise out of the wrapper and mark the task FAILURE without ever
  running it. Unencodable leaves are now stored as their `repr`.
- The task list and the task detail page can no longer quote different
  percentages for the same run: the rounding rule (a running task stops at
  99% until it is genuinely complete) now lives in one shared derivation.
- A non-JSON SSE frame — a proxy's keep-alive comment, a truncated write — no
  longer throws an uncaught error out of the event handler.
- The task detail page no longer repaints with a stale response when you
  navigate from one live run to another while a fetch is in flight.
- The audit log and both schedule screens show the server's own error message
  with a **Try again** button instead of a fixed sentence with nothing to
  click.
- Retrying a run recorded only by the events listener no longer 500s. The
  listener stores args/kwargs as a Python repr rather than JSON, so
  `json.loads` failed for every undecorated task; the retry path now tries
  JSON, then `ast.literal_eval`, and refuses rather than guessing if neither
  works.
- `celery-manager events --celery-app module:app` now imports the app from the
  current directory (console scripts don't put it on `sys.path`).
- SSE stream sends a `: keepalive` comment every 15s when idle so proxies don't
  close it.

### Security

- **`create_app()` refuses to start with an empty or default
  (`"change-me"`) `secret_key`**, raising `ValueError`. The default is
  public, so a dashboard running on it accepted a session cookie anyone
  could sign for any username. Workers and the events listener, which never
  sign sessions, are unaffected. Generate a key with
  `python -c "import secrets; print(secrets.token_urlsafe(32))"`.
- **`GET /api/stream` now requires a session**, like every other non-login
  endpoint. It used to stream every task id and lifecycle event to anyone.
- **Login no longer reveals whether a username exists.** A missing user now
  pays for a bcrypt check against a dummy hash, so both cases take the same
  time (was ~0.2 s vs ~2 ms). A password over bcrypt's 72-byte limit is a
  `401` for every username instead of a `500` for existing ones only.
- `create_user()` refuses an empty password (previously accepted) and one
  over 72 bytes UTF-8-encoded with a clear `ValueError` — rather than
  bcrypt's own error on bcrypt ≥ 5, or silent truncation to 72 bytes on
  older bcrypt.
- A session cookie for a user that has since been deleted is rejected with
  a `401`; it used to keep working until it expired.
- **Breaking for anyone on a dev SHA: the session cookie is renamed from
  `session` to `cm_session`**, so it no longer collides with Flask's or
  Starlette's own `session` cookie when celery-manager is mounted inside
  another app. Its `Path` is now the app's mount point (`root_path`) rather
  than always `/`. Existing sessions are not carried over — everyone signs in
  once more, and the stale `session` cookie simply expires.
- Logout deletes the cookie with the same `Path`, `HttpOnly`, `SameSite=lax`
  and `Secure` attributes it was set with.
- Cross-origin `POST`/`PUT`/`PATCH`/`DELETE` requests are refused with a
  `403` when their `Origin` doesn't match `Host` (or `X-Forwarded-Host`).
  Requests without `Origin` — curl, scripts — are unaffected. A proxy that
  rewrites `Host` must forward the original as `X-Forwarded-Host`.
- Every response carries `X-Frame-Options: DENY` and
  `Content-Security-Policy: frame-ancestors 'none'` against clickjacking.
- The `celery-manager events` CLI no longer accepts `--secret-key`, which it
  never used. Drop it from any command line that passes it.
- New [Security model](docs/configuration.md#security-model) section in the
  configuration docs: every account is a full administrator, there is no
  login rate limiting, logout does not revoke a stolen cookie, and
  `brand_logo_url` may point at an external host.

### Known limitations

- **SSE only carries web-process events.** `EventBus` is in-memory in the API
  process, so with the documented deployment (events listener as a separate
  process) `/api/stream` never delivers the listener's task events. The
  dashboard's 5-second poll keeps it current. Don't build on `/api/stream` yet.
- **No schema migrations.** `init_db()` is `create_all` only; it creates
  missing tables and never alters existing ones.
- **No role system.** Any authenticated user can perform any control action,
  including dispatching any task name with any arguments.
- **No login rate limiting.** Rate-limit `POST /api/auth/login` at your
  reverse proxy.
- **Sessions can't be revoked individually.** They are stateless signed
  tokens valid for 7 days; rotating `secret_key` revokes all of them.
- `GET /api/settings` is unauthenticated by design (the login screen needs
  the branding).
- `POST /api/tasks/retry-bulk` is not partial-failure aware: it stops at the
  first unknown id and reports a `404` for the whole batch, after having
  already dispatched the ids ahead of it.
- `task_runs.eta` is served by the detail endpoint but never written by
  anything, so it is always `null`.
- Revoked runs have no `finished_at` (only `task-succeeded`/`task-failed` set it).
- Dispatching an unregistered task name records `task_name` as `"unknown"` when
  the listener creates the row.
- The events listener needs `worker_send_task_events` (or `-E`) and
  `task_send_sent_event` to be set; without them `worker`/`queue` are null. See
  [Required Celery settings](docs/quickstart.md#required-celery-settings).
- **macOS prefork workers fail every task** (`ValueError: not enough values to
  unpack`). Upstream Celery 5.6 / billiard 4.3 bug, not celery-manager. Start
  the worker with `FORKED_BY_MULTIPROCESSING=1`, or use `--pool=threads` /
  `--pool=solo` for local dev. See the [quickstart](docs/quickstart.md#required-celery-settings).
- Under Flask (a2wsgi) the SSE stream leaks a subscriber per disconnect, so
  the Flask demo disables `/api/stream` and the dashboard falls back to
  polling. Run the dashboard as its own uvicorn process for live push.

[0.2.0a1]: https://github.com/Pythondeveloper6/celery-manager/releases/tag/v0.2.0a1
[0.1.0a5]: https://github.com/Pythondeveloper6/celery-manager/releases/tag/v0.1.0a5
[0.1.0a4]: https://github.com/Pythondeveloper6/celery-manager/releases/tag/v0.1.0a4
[0.1.0a3]: https://github.com/Pythondeveloper6/celery-manager/releases/tag/v0.1.0a3
[0.1.0a2]: https://github.com/Pythondeveloper6/celery-manager/releases/tag/v0.1.0a2
[0.1.0a1]: https://github.com/Pythondeveloper6/celery-manager/releases/tag/v0.1.0a1
