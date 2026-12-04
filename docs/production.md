# Production adoption

The 0.2 release combines the production foundations and external scheduler
work needed to run celery-manager beside an existing deployment. Optional adapters remain opt-in. Database
and adapter CI jobs are release gates; local SQL compilation is not evidence of a
successful SQL Server deployment.

## Multiple codebases

Use a distinct database or schema for each codebase/environment. Task UUIDs,
schedule names, worker identities, retention settings and local accounts share a
storage namespace; two unrelated applications must not share that namespace.
Configure the API, workers, producers, listener and beat consistently for each app.

Several Celery apps can be configured in one Python process. Tracking, log/result
policies and progress select the owning task app's runtime using task-local context;
an unconfigured app does not inherit another app's storage. Install a producer hook
for each app. Independent services should still use separate listener deployments
and storage namespaces. Test this topology with the optional adapters and live
services before rollout.

## Safe dispatch

```python
config = CeleryManagerConfig(
    celery_app=celery,
    db_url=database_url,
    secret_key=secret,
    startable_tasks={"imports.preview", "reports.generate"},
    allow_queue_override=False,
    retry_edit_args=False,
)
```

`None` permits registered user tasks; an empty collection disables dispatch through
the dashboard and API. A callable receives `(task_name, principal)` and may make a
per-user decision. Unknown names return 422; policy refusals return 403 and are
audited. Start, retries, bulk retries, failed-run reruns and schedule run-now share
the policy. A per-task Pydantic model in `args_schemas` validates bound task
arguments strictly before publication. The same model drives the **Run now**
dialog: when its fields are strings, numbers, booleans or string enums
(optionally nullable), the dialog shows a form for them, and
`GET /api/tasks/registered` returns the model's JSON Schema as `args_schema`.
Other shapes keep the JSON editor. Queue overrides require explicit opt-in;
failed-run reruns preserve the original queue. Manager retries and failed-run
reruns preserve the original tenant, correlation ID, operation key and approved
metadata under the current metadata policy, while recording the acting operator
as initiator. Invalid stored context fails before publication; bulk requests
validate every selected row before dispatch.

Single cancellation of an unknown task ID returns 404. An admin may deliberately
use `?force=true`. Bulk and broker-held-message controls keep their existing
semantics.

## Bounded history

Logs default to 256,000 UTF-8 bytes, including a truncation marker between the
beginning and end. Capture retains bounded buffer memory. `log_capture_level`,
`log_capture_loggers` (logger-name prefixes), `log_redactor`, and `log_capture`
control collection. Captured lines are scrubbed with the same key and credential
patterns as arguments before `log_redactor` sees them (`log_scrub`, default
`True`; see below). The capture level filters records already emitted by the
host loggers; it does not lower their effective levels. A failed redactor withholds
the raw output. Capture is scoped
to the task's execution context and thread; logs in newly spawned threads are not
attributed to the parent task. `log_view_role` controls API access to captured logs.

### Redacting arguments, results and errors

Everything stored about a call goes through one redaction step: the `@track`
decorator, the events listener, the publish hook, dashboard and API dispatch
(`start_task`, retries, dead-letter reruns), the reconciler, audit details and
the queue browser preview.

- `sensitive_keys` is a tuple of regular expressions matched anywhere in a
  keyword-argument or nested dictionary key, case-insensitively. The default
  covers `password`, `passwd`, `secret`, `token`, `authorization`, `cookie`,
  `api.?key`, `credential` and `signature`. Matching values are stored as
  `[redacted]`. Text (strings in arguments, results, exceptions and
  tracebacks) is also scrubbed of `key=value` pairs for those keys, `Bearer` and
  `Basic` credentials, and signed-URL query parameters. `sensitive_keys=()`
  turns key matching off.
- `payload_redactor(kind, task_name, value)` runs last. `kind` is `args`
  (a list), `kwargs` (a dict), `result`, `exception` or `traceback` (strings),
  and it must return the same type. If it raises, the value is withheld.
- Per task: `@track(redact_args=True)` stores every positional argument as a
  placeholder, and `@track(redact_kwargs=("token", "payload.email"))` hides
  those names or dotted paths. Values hidden this way are also removed from the
  stored exception and traceback. These options live on the task object, so
  only a process that has registered (and finalized) the task sees them: the
  worker always does, the events listener, reconciler and publish hook usually
  do not.
- Per task in configuration: `redact_tasks` gives the same rules to every
  process, keyed by task-name glob (`fnmatchcase`, as `track_tasks`):

  ```python
  CeleryManagerConfig(
      redact_tasks={
          "reports.*": {"args": True, "result": True},
          "mail.send": {"kwargs": ("token", "payload.email")},
          "exports.*": {"store_args": False},
      },
      redact_unknown_tasks="all",
      result_view_role="operator",
      exception_view_role="operator",
  )
  ```

  `args` stores positional arguments as placeholders; `kwargs` is a tuple of
  names or dotted paths (or `True` for every value); `result` stores the result
  as `[redacted]`; `store_args: False` stores no arguments at all (`[]`, `{}`,
  with `args_redacted`). Every matching glob applies, and the result is merged
  with the `@track` options: a rule can only add redaction. Use this for any
  task whose arguments must never be stored, because the listener usually
  writes the row first (`task-sent`, `task-received`), and a delayed, revoked
  or expired run may never reach a worker.
- `redact_unknown_tasks="all"` makes every process store placeholders for
  every argument value of a task name that has no `redact_tasks` entry and no
  `@track` rule in that process. Keyword names stay visible. Because the
  listener rarely sees `@track` rules, list every task whose arguments should
  stay readable in `redact_tasks` (an empty rule, `{}`, is enough). The
  default, `"global"`, applies only the global rules to such names.
- An argument repr the listener could not parse (Celery truncates long ones)
  is scrubbed as text; under a rule that redacts the whole value it is replaced
  by `[redacted]`.
- `progress_message` is scrubbed like exception text.
- `log_scrub` (default `True`) runs the same text scrubbing over captured log
  lines, before `log_redactor`. `log_scrub=False` stores lines as emitted
  (`log_redactor` still runs).
- A run whose arguments were changed has `args_redacted = true`. Retrying it, or
  re-running it as a dead letter, needs `args` and `kwargs` in the request
  (`409` otherwise); the placeholders are never sent to the broker.
- `args_view_role` and `traceback_view_role` (default `viewer`) set the lowest
  role that sees stored arguments and tracebacks. Lower roles get the masked
  shape (`["str", "int"]`, `{"user_id": "int"}`) and no traceback, in the task
  detail, the Flower-shaped API, dead letters, export and the MCP tools.
- `result_view_role` and `exception_view_role` (default `viewer`) do the same
  for the stored result and exception text: lower roles get `null`, and task
  detail sets `result_restricted` / `exception_restricted`. They apply to task
  detail and its attempts, the Flower-shaped API (`/task/info`, `/tasks`,
  `/task/result`), dead letters (the last traceback line too), export and the
  MCP tools.

Redaction applies on write. Rows stored before a rule existed keep what they
have until you rewrite them:

```
celery-manager redact-history --config pkg:config [--since 2026-01-01] [--dry-run] [--batch-size 1000] [--restart]
```

It walks `task_runs` by id, one transaction per batch, and rewrites every
payload column the current rules would store differently (captured logs too,
while `log_scrub` is on). Rows are locked in id order with the same locking
read live writers use, so it can run beside workers. The last id done is kept
in `app_settings` (`redact_history_cursor`): an interrupted run resumes, and a
later run only looks at newer rows; `--restart` walks everything again.
`--since` limits it to rows updated at or after that date. `--dry-run` counts
without writing. A pass that checked rows writes one `redact_history` audit
row. From Python: `celery_manager.control.retention.redact_history(session,
config, since=None, batch_size=1000, dry_run=False, restart=False)`.

Results default to 64,000 bytes (`result_max_bytes`) and can be disabled with
`store_results=False` in both workers and listener. JSON-compatible returns are
encoded as JSON; other values use a representation. Truncation is explicit and
truncated results are display text, not a JSON round-trip format. The decorator's
result takes precedence over the listener's event representation. Existing
[retention rules](retention.md) prune these fields with their task runs.

## External identity

Existing `authenticate_request` integrations continue to work. `ExternalUser` can
also carry a stable `subject`, recorded separately from display names in audits.
Providers in `principal_providers` run first, followed by `authenticate_request`,
then local cookies if local login is enabled. Only a provider returning `None`
falls through; a rejected bearer token cannot fall back to another identity.

```python
from celery_manager.auth.providers import OIDCBearerProvider

provider = OIDCBearerProvider(
    issuer="https://identity.example/tenant/v2.0",
    audience="your-application-id",
    role_map={"Celery.Admin": "admin", "Celery.Read": "viewer"},
)
config.principal_providers = (provider,)
config.local_login_enabled = False
```

Install `celery-manager[oidc]`. Issuer, audience, expiration and signatures are
validated with an explicit asymmetric algorithm allowlist. Roles require an
explicit mapping or `role_mapper(claims)`; unknown permissions grant no access.
The adapter uses cached JWKS and refreshes for a rotated key ID. It validates
bearer tokens on every request. For a browser with no host cookie, turn on the
built-in sign-in below.

### Browser sign-in with an OIDC provider

Set `oidc_client_id` (and `oidc_client_secret` for a confidential client) next to
the `OIDCBearerProvider` above. `GET /api/auth/oidc/login` redirects to the
provider (authorization code with PKCE, `oidc_scopes`, default
`openid profile offline_access`) and `GET /api/auth/oidc/callback`, at
`oidc_redirect_path` under `dashboard_url`, trades the code for tokens. Register
that callback URL with the provider. The access token is validated and its roles
mapped exactly like a bearer token. The dashboard then holds a tracked session
for `session_max_age_seconds`.

```python
config = CeleryManagerConfig(
    principal_providers=(provider,),
    local_login_enabled=False,
    oidc_client_id="your-client-id",
    dashboard_url="https://ops.example.test/celery/",
)
```

`GET /api/auth/options` carries `oidc_login_url`, and the shipped login page
shows a "Sign in with ..." button for it. With `local_login_enabled=False` the
login page goes straight to the provider; if the browser comes back without a
session within a minute (sign-in cancelled, no role), it shows the button
instead of redirecting again.

Set `dashboard_url`. Without it the redirect URI is built from each request's
`Host` header; this release logs a warning at start-up and the next release
refuses to start.

**Audience.** The access token must carry the audience configured on the
`OIDCBearerProvider`. With only `openid profile offline_access`, some providers
issue an access token for their own API (a different audience), and every
sign-in then fails validation. Request a scope of your application's API, for
example `oidc_scopes=("openid", "profile", "offline_access",
"api://<application-id>/.default")`, and set the provider's `audience` to match.

**Role refresh.** Every `oidc_role_refresh_seconds` (900) the role is read again
with the stored refresh token. The refresh runs under a lock on the session
row (`SELECT ... FOR UPDATE`; on SQLite the database write lock), and a request
that waited re-reads the row, so parallel dashboard requests make one call to
the token endpoint. That matters for providers that rotate refresh tokens and
revoke the whole family when one is used twice.

- The provider refuses (HTTP 400 or 401 from the token endpoint, an access
  token that does not validate) or the role was removed: the session is revoked.
- The provider cannot be reached (timeout, connection error, HTTP 5xx or 429):
  the session keeps its role until `oidc_refresh_grace_seconds` (300) after the
  refresh was due, and each request tries again. Past the grace, requests are
  refused with 401 but the session is not revoked; it works again once the
  provider answers.
- The session store cannot be locked: the request fails with 503 and the
  session is left alone.

A provider that issues no refresh token ends the session at the first refresh;
keep `offline_access` in the scopes. `oidc_store_refresh_token=False` stores no
refresh token at all, so every OIDC session lasts `oidc_role_refresh_seconds`.

**Stored refresh token.** The refresh token is sealed with AES-256-GCM under a
key derived from `secret_key` and bound to its session row; a dump of
`browser_sessions` holds nothing the provider would accept. Rotating
`secret_key` makes every stored token unreadable: each OIDC session ends at its
next refresh. Upgrading to this version clears refresh tokens stored in clear
by earlier versions, so each OIDC user signs in once more. Nothing in this flow
needs the host app's session.

**Verifying against a real provider.** Register the callback URL, set
`local_login_enabled=False`, open the dashboard in a private window and check
that it goes to the provider and back signed in. Then set
`oidc_role_refresh_seconds=60`, remove the user's role at the provider, and
check that the next request after a minute is signed out.

Embedded use where the host keeps the token in memory: set `auth_mode="bearer"`
(reported by `GET /api/auth/options`) and send `Authorization: Bearer` on every
request. `POST /api/auth/bridge` can be called again while the bearer token is
valid; its response carries `renew_after`, 80% of the bridge lifetime.

**Bearer mode in the shipped dashboard.** With `auth_mode="bearer"` the
dashboard sends every API call with `Authorization: Bearer <token>` and
`credentials: "omit"`, so a leftover session cookie never stands in for the
token. It gets the token from the page that frames it:

```python
CeleryManagerConfig(
    auth_mode="bearer",
    principal_providers=(OIDCBearerProvider(issuer=..., audience=..., role_map=...),),
    trusted_origins=("https://ops.example.test",),   # the embedding page
    frame_ancestors=("https://ops.example.test",),
    bridge_max_age_seconds=300,                       # renew_after = 240
)
```

```js
// On the embedding page.
const frame = document.querySelector("iframe#celery-manager");
const dashboardOrigin = "https://celery.example.test";
function sendToken() {
  frame.contentWindow.postMessage({ type: "cm-token", token: currentAccessToken() }, dashboardOrigin);
}
window.addEventListener("message", (event) => {
  if (event.origin === dashboardOrigin && event.data?.type === "cm-token-request") sendToken();
});
frame.addEventListener("load", sendToken);
```

- The dashboard accepts `{type: "cm-token", token}` only from an origin in
  `trusted_origins`, which `GET /api/auth/options` returns in bearer mode
  (validated at start-up: explicit `http(s)` origins without paths). Messages
  from any other origin, and malformed ones, are ignored.
- On start and `renew_after` seconds after each token it posts
  `{type: "cm-token-request"}` to the page that sent it; answer with a fresh
  token before the current one expires. `renew_after` is 80% of
  `bridge_max_age_seconds`; set that to match your access token lifetime.
- Until a token arrives the dashboard shows "Waiting for sign-in". The live
  task list polls instead of streaming, because `EventSource` cannot send an
  `Authorization` header.
- Treat the token as you would in any browser code: short-lived, a viewer or
  operator role only as needed, and never a long-lived API token.

For link-outs into the SPA, opt in to `session_bridge_enabled=True`. A freshly
authenticated `POST /api/auth/bridge` sets a signed dashboard cookie for
`bridge_max_age_seconds` (300 by default). It does not renew from the cookie alone; call it again with a valid bearer token. Permission
changes take effect when that short session expires; deployments requiring
immediate revocation should use the host request authenticator on every request.
`session_max_age_seconds` controls local-account sessions.

`trusted_origins` enables credentialed CORS for explicit origins. Cross-origin
cookie writes from other origins remain refused. `frame_ancestors` permits
embedding from explicit origins and removes the conflicting deny-frame header.
These are separate controls: allowing CORS does not allow framing.

## Broker dependencies

For Redis brokers, install `celery-manager[redis]` so Celery's compatible Redis
transport dependencies are installed. RabbitMQ deployments do not need that extra.
The development extra includes Redis because the broker regression tests import
its transport even when no live Redis server is configured.

## Immediate task links and WSGI

```python
from celery_manager import install_publish_hook, task_url

celery_manager.setup(config)
install_publish_hook(celery, initiator=current_person_id)
result = import_task.apply_async(kwargs={"source": "example"})
link = task_url("https://ops.example/celery-manager/", result.id)
```

The optional producer hook stamps the initiator before publication and records a
queued row after successful publication. It is process-local; install it in each
producer process. One installation per Celery app replaces its previous hook.
The hook scopes signals by the current Celery app; multi-app producers should
ensure the publishing app is current. It returns an uninstall callable. Storage
failures do not fail the host's task publication. A link that opens before a row
exists says it is waiting for a record and retries; it does not claim a nonexistent
ID is definitely queued.

Use `live_stream="poll"` with WSGI/a2wsgi. The server omits `/api/stream` and the
SPA polls without repeatedly opening EventSource connections. ASGI deployments
can keep `live_stream="sse"`.

`celery-manager events` enables worker events at startup and every 60 seconds.
Use `--no-enable-events` to opt out. The listener warns after two minutes without
a worker heartbeat. Event enabling does not turn on producer `task-sent` events;
set `task_send_sent_event=True` in producer applications for queue-wait metrics.

## External schedulers

```python
from celery_manager.schedulers import RedBeatBackend
config.scheduler_backend = RedBeatBackend(celery)
```

Install `[redbeat]` or `[django-beat]` for the corresponding backend. Static
`beat_schedule` remains the default, with read-only definitions and the existing
opt-in timing editor. `RedBeatBackend(celery)` and
`DjangoCeleryBeatBackend(celery)` own their definitions in their existing stores.
They preserve entry names and per-entry identity. Missing entries become disabled
history rows; overrides are kept.

Schedule API requests refresh a backend snapshot at most once per
`schedule_sync_interval_seconds` (30 by default). A dashboard refresh discovers
runtime changes without a restart. A backend outage returns 503 and keeps the
stored snapshot; it never disables everything as if the backend were empty.

Use the matching stamping scheduler:

| Backend | Beat scheduler |
|---|---|
| Static | `celery_manager.beat:Scheduler` |
| Static with package timing edits | `celery_manager.beat:DatabaseScheduler` |
| RedBeat | `celery_manager.beat:RedBeatScheduler` |
| Django Celery Beat | `celery_manager.beat:DjangoDatabaseScheduler` |

The existing `DatabaseScheduler` name retains its meaning. During a host migration,
`@track(schedule_from=lambda args, kw: kw.get("schedule_name"),
consume_kwargs=("schedule_name",))` can read a legacy identity kwarg and remove it
before the body runs. Stamped occurrence headers remain authoritative.

Writable backends support:

| Route | Minimum role |
|---|---|
| `POST /api/schedules` | admin |
| `PATCH /api/schedules/{name}` | operator |
| `DELETE /api/schedules/{name}` | admin |
| `POST /api/schedules/preview` | viewer |
| `POST /api/schedules/{name}/skip-next` | operator |
| `POST /api/schedules/{name}/run-now` | operator |

CRUD is audited with before/after definitions. Static-backend CRUD returns 409.
`GET /api/schedules/backend` reports capabilities; `/api/schedules/health` reports
unregistered task references. Schedule run-now is manual and carries no occurrence
stamp, so it does not consume a scheduled skip. Create requires a registered task;
schedule dispatch options reject reserved `cm_` headers.

The backend remains the source of truth. A second package-owned schedule authority,
automatic reconciliation and restoration after Redis data loss are intentionally
not enabled by this release.

## Natural-language schedules

The default parser accepts a limited, deterministic grammar: `every N seconds`,
`every N minutes/hours/days`, `daily at HH:MM`, `weekdays at HH:MM`,
`weekends at HH:MM`, and raw five-field cron. Unsupported or impossible schedules
are rejected. The create form previews ten upcoming runs in the application
timezone before enabling save. Existing schedule edits retain their preview.

For broader language, supply a custom parser or `LLMParser(provider)`, where the
host's provider implements `complete(system, user) -> str`. Rules handle recognized
phrases first; otherwise the AI must return a JSON schedule spec. Its result goes
through the same validation. No SDK, API key or vendor is built into the package.
One expression per entry is supported. Holiday calendars and multi-expression
requests require a future scheduling model. Preview is still needed: syntax
validation cannot prove that a model understood the user's intent.

## Storage isolation and deployment

Set `db_schema="celery_manager"` on databases supporting schemas and provision that
schema before migrating. `engine_options` are passed to SQLAlchemy without mutating
shared model metadata. SQLite uses a separate database file; arbitrary SQLite
attached schemas and table prefixes are not supported. Keep API, worker, listener
and beat storage settings identical.

For deployments with multiple processes:

```sh
celery-manager migrate --db-url "$CELERY_MANAGER_DB_URL" --db-schema celery_manager
```

Then run application processes with `auto_migrate=False`. User-management and prune
commands also accept `--db-schema`. Long-running commands should load the complete
config with `--config myproject.cm:config`.

SQL Server adds a transaction-owned migration application lock and update/range
locks around task-run creation and merging. Server timestamps use UTC defaults.
SQLite, PostgreSQL, MySQL and SQL Server have dedicated CI contracts for migrations,
concurrent writers and pruning. SQL Server additionally needs ODBC Driver 18,
installed outside Python; `[mssql]` installs its Python driver only.

On SQL Server, free-text columns (arguments, results, exceptions, tracebacks,
logs, task, queue, worker and schedule names, alert and audit details) are
`NVARCHAR`, so text in any script and emoji are stored exactly under a non-UTF-8
collation. Migration `0023` converts existing columns (rebuilding the indexes on
the label columns) and does nothing on other databases. Until it has run on a
SQL Server database with a non-UTF-8 collation, `celery-manager doctor` reports
a `unicode_storage` note.

## Time budget for telemetry

Every write celery-manager makes on a task's or a request's own time (the
`@track` rows, progress, the publish hook, buffered outbound calls and the
schedule control check) goes through a **telemetry engine** built for it,
separate from the engine that runs migrations, Insights queries, prune
batches and the dashboard. Only the telemetry engine carries the budget:

```python
CeleryManagerConfig(
    telemetry_timeout_seconds=2.0,   # the default; None restores the driver's own limits
    telemetry_slow_seconds=None,     # None: same as the timeout
    control_cache_seconds=5.0,       # 0 turns the cache off
)
```

| Driver | What the budget sets |
|---|---|
| PostgreSQL | `connect_timeout` and a session `statement_timeout` |
| MySQL / MariaDB | connect, read and write socket timeouts |
| SQL Server (pyodbc) | the login timeout, and the query timeout on each new connection (`Connection.timeout`, set in a `connect` event) |
| SQL Server (pymssql) | `timeout` (the driver's query timeout) |
| SQLite | nothing: telemetry shares the general engine, so a file database keeps one writer, and the driver's busy timeout applies |

The engine is created on the first telemetry write, so a worker starts even
when the store is down. Your own `engine_options` apply to both engines, and
`engine_options["connect_args"]` wins key by key over the telemetry defaults.

**Breaker.** After `telemetry_breaker_failures` (3) consecutive failures, or
writes that succeed but take longer than `telemetry_slow_seconds`, telemetry
writes are skipped for `telemetry_breaker_seconds` (30) and then one probe is
let through. `setup()` puts the breaker in shared memory before a prefork
pool forks, so one child's failures open it for its siblings: a store that
stops answering costs a worker three timeouts, not three per child. Thread
and gevent pools use one breaker per process, which is the same thing. The
number of skipped writes is stored per worker on the first successful write
after a skip, exposed as `celery_manager_telemetry_writes_skipped_total`
and listed by `celery-manager doctor`.

**Control check.** `@track` reads the stored revoke on every run. The three
schedule-level reads (overrides, pause, maintenance windows) are skipped for
`control_cache_seconds` once they found nothing configured for that
schedule. A change made in the same process drops the cache at once; a
pause set from another process is honoured within that delay.

## Operational health

The listener persists worker online/heartbeat/offline observations. Read
`GET /api/health/workers` for last-seen status and `/api/health/runs` for possibly
stuck runs or runs associated with a lost worker. These are advisory findings;
worker loss does not prove execution stopped, so the dashboard's findings never rewrite a status.
The one writer is the [reconciler](#reconciling-after-a-listener-gap).
The initial stuck threshold is configurable through the request's `stuck_seconds`.

For beat liveness, set `app.conf.celery_manager_db_url` and, where needed,
`app.conf.celery_manager_db_schema` on a stamping scheduler. It writes a heartbeat
at most every 30 seconds and bounds sleep accordingly. It does not migrate the
database. `/api/health/beat` reports healthy, stale, or unknown when no heartbeat
has ever been recorded. This assumes one beat owner per storage namespace.

`/api/health/listener` reports `healthy`, `quiet` (connected, no events, no
worker online: an idle cluster), `standby`, `stale` or `unknown`, per listener
instance and overall; see [events listener health](deployment.md#events-listener-health).
Listener writes are batched (`event_batch_size`, `event_flush_ms`) and repeated
worker heartbeats within the same minute are not written.

## Large run tables

A few settings and commands keep celery-manager cheap on a `task_runs` table
with millions of rows:

- **Run rollup.** Every final status change also updates one row per minute,
  task and status in `task_run_rollups`, in the same transaction. Metrics,
  the Insights overview and the `failure_rate` alert read it instead of
  scanning `task_runs` once it covers the queried window. After upgrading,
  run `celery-manager rollup-backfill --config myproject.cm:config --days 30`
  to fill the minutes before the upgrade; it can be run again safely. Make
  `--days` cover your whole retention: while any stored run is older than the
  rollup, every scrape counts stored runs from `task_runs`.
- **Row guard.** `auto_migrate_max_rows` (default 1,000,000) stops the
  automatic upgrade from running an index build or column rewrite that would
  block writes to a larger `task_runs`. Use `celery-manager migrate
  --online-indexes` (online index builds) or `--allow-blocking` (in a
  maintenance window); see [Upgrading](upgrading.md#large-task_runs-tables-the-row-guard).
- **Search.** `q_mode=prefix` on the task list matches the start of the task
  id or task name and can use an index; `contains` (the default in this
  release, `prefix` from the next) is a substring match over four columns,
  including args and kwargs, that scans.

`scripts/benchmark.py --db-url ... --history-runs 5000000` seeds an empty
database, backfills the rollup, and measures batched event writes, an uncached
metrics scrape, and dashboard API latency. On PostgreSQL 17 in Kiri, with
5,000,402 backfilled runs, a cold scrape took 650 ms and batched writes stored
1,395 events per second. In a separate live Redis test on an empty PostgreSQL
store, the listener processed 500 events per second for 12 seconds with a
maximum finish-to-write delay of 462 ms. During a concurrent index build on
five million PostgreSQL runs, 509 task-start writes completed and the slowest
took 1.14 seconds, above the one-second target. On MySQL 8.4 in a local
container, reached from the host over TLS, with 5,000,402 runs an uncached
scrape took 196 ms (65 ms once the database was warm). Batched listener writes
reached only 146 events per second there, below 500: each event costs about
three round trips, so measure with your own database and network before relying
on one listener. On the same data a `contains` search took 8 seconds and the
Insights overview 1.7 seconds. On SQL Server 2022 (amd64 emulated on an arm64
machine, so read these as a lower bound) with the same history, a scrape took
536 ms (130 ms warm), batched writes stored 96 events per second, a `contains`
search 34 seconds and the Insights overview 1.7 seconds.

Microsoft Teams channels use Workflows webhooks with Adaptive Cards and the
existing alert incident/dedup/delivery machinery. Webhook URLs remain write-only.
Existing failure-rate, missed-run and worker-offline alerts remain available;
new health findings do not yet introduce separate alert rule kinds.


## Reconciling after a listener gap

Celery events are not stored, so a run whose `task-succeeded` was sent while
`celery-manager events` was down stays `started` for ever. The reconciler repairs
that. It runs as a thread of the listener every `reconcile_interval_seconds`
(60 by default; `0` turns it off), or once with `celery-manager reconcile --once`.
With `listener_lease_seconds` set it runs only in the lease holder.

1. **Result backend.** A `queued`, `started`, `retried` or `lost` run untouched
   for `reconcile_after_seconds` (60) is looked up: one `mget` per batch when
   the backend has one (Redis and the other key/value backends), otherwise
   `get_task_meta` per run. A success, failure or revoke is applied (results
   through `result_max_bytes`) and the run gets `status_source = "backend"`,
   shown on `GET /api/tasks/{id}`. Needs a result backend. To recover the name
   and arguments of a run that has no row yet, set `result_extended = True` in
   Celery.
2. **Lost.** A run still `started` is marked `lost` (with a reason,
   `status_source = "reconcile"`) only when every worker seen in the last two
   minutes answered ping, active, reserved and scheduled, none holds the task,
   and the Redis unacknowledged set does not hold it. If any source cannot be
   read, or the broker is not Redis, nothing changes. `queued` and `retried`
   runs are never marked lost: they may be waiting in a queue. A later lifecycle
   event replaces `lost`.
3. **Seed.** When the listener starts with the reconciler on, tasks that workers
   report as active or reserved and that have no row get one
   (`status_source = "seed"`).

The cost follows the runs that need a decision, not every open run:

- **Backoff per run.** A run still open after a lookup is checked again after
  `reconcile_after_seconds * 2**checks`, at most hourly
  (`task_runs.reconcile_checked_at` and `reconcile_checks`, migration `0037`).
  Recording a check does not change `updated_at`, so it is not a change in the
  dashboard's feed.
- **Future ETAs** are not looked up until the ETA has passed.
- **Old `lost` runs** (last updated more than `reconcile_lost_days` ago, 1 by
  default) leave the scan; `0` stops looking `lost` runs up at all.
- **Warm-up.** For `reconcile_warmup_seconds` (180) after the thread starts, or
  after its listener takes the lease, nothing is marked `lost`, so a worker list
  left stale by an outage is refreshed by heartbeats first.
- **Two agreeing checks.** The thread marks a run `lost` only when it was
  absent from every worker and the broker on two consecutive checks of that
  run; a check that cannot decide starts the count again.

`celery-manager reconcile --once` skips the warm-up and the second check, and
prints how many runs backoff skipped. `reconcile_batch_size` (200) is how many
runs one transaction covers.

## Host-owned execution and native operations

The same 0.3 candidate also supports observation-only deployments without a
Celery application. See [real-world operations](real-world-operations.md) for
RunObserver, custom probes/outbox metrics, independent scheduler expectations,
correlation/duplicate visibility, doctor, annotations and action safeguards.
[Tenant history mode](tenancy.md) is a stricter read-only HTTP boundary, separate
from initiator filters and ordinary manager-wide roles. Monitoring storage must
still be provisioned and migrated deliberately when runtime DDL is disabled.
