# Upgrading

celery-manager is in beta (a pre-release on PyPI), so pass `--pre` to pip and read the
[Changelog](changelog.md) before moving between versions. APIs may still change
before 1.0; the [stability policy](stability.md) says what is covered.

## Run rollup and search mode (migration 0039)

Migration `0039` adds `task_run_rollups`, a per-minute count of finished runs
by task and final status, and records the minute it starts from. It creates a
new table only and does not block writes to `task_runs`. From then on the
listener and the workers keep it current, and metrics, the Insights overview
and the `failure_rate` alert read it for any window that starts after that
minute. Older windows keep being read from `task_runs` until you fill them:

```bash
celery-manager rollup-backfill --config myproject.cm:config --days 30
```

The command rebuilds the given number of days before the upgrade from the
finished runs in `task_runs`, deleting and rebuilding that window in one
transaction, so it is safe to run again (for instance after a prune, or to
pick up a run whose status was corrected later). Runs with no `finished_at`
cannot be placed in a minute and are left out.

**Search default.** `q_mode` (on `GET /api/tasks`, the export and the bulk
cancel filter) stays `contains` in this release, so `q` matches exactly as
before: a substring of the task name, task id, args or kwargs. **The next
release changes the default to `prefix`**, which matches the start of the
task id or task name only and can use an index. If you rely on finding runs
by text inside their arguments, pass `q_mode=contains` explicitly now; it
stays supported.

## Large task_runs tables: the row guard

The automatic upgrade (`init_db()` with `auto_migrate=True`) refuses to run a
revision that blocks writes to `task_runs` while that table holds more than
`auto_migrate_max_rows` rows (default 1,000,000; `None` turns the check off).
Such revisions are marked `BLOCKING = True`: `0028` (five plain `CREATE INDEX`
builds) and `0023` (an in-place column rewrite, on SQL Server only). The
error names the way out. Either build the indexes online first, then migrate:

```bash
celery-manager migrate --db-url "$CELERY_MANAGER_DB_URL" --online-indexes
```

which uses `CREATE INDEX CONCURRENTLY` on PostgreSQL, `ALGORITHM=INPLACE,
LOCK=NONE` on MySQL/MariaDB and `WITH (ONLINE = ON)` on SQL Server (on an
edition that supports it), after which `0028` only records itself; or accept
the lock in a maintenance window:

```bash
celery-manager migrate --db-url "$CELERY_MANAGER_DB_URL" --allow-blocking
```

## Attempt history (migration 0035)

Attempt rows are now written only for retried runs. Migration `0035` deletes
the attempt-0 rows of runs that never retried, 5,000 at a time inside the
upgrade transaction; task detail still shows one attempt for those runs, built
from the run row. On a very large `task_run_attempts` table plan for the
deletes to take a while, and take a backup first. The events listener now also
runs a housekeeping pass (see [Data retention](retention.md)); set
`housekeeping_interval_seconds=0` to turn it off.

## Standard upgrade

1. **Back up** the celery-manager database if its history matters to you.
2. **Install** the new version in every environment that runs it (dashboard,
   workers, beat, events listener):

    ```bash
    pip install --pre --upgrade celery-manager
    ```

3. **Migrate.** By default `init_db()` upgrades the schema when the first
   process starts, so a restart is enough. If you run with
   `auto_migrate=False`, run the migration as a deploy step first:

    ```bash
    celery-manager migrate --db-url "$CELERY_MANAGER_DB_URL" --check   # exit 1 if behind
    celery-manager migrate --db-url "$CELERY_MANAGER_DB_URL"
    ```

4. **Restart** all processes, then run `celery-manager doctor`.

The database user needs DDL permission when a release adds a schema revision.
Full details, including the adoption of databases created by early alphas, are in
[Schema and upgrades](configuration.md#schema-and-upgrades).

## Unicode label columns (SQL Server)

Migration `0032` converts the columns that hold schedule, queue, user, worker,
actor and alert names from `VARCHAR` to `NVARCHAR`. On PostgreSQL, MySQL and
SQLite it does nothing. On SQL Server it drops and recreates the indexes,
unique constraints, primary keys and the `schedule_overrides` foreign key that
depend on those columns, in a fixed parent-then-child order, and rewrites
the data in place. `audit_log` and `queue_depth_samples` can be large: run the
migration in a maintenance window. If a unique column (a schedule, user,
maintenance window, alert rule or channel name) holds values that would collide
after conversion, the migration stops with a message naming the column;
remove the duplicates and run it again. Names already altered by the old
single-code-page storage are not recoverable, so check them after upgrading.
`celery-manager doctor` reports label columns that are not yet converted.
Rolling the migration back converts the columns to `VARCHAR` again, which
cannot hold characters outside the database code page; delete such rows first.

## Rolling back

Downgrades are not wrapped in a command, and an older release against a newer
schema is unsupported. Restore the backup you took in step 1 and reinstall the
previous version.

## Version notes

- **Next release, telemetry budget:** `telemetry_timeout_seconds` now
  defaults to `2.0` (it was `None`). It applies only to writes made inside
  tasks and requests, which use a new, separate engine; migrations and the
  dashboard keep the general engine with your `engine_options` alone, so a
  long migration is no longer cut by the budget. Set it to `None` for the
  old behaviour. Slow successful writes now count towards the breaker, the
  breaker is shared by the children of a prefork worker, and `@track`
  caches an empty control read for `control_cache_seconds` (5): a pause set
  from another process can take up to five seconds to apply (set `0` to
  read on every run). Your own `engine_options["connect_args"]` still win.
- **Next release, outbound calls:** schema revision `0037` adds nullable
  `calls`, `errors` and `max_ms` columns to `external_calls` (a metadata-only
  change). Calls are written with the run's outcome instead of one commit
  per call, and calls past `external_calls_max_per_run` are summed per target
  into rows of kind `http:summary`. Code that counts `external_calls` rows
  should sum `coalesce(calls, 1)` instead.
- **Next release, cooperative cancel:** schema revision `0036` adds
  `task_runs.cancel_seen_at` and `revoked_tasks.signal`, both nullable with no
  backfill. `TaskCancelled` now derives from Celery's `Ignore` (still an
  `Exception`), so `autoretry_for` no longer retries it. A tracked run that
  returns normally after it saw a cancel (the `if report_progress(...): break`
  form) is now recorded as `cancelled`, not `succeeded`: dashboards or alerts
  that count successes may see fewer. A cooperative cancel of a finished run
  now answers `409`. Stored revokes made before the upgrade have no signal and
  are re-sent with the default.
- **Next release, API tokens:** schema revision `0032` adds token scopes, a task
  allow-list, tenant and owner binding and rotation columns, all nullable, so
  existing tokens keep working. Tokens that never expire get an expiry of
  `created_at + 90 days` in the migration (some may already be past it: create
  a replacement before upgrading). New tokens must carry `expires_at` within
  `api_token_max_days` (default 90) and a role at or below `api_token_max_role`
  (default `operator`): scripts that create admin tokens or omit the expiry
  get `422` until updated, and existing admin tokens cannot be rotated until
  the setting is raised. Tokens made before this release are not bound to an
  owner. With `tenant_resolver` configured, tokens now work if created with a
  `tenant_id`; those without one are still refused. `celery-manager doctor`
  warns about tokens outside the limits.
- **Next release, listener and reconciler:** schema revision `0037` adds two
  columns to `task_runs` (`reconcile_checked_at`, `reconcile_checks`); no data
  is rewritten. Behaviour changes to check before deploying:
  - The reconciler now runs by default (`reconcile_interval_seconds=60`), so
    every deployment that runs `celery-manager events` adds result-backend
    reads and, when a run looks lost, inspect broadcasts. Set
    `reconcile_interval_seconds=0` to keep it off.
  - `--health-port` binds to `127.0.0.1` instead of all interfaces. A container
    or Kubernetes probe that reaches the port from outside the process needs
    `--health-host 0.0.0.0`.
  - The probe and `GET /api/health/listener` treat a connected listener with no
    events as healthy (`quiet` in the route), so an idle cluster no longer
    fails its probe or fires `listener_stale`.
  - Each listener writes its own heartbeat row (`listener_heartbeat:<instance>`);
    the old single `listener_heartbeat` row is still read for this release and
    can be deleted once every listener is upgraded.
  - Listener writes are batched (`event_batch_size=200`, `event_flush_ms=250`):
    a stored event can appear up to a quarter of a second later than before,
    and `worker_states.last_seen_at` moves about once a minute. Set
    `event_batch_size=1` for the previous one-commit-per-event behaviour.
- **0.3:** see the [0.3 release guide](release-0.3.md). Browser sessions are
  server-side now; rotate `secret_key` on upgrade to invalidate old cookies
  (see [Browser sessions](auth-sessions.md#upgrade-compatibility)).
- Every release lists schema changes and breaking changes in the
  [Changelog](changelog.md).
