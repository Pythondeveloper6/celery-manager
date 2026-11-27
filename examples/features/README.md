# Feature examples

Small, single-purpose examples of the settings and commands added in 0.3.0b3.
Each directory has a `README.md` with how to run it and what to look at.
Most run without a broker: tasks run in-process with `.apply()`, the API runs
in FastAPI's `TestClient`, and every example stores its history in a SQLite
file in its own directory (`CM_EXAMPLE_DB_URL` overrides it).

| Directory | Shows |
|---|---|
| [`redaction/`](redaction/) | `redact_tasks`, `redact_unknown_tasks`, `result_view_role`, `log_scrub`, `redact-history` |
| [`control_check/`](control_check/) | `control_check_on_failure`: `run`, `skip_scheduled`, `retry` |
| [`api_tokens/`](api_tokens/) | token expiry, scopes, `allowed_tasks`, rotation, revocation |
| [`oidc_bearer/`](oidc_bearer/) | OIDC sign-in with `dashboard_url` and `oidc_store_refresh_token`; bearer mode with `trusted_origins` |
| [`cancellation/`](cancellation/) | cooperative cancel, the `409` rule, `cancel_grace_seconds`, `autoretry_for` on `TrackedTask` |
| [`housekeeping/`](housekeeping/) | `housekeeping_interval_seconds`, `schedule_firing_retention_days`, `external_call_retention_days` |
| [`outbound_calls/`](outbound_calls/) | `contrib.http.instrument`, `contrib.llm.instrument`, `GET /api/analytics/external` |
| [`telemetry_budget/`](telemetry_budget/) | `telemetry_timeout_seconds`, `telemetry_slow_seconds`, the breaker, `control_cache_seconds` |
| [`listener_lease/`](listener_lease/) | `listener_lease_seconds`, `--health-port` / `--health-host`, `GET /api/health/listener` |
| [`reconciler/`](reconciler/) | reconciler defaults, `celery-manager reconcile --once`, backoff |
| [`snapshot_embed/`](snapshot_embed/) | `inspect_source="snapshot"` in a Flask (WSGI) host |
| [`standalone_serve/`](standalone_serve/) | `celery-manager serve` |
| [`flower_routes/`](flower_routes/) | Flower-shaped routes reading query, form and JSON bodies |
| [`alert_kinds/`](alert_kinds/) | `retry_rate`, `external_error_rate`, `external_latency` |
| [`rollup_backfill/`](rollup_backfill/) | the per-minute run rollup and `celery-manager rollup-backfill` |

Some examples use FastAPI's `TestClient`, which needs `httpx`; the
`dev` extra installs it, with `requests`, Flask and `a2wsgi`
(`pip install -e '.[dev]'` from a checkout). `oidc_bearer/` also needs the
`oidc` extra.

Run each from its own directory (`cd examples/features/redaction && python demo.py`)
so `--config demo:config` finds the module. The secrets in these files are
local placeholders; never reuse them.
