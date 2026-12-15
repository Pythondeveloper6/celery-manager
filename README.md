<div align="center">

<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/logo-wordmark-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/logo-wordmark-light.svg">
    <img alt="celery-manager" src="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/logo-wordmark-light.svg" height="56">
  </picture>
</h1>

A dashboard and control API for Celery background tasks — for any
Django, Flask, or FastAPI project that already uses Celery.

[![PyPI](https://img.shields.io/pypi/v/celery-manager?include_prereleases&label=pypi&logo=pypi&logoColor=white)](https://pypi.org/project/celery-manager/)
[![Downloads](https://api.pepy.tech/personalized-badge/celery-manager?period=TOTAL&units=NONE&left_text=Downloads&right_color=BLUE)](https://pepy.tech/projects/celery-manager)
[![CI](https://github.com/Pythondeveloper6/celery-manager/actions/workflows/ci.yml/badge.svg)](https://github.com/Pythondeveloper6/celery-manager/actions/workflows/ci.yml)
![Python 3.10–3.13](https://img.shields.io/badge/python-3.10%E2%80%933.13-3776AB?logo=python&logoColor=white)
![License: MIT](https://img.shields.io/badge/license-MIT-green)
![Status: beta](https://img.shields.io/badge/status-beta-yellow)
[![Sponsor](https://img.shields.io/badge/Sponsor-GitHub-EA4AAA?logo=githubsponsors&logoColor=white)](https://github.com/sponsors/Pythondeveloper6)

**[Documentation](https://pythondeveloper6.github.io/celery-manager/)** · [Quickstart](https://pythondeveloper6.github.io/celery-manager/quickstart/) · [PyPI](https://pypi.org/project/celery-manager/)

</div>

Point it at your existing Celery app and you get a web UI and a REST API to
see what your tasks are doing, act on them, and — the feature this project
exists for — **pause or cancel a single future occurrence of a periodic task**
without touching your beat schedule or restarting anything.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/task-list-dark.png">
  <img alt="The celery-manager task list with filters, status badges, runtimes and start times" src="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/task-list-light.png" width="100%">
</picture>

<table>
<tr>
<td width="50%">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/task-detail-dark.png">
  <img alt="Task detail for a running import with a live progress bar" src="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/task-detail-light.png" width="100%">
</picture>

</td>
<td width="50%">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/workflow-dark.png">
  <img alt="A chord's workflow tree with one failed group member" src="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/workflow-light.png" width="100%">
</picture>

</td>
</tr>
<tr>
<td width="50%">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/insights-dark.png">
  <img alt="Insights page with run volume, success rate and runtime charts" src="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/insights-light.png" width="100%">
</picture>

</td>
<td width="50%">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/failures-dark.png">
  <img alt="Failures grouped by exception signature with retry-all" src="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/failures-light.png" width="100%">
</picture>

</td>
</tr>
<tr>
<td width="50%">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/workers-dark.png">
  <img alt="Workers page with live worker cards and runtime rate limits" src="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/workers-light.png" width="100%">
</picture>

</td>
<td width="50%">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/queues-dark.png">
  <img alt="Queue depth per queue with purge controls" src="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/queues-light.png" width="100%">
</picture>

</td>
</tr>
<tr>
<td width="50%">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/schedules-dark.png">
  <img alt="Schedules with one schedule paused until a set time" src="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/schedules-light.png" width="100%">
</picture>

</td>
<td width="50%">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/start-task-dark.png">
  <img alt="Start a task sheet with prefilled arguments" src="https://raw.githubusercontent.com/Pythondeveloper6/celery-manager/main/docs/assets/screenshots/start-task-light.png" width="100%">
</picture>

</td>
</tr>
</table>

New in the [0.3 release candidate](docs/release-0.3.md): SQL-owned schedules,
reviewed reconciliation, singleton leases, deeper alerts, failure review,
revocable browser sessions, heartbeat history and a versioned status widget.
The same release adds [host-job observation and operational diagnostics](docs/real-world-operations.md):
`RunObserver` for synchronous/async work without Celery, tenant-scoped read-only
history, custom probes/outbox health, first-due scheduler expectations, correlated
attempts, preflight, deployment notes and audited environment safeguards. These
observe the host's existing execution; they do not replace it.

Production adoption: the [0.2 guide](docs/production.md) covers external schedulers,
OIDC, dispatch policies, bounded logs/results and storage isolation. The
[requirements roadmap](docs/roadmap.md) tracks requirements and follow-ups.

## What you get

- **Task visibility** — every task run (decorated or not) with status, args,
  worker, queue, timings, exceptions, and full tracebacks.
- **Full run history** — browse past runs beyond the newest page, search by
  task name, task ID, or args/kwargs content, and filter by status and date
  range.
- **Live progress** — call `celery_manager.report_progress(current, total,
  message)` inside a task body and watch the bar move, with elapsed time and
  a projected finish while the task is still running.
- **Log capture** — `logging` output from inside a task body (and `print()`
  too, in a real worker — [see why](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/decorator.md#what-log-capture-actually-captures)),
  attached to that run and readable in the dashboard.
- **Control** — cancel/terminate, retry (optionally with edited args), bulk
  retry, bulk cancel, and **start any registered task** from a searchable
  picker with prefilled arguments. Retries keep their lineage.
- **Workflows** — chains, groups and chords shown as a collapsible tree on
  every run that belongs to one.
- **Per-occurrence schedule control** — skip or cancel one upcoming run of a
  periodic task, or **pause a whole schedule** indefinitely or until a set
  time; it resumes from the current time, with no catch-up.
- **Insights** — runs, success rate and p50/p95 runtime over 1h–30d, a page
  per task, and failures grouped by exception signature with retry-all.
- **Built for agents** — a [Model Context Protocol server](docs/agents.md)
  (`celery-manager mcp`, read-only by default, roles and audit apply),
  [`llms.txt`](docs/llms.txt) for coding agents, and
  [LLM-usage tracking](docs/llm-usage.md) (model, tokens, cost per task, with a
  spend alert) for the agent workloads your tasks run.
- **Workers and queues** — live worker state, pool grow/shrink, queue
  consume/cancel, shutdown, runtime rate limits, broker queue depth and purge.
- **Shareable views** — filters live in the URL, saved views, and CSV/JSON
  export of any filtered list.
- **Live updates** — the dashboard follows changes from the events listener,
  workers and other API processes within about a second.
- **Schema migrations** — Alembic migrations ship in the package and run at
  startup, or as a deploy step with `celery-manager migrate`.
- **Audit log** — who did what, when, for every control action.
- **Light and dark themes** — an explicit per-user choice, not just whatever
  the OS says.
- **Brandable** — set the product name, accent colour, and logo from a
  settings screen; it applies for everyone on the deployment.
- **Built-in auth** — bcrypt-hashed users and signed session cookies.
- **Roles** — `viewer` (read-only), `operator` (day-to-day controls) and
  `admin` (purge, worker shutdown, settings), enforced on the server.
- **Browser sign-in with OIDC** — built-in authorization-code + PKCE flow with
  periodic role refresh (`oidc_client_id`), or bearer tokens from the host.
- **No Node toolchain required** — the React dashboard ships prebuilt inside
  the Python package.

## 30-second quickstart

Try the seeded demo with no broker, worker, or database server:

```bash
pip install --pre "celery-manager[standalone]"
celery-manager demo     # seeded SQLite dashboard on http://127.0.0.1:8765/
```

Or point it directly at your own Celery app in one command (Flower-style zero-config local launch):

```bash
celery-manager serve --app myproject.celery:app --with-events
```

That starts the dashboard and events listener on `http://127.0.0.1:8000` with a local SQLite database and prints a one-time `admin` password on first run. For Docker sidecar deployments driven by `CM_*` environment variables, see [`Dockerfile`](Dockerfile) and [`examples/docker/compose.sidecar.yaml`](examples/docker/compose.sidecar.yaml). To wire it into your own app, see [Install](#install) and [Wire it up](#wire-it-up) below, or run an example in [`examples/`](examples/) (FastAPI, Flask, Django, Docker Compose, and [`examples/full_stack/`](examples/full_stack/), every process on one machine with one command).

## Install

Try it first, with no broker, worker or database server:

```bash
pip install --pre "celery-manager[standalone]"
celery-manager demo     # seeded SQLite dashboard on http://127.0.0.1:8765/
```

See [Is celery-manager the right tool?](docs/choosing.md) for how it compares
with Flower, Sentry Crons and Grafana, and a 10-line quickstart per framework.

celery-manager is in beta (a pre-release on PyPI), so pass `--pre` to pip:

```bash
pip install --pre celery-manager
```

With extras:

```bash
pip install --pre "celery-manager[standalone]"   # adds uvicorn
pip install --pre "celery-manager[flask]"        # adds Flask and a2wsgi
```

Alternatively, install a tagged release straight from git:

```bash
pip install "git+https://github.com/Pythondeveloper6/celery-manager.git@v0.3.0b4"
```

(Extras with git: `"celery-manager[standalone] @
git+https://github.com/Pythondeveloper6/celery-manager.git@v0.3.0b4"`.)

Optional extras:

- `standalone` — pulls in `uvicorn`, to run the dashboard on its own (`celery-manager serve`, optionally all-in-one with `--with-events --with-alerts`).
- `flask` — pulls in Flask and `a2wsgi`, to mount the dashboard in a Flask (WSGI) app; see [Integrating with your app](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/integrations.md#flask-wsgi).
- `django` — Django host authentication integration.
- `redis` — Redis broker/singleton support (`celery[redis]`).
- `oidc` — OIDC/JWKS browser sign-in (`PyJWT[crypto]`).
- `redbeat`, `django-beat`, `sqlalchemy-beat` — external beat scheduler adapters.
- `schedule-descriptions` — human-readable cron descriptions (`cron-descriptor`).
- `mssql` — SQL Server driver (`pyodbc`).
- `otel` — OpenTelemetry metrics export (`opentelemetry-api`).

## Wire it up

celery-manager runs in two places, and **both** need configuring — this is
the step most easily missed:

```python
from celery_manager.config import CeleryManagerConfig

config = CeleryManagerConfig(
    celery_app=your_celery_app,
    db_url="sqlite:///celery_manager.db",   # any SQLAlchemy URL
    secret_key="a-real-secret-in-production",
)
```

**1. The dashboard process** — build the ASGI app and serve or mount it:

```python
from celery_manager.api.app import create_app

app, _ = create_app(config)   # then: uvicorn your_module:app
```

**2. The Celery worker process** — where tracked tasks actually run:

```python
import celery_manager

celery_manager.setup(config)   # at import time, in your tasks module

@app.task(bind=True)
@celery_manager.track(schedule_name="send-report-every-2-hours")
def send_report(self):
    ...
```

To track all tasks without a decorator on each one, create your Celery app
with `task_cls="celery_manager.task:TrackedTask"`. Keep `@track(...)` only
where you need per-task options; it takes precedence and runs once. Use
`track_tasks` and `track_exclude` in `CeleryManagerConfig` to select task
names with glob patterns.

For per-occurrence skips, run beat with celery-manager's scheduler. It tags
each firing with its scheduled time, so a skip hits exactly that run, however
late it starts, and never a manual `.delay()`:

```bash
celery -A your_module beat -S celery_manager.beat:Scheduler
```

Set `your_celery_app.conf.celery_manager_db_url` to the dashboard database URL
in the beat process to record each firing. This lets the dashboard distinguish
"never sent" from "sent, never arrived" and detect schedules that never fired.

Then run the events listener alongside your worker and beat, so the dashboard
sees every task rather than only the decorated ones:

```bash
celery-manager events --celery-app your_module:your_celery_app \
                      --db-url sqlite:///celery_manager.db
```

The listener reconnects after a broker restart and writes a heartbeat that
`GET /api/health/listener`, a `listener_stale` alert and the metrics report;
`--health-file` and `--health-port` give container probes a credential-free check.

After an outage, `celery-manager reconcile --once` (or `reconcile_interval_seconds` on the
listener) recovers final states from the result backend and flags runs no worker holds as `lost`.

The listener sees nothing unless workers emit events: set `worker_send_task_events = True`
and `task_send_sent_event = True` (or run the worker with `-E`). See
[Required Celery settings](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/quickstart.md#required-celery-settings).

**Two things that stop people on a first run**, both covered in the
[Quickstart](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/quickstart.md): there is no default account, so you have to
create one (`celery-manager create-user admin --role admin --db-url ...`); and on plain HTTP you
need `cookie_secure=False`, or you will log in successfully and then
immediately appear logged out.

## Documentation

Full documentation is at **<https://pythondeveloper6.github.io/celery-manager/>** (source in [`docs/`](https://github.com/Pythondeveloper6/celery-manager/tree/main/docs/), an MkDocs Material site — run
`mkdocs serve` after `pip install -e ".[docs]"`):

- [Features](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/features.md) — everything it does, in plain words.
- [Quickstart](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/quickstart.md) — install through first sign-in.
- [The `@track` decorator](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/decorator.md) — wiring, skip/cancel, logs.
- [Live progress](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/progress.md) — reporting progress from inside a task.
- [REST API](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/rest-api.md) — every endpoint and payload.
- [Dashboard](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/dashboard.md) — the screens and what they do.
- [Insights](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/insights.md) — trends, per-task pages and grouped failures.
- [Building with AI agents](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/agents.md) — the MCP server, roles and `llms.txt`.
- [LLM usage](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/llm-usage.md) — recording model, tokens and cost from tasks.
- [Workers and rate limits](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/workers.md) — live worker state and controls.
- [Queues, purge and bulk cancel](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/queues.md) — broker depth and clean-up.
- [Deployment](docs/deployment.md) and [Upgrading](docs/upgrading.md) — process layout, checklist and upgrade steps.
- [Security](docs/security.md) — the threat model and hardening notes.
- [Configuration](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/configuration.md) — every config field, the schema
  and upgrade story, and production notes.
- [Working on celery-manager](https://github.com/Pythondeveloper6/celery-manager/blob/main/docs/contributing.md) — running the tests,
  building the docs, and rebuilding the committed dashboard bundle.

Changes between versions — including what breaks for development builds —
are in [`CHANGELOG.md`](https://github.com/Pythondeveloper6/celery-manager/blob/main/CHANGELOG.md).

A complete runnable Django example is in
[`examples/django_demo/`](https://github.com/Pythondeveloper6/celery-manager/tree/main/examples/django_demo/).
The FastAPI example ([`examples/fastapi_demo/`](examples/fastapi_demo/)) also runs
with no Redis (`CELERY_MANAGER_EAGER=1`) and is covered by a smoke test.
A production-shaped Docker Compose deployment (dashboard, worker, beat, events
listener, PostgreSQL, Redis) is in
[`examples/docker/`](https://github.com/Pythondeveloper6/celery-manager/tree/main/examples/docker/).

## Security

The dashboard can cancel tasks, purge queues and edit schedules, so treat it as
an admin surface: serve it over HTTPS, keep `cookie_secure=True`, set a long
random `secret_key` from your secret store, create accounts explicitly (there
is no default login) and use the `viewer`/`operator`/`admin` roles. See
[docs/security.md](docs/security.md) and [`SECURITY.md`](SECURITY.md) for the
threat model and how to report a vulnerability privately. Stored arguments, results,
exceptions and tracebacks are redacted for sensitive keys and can be hidden from
lower roles; see [Redacting arguments](docs/production.md#redacting-arguments-results-and-errors).

## Limits

- Beta software: the surfaces in the [stability policy](docs/stability.md) are covered by a deprecation promise; everything else may change before 1.0.
- Celery 5.x only; other task runners are observed, not controlled
  ([details](docs/other-runners.md)).
- Retry, revoke, purge and worker controls need a reachable broker and live workers.
- Per-occurrence skips need beat to run `celery_manager.beat:Scheduler`, and
  exactly one beat.
- SQLite is fine for development; use PostgreSQL or MySQL for multi-host deployments.

## Contributing

Issues and pull requests are welcome. Running the tests, linting and building
the docs are covered in [Working on celery-manager](docs/contributing.md).

## Roadmap

Shipped in 0.1.0a5: alerts, missed-run detection,
Prometheus/OpenTelemetry metrics, sign-in with your app's users, user management in the
dashboard, editing schedules from the UI, maintenance windows, a dead-letter view and
data retention; and for Redis and RabbitMQ: broker health, queue wait time and depth
history, delayed and stuck tasks, browsing waiting messages, and RabbitMQ management
and dead-letter queues.
[Read the roadmap →](https://pythondeveloper6.github.io/celery-manager/roadmap/)

## Requirements

Python 3.10+, Celery 5.x. Storage defaults to SQLite with zero configuration
and swaps to Postgres/MySQL/anything SQLAlchemy supports via `db_url`.

## Status

This is a beta, **0.3.0b3**. APIs outside the stability policy may still change before 1.0; see the
[CHANGELOG](CHANGELOG.md) for release history and
[docs/roadmap.md](docs/roadmap.md) for planned follow-ups.

## ❤️ Support This Project

If this project helps you or your team, consider supporting its continued development through [GitHub Sponsors](https://github.com/sponsors/Pythondeveloper6).

Your sponsorship helps support:

- Ongoing maintenance and improvements.
- New features and integrations.
- Documentation and examples.
- Long-term project sustainability.

Sponsorship is entirely optional.

Thank you for supporting independent open-source development!

## License

MIT — see [`LICENSE`](https://github.com/Pythondeveloper6/celery-manager/blob/main/LICENSE).
