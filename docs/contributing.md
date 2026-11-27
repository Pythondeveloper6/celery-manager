# Working on celery-manager

Notes for changing celery-manager itself, rather than using it. The one that
catches people is the last section: **the dashboard bundle is committed, so a
frontend change is not done until you rebuild and commit it.**

## Set up

```bash
python -m venv venv
venv/bin/pip install -e ".[dev]"
```

The `dev` extra is `pytest`, `pytest-xdist`, `pytest-cov`, `httpx` (needed by
FastAPI's `TestClient`), `ruff`, and `uvicorn`. That is enough to run the unit
tier and the linter. Optional-adapter tests skip unless their extras are
installed.

Two more extras exist and are deliberately separate:

- `docs` — `mkdocs-material`, for building this site.
- `standalone` — `uvicorn`, for *serving* celery-manager rather than mounting
  it into an ASGI app you already run. Not a core dependency, because
  mounting needs no server of its own.

## Tests and linting

```bash
venv/bin/python -m pytest -m unit -n auto     # fast tier: no services, about a minute
venv/bin/python -m pytest -m integration      # live-service tier; skips what is not configured
venv/bin/python -m pytest -n auto             # everything
venv/bin/ruff check .
```

`tests/conftest.py` marks every test under `tests/integration/` as
`integration` and everything else as `unit`. The unit tier runs against
SQLite and an eager or stubbed Celery app: no broker, no worker, no Redis.
`-n auto` comes from `pytest-xdist` (in the `dev` extra); serially the unit
tier takes three to four minutes. The coverage job in CI runs the unit tier
with `--cov=celery_manager --cov-fail-under=...`; run the same command locally
before raising or lowering that floor.

Tests that need a live service skip themselves unless the matching variable is
set. CI sets them in the jobs named below, and pipes each selection through
`python -m tests.release_gate <junit.xml>`, which fails when any selected test
skipped, so a missing service cannot pass silently.

| Variable | Service | Example | CI job |
|---|---|---|---|
| `CM_STORAGE_DB_URL`, `CM_STORAGE_SCHEMA` | PostgreSQL 16, MySQL 8.4, SQL Server 2022 | `postgresql+psycopg://postgres:pw@localhost:5432/cm_test` | Storage (matrix) |
| `CM_TEST_DB_URL` | same databases, race tests | as above | Storage, Race tests |
| `CM_TEST_REDIS_URL` | Redis 7 | `redis://localhost:6379/15` | Optional adapters, Live brokers |
| `CM_TEST_AMQP_URL` | RabbitMQ 3 | `amqp://guest:guest@localhost:5672//` | Live brokers |
| `CM_TEST_RABBIT_MGMT_URL`, `_USER`, `_PASSWORD` | RabbitMQ management API | `http://localhost:15672` | Live brokers |

Disposable containers are enough to run every gate locally:

```bash
docker run -d --name cm-pg -e POSTGRES_PASSWORD=pw -e POSTGRES_DB=cm_test -p 5432:5432 postgres:16
docker run -d --name cm-redis -p 6379:6379 redis:7
docker run -d --name cm-rabbit -p 5672:5672 -p 15672:15672 rabbitmq:3-management
CM_STORAGE_DB_URL=postgresql+psycopg://postgres:pw@localhost:5432/cm_test CM_STORAGE_SCHEMA=cm_contract \
  venv/bin/python -m pytest tests/integration/test_storage_backends.py tests/integration/test_release_upgrade.py
```

SQL Server needs Microsoft's ODBC Driver 18 and `pip install pyodbc`. On
macOS with Homebrew, the driver may fail with "OpenSSL library could not be
loaded" when the default OpenSSL is newer than 3.x; point it at 3.x with
`DYLD_LIBRARY_PATH=$(brew --prefix openssl@3)/lib` on the Python command.

There is no `[tool.ruff]` section in `pyproject.toml`, so ruff runs with
whatever defaults (or user-level config) are in play; pin one there if you
want reproducible lint results across machines.

## End-to-end test

`tests/e2e/` launches the shipped example ([`examples/full_stack/`](https://github.com/Pythondeveloper6/celery-manager/tree/main/examples/full_stack))
as real processes: migrate, a worker, beat with the database scheduler, the
events listener and the dashboard, against a real Redis and a SQLite file. It
then drives the REST API, the MCP server and the CLI over real connections:
the SPA is served, tasks succeed and fail, retries link back, progress and LLM
usage appear, beat fires and pauses a schedule, workers and queues are listed,
alert rules can be created and deleted, and `doctor`, `openapi`, `prune` and
`migrate --check` work.

```bash
pytest tests/e2e -m e2e -v     # about 20 seconds
```

It needs Docker (it starts a throwaway `redis:7-alpine` container) or an
existing Redis in `CM_E2E_REDIS_URL`. `CM_E2E_DB_URL` selects another database
than the default SQLite file. It is not part of `pytest -m unit`. CI runs it in
the `e2e` job and fails if any test was skipped.

### Prefork cases and the server-database job

Four cases only make sense on the prefork pool and skip on the others
(`CM_E2E_POOL=prefork`): a child killed mid-task, a recycled child
(`--max-tasks-per-child=1`) losing no log lines, no store connection shared
across the fork (needs a server database, so it skips on SQLite), and tasks
keeping their runtime while the store is paused. They start their own worker
on the `e2e-prefork` queue with the tasks of `tests/e2e/e2e_tasks.py`.

The `pause_store` fixture pauses and resumes the database container with
`docker pause`; set `CM_E2E_DB_CONTAINER` to its name (and `CM_E2E_DB_URL` to
its URL). Without the variable the case skips. The `e2e-database` CI job runs
the prefork pool against PostgreSQL, MySQL and SQL Server through
`CM_E2E_DB_URL`.

### Command-line smoke tier

`tests/unit/test_cli_smoke.py` runs every `celery-manager` subcommand through
`cli.main` against a throwaway SQLite file or a recording fake. A new
subcommand without an entry in its `SMOKE` table fails
`test_every_subcommand_has_a_smoke_case`.

### The tested-combinations table

The table in [Stability](stability.md) is generated from `.github/workflows/ci.yml`.
After changing an e2e job run `python scripts/build_matrix_table.py`; a unit
test fails when the page is out of date.

## Documentation

```bash
venv/bin/pip install -e ".[docs]"
venv/bin/mkdocs serve            # live preview on http://127.0.0.1:8000
venv/bin/mkdocs build --strict   # writes ./site (gitignored)
```

`--strict` turns warnings into failures, but note that a **broken in-page
anchor is reported at `INFO`, not as a warning** — so a build can exit `0`
while a `#some-heading` link is dead. Read the output, don't just check the
exit code.

The house rule for this documentation is that every claim is checked against
real source or real behaviour before it is written. If you document an
endpoint, call it. If you document a UI behaviour, read the component. Prior
review has found stale prose more than once, which is why the pages are
explicit about limitations and failure modes rather than tidy.

## Rebuilding the dashboard bundle

The React dashboard is committed **prebuilt** into
`src/celery_manager/dashboard/static/`, which is what lets an installed celery-manager (the wheel or a git install)
serve a UI with no Node toolchain. `frontend/dist/` is
gitignored; the copy under `src/` is the one that ships.

So a change under `frontend/src/` has no effect on the installed package
until you rebuild and copy:

```bash
cd frontend
npm install                      # first time only
npm run build                    # tsc -b && vite build -> frontend/dist
rm -rf ../src/celery_manager/dashboard/static
cp -r dist ../src/celery_manager/dashboard/static
```

Then commit `src/celery_manager/dashboard/static/` alongside your
`frontend/src/` change. Vite content-hashes the asset filenames, so the diff
will show a new `index-<hash>.js` / `index-<hash>.css` pair and a rewritten
`index.html` — that is expected, and a `frontend/src/` change with no bundle
change in the same commit is the bug to look for.

## Building the distributions

```bash
venv/bin/python -m build         # wheel + sdist into ./dist
```

Check two things in the result:

- The wheel contains `celery_manager/dashboard/static/` with the same asset
  hashes as your working tree — otherwise the installed package serves a
  stale UI.
- The sdist contains only what `[tool.hatch.build.targets.sdist]` allows.
  That list is an explicit allowlist rather than a denylist, because
  hatchling's default ("everything VCS doesn't ignore") happily ships
  whatever working files a tool has dropped in the repo root.

## Schema changes

celery-manager's schema is versioned with Alembic. Revisions live in
`src/celery_manager/db/migrations/versions/` and ship in the wheel, and
`init_db()` applies them at startup (see
[Configuration: schema and upgrades](configuration.md#schema-and-upgrades)).
Every change to `celery_manager.db.models` needs a new revision.
`tests/unit/test_migrations.py::test_models_and_migrations_agree` fails until
it has one.

The repo-root `alembic.ini` is for contributors only. It points at the
in-package migrations and a scratch SQLite database (`alembic-scratch.db`,
gitignored), and puts `src/` first on `sys.path`, so it always uses your
working tree. To add a revision, from the repo root:

```bash
rm -f alembic-scratch.db
venv/bin/alembic upgrade head          # scratch DB at the current latest revision
# ...edit src/celery_manager/db/models.py...
venv/bin/alembic revision --autogenerate --rev-id 0008 -m "add my_column"
venv/bin/alembic upgrade head && venv/bin/alembic check   # applies cleanly, no diff left
```

That writes `versions/0008_add_my_column.py`. Then:

- **Read the generated file.** Autogenerate misses some changes (renames
  become drop + add, and server defaults and some constraint changes
  aren't detected), so fix it by hand where needed. Tidy the
  `# ### commands auto generated` markers.
- **Revision IDs are sequential, four digits** (`0001`, `0002`, ...),
  and `down_revision` is the previous one. If two branches both add the same ID,
  whichever merges second renumbers its revision to the next free ID (file name,
  `revision`, `down_revision`). `test_revision_history_is_linear` fails while
  there are two heads.
- **Keep upgrades safe on a live table.** A new column on an existing table
  should be nullable, or have a `server_default` if it must be `NOT NULL`.
  Leave the `batch_alter_table` blocks that autogenerate writes (`env.py`
  sets `render_as_batch=True`): on SQLite they recreate the table for changes
  `ALTER TABLE` can't make, and on other backends they are plain `ALTER`s.
- **Write a working `downgrade()`.**
- **Never edit a revision that has shipped in a release.** Add a new one.
  Revisions `0001` and `0002` are special: they tolerate databases created
  before migrations existed. Later revisions don't need to, because every
  database that reaches them is versioned.
- **Add a test** if the revision transforms data, and mention the schema
  change in `CHANGELOG.md`.

To try a revision against PostgreSQL, pass a URL:
`venv/bin/alembic -x db_url=postgresql+psycopg://... upgrade head`.
The races and migration tests also run against a server database when
`CM_TEST_DB_URL` is set (CI does this for PostgreSQL).
