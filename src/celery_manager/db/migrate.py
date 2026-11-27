"""Schema migrations for celery-manager's own tables, via Alembic.

The revisions live in `celery_manager/db/migrations/versions/` and ship in
the wheel; Alembic is configured here in code, so users need no
`alembic.ini`. Entry points:

- `upgrade_database(engine)`: bring a database to the latest revision.
  Called by `init_db()` unless `CeleryManagerConfig.auto_migrate` is False,
  and by `celery-manager migrate`.
- `migration_status(engine)`: where a database is versus the latest
  revision, without changing anything.

Every database state celery-manager has ever produced is handled:

- empty: every revision runs from the start;
- created by 0.1.0a1-a3 (all tables, no version table): the baseline
  revision finds every table already there and only versions it, then the
  rest run;
- created by a pre-release 0.1.0a4 build whose `init_db()` added the
  schedule-pause columns itself (no version table, `paused_at`/`paused_by`
  present): stamped at the revision that adds them, then upgraded;
- already versioned: upgraded (a no-op when current).

The API process, Celery workers and the events listener all call
`init_db()`, often at the same moment, so the check-and-upgrade runs under
a lock: an advisory lock on PostgreSQL/MySQL, a write transaction
(`BEGIN IMMEDIATE`) on SQLite. Whoever gets it second finds the work done.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path

from alembic import command
from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import (
    Connection,
    Engine,
    create_engine,
    event,
    func,
    inspect,
    literal_column,
    select,
    text,
)
from sqlalchemy import table as sa_table
from sqlalchemy.pool import NullPool

from celery_manager.db.dialect import schema_of

logger = logging.getLogger(__name__)

MIGRATIONS_DIR = Path(__file__).with_name("migrations")

# Not Alembic's default `alembic_version`: celery-manager's tables often
# live in the host application's database, which may have its own history.
VERSION_TABLE = "celery_manager_alembic_version"

# Historical revisions, fixed forever; new revisions never need to be
# listed here.
BASELINE_REVISION = "0001"  # schema of 0.1.0a1-0.1.0a3 (identical in all three)
SCHEDULE_PAUSE_REVISION = "0002"  # + periodic_schedules.paused_at / paused_by

# Tables that existed in the baseline. Any of them present without a version
# table means a database created by `create_all` before migrations existed.
_BASELINE_TABLES = frozenset(
    {"task_runs", "periodic_schedules", "schedule_overrides", "users", "app_settings", "audit_log"}
)

# Arbitrary, fixed key for PostgreSQL's advisory lock (a signed 64-bit int).
_PG_LOCK_KEY = 0x63656C6D  # "celm"
_MYSQL_LOCK_NAME = "celery_manager_migrate"
_LOCK_TIMEOUT_SECONDS = 300


@dataclass(frozen=True)
class MigrationStatus:
    current: str | None  # None: unversioned (empty, or created before migrations)
    head: str
    legacy: bool  # celery-manager tables exist but carry no version table

    @property
    def up_to_date(self) -> bool:
        return self.current == self.head


def alembic_config(connection: Connection | None = None) -> Config:
    """An Alembic `Config` for celery-manager's bundled migrations. With a
    `connection`, `env.py` runs on it (inside whatever transaction it holds)
    instead of opening its own."""
    config = Config()
    config.set_main_option("script_location", str(MIGRATIONS_DIR).replace("%", "%%"))
    if connection is not None:
        config.attributes["connection"] = connection
    return config


def head_revision() -> str:
    head = ScriptDirectory.from_config(alembic_config()).get_current_head()
    assert head is not None, "celery-manager ships at least one revision"
    return head


def _current_revision(connection: Connection) -> str | None:
    return MigrationContext.configure(connection, opts={"version_table": VERSION_TABLE, "version_table_schema": schema_of(connection)}).get_current_revision()


def _has_tables(connection: Connection) -> bool:
    return bool(set(inspect(connection).get_table_names(schema=schema_of(connection))) & _BASELINE_TABLES)


def _adoption_stamp(connection: Connection) -> str | None:
    """For an unversioned database: the revision to stamp it at before
    upgrading, or None to run every revision from the start.

    Only one pre-migrations state is stamped: a complete schema that already
    has the pause columns (a pre-release 0.1.0a4 build's `init_db()` added
    them) is recorded at 0002 directly. Everything else, empty or a
    0.1.0a1-a3 database, runs from the start: revision 0001 creates only the
    tables that are missing and 0002 adds only the columns that are missing,
    which also brings a partial or half-upgraded database level.
    """
    inspector = inspect(connection)
    tables = set(inspector.get_table_names(schema=schema_of(connection)))
    if not _BASELINE_TABLES <= tables:
        return None
    columns = {c["name"] for c in inspector.get_columns("periodic_schedules", schema=schema_of(connection))}
    if {"paused_at", "paused_by"} <= columns:
        return SCHEDULE_PAUSE_REVISION
    return None


def migration_status(engine: Engine) -> MigrationStatus:
    """Report where `engine`'s database is relative to the latest revision.
    Read-only."""
    with engine.connect() as connection:
        current = _current_revision(connection)
        legacy = current is None and _has_tables(connection)
    return MigrationStatus(current=current, head=head_revision(), legacy=legacy)


DEFAULT_MAX_ROWS = 1_000_000


class BlockingMigrationRefused(RuntimeError):
    """An automatic upgrade would run a revision that blocks writes to a
    large `task_runs` table."""


def _task_runs_over(connection: Connection, max_rows: int) -> int | None:
    """The row count of `task_runs` when it exceeds `max_rows` (counting
    stops at `max_rows + 1`), else None."""
    schema = schema_of(connection)
    table = sa_table("task_runs", schema=schema)
    limited = select(literal_column("1").label("one")).select_from(table).limit(max_rows + 1).subquery()
    count = connection.execute(select(func.count()).select_from(limited)).scalar() or 0
    return count if count > max_rows else None


def _blocking_pending(connection: Connection) -> list[str]:
    """Pending revisions that declare `BLOCKING = True` and still have
    blocking work to do on this database (a revision may refine that with
    `still_blocking(connection)`)."""
    script = ScriptDirectory.from_config(alembic_config())
    current = _current_revision(connection)
    found = []
    for rev in script.iterate_revisions("head", current or "base"):
        module = rev.module
        if not getattr(module, "BLOCKING", False):
            continue
        check = getattr(module, "still_blocking", None)
        if check is None or check(connection):
            found.append(rev.revision)
    return sorted(found)


def _check_row_guard(connection: Connection, max_rows: int | None) -> None:
    if max_rows is None or _current_revision(connection) == head_revision():
        return
    if not inspect(connection).has_table("task_runs", schema=schema_of(connection)):
        return
    blocking = _blocking_pending(connection)
    if blocking and _task_runs_over(connection, max_rows) is not None:
        raise BlockingMigrationRefused(
            f"celery-manager: revision(s) {', '.join(blocking)} build indexes or rewrite columns on task_runs, "
            f"which has more than {max_rows:,} rows, and block writes to it while they run, so the automatic "
            "upgrade will not run them. Run `celery-manager migrate --db-url ... --allow-blocking` in a "
            "maintenance window (or build the indexes online first, see docs/upgrading.md), or raise "
            "auto_migrate_max_rows (None disables this check)."
        )


def _upgrade_on(connection: Connection, max_rows: int | None = None) -> None:
    """Stamp an unversioned database if needed, then upgrade to head. Runs
    inside the caller's transaction, holding the migration lock. With
    `max_rows`, refuses (before changing anything) when a pending blocking
    revision would run on a `task_runs` table with more rows than that."""
    _check_row_guard(connection, max_rows)
    config = alembic_config(connection)
    if _current_revision(connection) is None and _has_tables(connection):
        stamp = _adoption_stamp(connection)
        logger.info(
            "celery-manager: adopting an existing database created before schema migrations (at %s).",
            stamp or "the 0.1.0a1-a3 baseline",
        )
        if stamp is not None:
            command.stamp(config, stamp)
    command.upgrade(config, "head")


def _is_sqlite_memory(engine: Engine) -> bool:
    database = engine.url.database or ""
    return database in ("", ":memory:") or "mode=memory" in str(engine.url)


def _sqlite_writer_engine(engine: Engine) -> Engine:
    """A throwaway engine on the same SQLite file whose transactions start
    with `BEGIN IMMEDIATE`, so the whole check-and-upgrade holds SQLite's
    write lock: a second process blocks (up to the timeout) and then finds
    the database already at head. pysqlite's own transaction handling is
    switched off so it can't defer or split that transaction."""
    writer = create_engine(
        engine.url,
        poolclass=NullPool,
        connect_args={"check_same_thread": False, "timeout": _LOCK_TIMEOUT_SECONDS},
    )

    @event.listens_for(writer, "connect")
    def _no_pysqlite_transactions(dbapi_connection, _record):
        dbapi_connection.isolation_level = None

    @event.listens_for(writer, "begin")
    def _begin_immediate(connection):
        connection.exec_driver_sql("BEGIN IMMEDIATE")

    return writer


def upgrade_database(engine: Engine, *, max_rows: int | None = DEFAULT_MAX_ROWS,
                     allow_blocking: bool = False) -> None:
    """Bring `engine`'s database to the latest revision, adopting an
    unversioned (pre-migrations) database first. Safe to call from several
    processes at once, and a no-op when already current.

    A revision marked `BLOCKING = True` (plain index builds or column
    rewrites on `task_runs`) is refused with `BlockingMigrationRefused` when
    `task_runs` has more than `max_rows` rows, unless `allow_blocking`;
    `max_rows=None` disables the check."""
    if allow_blocking:
        max_rows = None
    dialect = engine.dialect.name
    if dialect == "sqlite":
        if _is_sqlite_memory(engine):
            # One private database per engine: nobody to race with, and the
            # data only exists on this engine's (StaticPool) connection.
            with engine.begin() as connection:
                _upgrade_on(connection, max_rows)
            return
        writer = _sqlite_writer_engine(engine)
        try:
            with writer.begin() as connection:
                _upgrade_on(connection, max_rows)
        finally:
            writer.dispose()
        return

    with engine.connect() as connection:
        if dialect == "postgresql":
            # Transaction-scoped: released by the commit below.
            connection.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": _PG_LOCK_KEY})
        elif dialect == "mssql":
            acquired = connection.execute(text(
                "DECLARE @rc int; EXEC @rc = sp_getapplock @Resource=:name, "
                "@LockMode='Exclusive', @LockOwner='Transaction', @LockTimeout=:timeout; SELECT @rc"
            ), {"name": "celery_manager_migrate:" + (schema_of(connection) or "default"),
                "timeout": _LOCK_TIMEOUT_SECONDS * 1000}).scalar()
            if acquired is None or acquired < 0:
                raise RuntimeError("celery-manager: timed out waiting for another process's schema migration")
        elif dialect in ("mysql", "mariadb"):
            acquired = connection.execute(
                text("SELECT GET_LOCK(:name, :timeout)"),
                {"name": _MYSQL_LOCK_NAME, "timeout": _LOCK_TIMEOUT_SECONDS},
            ).scalar()
            if acquired != 1:
                raise RuntimeError("celery-manager: timed out waiting for another process's schema migration")
        try:
            _upgrade_on(connection, max_rows)
            connection.commit()
        except Exception:
            connection.rollback()
            if dialect in ("postgresql", "mysql", "mariadb", "mssql"):
                raise
            # No lock on this backend: another process may have run the same
            # migration concurrently and won. Fine if the database is current.
            if not migration_status(engine).up_to_date:
                raise
            logger.info("celery-manager: schema migrated concurrently by another process.")
        finally:
            if dialect in ("mysql", "mariadb"):
                connection.execute(text("SELECT RELEASE_LOCK(:name)"), {"name": _MYSQL_LOCK_NAME})
                connection.commit()


def build_indexes_online(engine: Engine) -> list[str]:
    """Build the `task_runs` indexes of revision 0028 that are missing, with
    the dialect's online syntax and outside any transaction, so writes keep
    flowing while they build: `CREATE INDEX CONCURRENTLY` on PostgreSQL,
    `ALGORITHM=INPLACE, LOCK=NONE` on MySQL/MariaDB, `ONLINE = ON` on SQL
    Server (an edition that supports it). SQLite has no online build and
    gets a plain one. Revision 0028 then finds them and only records itself,
    so the row guard no longer stops it. Returns the names built."""
    import importlib.util

    path = MIGRATIONS_DIR / "versions" / "0028_task_runs_time_indexes.py"
    spec = importlib.util.spec_from_file_location("_cm_0028", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    dialect = engine.dialect.name
    built = []
    with engine.connect() as probe:
        schema = schema_of(probe)
        if not inspect(probe).has_table("task_runs", schema=schema):
            return built
        existing = {ix["name"] for ix in inspect(probe).get_indexes("task_runs", schema=schema)}
    preparer = engine.dialect.identifier_preparer
    table = preparer.quote("task_runs") if schema is None else f"{preparer.quote_schema(schema)}.{preparer.quote('task_runs')}"
    for name, columns in module.INDEXES.items():
        if name in existing:
            continue
        cols = ", ".join(preparer.quote(c) for c in columns)
        if dialect == "postgresql":
            sql = f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {preparer.quote(name)} ON {table} ({cols})"
        elif dialect in ("mysql", "mariadb"):
            sql = f"ALTER TABLE {table} ADD INDEX {preparer.quote(name)} ({cols}), ALGORITHM=INPLACE, LOCK=NONE"
        elif dialect == "mssql":
            sql = f"CREATE INDEX {preparer.quote(name)} ON {table} ({cols}) WITH (ONLINE = ON)"
        else:
            sql = f"CREATE INDEX {preparer.quote(name)} ON {table} ({cols})"
        with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
            connection.exec_driver_sql(sql)
        built.append(name)
    return built
