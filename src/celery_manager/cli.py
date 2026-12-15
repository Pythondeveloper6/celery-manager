from __future__ import annotations

import argparse
import getpass
import importlib
import os
import sys

from celery_manager.auth.roles import ROLES, VIEWER
from celery_manager.config import CeleryManagerConfig
from celery_manager.db.migrate import migration_status, upgrade_database
from celery_manager.db.session import create_db_engine, get_session_factory, init_db
from celery_manager.events.listener import EventListener


def load_celery_app(path: str):
    """Import "module:attr". Console-script entry points, unlike `celery -A` and
    uvicorn, do not put the current directory on sys.path, so the user's own
    module (run from their project dir) would not be importable; mirror celery."""
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)
    module_path, attr = path.split(":")
    return getattr(importlib.import_module(module_path), attr)


def migrate(db_url: str, *, check: bool = False, db_schema=None, allow_blocking: bool = False,
            online_indexes: bool = False) -> int:
    """`celery-manager migrate`. Returns the process exit code. Without
    `allow_blocking`, a revision that blocks writes to a `task_runs` table of
    more than a million rows is refused (exit 1), as the automatic upgrade
    refuses it."""
    from celery_manager.db.migrate import BlockingMigrationRefused
    engine = create_db_engine(db_url, db_schema=db_schema)
    try:
        status = migration_status(engine)
        if status.current is not None:
            current = status.current
        else:
            current = "unversioned (created before migrations)" if status.legacy else "empty"
        print(f"current revision: {current}")
        print(f"latest revision:  {status.head}")
        if check:
            if status.up_to_date:
                print("Schema is up to date.")
                return 0
            print("Schema needs an upgrade: run `celery-manager migrate --db-url ...`.")
            return 1
        if status.up_to_date:
            print("Schema is up to date; nothing to do.")
            return 0
        if online_indexes:
            from celery_manager.db.migrate import build_indexes_online
            for name in build_indexes_online(engine):
                print(f"built index {name} online")
        try:
            upgrade_database(engine, allow_blocking=allow_blocking)
        except BlockingMigrationRefused as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1
        print(f"Upgraded to {migration_status(engine).current}.")
        return 0
    finally:
        engine.dispose()


def _user_session_factory(db_url: str, db_schema=None):
    # Same path every other process takes (init_db honours auto_migrate), so
    # the users table, and its role column, exist before we write to it.
    config = CeleryManagerConfig(celery_app=None, db_url=db_url, db_schema=db_schema)
    engine = init_db(config)
    return engine, get_session_factory(engine)


def _read_password(from_stdin: bool) -> str:
    # Never a --password flag: argv is visible to every local user in `ps`
    # and lands in shell history.
    if from_stdin:
        return sys.stdin.readline().rstrip("\r\n")
    password = getpass.getpass("Password: ")
    if getpass.getpass("Repeat password: ") != password:
        raise ValueError("passwords do not match")
    return password


def create_user_command(db_url: str, username: str, role: str, *, password_stdin: bool = False, db_schema=None) -> int:
    """`celery-manager create-user`. Returns the process exit code."""
    from celery_manager.auth.users import (
        create_user,
        user_exists,
        validate_password,
        validate_username,
    )

    try:
        validate_username(username)
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    engine, session_factory = _user_session_factory(db_url, db_schema=db_schema)
    try:
        with session_factory() as session:
            if user_exists(session, username):
                print(f"error: a dashboard user named {username!r} already exists", file=sys.stderr)
                return 1
            try:
                password = _read_password(password_stdin)
                # The dashboard's user admin enforces the same minimum.
                validate_password(password, enforce_minimum=True)
                create_user(session, username, password, role=role)
            except ValueError as exc:
                print(f"error: {exc}", file=sys.stderr)
                return 1
        print(f"Created dashboard user {username!r} with role {role!r}.")
        return 0
    finally:
        engine.dispose()


def set_role_command(db_url: str, username: str, role: str, *, db_schema=None) -> int:
    """`celery-manager set-role`. Returns the process exit code."""
    from celery_manager.auth.users import set_user_role

    engine, session_factory = _user_session_factory(db_url, db_schema=db_schema)
    try:
        with session_factory() as session:
            try:
                set_user_role(session, username, role)
            except LookupError as exc:
                print(f"error: {exc}", file=sys.stderr)
                return 1
        print(f"{username!r} is now {role!r}; it applies from their next request.")
        return 0
    finally:
        engine.dispose()


def list_users_command(db_url: str, *, db_schema=None) -> int:
    """`celery-manager list-users`. Returns the process exit code."""
    from celery_manager.db.models import User

    engine, session_factory = _user_session_factory(db_url, db_schema=db_schema)
    try:
        with session_factory() as session:
            rows = session.query(User.username, User.role).order_by(User.username).all()
        if not rows:
            print("No dashboard users.")
        for username, role in rows:
            print(f"{username}\t{role}")
        return 0
    finally:
        engine.dispose()


def prune_command(db_url: str | None, *, dry_run: bool = False, batch_size: int = 1000, db_schema=None,
                  config: CeleryManagerConfig | None = None) -> int:
    """`celery-manager prune`. Returns the process exit code. With `config`
    its retention settings (LLM calls, heartbeats, depth samples) apply."""
    from celery_manager.control.retention import run_prune

    if config is not None:
        engine = init_db(config)
        session_factory = get_session_factory(engine)
        session_factory.configure(info={"cm_config": config})
        extra = {"sample_retention_days": config.queue_sample_retention_days}
    else:
        engine, session_factory = _user_session_factory(db_url, db_schema=db_schema)
        extra = {}
    try:
        with session_factory() as session:
            try:
                summary = run_prune(session, username="cli", batch_size=batch_size, dry_run=dry_run, **extra)
            except ValueError as exc:
                print(f"error: {exc}", file=sys.stderr)
                return 1
        verb = "Would delete" if dry_run else "Deleted"
        for task_name, count in sorted(summary["by_task"].items()):
            print(f"{task_name}\t{count}")
        print(
            f"{verb} {summary['runs_deleted']} run(s), {summary['audit_deleted']} audit log row(s) "
            f"and {summary['samples_deleted']} queue depth sample(s)."
        )
        if summary["runs_deleted"] == 0 and summary["audit_deleted"] == 0 and summary["samples_deleted"] == 0 and not dry_run:
            print("Nothing to prune. (Retention is off until you set days in Settings or update_retention().)")
        return 0
    finally:
        engine.dispose()


def redact_history_command(config: CeleryManagerConfig, *, since: str | None = None, dry_run: bool = False,
                           batch_size: int = 1000, restart: bool = False) -> int:
    """`celery-manager redact-history`. Returns the process exit code."""
    from datetime import datetime, timezone

    from celery_manager.control.retention import redact_history

    since_at = None
    if since:
        try:
            since_at = datetime.fromisoformat(since)
        except ValueError:
            print(f"error: --since {since!r} is not an ISO 8601 date", file=sys.stderr)
            return 2
        if since_at.tzinfo is None:
            since_at = since_at.replace(tzinfo=timezone.utc)
    engine = init_db(config)
    session_factory = get_session_factory(engine)
    session_factory.configure(info={"cm_config": config})
    try:
        with session_factory() as session:
            try:
                summary = redact_history(session, config, since=since_at, batch_size=batch_size, dry_run=dry_run,
                                         restart=restart, app=config.celery_app)
            except ValueError as exc:
                print(f"error: {exc}", file=sys.stderr)
                return 1
        verb = "Would redact" if dry_run else "Redacted"
        print(f"{verb} {summary['changed']} of {summary['checked']} run(s) checked (last id {summary['last_id']}).")
        if summary["checked"] == 0 and not restart:
            print("Nothing new since the last pass; use --restart to walk every row again.")
        return 0
    finally:
        engine.dispose()


def rollup_backfill_command(config: CeleryManagerConfig, days: int) -> int:
    """`celery-manager rollup-backfill`. Rebuilds the rollup for the `days`
    before the live writers took over; running it again gives the same rows."""
    from celery_manager.db.rollup import RollupNotEnabled, backfill

    if days < 1:
        print("error: --days must be at least 1", file=sys.stderr)
        return 2
    engine = init_db(config)
    session_factory = get_session_factory(engine)
    try:
        with session_factory() as session:
            try:
                summary = backfill(session, days)
            except RollupNotEnabled as exc:
                print(f"error: {exc}", file=sys.stderr)
                return 1
        print(f"Rebuilt {summary['rows']} rollup row(s) from {summary['runs']} finished run(s), "
              f"{summary['start']} to {summary['end']}.")
        return 0
    finally:
        engine.dispose()


def _load_config(
    config_path: str | None,
    celery_app_path: str | None,
    db_url: str | None,
    db_schema: str | None = None,
) -> CeleryManagerConfig:
    """The config for a long-running command: either an importable
    CeleryManagerConfig (`--config module:attr`, the only way to give the
    SMTP settings and dashboard_url, which have no flags of their own: a
    password on the command line is visible to every local user in `ps`),
    or one built from `--celery-app` and `--db-url`."""
    if config_path:
        config = load_celery_app(config_path)
        if not isinstance(config, CeleryManagerConfig):
            raise SystemExit(f"error: {config_path} is not a CeleryManagerConfig")
        if db_url:
            config.db_url = db_url
        if db_schema is not None:
            config.db_schema = db_schema
        if celery_app_path:
            config.celery_app = load_celery_app(celery_app_path)
        return config
    if not celery_app_path or not db_url:
        raise SystemExit("error: give --config, or both --celery-app and --db-url")
    # No secret_key: these processes never sign or verify a session, so the
    # config default is fine here (create_app() is what refuses it).
    return CeleryManagerConfig(celery_app=load_celery_app(celery_app_path), db_url=db_url, db_schema=db_schema)


def alerts_command(config: CeleryManagerConfig, interval: float | None, once: bool) -> int:
    """`celery-manager alerts`. Returns the process exit code (only with --once;
    otherwise it runs until interrupted)."""
    from celery_manager.alerts import evaluate_once, run_forever

    engine = init_db(config)
    session_factory = get_session_factory(engine)
    session_factory.configure(info={"cm_config": config})
    try:
        if once:
            sent = evaluate_once(session_factory, config.celery_app, config)
            for entry in sent:
                failed = f" ({len(entry['errors'])} channel(s) failed)" if entry["errors"] else ""
                print(f"{entry['event']}: rule {entry['rule_id']}, {entry['key']}{failed}")
            print(f"{len(sent)} message(s) sent.")
            return 0
        run_forever(session_factory, config.celery_app, config, interval)
        return 0
    finally:
        engine.dispose()


def reconcile_command(config: CeleryManagerConfig, once: bool) -> int:
    """`celery-manager reconcile`. Returns the process exit code (only with --once)."""
    from celery_manager import reconcile

    engine = init_db(config)
    session_factory = get_session_factory(engine)
    session_factory.configure(info={"cm_config": config})
    try:
        if once:
            # One pass decides on its own: no warm-up, no second agreeing pass.
            counts = reconcile.reconcile_once(config, session_factory, count_skipped=True)
            print(f"checked {counts['checked']}, from result backend {counts['from_backend']}, marked lost {counts['lost']}, "
                  f"skipped by backoff {counts['skipped_backoff']}.")
            return 0
        reconcile.run_forever(config, session_factory)
        return 0
    finally:
        engine.dispose()


def _add_config_args(parser: argparse.ArgumentParser, *, required: bool) -> None:
    parser.add_argument(
        "--celery-app", "--app", dest="celery_app", required=required, help="import path, e.g. demo.celery:app"
    )
    parser.add_argument("--db-url", required=required)
    parser.add_argument("--db-schema", help="override the database schema (PostgreSQL / SQL Server)")
    parser.add_argument(
        "--config",
        help="import path of a CeleryManagerConfig, e.g. myproject.cm:config "
        "(for SMTP and dashboard_url; --celery-app/--db-url then override it)",
    )


def build_parser() -> argparse.ArgumentParser:
    """The `celery-manager` argument parser, separate from `main` so tests and
    documentation tooling can inspect the command set without running it."""
    parser = argparse.ArgumentParser(prog="celery-manager")
    subparsers = parser.add_subparsers(dest="command", required=True)

    events_parser = subparsers.add_parser("events", help="run the events listener")
    _add_config_args(events_parser, required=False)
    events_parser.add_argument(
        "--with-alerts",
        action="store_true",
        help="also evaluate alert rules in this process, on a background thread",
    )
    events_parser.add_argument("--enable-events", action=argparse.BooleanOptionalAction, default=True)
    events_parser.add_argument("--health-file", help="touch this file on every heartbeat while the listener is healthy")
    events_parser.add_argument("--health-port", type=int, help="serve HTTP 200 (healthy) or 503 on this port, for container probes")
    events_parser.add_argument("--health-host", default="127.0.0.1",
                               help="interface the health port binds to (default 127.0.0.1; containers need 0.0.0.0)")
    events_parser.add_argument("--alerts-interval", type=float, help="seconds between alert checks")

    alerts_parser = subparsers.add_parser("alerts", help="evaluate alert rules and send messages")
    _add_config_args(alerts_parser, required=False)
    alerts_parser.add_argument(
        "--interval", type=float, help="seconds between checks (default: alert_interval_seconds, 60)"
    )
    alerts_parser.add_argument("--once", action="store_true", help="check every rule once and exit")

    serve_parser = subparsers.add_parser("serve", help="serve the dashboard and API on their own (needs uvicorn)")
    serve_parser.add_argument("--config", help="import path of a CeleryManagerConfig, e.g. myproject.cm:config (optional with --app or CM_* env vars)")
    serve_parser.add_argument("--celery-app", "--app", dest="celery_app", help="import path, e.g. myproject.celery:app (zero-config quick launch)")
    serve_parser.add_argument("--db-url", help="database URL (default: CM_DB_URL or sqlite:///celery_manager.db)")
    serve_parser.add_argument("--db-schema", help="override the database schema (PostgreSQL / SQL Server)")
    serve_parser.add_argument("--host", default="127.0.0.1")
    serve_parser.add_argument("--port", type=int, default=8000)
    serve_parser.add_argument("--root-path", default="", help="URL prefix when served behind a proxy path")
    serve_parser.add_argument("--with-events", action="store_true",
                              help="also run the Celery events listener on a background thread (all-in-one mode)")
    serve_parser.add_argument("--with-alerts", action="store_true",
                              help="also evaluate alert rules on a background thread")
    serve_parser.add_argument("--alerts-interval", type=float, help="seconds between alert checks")
    serve_parser.add_argument("--enable-events", action=argparse.BooleanOptionalAction, default=True,
                              help="periodically ask workers to emit events when --with-events is set")
    serve_parser.add_argument("--with-reconcile", action="store_true",
                              help="also run the stuck-run reconciler on a background thread")
    serve_parser.add_argument("--with-housekeeping", action="store_true",
                              help="also run retention pruning housekeeping on a background thread")

    reconcile_parser = subparsers.add_parser(
        "reconcile", help="repair runs left open while the events listener was down"
    )
    _add_config_args(reconcile_parser, required=False)
    reconcile_parser.add_argument("--once", action="store_true", help="run one pass and exit")

    migrate_parser = subparsers.add_parser(
        "migrate", help="upgrade the database schema to the latest revision"
    )
    migrate_parser.add_argument("--db-url", required=True)
    migrate_parser.add_argument("--db-schema")
    migrate_parser.add_argument(
        "--check",
        action="store_true",
        help="only report the current and latest revision; exit 1 if an upgrade is needed",
    )
    migrate_parser.add_argument(
        "--allow-blocking",
        action="store_true",
        help="run revisions that block writes to task_runs (index builds, column rewrites) even when it "
        "holds more than 1,000,000 rows; use in a maintenance window",
    )

    migrate_parser.add_argument(
        "--online-indexes",
        action="store_true",
        help="first build the missing task_runs indexes with the database's online syntax "
        "(CREATE INDEX CONCURRENTLY and equivalents), so the index revision no longer blocks",
    )

    backfill_parser = subparsers.add_parser(
        "rollup-backfill", help="fill the per-minute run rollup from task_runs for the last N days (idempotent)"
    )
    _add_config_args(backfill_parser, required=False)
    backfill_parser.add_argument("--days", type=int, default=30, help="days to rebuild (default 30)")

    create_user_parser = subparsers.add_parser("create-user", help="create a dashboard user")
    create_user_parser.add_argument("username")
    create_user_parser.add_argument("--db-url", required=True)
    create_user_parser.add_argument("--db-schema")
    create_user_parser.add_argument(
        "--role",
        choices=ROLES,
        default=VIEWER,
        help="viewer (read-only, the default), operator (day-to-day controls) or admin (everything)",
    )
    create_user_parser.add_argument(
        "--password-stdin",
        action="store_true",
        help="read the password from the first line of stdin instead of prompting",
    )

    set_role_parser = subparsers.add_parser("set-role", help="change a dashboard user's role")
    set_role_parser.add_argument("username")
    set_role_parser.add_argument("role", choices=ROLES)
    set_role_parser.add_argument("--db-url", required=True)
    set_role_parser.add_argument("--db-schema")

    list_users_parser = subparsers.add_parser("list-users", help="list dashboard users and their roles")
    list_users_parser.add_argument("--db-url", required=True)
    list_users_parser.add_argument("--db-schema")

    prune_parser = subparsers.add_parser(
        "prune", help="delete runs older than the retention rules (a no-op until rules are set)"
    )
    prune_parser.add_argument("--db-url")
    prune_parser.add_argument("--db-schema")
    prune_parser.add_argument("--config", help="import path of a CeleryManagerConfig whose retention settings apply")
    prune_parser.add_argument("--dry-run", action="store_true", help="only report what would be deleted")
    prune_parser.add_argument("--batch-size", type=int, default=1000, help="rows per transaction (default 1000)")

    redact_parser = subparsers.add_parser(
        "redact-history", help="apply the current redaction rules to runs stored before them (resumable)"
    )
    redact_parser.add_argument("--config", required=True,
                               help="import path of the CeleryManagerConfig whose redaction rules apply")
    redact_parser.add_argument("--db-url", help="override the config's database URL")
    redact_parser.add_argument("--since", help="only rows updated at or after this ISO 8601 date")
    redact_parser.add_argument("--dry-run", action="store_true", help="only count the rows that would change")
    redact_parser.add_argument("--batch-size", type=int, default=1000, help="rows per transaction (default 1000)")
    redact_parser.add_argument("--restart", action="store_true",
                               help="start from the first row instead of where the last pass stopped")

    import_parser = subparsers.add_parser("import-pauses", help="validate/import legacy schedule pauses from CSV")
    _add_config_args(import_parser, required=False)
    import_parser.add_argument("csv_file")
    import_parser.add_argument("--actor", required=True)
    import_parser.add_argument("--apply", action="store_true", help="apply after validation; default is dry-run")

    doctor_parser = subparsers.add_parser("doctor", help="read-only deployment preflight")
    _add_config_args(doctor_parser, required=False)
    doctor_parser.add_argument("--check-broker", action="store_true")
    doctor_parser.add_argument("--check-workers", action="store_true")
    doctor_parser.add_argument("--timeout", type=float, default=5)
    doctor_parser.add_argument("--json", action="store_true", help="print the report as JSON (for scripts and agents)")
    doctor_parser.add_argument("--fix-suggestions", action="store_true",
                               help="print a Markdown production checklist with a fix for each open item")
    copy_parser = subparsers.add_parser(
        "copy-schedules",
        help="copy schedule definitions between scheduler backends (dry run unless --apply)",
    )
    _add_config_args(copy_parser, required=False)
    copy_parser.add_argument("--from", dest="source", required=True, choices=("code", "redbeat", "sql"),
                             help="code = the app's beat_schedule")
    copy_parser.add_argument("--to", dest="target", required=True, choices=("redbeat", "sql"))
    copy_parser.add_argument("--beat-db-url", help="SQL scheduler database (default: the app's beat_dburi)")
    copy_parser.add_argument("--beat-schema", help="SQL scheduler schema (default: the app's beat_schema)")
    copy_parser.add_argument("--allow-updates", action="store_true",
                             help="also overwrite target entries whose definition differs")
    copy_parser.add_argument("--apply", action="store_true", help="write the plan; default prints it only")

    openapi_parser = subparsers.add_parser(
        "openapi", help="write the REST API's OpenAPI document (for generating clients)")
    openapi_parser.add_argument("--output", "-o", help="file to write (default: stdout)")

    mcp_parser = subparsers.add_parser(
        "mcp", help="serve celery-manager to AI agents over the Model Context Protocol (stdio)")
    _add_config_args(mcp_parser, required=False)
    mcp_parser.add_argument("--role", choices=ROLES, default="viewer",
                            help="what the agent may do: viewer (read only, default), operator (+retry, cancel, "
                                 "start, pause, rate limits) or admin (+queue purge)")
    mcp_parser.add_argument("--agent-name", default="agent",
                            help="shown as 'mcp:<name>' in the audit log")

    demo_parser = subparsers.add_parser("demo", help="serve a dashboard seeded with sample history (needs uvicorn)")
    demo_parser.add_argument("--dir", help="empty directory for the demo database (default: a new temp dir)")
    demo_parser.add_argument("--host", default="127.0.0.1")
    demo_parser.add_argument("--port", type=int, default=8765)
    demo_parser.add_argument("--no-browser", action="store_true", help="do not open a browser tab")
    return parser


def _schedule_backend(kind: str, app, beat_db_url: str | None, beat_schema: str | None):
    from celery_manager.schedulers import (
        RedBeatBackend,
        SQLAlchemyBeatBackend,
        StaticBeatBackend,
    )

    if kind == "code":
        return StaticBeatBackend(app)
    if kind == "redbeat":
        return RedBeatBackend(app)
    return SQLAlchemyBeatBackend(app, beat_db_url, schema=beat_schema)


def copy_schedules_command(app, source: str, target: str, *, apply: bool = False, allow_updates: bool = False,
                           beat_db_url: str | None = None, beat_schema: str | None = None) -> int:
    """`celery-manager copy-schedules`. Prints the plan (and what was applied)
    as JSON. Returns the process exit code."""
    import json

    from celery_manager.schedulers.reconcile import ReconcileConflict, copy_schedules

    if source == target:
        print("error: --from and --to must differ", file=sys.stderr)
        return 2
    backends = []
    try:
        src = _schedule_backend(source, app, beat_db_url, beat_schema)
        backends.append(src)
        dst = _schedule_backend(target, app, beat_db_url, beat_schema)
        backends.append(dst)
        result = copy_schedules(src, dst, app=app, apply=apply, allow_updates=allow_updates)
    except (ValueError, PermissionError, ReconcileConflict) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    finally:
        for backend in backends:
            close = getattr(backend, "close", None)
            if close is not None:
                close()
    print(json.dumps(result, indent=2, default=str))
    pending = [c["name"] for c in result["plan"]["changes"] if c["apply"]]
    if apply:
        print(f"Applied {len(result['applied'])} change(s).", file=sys.stderr)
    else:
        print(f"Dry run: {len(pending)} change(s) would be applied; re-run with --apply.", file=sys.stderr)
    return 0


def openapi_command(output: str | None) -> int:
    """`celery-manager openapi`: the document a deployment serves at
    `/openapi.json`, built offline against a throwaway in-memory app."""
    import json
    import secrets

    from celery import Celery

    from celery_manager.api.app import create_app

    config = CeleryManagerConfig(celery_app=Celery("celery-manager-openapi", broker="memory://"),
                                 db_url="sqlite:///:memory:", secret_key=secrets.token_hex(32))
    app, _ = create_app(config)
    text = json.dumps(app.openapi(), indent=2, sort_keys=True) + "\n"
    if output:
        with open(output, "w", encoding="utf-8") as handle:
            handle.write(text)
    else:
        sys.stdout.write(text)
    return 0


_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


def build_serve_config(
    *,
    config_path: str | None = None,
    celery_app_path: str | None = None,
    db_url: str | None = None,
    db_schema: str | None = None,
    host: str = "127.0.0.1",
    env: dict[str, str] | None = None,
) -> tuple[CeleryManagerConfig, bool]:
    """Build config for `celery-manager serve`. Returns `(config, is_dev_quicklaunch)`."""
    import secrets

    if config_path:
        return _load_config(config_path, celery_app_path, db_url, db_schema), False

    source = os.environ if env is None else env
    has_env_source = any(source.get(k) for k in ("CM_DB_URL", "CM_BROKER_URL", "CELERY_BROKER_URL", "CM_SECRET_KEY"))
    if not celery_app_path and not db_url and not has_env_source:
        raise ValueError("serve needs --config, --app, --db-url, or CM_* environment variables")

    app = load_celery_app(celery_app_path) if celery_app_path else None
    config = CeleryManagerConfig.from_env(app, env=source, db_url=db_url, db_schema=db_schema)
    is_dev = False
    if config.secret_key == "change-me":
        if host not in _LOOPBACK_HOSTS:
            raise ValueError(
                f"Refusing to bind to {host!r} without an explicit secret_key; pass --config or set CM_SECRET_KEY"
            )
        config.secret_key = secrets.token_hex(32)
        config.cookie_secure = False
        is_dev = True
    return config, is_dev


def bootstrap_admin_user(
    session_factory,
    *,
    env: dict[str, str] | None = None,
    auto_dev_admin: bool = False,
) -> tuple[str, str] | None:
    """Create an initial admin user if the database has no users yet.

    Uses ``CM_ADMIN_USER`` / ``CM_ADMIN_PASSWORD`` when provided, or generates
    a one-time local admin password when ``auto_dev_admin=True``. Returns
    ``(username, password)`` if a user was created, else ``None``.
    """
    import secrets

    from celery_manager.auth.users import create_user
    from celery_manager.db.models import User

    source = os.environ if env is None else env
    admin_user = (source.get("CM_ADMIN_USER") or "").strip()
    admin_password = source.get("CM_ADMIN_PASSWORD") or ""
    if not admin_user and not auto_dev_admin:
        return None
    with session_factory() as session:
        if session.query(User.id).first() is not None:
            return None
        username = admin_user or "admin"
        password = admin_password or secrets.token_urlsafe(12)
        create_user(session, username, password, role="admin")
        return username, password


def start_embedded_workers(
    config: CeleryManagerConfig,
    session_factory,
    *,
    with_events: bool = False,
    with_alerts: bool = False,
    alerts_interval: float | None = None,
    enable_events: bool = True,
    with_reconcile: bool = False,
    with_housekeeping: bool = False,
) -> list[str]:
    """Start optional background workers inside `celery-manager serve` (all-in-one
    mode). Returns the list of started component names."""
    import threading

    started: list[str] = []
    leader = threading.Event()
    if not config.listener_lease_seconds or not with_events:
        leader.set()

    if with_events:
        if config.celery_app is None:
            raise ValueError("--with-events requires a Celery app on the config")
        listener = EventListener(config, session_factory)
        threading.Thread(
            target=listener.run,
            kwargs={"enable_events": enable_events, "leader": leader},
            name="cm-serve-events",
            daemon=True,
        ).start()
        started.append("events")
        from celery_manager.control.depth_history import (
            start_in_background as start_sampler,
        )
        start_sampler(session_factory, config.celery_app, config, gate=leader)
        from celery_manager.control.snapshots import (
            start_in_background as start_snapshots,
        )
        start_snapshots(config, session_factory, gate=leader)

    if with_alerts:
        from celery_manager.alerts import start_in_background as start_alerts
        start_alerts(session_factory, config.celery_app, config, alerts_interval)
        started.append("alerts")

    if with_reconcile or with_events:
        if with_reconcile and config.celery_app is None:
            raise ValueError("--with-reconcile requires a Celery app on the config")
        if config.celery_app is not None:
            from celery_manager.reconcile import (
                start_in_background as start_reconciler,
            )
            if with_reconcile and not config.reconcile_interval_seconds:
                config.reconcile_interval_seconds = 60.0
            if config.reconcile_interval_seconds:
                start_reconciler(config, session_factory, gate=leader)
                started.append("reconcile")

    if with_housekeeping or with_events:
        from celery_manager.control.retention import start_housekeeping
        if with_housekeeping and not config.housekeeping_interval_seconds:
            config.housekeeping_interval_seconds = 3600.0
        if config.housekeeping_interval_seconds:
            start_housekeeping(config, session_factory, gate=leader)
            started.append("housekeeping")

    return started


def main(argv: list[str] | None = None) -> None:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "doctor":
        from celery_manager.doctor import doctor, render_report
        config = _load_config(args.config, args.celery_app, args.db_url, args.db_schema)
        try:
            result = doctor(config, check_broker=args.check_broker, check_workers=args.check_workers, timeout=args.timeout)
        except ValueError as exc:
            parser.error(str(exc))
        if args.json:
            import json
            print(json.dumps(result, indent=2, default=str))
        elif args.fix_suggestions:
            from celery_manager.celery_checklist import render_checklist
            print(render_checklist(result), end="")
        else:
            print(render_report(result))
        sys.exit(0 if result["ok"] else 1)

    if args.command == "mcp":
        from celery_manager.mcp.server import McpServer, serve
        config = _load_config(args.config, args.celery_app, args.db_url, args.db_schema)
        serve(McpServer(config, role=args.role, agent_name=args.agent_name))
        return

    if args.command == "import-pauses":
        import json
        from pathlib import Path

        from celery_manager.control.pause_import import MAX_BYTES, import_pauses
        from celery_manager.runtime import setup
        config = _load_config(args.config, args.celery_app, args.db_url, args.db_schema)
        sessions = setup(config)
        path = Path(args.csv_file)
        if path.stat().st_size > MAX_BYTES:
            parser.error("CSV must be at most 1 MB")
        try:
            with sessions() as session:
                print(json.dumps(import_pauses(session, path.read_text(), args.actor, dry_run=not args.apply)))
        except ValueError as exc:
            parser.error(str(exc))
        return


    if args.command == "openapi":
        sys.exit(openapi_command(args.output))

    if args.command == "demo":
        from pathlib import Path

        from celery_manager.demo import run as run_demo
        sys.exit(run_demo(Path(args.dir) if args.dir else None, host=args.host, port=args.port,
                          open_browser=not args.no_browser))

    if args.command == "copy-schedules":
        if args.config:
            app = _load_config(args.config, args.celery_app, args.db_url, args.db_schema).celery_app
        elif args.celery_app:
            app = load_celery_app(args.celery_app)
        else:
            parser.error("give --config or --celery-app")
        if app is None:
            parser.error("copy-schedules needs a Celery app")
        sys.exit(copy_schedules_command(app, args.source, args.target, apply=args.apply,
                                        allow_updates=args.allow_updates, beat_db_url=args.beat_db_url,
                                        beat_schema=args.beat_schema))

    if args.command == "prune":
        if not args.config and not args.db_url:
            parser.error("prune needs --db-url or --config")
        config = _load_config(args.config, None, args.db_url, args.db_schema) if args.config else None
        sys.exit(prune_command(args.db_url, dry_run=args.dry_run, batch_size=args.batch_size, db_schema=args.db_schema,
                               config=config))

    if args.command == "redact-history":
        config = _load_config(args.config, None, args.db_url)
        sys.exit(redact_history_command(config, since=args.since, dry_run=args.dry_run,
                                        batch_size=args.batch_size, restart=args.restart))

    if args.command == "create-user":
        sys.exit(create_user_command(args.db_url, args.username, args.role, password_stdin=args.password_stdin, db_schema=args.db_schema))

    if args.command == "set-role":
        sys.exit(set_role_command(args.db_url, args.username, args.role, db_schema=args.db_schema))

    if args.command == "list-users":
        sys.exit(list_users_command(args.db_url, db_schema=args.db_schema))

    if args.command == "migrate":
        sys.exit(migrate(args.db_url, check=args.check, db_schema=args.db_schema,
                         allow_blocking=args.allow_blocking, online_indexes=args.online_indexes))

    if args.command == "rollup-backfill":
        if not args.config and not args.db_url:
            parser.error("rollup-backfill needs --config or --db-url")
        if args.config:
            config = _load_config(args.config, args.celery_app, args.db_url, args.db_schema)
        else:
            config = CeleryManagerConfig(celery_app=None, db_url=args.db_url, db_schema=args.db_schema)
        sys.exit(rollup_backfill_command(config, args.days))

    if args.command == "alerts":
        config = _load_config(args.config, args.celery_app, args.db_url, args.db_schema)
        sys.exit(alerts_command(config, args.interval, args.once))

    if args.command == "reconcile":
        config = _load_config(args.config, args.celery_app, args.db_url, args.db_schema)
        if config.celery_app is None:
            parser.error("reconcile requires Celery")
        sys.exit(reconcile_command(config, args.once))

    if args.command == "serve":
        try:
            import uvicorn
        except ImportError:
            parser.error("serve needs uvicorn: pip install 'celery-manager[standalone]'")
        from celery_manager.api.app import create_app
        try:
            config, is_dev = build_serve_config(
                config_path=args.config,
                celery_app_path=args.celery_app,
                db_url=args.db_url,
                db_schema=args.db_schema,
                host=args.host,
            )
        except ValueError as exc:
            parser.error(str(exc))
        dashboard, session_factory = create_app(config)
        created = bootstrap_admin_user(session_factory, auto_dev_admin=is_dev)
        if created:
            user, pwd = created
            print(f"celery-manager: created initial admin account {user!r} (password: {pwd})", file=sys.stderr)
        if is_dev:
            print(
                f"celery-manager: running in local dev mode on http://{args.host}:{args.port} "
                f"(ephemeral secret_key, db={config.db_url})",
                file=sys.stderr,
            )
        if args.with_events or args.with_alerts or args.with_reconcile or args.with_housekeeping:
            try:
                start_embedded_workers(
                    config,
                    session_factory,
                    with_events=args.with_events,
                    with_alerts=args.with_alerts,
                    alerts_interval=args.alerts_interval,
                    enable_events=args.enable_events,
                    with_reconcile=args.with_reconcile,
                    with_housekeeping=args.with_housekeeping,
                )
            except ValueError as exc:
                parser.error(str(exc))
        asgi_app = dashboard.state.cm_asgi_app if hasattr(dashboard.state, "cm_asgi_app") else dashboard
        try:
            uvicorn.run(asgi_app, host=args.host, port=args.port, root_path=args.root_path)
        finally:
            dashboard.state.cm_event_bus.close()
        return

    if args.command == "events":
        config = _load_config(args.config, args.celery_app, args.db_url, args.db_schema)
        if config.celery_app is None:
            parser.error("The events listener requires Celery; native jobs use RunObserver instrumentation")
        engine = init_db(config)
        session_factory = get_session_factory(engine)
        session_factory.configure(info={"cm_config": config})
        import threading

        # Set while this process may capture. Without listener_lease_seconds
        # every listener captures, as before; with it, only the lease holder,
        # and the sampler, reconciler and snapshots below run there too.
        leader = threading.Event()
        if not config.listener_lease_seconds:
            leader.set()
        if args.with_alerts:
            # Same process, own thread and own sessions: the listener's
            # capture loop blocks, and a slow webhook must not delay events.
            from celery_manager.alerts import start_in_background

            start_in_background(session_factory, config.celery_app, config, args.alerts_interval)
        # Queue depth history: its own thread and sessions, for the same
        # reason. A no-op when queue_sample_interval_seconds is 0.
        from celery_manager.control.depth_history import (
            start_in_background as start_sampler,
        )

        start_sampler(session_factory, config.celery_app, config, gate=leader)
        from celery_manager.reconcile import start_in_background as start_reconciler

        start_reconciler(config, session_factory, gate=leader)  # a no-op when reconcile_interval_seconds is 0
        from celery_manager.control.snapshots import (
            start_in_background as start_snapshots,
        )

        start_snapshots(config, session_factory, gate=leader)  # a no-op unless inspect_source == "snapshot"
        from celery_manager.control.retention import start_housekeeping

        start_housekeeping(config, session_factory, gate=leader)  # a no-op when housekeeping_interval_seconds is 0
        EventListener(config, session_factory).run(
            enable_events=args.enable_events, health_file=args.health_file, health_port=args.health_port,
            health_host=args.health_host, leader=leader)


if __name__ == "__main__":
    main()
