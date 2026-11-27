"""One smoke case per `celery-manager` subcommand.

Every subcommand of `build_parser()` must have an entry in `SMOKE`; adding a
command without one fails `test_every_subcommand_has_a_smoke_case`. A case
runs the command through `cli.main` (argument parsing, dispatch and the
handler) against a throwaway SQLite database or a recording fake, so nothing
real (network, broker, server, browser) starts and a command that cannot even
start is caught.
"""
from __future__ import annotations

import argparse
import json
import secrets
import sys
import types

import pytest
from celery import Celery

from celery_manager import cli
from celery_manager.config import CeleryManagerConfig


def _subcommands() -> set[str]:
    action = next(a for a in cli.build_parser()._actions if isinstance(a, argparse._SubParsersAction))
    return set(action.choices)


class Ctx:
    """What a smoke case may use: a database URL, a config, and the capture fixtures."""

    def __init__(self, tmp_path, monkeypatch, capsys):
        self.tmp_path, self.monkeypatch, self.capsys = tmp_path, monkeypatch, capsys
        self.db_url = f"sqlite:///{tmp_path / 'smoke.db'}"
        self.calls: list = []

    def config(self) -> CeleryManagerConfig:
        app = Celery("smoke", broker="memory://", backend="cache+memory://")
        return CeleryManagerConfig(celery_app=app, db_url=self.db_url, secret_key=secrets.token_hex(32))

    def use_config(self) -> None:
        """Make `--config pkg:config` resolve to this context's config."""
        config = self.config()
        self.monkeypatch.setattr(cli, "_load_config", lambda *a, **k: config)

    def migrate(self) -> None:
        assert cli.migrate(self.db_url) == 0
        self.capsys.readouterr()

    def run(self, *argv, expect_exit: int | None = 0) -> str:
        """Run `cli.main(argv)`; assert the exit code (None means it returns normally)."""
        if expect_exit is None:
            cli.main(list(argv))
        else:
            with pytest.raises(SystemExit) as exc:
                cli.main(list(argv))
            assert exc.value.code == expect_exit, self.capsys.readouterr()
        return self.capsys.readouterr().out


def _events(ctx):
    ctx.use_config()

    class FakeListener:
        def __init__(self, config, session_factory):
            ctx.calls.append("init")

        def run(self, **kwargs):
            ctx.calls.append(kwargs)

    ctx.monkeypatch.setattr(cli, "EventListener", FakeListener)
    ctx.run("events", "--config", "pkg:config", "--health-port", "0", expect_exit=None)
    assert ctx.calls[0] == "init" and ctx.calls[1]["health_port"] == 0 and ctx.calls[1]["enable_events"] is True


def _alerts(ctx):
    ctx.use_config()
    ctx.migrate()
    out = ctx.run("alerts", "--config", "pkg:config", "--once")
    assert "0 message(s) sent." in out


def _serve(ctx):
    pytest.importorskip("uvicorn")
    ctx.use_config()
    ctx.monkeypatch.setattr("uvicorn.run", lambda app, **kw: ctx.calls.append((app, kw)))
    ctx.run("serve", "--config", "pkg:config", "--port", "0", expect_exit=None)
    assert ctx.calls and ctx.calls[0][1]["port"] == 0


def _reconcile(ctx):
    ctx.use_config()
    ctx.migrate()
    out = ctx.run("reconcile", "--config", "pkg:config", "--once")
    assert "checked 0" in out


def _migrate(ctx):
    out = ctx.run("migrate", "--db-url", ctx.db_url)
    assert "Upgraded to" in out
    assert "up to date" in ctx.run("migrate", "--db-url", ctx.db_url, "--check")


def _create_user(ctx):
    ctx.monkeypatch.setattr(sys, "stdin", types.SimpleNamespace(readline=lambda: "a-long-enough-password\n"))
    out = ctx.run("create-user", "smoke", "--db-url", ctx.db_url, "--password-stdin", "--role", "operator")
    assert "Created dashboard user 'smoke'" in out


def _seed_user(ctx):
    ctx.migrate()
    _create_user(ctx)


def _set_role(ctx):
    _seed_user(ctx)
    out = ctx.run("set-role", "smoke", "admin", "--db-url", ctx.db_url)
    assert "'smoke' is now 'admin'" in out


def _list_users(ctx):
    _seed_user(ctx)
    assert "smoke\toperator" in ctx.run("list-users", "--db-url", ctx.db_url)


def _prune(ctx):
    ctx.migrate()
    out = ctx.run("prune", "--db-url", ctx.db_url, "--dry-run")
    assert "Would delete 0 run(s)" in out


def _redact_history(ctx):
    ctx.use_config()
    ctx.migrate()
    out = ctx.run("redact-history", "--config", "pkg:config", "--dry-run")
    assert "Would redact 0 of 0 run(s) checked" in out


def _rollup_backfill(ctx):
    ctx.use_config()
    ctx.migrate()
    out = ctx.run("rollup-backfill", "--config", "pkg:config", "--days", "30")
    assert "from 0 finished run(s)" in out


def _import_pauses(ctx):
    ctx.use_config()
    ctx.migrate()
    csv_file = ctx.tmp_path / "pauses.csv"
    csv_file.write_text("schedule_name,paused_until\n")
    out = ctx.run("import-pauses", "--config", "pkg:config", str(csv_file), "--actor", "smoke", expect_exit=None)
    assert out.strip()


def _doctor(ctx):
    ctx.use_config()
    ctx.migrate()
    # The verdict (exit 0 or 1) depends on the deployment; what must hold is
    # that the preflight runs and prints its JSON report.
    with pytest.raises(SystemExit) as exc:
        cli.main(["doctor", "--config", "pkg:config", "--json"])
    assert exc.value.code in (0, 1)
    report = json.loads(ctx.capsys.readouterr().out)
    assert "ok" in report


def _copy_schedules(ctx):
    app = Celery("smoke", broker="memory://")
    app.conf.beat_schedule = {"smoke-entry": {"task": "smoke.add", "schedule": 60.0}}
    ctx.monkeypatch.setattr(cli, "load_celery_app", lambda path: app)

    class Sink:
        def __init__(self, *a, **k):
            pass

        def close(self):
            ctx.calls.append("closed")

    ctx.monkeypatch.setattr(cli, "_schedule_backend", lambda kind, *a, **k: Sink())
    ctx.monkeypatch.setattr("celery_manager.schedulers.reconcile.copy_schedules",
                            lambda *a, **k: {"plan": {"changes": []}, "applied": []})
    ctx.run("copy-schedules", "--celery-app", "pkg:app", "--from", "code", "--to", "sql", expect_exit=0)
    assert ctx.calls == ["closed", "closed"]


def _openapi(ctx):
    target = ctx.tmp_path / "openapi.json"
    ctx.run("openapi", "--output", str(target), expect_exit=0)
    assert "paths" in json.loads(target.read_text())


def _mcp(ctx):
    ctx.use_config()

    class FakeServer:
        def __init__(self, config, *, role, agent_name):
            ctx.calls.append((role, agent_name))

    ctx.monkeypatch.setattr("celery_manager.mcp.server.McpServer", FakeServer)
    ctx.monkeypatch.setattr("celery_manager.mcp.server.serve", lambda server: ctx.calls.append("served"))
    ctx.run("mcp", "--config", "pkg:config", "--role", "operator", "--agent-name", "smoke", expect_exit=None)
    assert ctx.calls == [("operator", "smoke"), "served"]


def _demo(ctx):
    seen = {}

    def fake_run(directory, *, host, port, open_browser):
        seen.update(directory=directory, host=host, port=port, open_browser=open_browser)
        return 0

    ctx.monkeypatch.setattr("celery_manager.demo.run", fake_run)
    ctx.run("demo", "--no-browser", "--port", "0", expect_exit=0)
    assert seen["open_browser"] is False and seen["port"] == 0


# Every subcommand maps to a case. A command whose handler cannot run against
# fakes would still need an entry that proves it starts; none is exempt.
SMOKE = {
    "events": _events,
    "alerts": _alerts,
    "serve": _serve,
    "reconcile": _reconcile,
    "migrate": _migrate,
    "create-user": _create_user,
    "set-role": _set_role,
    "list-users": _list_users,
    "prune": _prune,
    "redact-history": _redact_history,
    "rollup-backfill": _rollup_backfill,
    "import-pauses": _import_pauses,
    "doctor": _doctor,
    "copy-schedules": _copy_schedules,
    "openapi": _openapi,
    "mcp": _mcp,
    "demo": _demo,
}


def test_every_subcommand_has_a_smoke_case():
    commands = _subcommands()
    missing = sorted(commands - set(SMOKE))
    stale = sorted(set(SMOKE) - commands)
    assert not missing, f"subcommands without a smoke case in tests/unit/test_cli_smoke.py: {missing}"
    assert not stale, f"smoke cases for subcommands that no longer exist: {stale}"


@pytest.mark.parametrize("command", sorted(SMOKE))
def test_subcommand_smoke(command, tmp_path, monkeypatch, capsys):
    SMOKE[command](Ctx(tmp_path, monkeypatch, capsys))
