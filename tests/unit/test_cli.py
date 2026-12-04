import sys
import textwrap

from celery_manager import cli


def test_load_celery_app_imports_from_the_current_directory(tmp_path, monkeypatch):
    """Console scripts don't put the CWD on sys.path; the user's module must
    still be importable when run from their project dir."""
    (tmp_path / "cli_test_celery_app.py").write_text(
        textwrap.dedent(
            """
            from celery import Celery

            app = Celery("from-cwd")
            """
        )
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "path", [p for p in sys.path if p not in ("", str(tmp_path))])
    monkeypatch.delitem(sys.modules, "cli_test_celery_app", raising=False)
    try:
        app = cli.load_celery_app("cli_test_celery_app:app")
        assert app.main == "from-cwd"
        assert sys.path[0] == str(tmp_path.resolve()) or sys.path[0] == str(tmp_path)
    finally:
        sys.modules.pop("cli_test_celery_app", None)


def test_load_celery_app_does_not_duplicate_cwd_on_sys_path(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    import os

    cwd = os.getcwd()
    monkeypatch.setattr(sys, "path", [cwd, *sys.path])
    before = list(sys.path)
    cli.load_celery_app("celery:Celery")
    assert sys.path == before


def test_serve_passes_an_asgi_app_to_uvicorn(tmp_path, monkeypatch):
    """`serve` must hand uvicorn the FastAPI app, not the (app, session_factory)
    tuple that create_app returns."""
    import fastapi
    import pytest

    pytest.importorskip("uvicorn")
    calls = []
    monkeypatch.setattr("uvicorn.run", lambda app, **kwargs: calls.append((app, kwargs)))
    monkeypatch.setattr(cli, "_load_config", lambda *a, **k: _serve_config(tmp_path))
    cli.main(["serve", "--config", "pkg:config"])
    assert len(calls) == 1
    app, kwargs = calls[0]
    assert isinstance(app, fastapi.FastAPI)
    assert "host" in kwargs and "port" in kwargs


def test_create_asgi_app_returns_only_the_app(tmp_path):
    import fastapi

    from celery_manager.api.app import create_asgi_app

    assert isinstance(create_asgi_app(_serve_config(tmp_path)), fastapi.FastAPI)


def test_serve_reports_a_missing_uvicorn(monkeypatch, capsys):
    import pytest

    monkeypatch.setitem(sys.modules, "uvicorn", None)  # makes `import uvicorn` raise
    with pytest.raises(SystemExit):
        cli.main(["serve", "--config", "pkg:config"])
    assert "celery-manager[standalone]" in capsys.readouterr().err


def _serve_config(tmp_path):
    from celery_manager.config import CeleryManagerConfig

    return CeleryManagerConfig(
        db_url=f"sqlite:///{tmp_path / 'serve.db'}",
        secret_key="test-secret-key-that-is-long-enough-for-the-check-0123456789",
    )


def _history_db(tmp_path, monkeypatch, **options):
    import json

    from celery import Celery

    from celery_manager.config import CeleryManagerConfig
    from celery_manager.db.models import TaskRun
    from celery_manager.db.session import get_session_factory, init_db

    config = CeleryManagerConfig(celery_app=Celery("history"), db_url=f"sqlite:///{tmp_path / 'cm.db'}",
                                 redact_tasks={"billing.*": {"args": True}}, **options)
    sessions = get_session_factory(init_db(config))
    with sessions() as session:
        for i in range(5):
            session.add(TaskRun(task_id=f"h{i}", task_name="billing.charge" if i % 2 else "reports.build",
                                status="failed", args=json.dumps([f"card-{i}"]),
                                kwargs=json.dumps({"api_token": f"tok-secret-{i}"}),
                                exception=f"401 Authorization: Bearer abcdef-{i}-secret"))
        session.commit()
    monkeypatch.setattr(cli, "_load_config", lambda *a, **k: config)
    return config, sessions


def _history_rows(sessions):
    from celery_manager.db.models import TaskRun

    with sessions() as session:
        return {r.task_id: (r.args, r.kwargs, r.exception, r.args_redacted) for r in session.query(TaskRun)}


def test_redact_history_dry_run_changes_nothing(tmp_path, monkeypatch, capsys):
    import pytest

    _, sessions = _history_db(tmp_path, monkeypatch)
    before = _history_rows(sessions)
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["redact-history", "--config", "pkg:config", "--dry-run"])
    assert exit_info.value.code == 0
    assert _history_rows(sessions) == before
    assert "Would redact 5 of 5 run(s)" in capsys.readouterr().out


def test_redact_history_rewrites_old_rows_and_marks_them(tmp_path, monkeypatch, capsys):
    import json

    import pytest

    from celery_manager.control.retention import redact_history

    config, sessions = _history_db(tmp_path, monkeypatch)
    with pytest.raises(SystemExit) as exit_info:
        cli.main(["redact-history", "--config", "pkg:config", "--batch-size", "2"])
    assert exit_info.value.code == 0
    rows = _history_rows(sessions)
    assert "secret" not in json.dumps(rows)
    assert json.loads(rows["h1"][0]) == ["[redacted]"] and json.loads(rows["h0"][0]) == ["card-0"]
    assert all(row[3] for row in rows.values())
    assert "Redacted 5 of 5 run(s)" in capsys.readouterr().out
    # Resumable: a second pass starts after the last id and has nothing to do.
    with sessions() as session:
        assert redact_history(session, config)["checked"] == 0
        assert redact_history(session, config, restart=True)["changed"] == 0
