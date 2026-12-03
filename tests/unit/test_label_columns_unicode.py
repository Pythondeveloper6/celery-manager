"""Human-chosen name columns must use the Unicode-safe label type on every dialect."""
import importlib
from types import SimpleNamespace

from sqlalchemy import create_engine

from celery_manager import CeleryManagerConfig
from celery_manager.db.label_columns import (
    human_name_columns,
    plain_string_name_columns,
    unconverted_label_columns,
)
from celery_manager.db.models import Base
from celery_manager.db.session import init_db

migration = importlib.import_module("celery_manager.db.migrations.versions.0034_unicode_label_columns")


# Created or converted as Unicode by an earlier revision (0023, 0026, 0029, 0030, 0031),
# or created Unicode by a later one (0039).
ALREADY_UNICODE = {
    "task_run_rollups.task_name",
    "api_tokens.name", "external_calls.target", "llm_calls.task_name", "revoked_tasks.requested_by",
    "schedule_firings.schedule_name", "task_run_attempts.worker", "task_runs.cancel_requested_by",
    "task_runs.initiator", "task_runs.queue", "task_runs.schedule_name", "task_runs.task_name", "task_runs.worker",
}


def test_no_human_name_column_uses_the_plain_string_type():
    assert len(list(human_name_columns())) > 30
    assert plain_string_name_columns() == []


def test_every_migrated_column_is_a_label_column_in_the_models():
    labels = {f"{c.table.name}.{c.name}" for c in human_name_columns()}
    migrated = {f"{t}.{c}" for t, c, _, _ in migration.LABELS}
    assert labels - migrated == ALREADY_UNICODE
    for table, column, length, nullable in migration.LABELS:
        declared = Base.metadata.tables[table].columns[column]
        assert declared.type.length == length and declared.nullable == nullable, (table, column)


def test_doctor_helper_is_quiet_on_other_dialects():
    assert unconverted_label_columns(create_engine("sqlite://")) == []


def test_migration_plan_orders_foreign_keys_and_keys_around_the_alter(tmp_path, monkeypatch):
    engine = init_db(CeleryManagerConfig(celery_app=None, db_url=f"sqlite:///{tmp_path / 'x.db'}"))
    calls = []
    with engine.connect() as connection:
        fake = SimpleNamespace(get_bind=lambda: connection, get_context=lambda: SimpleNamespace(opts={}))
        for name in ("drop_constraint", "drop_index", "alter_column", "execute",
                     "create_unique_constraint", "create_index", "create_foreign_key"):
            setattr(fake, name, lambda *a, _n=name, **k: calls.append((_n, a, k)))
        monkeypatch.setattr(migration, "op", fake)
        monkeypatch.setattr(migration, "_check_duplicates", lambda schema, present: None)
        monkeypatch.setattr(migration, "_unique_constraints", lambda bind, schema: {
            "users": {"uq_users_username": {
                "name": "uq_users_username", "column_names": ["username"], "mssql_clustered": False,
            }},
        })
        migration._convert(True)
    names = [c[0] for c in calls]
    first_alter, last_alter = names.index("alter_column"), len(names) - 1 - names[::-1].index("alter_column")
    fk_drop = next(i for i, c in enumerate(calls) if c[0] == "drop_constraint" and c[2].get("type_") == "foreignkey")
    fk_create = next(i for i, c in enumerate(calls) if c[0] == "create_foreign_key")
    assert fk_drop < first_alter < last_alter < fk_create
    assert any(c[0] == "create_foreign_key" and c[1][1] == "schedule_overrides" for c in calls)
    assert any(c[0] == "execute" and c[1][0].element.table.name == "worker_states" for c in calls)
    assert any(c[0] == "create_unique_constraint" and c[1][:2] == ("uq_users_username", "users") for c in calls)
    assert any(c[0] == "create_index" and c[1][1] == "periodic_schedules" for c in calls)
    assert sum(c[0] == "alter_column" for c in calls) == len(migration.LABELS)
    engine.dispose()
