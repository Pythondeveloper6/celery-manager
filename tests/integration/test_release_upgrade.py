"""Upgrade/rollback preservation against each configured disposable SQL server."""
import os
from datetime import datetime, timezone

import pytest
from alembic import command
from sqlalchemy import MetaData, Table, create_engine, inspect, select
from sqlalchemy.schema import CreateSchema, DropSchema

from celery_manager.db.migrate import VERSION_TABLE, alembic_config, migration_status
from celery_manager.db.models import Base
from celery_manager.db.session import create_db_engine
from tests.release_upgrade import exercise_release_upgrade

pytestmark = pytest.mark.skipif(not os.environ.get("CM_STORAGE_DB_URL"), reason="needs disposable SQL database")


def _disposable(schema_suffix):
    url = os.environ["CM_STORAGE_DB_URL"]
    configured = os.environ.get("CM_STORAGE_SCHEMA")
    return url, configured + schema_suffix if configured else None


def test_previous_release_upgrade_and_rollback_preserve_data():
    url, schema = _disposable("_upgrade")
    raw = create_engine(url)
    engine = None
    created_schema = False
    try:
        if schema:
            with raw.begin() as connection:
                if not inspect(connection).has_schema(schema):
                    connection.execute(CreateSchema(schema))
                    created_schema = True
        engine = create_db_engine(url, db_schema=schema)
        exercise_release_upgrade(engine, schema)
    finally:
        try:
            if engine is not None:
                Base.metadata.drop_all(engine)
                Table(VERSION_TABLE, MetaData(), schema=schema).drop(engine, checkfirst=True)
            if created_schema:
                with raw.begin() as connection:
                    connection.execute(DropSchema(schema))
        finally:
            if engine is not None:
                engine.dispose()
            raw.dispose()


def test_label_column_upgrade_keeps_rows_and_accepts_non_latin_names():
    """Upgrade from the schema immediately before the label migration with rows present, then write and read a non-Latin name."""
    url, schema = _disposable("_labels")
    raw = create_engine(url)
    engine = None
    created_schema = False
    non_latin = "Ωμέγα привет 日本語"
    try:
        if schema:
            with raw.begin() as connection:
                if not inspect(connection).has_schema(schema):
                    connection.execute(CreateSchema(schema))
                    created_schema = True
        engine = create_db_engine(url, db_schema=schema)
        with engine.begin() as connection:
            command.upgrade(alembic_config(connection), "0033")
            schedules = Table("periodic_schedules", MetaData(), schema=schema, autoload_with=connection)
            overrides = Table("schedule_overrides", MetaData(), schema=schema, autoload_with=connection)
            at = datetime(2026, 10, 29, 12, tzinfo=timezone.utc)
            connection.execute(schedules.insert().values(name="café-nightly", task_name="project.task", schedule_spec="1d",
                                                         args="[]", kwargs="{}", enabled=True))
            connection.execute(overrides.insert().values(schedule_name="café-nightly", target_time=at, action="skip",
                                                         consumed=False, created_by="operator", created_at=at))
            command.upgrade(alembic_config(connection), "0034")
            # Refresh the bind types after DDL. The old reflected VARCHAR
            # columns still cause pyodbc to encode values as non-Unicode.
            schedules = Table("periodic_schedules", MetaData(), schema=schema, autoload_with=connection)
            overrides = Table("schedule_overrides", MetaData(), schema=schema, autoload_with=connection)
            assert connection.execute(select(schedules.c.name)).scalars().all() == ["café-nightly"]
            connection.execute(schedules.insert().values(name=non_latin, task_name="project.task", schedule_spec="1d",
                                                         args="[]", kwargs="{}", enabled=True))
            assert connection.execute(select(schedules.c.name).where(schedules.c.name == non_latin)).scalar() == non_latin
            connection.execute(overrides.insert().values(schedule_name=non_latin, target_time=at, action="skip",
                                                         consumed=False, created_by="operator", created_at=at))
            from celery_manager.db.label_columns import unconverted_label_columns
            assert unconverted_label_columns(connection, schema) == []
            # Rollback converts back (and needs the non-Latin rows gone first, since the old type cannot hold them).
            connection.execute(overrides.delete().where(overrides.c.schedule_name == non_latin))
            connection.execute(schedules.delete().where(schedules.c.name == non_latin))
            command.downgrade(alembic_config(connection), "0033")
            command.upgrade(alembic_config(connection), "0034")
        assert migration_status(engine).current == "0034"
    finally:
        try:
            if engine is not None:
                Base.metadata.drop_all(engine)
                Table(VERSION_TABLE, MetaData(), schema=schema).drop(engine, checkfirst=True)
            if created_schema:
                with raw.begin() as connection:
                    connection.execute(DropSchema(schema))
        finally:
            if engine is not None:
                engine.dispose()
            raw.dispose()
