"""Which columns hold human-chosen names, and whether a live database stores them as Unicode."""
from sqlalchemy import String, Text, inspect
from sqlalchemy.dialects import mssql

from celery_manager.db.models import Base

# Column names that carry a name chosen by a user, an application or an identity provider.
HUMAN_NAME_COLUMNS = frozenset({
    "name", "username", "hostname", "actor", "actor_subject", "subject", "created_by", "updated_by",
    "edited_by", "paused_by", "initiator", "requested_by", "cancel_requested_by", "queue", "worker",
    "task_name", "schedule_name", "schedule_spec", "target", "target_id", "instance_id",
})
_MSSQL = mssql.dialect()


# Fixed internal vocabularies, not names a person chooses.
EXEMPT = frozenset({("health_observations", "name")})


def _unicode_on_mssql(column_type):
    return column_type.compile(dialect=_MSSQL).upper().startswith(("NVARCHAR", "NCHAR"))


def human_name_columns(metadata=None):
    """Every column the models declare as a human-chosen name, whatever its type."""
    for table in (metadata or Base.metadata).sorted_tables:
        for column in table.columns:
            if column.name in HUMAN_NAME_COLUMNS and (table.name, column.name) not in EXEMPT \
                    and isinstance(column.type, String) and not isinstance(column.type, Text):
                yield column


def plain_string_name_columns(metadata=None):
    """Name columns the models declare with a type that is not Unicode on SQL Server."""
    return [f"{c.table.name}.{c.name}" for c in human_name_columns(metadata) if not _unicode_on_mssql(c.type)]


def unconverted_label_columns(engine, schema=None):
    """Label columns of a SQL Server database that are not yet NVARCHAR; empty elsewhere."""
    if engine.dialect.name != "mssql":
        return []
    inspector = inspect(engine)
    tables = set(inspector.get_table_names(schema=schema))
    found = []
    for table in Base.metadata.sorted_tables:
        if table.name not in tables:
            continue
        actual = {c["name"]: c["type"] for c in inspector.get_columns(table.name, schema=schema)}
        for column in table.columns:
            if column.name in actual and column.name in HUMAN_NAME_COLUMNS and _unicode_on_mssql(column.type) \
                    and not _unicode_on_mssql(actual[column.name]):
                found.append(f"{table.name}.{column.name}")
    return found
