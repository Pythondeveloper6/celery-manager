"""Store human-chosen names as NVARCHAR on SQL Server; a no-op on every other dialect.

Blocking on large tables (audit_log, queue_depth_samples): the columns are
altered in place, which rewrites the table under a schema lock.
"""
import sqlalchemy as sa
from alembic import op

revision = "0034"
down_revision = "0033"
branch_labels = None
depends_on = None

# (table, column, length, nullable), parents before children so the order is fixed
# and the same on every run. Opaque ids and hashes stay as they are.
LABELS = [
    ("periodic_schedules", "name", 255, False), ("periodic_schedules", "task_name", 255, False),
    ("periodic_schedules", "schedule_spec", 255, False), ("periodic_schedules", "paused_by", 255, True),
    ("periodic_schedules", "edited_by", 255, True),
    ("schedule_overrides", "schedule_name", 255, False), ("schedule_overrides", "created_by", 255, False),
    ("maintenance_windows", "name", 255, False), ("maintenance_windows", "created_by", 255, False),
    ("maintenance_windows", "updated_by", 255, True),
    ("queue_depth_samples", "queue", 255, False),
    ("users", "username", 255, False),
    ("app_settings", "updated_by", 255, True),
    ("audit_log", "actor_subject", 255, True), ("audit_log", "username", 255, False),
    ("audit_log", "target_id", 255, False),
    ("alert_channels", "name", 100, False), ("alert_channels", "created_by", 255, False),
    ("alert_rules", "name", 100, False), ("alert_rules", "target", 255, False),
    ("alert_rules", "created_by", 255, False),
    ("alert_incidents", "key", 255, False), ("alert_incidents", "open_key", 300, True),
    ("alert_worker_sightings", "worker", 255, False),
    ("worker_states", "hostname", 255, False),
    ("worker_heartbeat_samples", "hostname", 255, False),
    ("browser_sessions", "username", 255, False), ("browser_sessions", "subject", 255, True),
    ("operation_annotations", "actor", 255, False), ("operation_annotations", "actor_subject", 255, True),
    ("failure_resolutions", "actor", 255, False),
    ("failure_resolution_history", "actor", 255, False),
    ("failure_resolution_history", "actor_subject", 255, True),
    ("scheduler_instances", "instance_id", 128, False),
    ("expected_scheduler_commands", "instance_id", 128, False),
    ("expected_scheduler_commands", "name", 128, False),
]
UNIQUE = [("periodic_schedules", "name"), ("maintenance_windows", "name"), ("users", "username"),
          ("alert_channels", "name"), ("alert_rules", "name"), ("alert_incidents", "open_key")]


def _by_table():
    grouped = {}
    for table, column, length, nullable in LABELS:
        grouped.setdefault(table, []).append((column, length, nullable))
    return grouped


def _check_duplicates(schema, present):
    bind = op.get_bind()
    for table, column in UNIQUE:
        if table not in present:
            continue
        target = (f"[{schema}]." if schema else "") + f"[{table}]"
        duplicated = bind.execute(sa.text(
            f"SELECT TOP 1 CAST([{column}] AS NVARCHAR(300)) FROM {target} WHERE [{column}] IS NOT NULL "
            f"GROUP BY CAST([{column}] AS NVARCHAR(300)) HAVING COUNT(*) > 1")).first()
        if duplicated:
            raise RuntimeError(f"Cannot convert {table}.{column} to Unicode: duplicate values {duplicated[0]!r} "
                               "would collide. Remove the duplicates and rerun the migration.")


def _unique_constraints(bind, schema):
    # SQLAlchemy's SQL Server dialect does not reflect UNIQUE constraints.
    rows = bind.execute(sa.text("""
        SELECT t.name AS table_name, k.name AS constraint_name, c.name AS column_name,
               i.type AS index_type
        FROM sys.key_constraints AS k
        JOIN sys.tables AS t ON t.object_id = k.parent_object_id
        JOIN sys.schemas AS s ON s.schema_id = t.schema_id
        JOIN sys.indexes AS i ON i.object_id = t.object_id AND i.index_id = k.unique_index_id
        JOIN sys.index_columns AS ic ON ic.object_id = t.object_id AND ic.index_id = i.index_id
        JOIN sys.columns AS c ON c.object_id = t.object_id AND c.column_id = ic.column_id
        WHERE s.name = :schema AND k.type = 'UQ' AND ic.key_ordinal > 0
        ORDER BY t.name, k.name, ic.key_ordinal
    """), {"schema": schema}).mappings()
    constraints = {}
    for row in rows:
        table = constraints.setdefault(row["table_name"], {})
        unique = table.setdefault(row["constraint_name"], {
            "name": row["constraint_name"], "column_names": [], "mssql_clustered": row["index_type"] == 1,
        })
        unique["column_names"].append(row["column_name"])
    return constraints


def _convert(to_unicode):
    bind = op.get_bind()
    schema = op.get_context().opts.get("version_table_schema")
    inspector = sa.inspect(bind)
    existing = set(inspector.get_table_names(schema=schema))
    grouped = {t: cols for t, cols in _by_table().items() if t in existing}
    altered = {t: {c for c, _, _ in cols} for t, cols in grouped.items()}
    if to_unicode:
        _check_duplicates(schema, grouped)
    # Reflect everything an altered column depends on before touching anything.
    foreign_keys, indexes, uniques, primary_keys = [], [], [], []
    for table in sorted(existing):
        for fk in inspector.get_foreign_keys(table, schema=schema):
            local = set(fk["constrained_columns"]) & altered.get(table, set())
            remote = set(fk["referred_columns"]) & altered.get(fk["referred_table"], set())
            if local or remote:
                foreign_keys.append((table, fk))
    unique_constraints = _unique_constraints(bind, schema or inspector.default_schema_name)
    for table in grouped:
        pk = inspector.get_pk_constraint(table, schema=schema)
        if pk and set(pk["constrained_columns"]) & altered[table]:
            primary_keys.append((table, pk))
        constraint_names = set()
        for unique in unique_constraints.get(table, {}).values():
            if set(unique["column_names"]) & altered[table]:
                uniques.append((table, unique))
                constraint_names.add(unique["name"])
        for index in inspector.get_indexes(table, schema=schema):
            columns = {*index["column_names"], *(index.get("dialect_options", {}).get("mssql_include") or [])}
            if columns & altered[table] and index["name"] not in constraint_names \
                    and not index.get("duplicates_constraint"):
                indexes.append((table, index))
    # Drop children first, then the structures on the parents, alter, and rebuild in reverse.
    for table, fk in foreign_keys:
        op.drop_constraint(fk["name"], table, type_="foreignkey", schema=schema)
    for table, index in indexes:
        op.drop_index(index["name"], table_name=table, schema=schema)
    for table, unique in uniques:
        op.drop_constraint(unique["name"], table, type_="unique", schema=schema)
    for table, pk in primary_keys:
        op.drop_constraint(pk["name"], table, type_="primary", schema=schema)
    for table, columns in grouped.items():
        for column, length, nullable in columns:
            old, new = (sa.String(length), sa.Unicode(length)) if to_unicode else (sa.Unicode(length), sa.String(length))
            op.alter_column(table, column, schema=schema, existing_type=old, type_=new, existing_nullable=nullable)
    for table, pk in primary_keys:
        columns = pk["constrained_columns"]
        constraint = sa.PrimaryKeyConstraint(*columns, name=pk["name"], **pk.get("dialect_options", {}))
        sa.Table(table, sa.MetaData(), *(sa.Column(name, sa.String) for name in columns), constraint, schema=schema)
        op.execute(sa.schema.AddConstraint(constraint))
    for table, unique in uniques:
        op.create_unique_constraint(unique["name"], table, unique["column_names"], schema=schema,
                                    mssql_clustered=unique["mssql_clustered"])
    for table, index in indexes:
        options = dict(index.get("dialect_options", {}))
        if options.get("mssql_where"):
            options["mssql_where"] = sa.text(options["mssql_where"])
        op.create_index(index["name"], table, index["column_names"], unique=bool(index.get("unique")),
                        schema=schema, **options)
    for table, fk in foreign_keys:
        op.create_foreign_key(fk["name"], table, fk["referred_table"], fk["constrained_columns"],
                              fk["referred_columns"], source_schema=schema, referent_schema=fk.get("referred_schema") or schema,
                              **fk.get("options", {}))


def upgrade():
    if op.get_bind().dialect.name == "mssql":
        _convert(True)


def downgrade():
    if op.get_bind().dialect.name == "mssql":
        _convert(False)
