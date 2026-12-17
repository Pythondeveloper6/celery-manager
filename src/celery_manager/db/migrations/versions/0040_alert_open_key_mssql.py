"""Use a filtered unique index for alert_incidents.open_key on SQL Server.

SQL Server treats NULL as equal in standard UNIQUE constraints, so resolving a
second alert incident (which sets open_key = NULL) fails with a unique key
violation. Replace the unnamed UNIQUE constraint on alert_incidents.open_key
with a filtered unique index (`WHERE open_key IS NOT NULL`) on MSSQL.
"""
import sqlalchemy as sa
from alembic import op

revision = "0040"
down_revision = "0039"
branch_labels = None
depends_on = None

INDEX_NAME = "ix_alert_incidents_open_key_notnull"


def _open_key_unique_constraints(bind, schema: str) -> list[str]:
    # SQLAlchemy's SQL Server dialect does not implement inspector.get_unique_constraints().
    rows = bind.execute(
        sa.text("""
            SELECT k.name AS constraint_name, c.name AS column_name
            FROM sys.key_constraints AS k
            JOIN sys.tables AS t ON t.object_id = k.parent_object_id
            JOIN sys.schemas AS s ON s.schema_id = t.schema_id
            JOIN sys.indexes AS i ON i.object_id = t.object_id AND i.index_id = k.unique_index_id
            JOIN sys.index_columns AS ic ON ic.object_id = t.object_id AND ic.index_id = i.index_id
            JOIN sys.columns AS c ON c.object_id = t.object_id AND c.column_id = ic.column_id
            WHERE s.name = :schema AND t.name = 'alert_incidents' AND k.type = 'UQ' AND ic.key_ordinal > 0
            ORDER BY k.name, ic.key_ordinal
        """),
        {"schema": schema},
    ).mappings()
    grouped: dict[str, list[str]] = {}
    for row in rows:
        grouped.setdefault(row["constraint_name"], []).append(row["column_name"])
    return [name for name, cols in grouped.items() if cols == ["open_key"]]


def upgrade():
    bind = op.get_bind()
    if bind.dialect.name != "mssql":
        return
    schema = op.get_context().opts.get("version_table_schema")
    inspector = sa.inspect(bind)
    target_schema = schema or inspector.default_schema_name
    for constraint_name in _open_key_unique_constraints(bind, target_schema):
        op.drop_constraint(constraint_name, "alert_incidents", type_="unique", schema=schema)
    existing_indexes = {idx["name"] for idx in inspector.get_indexes("alert_incidents", schema=schema)}
    if INDEX_NAME not in existing_indexes:
        op.create_index(
            INDEX_NAME,
            "alert_incidents",
            ["open_key"],
            unique=True,
            schema=schema,
            mssql_where=sa.text("open_key IS NOT NULL"),
        )


def downgrade():
    bind = op.get_bind()
    if bind.dialect.name != "mssql":
        return
    schema = op.get_context().opts.get("version_table_schema")
    inspector = sa.inspect(bind)
    existing_indexes = {idx["name"] for idx in inspector.get_indexes("alert_incidents", schema=schema)}
    if INDEX_NAME in existing_indexes:
        op.drop_index(INDEX_NAME, table_name="alert_incidents", schema=schema)
    op.create_unique_constraint("uq_alert_incidents_open_key", "alert_incidents", ["open_key"], schema=schema)
