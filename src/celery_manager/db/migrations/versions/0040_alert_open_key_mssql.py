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


def upgrade():
    bind = op.get_bind()
    if bind.dialect.name != "mssql":
        return
    schema = op.get_context().opts.get("version_table_schema")
    inspector = sa.inspect(bind)
    for unique in inspector.get_unique_constraints("alert_incidents", schema=schema):
        if unique["column_names"] == ["open_key"]:
            op.drop_constraint(unique["name"], "alert_incidents", type_="unique", schema=schema)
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
    op.drop_index(INDEX_NAME, table_name="alert_incidents", schema=schema)
    op.create_unique_constraint("uq_alert_incidents_open_key", "alert_incidents", ["open_key"], schema=schema)
