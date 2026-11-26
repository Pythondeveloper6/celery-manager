"""When a run first saw its cooperative cancel, and the signal of a stored revoke.

Both columns are nullable with no backfill: adding them is a metadata-only
change on every supported server database.
"""
import sqlalchemy as sa
from alembic import op

revision = "0036"
down_revision = "0034"
branch_labels = None
depends_on = None


def upgrade():
    schema = op.get_context().opts.get("version_table_schema")
    with op.batch_alter_table("task_runs", schema=schema) as batch_op:
        batch_op.add_column(sa.Column("cancel_seen_at", sa.DateTime(timezone=True), nullable=True))
    with op.batch_alter_table("revoked_tasks", schema=schema) as batch_op:
        batch_op.add_column(sa.Column("signal", sa.String(16), nullable=True))


def downgrade():
    schema = op.get_context().opts.get("version_table_schema")
    with op.batch_alter_table("revoked_tasks", schema=schema) as batch_op:
        batch_op.drop_column("signal")
    with op.batch_alter_table("task_runs", schema=schema) as batch_op:
        batch_op.drop_column("cancel_seen_at")
