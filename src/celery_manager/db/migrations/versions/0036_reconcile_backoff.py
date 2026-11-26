"""Per-run reconciler backoff: when an open run was last looked up and how often.

Two nullable/defaulted columns added to `task_runs`; no data is rewritten.
"""
import sqlalchemy as sa
from alembic import op

revision = "0036"
down_revision = "0035"
branch_labels = None
depends_on = None


def upgrade():
    schema = op.get_context().opts.get("version_table_schema")
    with op.batch_alter_table("task_runs", schema=schema) as batch_op:
        batch_op.add_column(sa.Column("reconcile_checked_at", sa.DateTime(timezone=True), nullable=True))
        batch_op.add_column(sa.Column("reconcile_checks", sa.Integer(), nullable=False, server_default="0"))


def downgrade():
    schema = op.get_context().opts.get("version_table_schema")
    with op.batch_alter_table("task_runs", schema=schema) as batch_op:
        batch_op.drop_column("reconcile_checks")
        batch_op.drop_column("reconcile_checked_at")
