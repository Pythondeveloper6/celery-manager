"""Per-minute rollup of finished runs (`task_run_rollups`).

Creates the table and records, in `app_settings`, the minute from which the
live writers own it (`rollup_live_from`) and from which it is complete
(`rollup_covered_from`). Older minutes are filled by
`celery-manager rollup-backfill`. Nothing in `task_runs` is touched, so this
revision does not block writes to it.
"""
from datetime import datetime, timedelta, timezone

import sqlalchemy as sa
from alembic import op

revision = "0039"
down_revision = "0038"
branch_labels = None
depends_on = None

KEYS = ("rollup_live_from", "rollup_covered_from")


def upgrade():
    schema = op.get_context().opts.get("version_table_schema")
    op.create_table(
        "task_run_rollups",
        sa.Column("id", sa.Integer(), primary_key=True, autoincrement=True),
        sa.Column("bucket_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("task_name", sa.String(255).with_variant(sa.Unicode(255), "mssql"), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("runs", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("runtime_sum", sa.Float(), nullable=False, server_default="0"),
        sa.Column("runtime_buckets", sa.Text(), nullable=False),
        sa.UniqueConstraint("bucket_start", "task_name", "status", name="uq_task_run_rollups_bucket_task_status"),
        schema=schema,
    )
    now = datetime.now(timezone.utc)
    start = (now.replace(second=0, microsecond=0) + timedelta(minutes=1)).isoformat()
    settings = sa.table("app_settings", sa.column("key", sa.String), sa.column("value", sa.Text),
                        sa.column("updated_at", sa.DateTime(timezone=True)), sa.column("updated_by", sa.String),
                        schema=schema)
    bind = op.get_bind()
    bind.execute(sa.delete(settings).where(settings.c.key.in_(KEYS)))
    bind.execute(sa.insert(settings), [{"key": key, "value": start, "updated_at": now, "updated_by": "migration"}
                                       for key in KEYS])


def downgrade():
    schema = op.get_context().opts.get("version_table_schema")
    settings = sa.table("app_settings", sa.column("key", sa.String), schema=schema)
    op.get_bind().execute(sa.delete(settings).where(settings.c.key.in_(KEYS)))
    op.drop_table("task_run_rollups", schema=schema)
