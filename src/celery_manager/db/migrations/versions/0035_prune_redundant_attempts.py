"""Delete attempt rows that repeat what the run row already holds.

An attempt row is now written only for a retried run or an attempt after the
first, and task detail builds the single attempt of a plain run from the run
row. Rows with attempt 0 whose run never retried (and is not waiting on a
retry) carry no extra information, so they are removed, in batches. Data
only; nothing is restored on downgrade.
"""
import sqlalchemy as sa
from alembic import op

revision = "0035"
down_revision = "0034"
branch_labels = None
depends_on = None

BATCH = 5000


def upgrade() -> None:
    bind = op.get_bind()
    attempts = sa.table("task_run_attempts", sa.column("id", sa.Integer), sa.column("task_id", sa.String),
                        sa.column("attempt", sa.Integer), sa.column("status", sa.String))
    runs = sa.table("task_runs", sa.column("task_id", sa.String), sa.column("retry_count", sa.Integer))
    redundant = (
        sa.select(attempts.c.id)
        .select_from(attempts.join(runs, runs.c.task_id == attempts.c.task_id))
        .where(attempts.c.attempt == 0, attempts.c.status != "retried",
               sa.func.coalesce(runs.c.retry_count, 0) == 0)
    )
    while True:
        ids = [row[0] for row in bind.execute(redundant.order_by(attempts.c.id).limit(BATCH))]
        if not ids:
            break
        bind.execute(sa.delete(attempts).where(attempts.c.id.in_(ids)))
        if len(ids) < BATCH:
            break


def downgrade() -> None:
    pass
