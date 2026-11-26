"""external_calls: calls, errors and max_ms for per-target summary rows.

All three are nullable and added without a default, so the change is a
metadata-only ALTER on every supported engine (no table rewrite)."""
import sqlalchemy as sa
from alembic import op

revision = "0035"
down_revision = "0034"
branch_labels = None
depends_on = None


def upgrade():
    schema = op.get_context().opts.get("version_table_schema")
    with op.batch_alter_table("external_calls", schema=schema) as batch:
        batch.add_column(sa.Column("calls", sa.Integer(), nullable=True))
        batch.add_column(sa.Column("errors", sa.Integer(), nullable=True))
        batch.add_column(sa.Column("max_ms", sa.Float(), nullable=True))


def downgrade():
    schema = op.get_context().opts.get("version_table_schema")
    with op.batch_alter_table("external_calls", schema=schema) as batch:
        batch.drop_column("max_ms")
        batch.drop_column("errors")
        batch.drop_column("calls")
