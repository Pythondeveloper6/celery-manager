"""api_tokens: scopes, task allow-list, tenant and owner binding, rotation.

Every new column is nullable, so existing tokens keep working (no scope
limit, owner not bound). Tokens with no expiry get created_at + 90 days."""
from datetime import timedelta

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.mysql import VARCHAR

revision = "0032"
down_revision = "0031"
branch_labels = None
depends_on = None

_NEW = ("scopes", "allowed_tasks", "tenant_id", "owner_source", "owner_subject", "previous_hash", "previous_valid_until")


def upgrade():
    schema = op.get_context().opts.get("version_table_schema")
    text = sa.Text().with_variant(sa.UnicodeText(), "mssql")
    identity = sa.Unicode(255).with_variant(VARCHAR(255, charset="utf8mb4"), "mysql")
    with op.batch_alter_table("api_tokens", schema=schema) as batch:
        batch.add_column(sa.Column("scopes", text, nullable=True))
        batch.add_column(sa.Column("allowed_tasks", text, nullable=True))
        batch.add_column(sa.Column("tenant_id", identity, nullable=True))
        batch.add_column(sa.Column("owner_source", sa.String(16), nullable=True))
        batch.add_column(sa.Column("owner_subject", identity, nullable=True))
        batch.add_column(sa.Column("previous_hash", sa.String(64), nullable=True))
        batch.add_column(sa.Column("previous_valid_until", sa.DateTime(timezone=True), nullable=True))
    op.create_index("ix_api_tokens_previous_hash", "api_tokens", ["previous_hash"], schema=schema)
    table = sa.table("api_tokens", sa.column("id", sa.Integer), sa.column("created_at", sa.DateTime(timezone=True)),
                     sa.column("expires_at", sa.DateTime(timezone=True)), schema=schema)
    bind = op.get_bind()
    for token_id, created_at in bind.execute(sa.select(table.c.id, table.c.created_at).where(table.c.expires_at.is_(None))).all():
        bind.execute(table.update().where(table.c.id == token_id).values(expires_at=created_at + timedelta(days=90)))


def downgrade():
    schema = op.get_context().opts.get("version_table_schema")
    op.drop_index("ix_api_tokens_previous_hash", table_name="api_tokens", schema=schema)
    with op.batch_alter_table("api_tokens", schema=schema) as batch:
        for name in reversed(_NEW):
            batch.drop_column(name)
