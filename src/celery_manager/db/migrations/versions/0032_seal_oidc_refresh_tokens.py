"""browser_sessions: drop refresh tokens stored in clear.

Refresh tokens are now sealed with a key derived from secret_key. Values
written by earlier versions are plain text; they are cleared rather than
sealed in place, so each OIDC session ends at its next role refresh and the
person signs in once more.
"""
import sqlalchemy as sa
from alembic import op

revision = "0032"
down_revision = "0031"
branch_labels = None
depends_on = None


def upgrade():
    schema = op.get_context().opts.get("version_table_schema")
    table = sa.table("browser_sessions", sa.column("refresh_token", sa.Text()), schema=schema)
    op.execute(table.update().where(table.c.refresh_token.isnot(None)).values(refresh_token=None))


def downgrade():
    # Sealed values cannot be turned back into plain text; clear them so an
    # older version does not send ciphertext to the provider.
    upgrade()
