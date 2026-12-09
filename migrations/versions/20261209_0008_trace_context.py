"""Persist trace context through the outbox and incident workflow."""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "20261209_0008"
down_revision = "20261208_0007"
branch_labels = None
depends_on = None
JSON_TYPE = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")


def upgrade() -> None:
    op.add_column("outbox", sa.Column("trace_context_json", JSON_TYPE, nullable=True))
    op.add_column("incidents", sa.Column("trace_context_json", JSON_TYPE, nullable=True))


def downgrade() -> None:
    op.drop_column("incidents", "trace_context_json")
    op.drop_column("outbox", "trace_context_json")
