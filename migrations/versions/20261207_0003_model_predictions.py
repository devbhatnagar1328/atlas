"""Persist compact advisory model predictions."""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "20261207_0003"
down_revision = "20261207_0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table("model_predictions",
        sa.Column("prediction_id", sa.Uuid(), primary_key=True),
        sa.Column("task", sa.String(40), nullable=False),
        sa.Column("model_version", sa.String(64), nullable=False),
        sa.Column("feature_schema_version", sa.String(64), nullable=False),
        sa.Column("predicted_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("observation_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("observation_end", sa.DateTime(timezone=True), nullable=False),
        sa.Column("feature_hash", sa.String(64), nullable=False),
        sa.Column("output_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
    )
    op.create_index("ix_model_predictions_task_time", "model_predictions", ["task", "predicted_at"])


def downgrade() -> None:
    op.drop_index("ix_model_predictions_task_time", table_name="model_predictions")
    op.drop_table("model_predictions")
