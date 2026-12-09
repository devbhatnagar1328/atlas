"""Create the event, outbox, inbox, and service catalog foundation."""

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


revision = "20261207_0001"
down_revision = None
branch_labels = None
depends_on = None

SERVICES = [
    {"service_id": "checkout", "display_name": "Checkout", "criticality": "critical", "owner_team": "commerce"},
    {"service_id": "inventory", "display_name": "Inventory", "criticality": "high", "owner_team": "commerce"},
    {"service_id": "payments", "display_name": "Payments", "criticality": "critical", "owner_team": "commerce"},
    {"service_id": "authentication", "display_name": "Authentication", "criticality": "critical", "owner_team": "identity"},
    {"service_id": "users", "display_name": "Users", "criticality": "high", "owner_team": "identity"},
    {"service_id": "database", "display_name": "Database", "criticality": "critical", "owner_team": "platform"},
    {"service_id": "notifications", "display_name": "Notifications", "criticality": "low", "owner_team": "messaging"},
]

DEPENDENCIES = [
    {"service_id": "checkout", "depends_on_service_id": "inventory", "dependency_type": "synchronous"},
    {"service_id": "checkout", "depends_on_service_id": "payments", "dependency_type": "synchronous"},
    {"service_id": "checkout", "depends_on_service_id": "authentication", "dependency_type": "synchronous"},
    {"service_id": "checkout", "depends_on_service_id": "users", "dependency_type": "synchronous"},
    {"service_id": "checkout", "depends_on_service_id": "database", "dependency_type": "synchronous"},
    {"service_id": "checkout", "depends_on_service_id": "notifications", "dependency_type": "asynchronous"},
    {"service_id": "inventory", "depends_on_service_id": "database", "dependency_type": "synchronous"},
    {"service_id": "payments", "depends_on_service_id": "database", "dependency_type": "synchronous"},
    {"service_id": "authentication", "depends_on_service_id": "users", "dependency_type": "synchronous"},
    {"service_id": "users", "depends_on_service_id": "database", "dependency_type": "synchronous"},
    {"service_id": "notifications", "depends_on_service_id": "database", "dependency_type": "asynchronous"},
]


def upgrade() -> None:
    op.create_table(
        "services",
        sa.Column("service_id", sa.String(length=63), primary_key=True),
        sa.Column("display_name", sa.String(length=100), nullable=False),
        sa.Column("criticality", sa.String(length=16), nullable=False),
        sa.Column("owner_team", sa.String(length=63), nullable=False),
        sa.CheckConstraint(
            "criticality IN ('critical', 'high', 'medium', 'low')", name="ck_service_criticality"
        ),
    )
    op.create_table(
        "service_dependencies",
        sa.Column("service_id", sa.String(length=63), nullable=False),
        sa.Column("depends_on_service_id", sa.String(length=63), nullable=False),
        sa.Column("dependency_type", sa.String(length=16), nullable=False),
        sa.CheckConstraint("service_id <> depends_on_service_id", name="ck_dependency_not_self"),
        sa.CheckConstraint(
            "dependency_type IN ('synchronous', 'asynchronous', 'storage')",
            name="ck_dependency_type",
        ),
        sa.ForeignKeyConstraint(["service_id"], ["services.service_id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["depends_on_service_id"], ["services.service_id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("service_id", "depends_on_service_id"),
    )
    op.create_index(
        "ix_service_dependencies_target", "service_dependencies", ["depends_on_service_id"]
    )
    op.create_table(
        "events",
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("event_type", sa.String(length=32), nullable=False),
        sa.Column("schema_version", sa.String(length=16), nullable=False),
        sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("producer", sa.String(length=63), nullable=False),
        sa.Column("environment_id", sa.String(length=63), nullable=False),
        sa.Column("service_id", sa.String(length=63), nullable=True),
        sa.Column("correlation_id", sa.Uuid(), nullable=False),
        sa.Column("causation_id", sa.Uuid(), nullable=True),
        sa.Column("payload_json", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("content_sha256", sa.String(length=64), nullable=False),
        sa.Column("accepted_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("first_consumed_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint("event_type IN ('telemetry', 'deployment', 'change')", name="ck_event_type"),
        sa.ForeignKeyConstraint(["service_id"], ["services.service_id"], ondelete="RESTRICT"),
        sa.PrimaryKeyConstraint("event_id"),
    )
    op.create_index("ix_events_occurred_at", "events", ["occurred_at"])
    op.create_index("ix_events_service_occurred", "events", ["service_id", "occurred_at"])
    op.create_index("ix_events_correlation", "events", ["correlation_id"])
    op.create_table(
        "outbox",
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("topic", sa.String(length=249), nullable=False),
        sa.Column("message_key", sa.String(length=128), nullable=False),
        sa.Column("status", sa.String(length=16), server_default="pending", nullable=False),
        sa.Column("attempts", sa.Integer(), server_default="0", nullable=False),
        sa.Column("available_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("lease_until", sa.DateTime(timezone=True), nullable=True),
        sa.Column("lease_token", sa.Uuid(), nullable=True),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint("status IN ('pending', 'leased', 'published', 'blocked')", name="ck_outbox_status"),
        sa.CheckConstraint("attempts >= 0", name="ck_outbox_attempts_nonnegative"),
        sa.ForeignKeyConstraint(["event_id"], ["events.event_id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("event_id"),
    )
    op.create_index("ix_outbox_ready", "outbox", ["status", "available_at", "created_at"])
    op.create_table(
        "inbox",
        sa.Column("consumer_name", sa.String(length=128), nullable=False),
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("source_topic", sa.String(length=249), nullable=False),
        sa.Column("source_partition", sa.Integer(), nullable=False),
        sa.Column("source_offset", sa.Integer(), nullable=False),
        sa.Column("processed_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("source_partition >= 0", name="ck_inbox_partition_nonnegative"),
        sa.CheckConstraint("source_offset >= 0", name="ck_inbox_offset_nonnegative"),
        sa.ForeignKeyConstraint(["event_id"], ["events.event_id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("consumer_name", "event_id"),
        sa.UniqueConstraint(
            "consumer_name", "source_topic", "source_partition", "source_offset",
            name="uq_inbox_source_position",
        ),
    )
    op.create_index("ix_inbox_processed_at", "inbox", ["processed_at"])

    services_table = sa.table(
        "services",
        sa.column("service_id", sa.String),
        sa.column("display_name", sa.String),
        sa.column("criticality", sa.String),
        sa.column("owner_team", sa.String),
    )
    dependency_table = sa.table(
        "service_dependencies",
        sa.column("service_id", sa.String),
        sa.column("depends_on_service_id", sa.String),
        sa.column("dependency_type", sa.String),
    )
    op.bulk_insert(services_table, SERVICES)
    op.bulk_insert(dependency_table, DEPENDENCIES)


def downgrade() -> None:
    op.drop_index("ix_inbox_processed_at", table_name="inbox")
    op.drop_table("inbox")
    op.drop_index("ix_outbox_ready", table_name="outbox")
    op.drop_table("outbox")
    op.drop_index("ix_events_correlation", table_name="events")
    op.drop_index("ix_events_service_occurred", table_name="events")
    op.drop_index("ix_events_occurred_at", table_name="events")
    op.drop_table("events")
    op.drop_index("ix_service_dependencies_target", table_name="service_dependencies")
    op.drop_table("service_dependencies")
    op.drop_table("services")
