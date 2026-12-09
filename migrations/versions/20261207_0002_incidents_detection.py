"""Add durable anomaly results, alerts, and incident lifecycle."""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "20261207_0002"
down_revision = "20261207_0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("events", sa.Column("telemetry_metric_name", sa.String(63), nullable=True))
    op.add_column("events", sa.Column("telemetry_value", sa.Float(), nullable=True))
    op.execute("UPDATE events SET telemetry_metric_name=payload_json->>'metric_name', telemetry_value=(payload_json->>'value')::double precision WHERE event_type='telemetry' AND payload_json ? 'metric_name' AND payload_json ? 'value'")
    op.create_index("ix_events_metric_time", "events", ["environment_id", "service_id", "telemetry_metric_name", "occurred_at"])
    op.create_table("detection_results",
        sa.Column("event_id", sa.Uuid(), sa.ForeignKey("events.event_id", ondelete="CASCADE"), primary_key=True),
        sa.Column("detector_version", sa.String(32), primary_key=True),
        sa.Column("status", sa.String(24), nullable=False), sa.Column("observed_value", sa.Float(), nullable=False),
        sa.Column("baseline_median", sa.Float()), sa.Column("baseline_mad", sa.Float()),
        sa.Column("robust_score", sa.Float()), sa.Column("is_outlier", sa.Boolean(), server_default=sa.false(), nullable=False),
        sa.Column("is_anomalous", sa.Boolean(), nullable=False),
        sa.Column("explanation", sa.Text(), nullable=False), sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("event_id", "detector_version", name="uq_detection_event_version"))
    op.create_table("alerts",
        sa.Column("alert_id", sa.Uuid(), primary_key=True), sa.Column("fingerprint", sa.String(128), nullable=False, unique=True),
        sa.Column("environment_id", sa.String(63), nullable=False), sa.Column("service_id", sa.String(63), sa.ForeignKey("services.service_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("detector_name", sa.String(63), nullable=False), sa.Column("detector_version", sa.String(32), nullable=False),
        sa.Column("detector_config", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("metric_name", sa.String(63), nullable=False), sa.Column("observed_value", sa.Float(), nullable=False),
        sa.Column("baseline_value", sa.Float(), nullable=False), sa.Column("score", sa.Float(), nullable=False),
        sa.Column("severity_signal", sa.String(16), nullable=False), sa.Column("window_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("window_end", sa.DateTime(timezone=True), nullable=False), sa.Column("first_detected_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("last_updated_at", sa.DateTime(timezone=True), nullable=False), sa.Column("status", sa.String(16), nullable=False),
        sa.Column("explanation", sa.Text(), nullable=False))
    op.create_index("ix_alerts_env_service_status", "alerts", ["environment_id", "service_id", "status"])
    op.create_table("alert_events", sa.Column("alert_id", sa.Uuid(), sa.ForeignKey("alerts.alert_id", ondelete="CASCADE"), primary_key=True),
        sa.Column("event_id", sa.Uuid(), sa.ForeignKey("events.event_id", ondelete="RESTRICT"), primary_key=True), sa.Column("relation", sa.String(16), nullable=False))
    op.create_table("incidents", sa.Column("incident_id", sa.Uuid(), primary_key=True), sa.Column("environment_id", sa.String(63), nullable=False),
        sa.Column("title", sa.String(160), nullable=False), sa.Column("summary", sa.Text(), nullable=False), sa.Column("incident_type", sa.String(40), nullable=False),
        sa.Column("severity", sa.String(8), nullable=False), sa.Column("status", sa.String(24), nullable=False),
        sa.Column("first_observed_at", sa.DateTime(timezone=True), nullable=False), sa.Column("last_updated_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("correlation_rationale", sa.Text(), nullable=False))
    op.create_table("incident_alerts", sa.Column("incident_id", sa.Uuid(), sa.ForeignKey("incidents.incident_id", ondelete="CASCADE"), primary_key=True),
        sa.Column("alert_id", sa.Uuid(), sa.ForeignKey("alerts.alert_id", ondelete="RESTRICT"), primary_key=True), sa.Column("rationale", sa.Text(), nullable=False))
    op.create_table("incident_services", sa.Column("incident_id", sa.Uuid(), sa.ForeignKey("incidents.incident_id", ondelete="CASCADE"), primary_key=True),
        sa.Column("service_id", sa.String(63), sa.ForeignKey("services.service_id", ondelete="RESTRICT"), primary_key=True))
    op.create_table("incident_history", sa.Column("history_id", sa.Uuid(), primary_key=True),
        sa.Column("incident_id", sa.Uuid(), sa.ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("previous_state", sa.String(24)), sa.Column("new_state", sa.String(24), nullable=False),
        sa.Column("actor", sa.String(128), nullable=False), sa.Column("occurred_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("reason", sa.Text(), nullable=False), sa.Column("correlation_id", sa.Uuid()))
    op.create_index("ix_incident_history_incident_id", "incident_history", ["incident_id"])


def downgrade() -> None:
    op.drop_index("ix_incident_history_incident_id", table_name="incident_history")
    for table in ("incident_history", "incident_services", "incident_alerts", "incidents", "alert_events"):
        op.drop_table(table)
    op.drop_index("ix_alerts_env_service_status", table_name="alerts")
    op.drop_table("alerts")
    op.drop_table("detection_results")
    op.drop_index("ix_events_metric_time", table_name="events")
    op.drop_column("events", "telemetry_value")
    op.drop_column("events", "telemetry_metric_name")
