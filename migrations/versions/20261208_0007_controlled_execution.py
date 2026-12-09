"""Add durable simulated remediation and recovery verification."""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "20261208_0007"
down_revision = "20261208_0006"
branch_labels = None
depends_on = None
J = sa.JSON().with_variant(postgresql.JSONB(astext_type=sa.Text()), "postgresql")
T = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.add_column("investigation_proposals", sa.Column("action_parameters_json", J, nullable=False, server_default="{}"))
    op.add_column("investigation_proposal_approvals", sa.Column("revoked_at", T))
    op.add_column("investigation_proposal_approvals", sa.Column("revoked_by", sa.String(128)))
    op.add_column("investigation_proposal_approvals", sa.Column("revocation_reason", sa.String(500)))
    op.add_column("investigation_verification_plans", sa.Column("minimum_samples", sa.Integer(), nullable=False, server_default="3"))
    op.add_column("investigation_verification_plans", sa.Column("max_telemetry_age_seconds", sa.Integer(), nullable=False, server_default="90"))
    op.add_column("investigation_verification_plans", sa.Column("consecutive_healthy_windows", sa.Integer(), nullable=False, server_default="3"))
    op.add_column("investigation_verification_plans", sa.Column("timeout_seconds", sa.Integer(), nullable=False, server_default="300"))
    op.create_table("remediation_executions",
        sa.Column("execution_id", sa.Uuid(), primary_key=True),
        sa.Column("incident_id", sa.Uuid(), sa.ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("investigation_id", sa.Uuid(), sa.ForeignKey("investigations.investigation_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("proposal_id", sa.Uuid(), sa.ForeignKey("investigation_proposals.proposal_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("approval_id", sa.Uuid(), sa.ForeignKey("investigation_proposal_approvals.approval_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("action_snapshot_json", J, nullable=False), sa.Column("action_hash", sa.String(64), nullable=False),
        sa.Column("idempotency_key", sa.String(128), nullable=False), sa.Column("status", sa.String(32), nullable=False),
        sa.Column("requested_by", sa.String(128), nullable=False), sa.Column("created_at", T, nullable=False),
        sa.Column("started_at", T), sa.Column("completed_at", T), sa.Column("result_json", J, nullable=False),
        sa.Column("lease_token", sa.String(64)), sa.Column("lease_expires_at", T),
        sa.UniqueConstraint("idempotency_key", name="uq_execution_idempotency_key"),
        sa.UniqueConstraint("approval_id", name="uq_execution_approval_consumed"),
        sa.CheckConstraint("status IN ('PENDING','VALIDATING','APPROVED_FOR_EXECUTION','EXECUTING','EXECUTED','REJECTED','FAILED','TIMED_OUT','CANCELLED','PARTIALLY_COMPLETED','UNCERTAIN')", name="ck_execution_status"))
    op.create_index("ix_remediation_execution_incident", "remediation_executions", ["incident_id", "created_at"])
    op.create_table("remediation_execution_attempts",
        sa.Column("attempt_id", sa.Uuid(), primary_key=True), sa.Column("execution_id", sa.Uuid(), sa.ForeignKey("remediation_executions.execution_id", ondelete="CASCADE"), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False), sa.Column("status", sa.String(32), nullable=False), sa.Column("started_at", T, nullable=False), sa.Column("completed_at", T), sa.Column("result_json", J, nullable=False))
    op.create_index("ix_remediation_execution_attempts_execution_id", "remediation_execution_attempts", ["execution_id"])
    op.create_table("remediation_execution_audit",
        sa.Column("audit_id", sa.Uuid(), primary_key=True), sa.Column("execution_id", sa.Uuid(), sa.ForeignKey("remediation_executions.execution_id", ondelete="CASCADE"), nullable=False),
        sa.Column("from_status", sa.String(32)), sa.Column("to_status", sa.String(32), nullable=False), sa.Column("actor", sa.String(128), nullable=False), sa.Column("reason", sa.String(500), nullable=False), sa.Column("occurred_at", T, nullable=False))
    op.create_index("ix_remediation_execution_audit_execution_id", "remediation_execution_audit", ["execution_id"])
    op.create_table("execution_rejection_audit",
        sa.Column("rejection_id", sa.Uuid(), primary_key=True), sa.Column("requested_by", sa.String(128), nullable=False),
        sa.Column("incident_id", sa.Uuid()), sa.Column("investigation_id", sa.Uuid()), sa.Column("proposal_id", sa.Uuid()),
        sa.Column("approval_id", sa.Uuid()), sa.Column("idempotency_key", sa.String(128)),
        sa.Column("reason", sa.String(500), nullable=False), sa.Column("occurred_at", T, nullable=False))
    op.create_table("simulated_service_states",
        sa.Column("service_id", sa.String(63), sa.ForeignKey("services.service_id", ondelete="RESTRICT"), primary_key=True),
        sa.Column("deployment_version", sa.String(64), nullable=False), sa.Column("configuration_id", sa.String(64), nullable=False),
        sa.Column("restart_generation", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("replicas", sa.Integer(), nullable=False), sa.Column("queue_depth", sa.Float(), nullable=False),
        sa.Column("last_execution_id", sa.Uuid()), sa.Column("updated_at", T, nullable=False))
    op.create_table("simulator_action_receipts",
        sa.Column("execution_id", sa.Uuid(), primary_key=True), sa.Column("action_hash", sa.String(64), nullable=False),
        sa.Column("result_json", J, nullable=False), sa.Column("applied_at", T, nullable=False))
    op.create_table("recovery_verifications",
        sa.Column("verification_id", sa.Uuid(), primary_key=True), sa.Column("execution_id", sa.Uuid(), sa.ForeignKey("remediation_executions.execution_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("plan_id", sa.Uuid(), sa.ForeignKey("investigation_verification_plans.plan_id", ondelete="RESTRICT")),
        sa.Column("incident_id", sa.Uuid(), sa.ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("investigation_id", sa.Uuid(), sa.ForeignKey("investigations.investigation_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("outcome", sa.String(24), nullable=False), sa.Column("observation_start", T, nullable=False), sa.Column("observation_end", T, nullable=False),
        sa.Column("event_ids_json", J, nullable=False), sa.Column("conditions_json", J, nullable=False), sa.Column("missing_data_json", J, nullable=False),
        sa.Column("algorithm_version", sa.String(32), nullable=False), sa.Column("reasoning", sa.Text(), nullable=False), sa.Column("created_at", T, nullable=False))
    op.create_index("ix_verification_execution_created", "recovery_verifications", ["execution_id", "created_at"])
    op.create_table("recovery_verification_audit",
        sa.Column("audit_id", sa.Uuid(), primary_key=True), sa.Column("verification_id", sa.Uuid(), sa.ForeignKey("recovery_verifications.verification_id", ondelete="CASCADE"), nullable=False),
        sa.Column("actor", sa.String(128), nullable=False), sa.Column("reason", sa.String(500), nullable=False), sa.Column("occurred_at", T, nullable=False))


def downgrade() -> None:
    op.drop_table("recovery_verification_audit")
    op.drop_index("ix_verification_execution_created", table_name="recovery_verifications")
    op.drop_table("recovery_verifications")
    op.drop_table("simulator_action_receipts")
    op.drop_table("execution_rejection_audit")
    op.drop_table("simulated_service_states")
    op.drop_index("ix_remediation_execution_audit_execution_id", table_name="remediation_execution_audit")
    op.drop_table("remediation_execution_audit")
    op.drop_index("ix_remediation_execution_attempts_execution_id", table_name="remediation_execution_attempts")
    op.drop_table("remediation_execution_attempts")
    op.drop_index("ix_remediation_execution_incident", table_name="remediation_executions")
    op.drop_table("remediation_executions")
    op.drop_column("investigation_proposal_approvals", "revocation_reason")
    op.drop_column("investigation_proposal_approvals", "revoked_by")
    op.drop_column("investigation_proposal_approvals", "revoked_at")
    op.drop_column("investigation_verification_plans", "timeout_seconds")
    op.drop_column("investigation_verification_plans", "consecutive_healthy_windows")
    op.drop_column("investigation_verification_plans", "max_telemetry_age_seconds")
    op.drop_column("investigation_verification_plans", "minimum_samples")
    op.drop_column("investigation_proposals", "action_parameters_json")
