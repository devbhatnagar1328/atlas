"""Add durable incident investigation workflow tables."""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "20261208_0005"
down_revision = "20261208_0004"
branch_labels = None
depends_on = None

J = postgresql.JSONB(astext_type=sa.Text())
T = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.create_table("investigations",
        sa.Column("investigation_id", sa.Uuid(), primary_key=True),
        sa.Column("incident_id", sa.Uuid(), sa.ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("idempotency_key", sa.String(128), nullable=False),
        sa.Column("state", sa.String(24), nullable=False),
        sa.Column("workflow_version", sa.String(32), nullable=False),
        sa.Column("provider_mode", sa.String(24), nullable=False),
        sa.Column("created_at", T, nullable=False), sa.Column("updated_at", T, nullable=False),
        sa.Column("deadline_at", T, nullable=False), sa.Column("completed_at", T),
        sa.Column("summary", sa.Text()), sa.Column("insufficient_evidence", sa.Boolean(), nullable=False),
        sa.Column("result_json", J, nullable=False),
        sa.UniqueConstraint("incident_id", "idempotency_key", name="uq_investigation_request"),
        sa.CheckConstraint("state IN ('CREATED','TRIAGING','INVESTIGATING','SYNTHESIZING','RECOMMENDING','WAITING_RETRY','PARTIALLY_FAILED','COMPLETED','FAILED','CANCELLED')", name="ck_investigation_state"))
    op.create_index("ix_investigations_state_updated", "investigations", ["state", "updated_at"])
    op.create_index("ix_investigations_incident", "investigations", ["incident_id", "created_at"])

    op.create_table("investigation_tasks",
        sa.Column("task_id", sa.Uuid(), primary_key=True),
        sa.Column("investigation_id", sa.Uuid(), sa.ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False),
        sa.Column("agent_name", sa.String(40), nullable=False), sa.Column("task_key", sa.String(64), nullable=False),
        sa.Column("status", sa.String(16), nullable=False), sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("max_attempts", sa.Integer(), nullable=False), sa.Column("timeout_seconds", sa.Integer(), nullable=False),
        sa.Column("available_at", T, nullable=False), sa.Column("lease_owner", sa.String(128)),
        sa.Column("lease_token", sa.Uuid()), sa.Column("lease_until", T), sa.Column("updated_at", T, nullable=False),
        sa.Column("result_json", J), sa.Column("last_error_type", sa.String(128)),
        sa.UniqueConstraint("investigation_id", "agent_name", "task_key", name="uq_investigation_task_key"),
        sa.CheckConstraint("status IN ('pending','running','retry_wait','succeeded','failed','skipped','cancelled')", name="ck_investigation_task_status"))
    op.create_index("ix_investigation_tasks_claim", "investigation_tasks", ["status", "available_at", "lease_until"])
    op.create_index("ix_investigation_tasks_investigation", "investigation_tasks", ["investigation_id", "agent_name"])

    op.create_table("investigation_task_attempts",
        sa.Column("attempt_id", sa.Uuid(), primary_key=True),
        sa.Column("task_id", sa.Uuid(), sa.ForeignKey("investigation_tasks.task_id", ondelete="CASCADE"), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False), sa.Column("status", sa.String(16), nullable=False),
        sa.Column("started_at", T, nullable=False), sa.Column("completed_at", T), sa.Column("duration_ms", sa.Float()),
        sa.Column("provider", sa.String(64), nullable=False), sa.Column("tool_call_count", sa.Integer(), nullable=False),
        sa.Column("result_json", J), sa.Column("error_type", sa.String(128)),
        sa.UniqueConstraint("task_id", "attempt_number", name="uq_investigation_task_attempt"),
        sa.CheckConstraint("status IN ('running','succeeded','retry_wait','failed','timed_out','cancelled')", name="ck_investigation_attempt_status"))
    op.create_index("ix_investigation_attempt_task", "investigation_task_attempts", ["task_id", "started_at"])

    op.create_table("investigation_evidence",
        sa.Column("evidence_id", sa.Uuid(), primary_key=True),
        sa.Column("investigation_id", sa.Uuid(), sa.ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False),
        sa.Column("incident_id", sa.Uuid(), sa.ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("task_id", sa.Uuid(), sa.ForeignKey("investigation_tasks.task_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("source_type", sa.String(32), nullable=False), sa.Column("source_id", sa.String(256), nullable=False),
        sa.Column("source_hash", sa.String(64)), sa.Column("source_version", sa.String(128)),
        sa.Column("service_id", sa.String(63)), sa.Column("environment_id", sa.String(63)),
        sa.Column("observed_at", T), sa.Column("window_start", T), sa.Column("window_end", T),
        sa.Column("summary", sa.String(1200), nullable=False), sa.Column("finding_supported", sa.String(500), nullable=False),
        sa.Column("evidence_class", sa.String(24), nullable=False), sa.Column("finding_key", sa.String(96), nullable=False),
        sa.Column("attributes_json", J, nullable=False), sa.Column("provenance_json", J, nullable=False),
        sa.Column("citation", sa.String(768)),
        sa.UniqueConstraint("investigation_id", "source_type", "source_id", "finding_key", name="uq_investigation_evidence_source"),
        sa.CheckConstraint("evidence_class IN ('observed_fact','retrieved_guidance','historical_fact','hypothesis')", name="ck_investigation_evidence_class"))
    op.create_index("ix_investigation_evidence_investigation", "investigation_evidence", ["investigation_id", "service_id", "observed_at"])

    op.create_table("investigation_hypotheses",
        sa.Column("hypothesis_id", sa.Uuid(), primary_key=True),
        sa.Column("investigation_id", sa.Uuid(), sa.ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False),
        sa.Column("incident_id", sa.Uuid(), sa.ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("hypothesis_key", sa.String(128), nullable=False), sa.Column("title", sa.String(200), nullable=False),
        sa.Column("explanation", sa.Text(), nullable=False), sa.Column("suspected_service_id", sa.String(63)),
        sa.Column("candidate_incident_family", sa.String(40)), sa.Column("confidence_score", sa.Float(), nullable=False),
        sa.Column("confidence_interpretation", sa.String(200), nullable=False), sa.Column("causal_reasoning", sa.Text(), nullable=False),
        sa.Column("assumptions_json", J, nullable=False), sa.Column("missing_information_json", J, nullable=False),
        sa.Column("ranking", sa.Integer(), nullable=False), sa.Column("status", sa.String(16), nullable=False),
        sa.UniqueConstraint("investigation_id", "hypothesis_key", name="uq_investigation_hypothesis_key"),
        sa.CheckConstraint("status IN ('proposed','supported','rejected','inconclusive')", name="ck_investigation_hypothesis_status"),
        sa.CheckConstraint("confidence_score >= 0 AND confidence_score <= 1", name="ck_investigation_hypothesis_confidence"))
    op.create_index("ix_investigation_hypothesis_rank", "investigation_hypotheses", ["investigation_id", "ranking"])

    op.create_table("investigation_hypothesis_evidence",
        sa.Column("hypothesis_id", sa.Uuid(), sa.ForeignKey("investigation_hypotheses.hypothesis_id", ondelete="CASCADE"), primary_key=True),
        sa.Column("evidence_id", sa.Uuid(), sa.ForeignKey("investigation_evidence.evidence_id", ondelete="RESTRICT"), primary_key=True),
        sa.Column("relation", sa.String(16), nullable=False),
        sa.CheckConstraint("relation IN ('supports','contradicts')", name="ck_hypothesis_evidence_relation"))

    op.create_table("investigation_proposals",
        sa.Column("proposal_id", sa.Uuid(), primary_key=True),
        sa.Column("investigation_id", sa.Uuid(), sa.ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False),
        sa.Column("hypothesis_id", sa.Uuid(), sa.ForeignKey("investigation_hypotheses.hypothesis_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("target_services_json", J, nullable=False), sa.Column("action_category", sa.String(64), nullable=False),
        sa.Column("explanation", sa.Text(), nullable=False), sa.Column("expected_effect", sa.Text(), nullable=False),
        sa.Column("risk", sa.String(500), nullable=False), sa.Column("blast_radius", sa.String(500), nullable=False),
        sa.Column("prerequisites_json", J, nullable=False), sa.Column("rollback_plan", sa.Text(), nullable=False),
        sa.Column("evidence_ids_json", J, nullable=False), sa.Column("confidence_score", sa.Float(), nullable=False),
        sa.Column("limitations_json", J, nullable=False), sa.Column("status", sa.String(24), nullable=False),
        sa.Column("created_at", T, nullable=False),
        sa.CheckConstraint("status IN ('proposed','pending_approval','approved','rejected','expired')", name="ck_investigation_proposal_status"))
    op.create_index("ix_investigation_proposals_investigation", "investigation_proposals", ["investigation_id"])

    op.create_table("investigation_verification_plans",
        sa.Column("plan_id", sa.Uuid(), primary_key=True),
        sa.Column("investigation_id", sa.Uuid(), sa.ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False),
        sa.Column("hypothesis_id", sa.Uuid(), sa.ForeignKey("investigation_hypotheses.hypothesis_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("proposal_id", sa.Uuid(), sa.ForeignKey("investigation_proposals.proposal_id", ondelete="RESTRICT")),
        sa.Column("target_services_json", J, nullable=False), sa.Column("signals_json", J, nullable=False),
        sa.Column("expected_conditions_json", J, nullable=False), sa.Column("observation_seconds", sa.Integer(), nullable=False),
        sa.Column("failure_conditions_json", J, nullable=False),
        sa.Column("status", sa.String(24), nullable=False, server_default="planned_not_executed"))
    op.create_index("ix_investigation_verification_plans_investigation", "investigation_verification_plans", ["investigation_id"])

    op.create_table("investigation_audit",
        sa.Column("audit_id", sa.Uuid(), primary_key=True),
        sa.Column("investigation_id", sa.Uuid(), sa.ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False),
        sa.Column("from_state", sa.String(24)), sa.Column("to_state", sa.String(24), nullable=False),
        sa.Column("actor", sa.String(128), nullable=False), sa.Column("reason", sa.String(500), nullable=False),
        sa.Column("occurred_at", T, nullable=False))
    op.create_index("ix_investigation_audit_investigation_id", "investigation_audit", ["investigation_id"])

    op.create_table("investigation_tool_calls",
        sa.Column("tool_call_id", sa.Uuid(), primary_key=True),
        sa.Column("investigation_id", sa.Uuid(), sa.ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False),
        sa.Column("task_id", sa.Uuid(), sa.ForeignKey("investigation_tasks.task_id", ondelete="CASCADE"), nullable=False),
        sa.Column("agent_name", sa.String(40), nullable=False), sa.Column("tool_name", sa.String(64), nullable=False),
        sa.Column("arguments_sha256", sa.String(64), nullable=False), sa.Column("status", sa.String(16), nullable=False),
        sa.Column("result_count", sa.Integer(), nullable=False), sa.Column("duration_ms", sa.Float(), nullable=False),
        sa.Column("occurred_at", T, nullable=False))
    op.create_index("ix_investigation_tool_calls_investigation_id", "investigation_tool_calls", ["investigation_id"])


def downgrade() -> None:
    for table in ("investigation_tool_calls", "investigation_audit", "investigation_verification_plans",
                  "investigation_proposals", "investigation_hypothesis_evidence", "investigation_hypotheses",
                  "investigation_evidence", "investigation_task_attempts", "investigation_tasks", "investigations"):
        op.drop_table(table)
