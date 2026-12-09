"""Add local generation audit and immutable proposal approval records."""
from alembic import context, op
import sqlalchemy as sa
import hashlib
import json
from sqlalchemy.dialects import postgresql

revision = "20261208_0006"
down_revision = "20261208_0005"
branch_labels = None
depends_on = None

J = postgresql.JSONB(astext_type=sa.Text())
T = sa.DateTime(timezone=True)


def upgrade() -> None:
    op.add_column("investigation_proposals", sa.Column("proposal_version", sa.Integer(), nullable=False, server_default="1"))
    op.add_column("investigation_proposals", sa.Column("content_hash", sa.String(64), nullable=False, server_default=""))
    op.add_column("investigation_proposals", sa.Column("supporting_evidence_ids_json", J, nullable=False, server_default="[]"))
    op.add_column("investigation_proposals", sa.Column("contradicting_evidence_ids_json", J, nullable=False, server_default="[]"))
    op.add_column("investigation_proposals", sa.Column("expires_at", T, nullable=True))
    bind = op.get_bind()
    if bind is not None and not context.is_offline_mode():
        table = sa.table("investigation_proposals",
            sa.column("proposal_id", sa.Uuid()), sa.column("investigation_id", sa.Uuid()),
            sa.column("hypothesis_id", sa.Uuid()), sa.column("target_services_json", J),
            sa.column("action_category", sa.String()), sa.column("explanation", sa.Text()),
            sa.column("expected_effect", sa.Text()), sa.column("risk", sa.String()),
            sa.column("blast_radius", sa.String()), sa.column("prerequisites_json", J),
            sa.column("rollback_plan", sa.Text()), sa.column("evidence_ids_json", J),
            sa.column("confidence_score", sa.Float()), sa.column("limitations_json", J),
            sa.column("proposal_version", sa.Integer()), sa.column("content_hash", sa.String()))
        rows = bind.execute(sa.select(table)).mappings().all()
        for row in rows:
            payload = {"proposal_id": str(row["proposal_id"]),
                "investigation_id": str(row["investigation_id"]),
                "hypothesis_id": str(row["hypothesis_id"]),
                "target_services": row["target_services_json"],
                "action_category": row["action_category"], "explanation": row["explanation"],
                "expected_effect": row["expected_effect"], "risk": row["risk"],
                "blast_radius": row["blast_radius"], "prerequisites": row["prerequisites_json"],
                "rollback_plan": row["rollback_plan"], "evidence_ids": row["evidence_ids_json"],
                "supporting_evidence_ids": [], "contradicting_evidence_ids": [],
                "confidence_score": row["confidence_score"], "limitations": row["limitations_json"],
                "proposal_version": row["proposal_version"]}
            canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), default=str)
            bind.execute(table.update().where(table.c.proposal_id == row["proposal_id"]).values(
                content_hash=hashlib.sha256(canonical.encode()).hexdigest()))
    op.create_table("investigation_proposal_approvals",
        sa.Column("approval_id", sa.Uuid(), primary_key=True),
        sa.Column("investigation_id", sa.Uuid(), sa.ForeignKey("investigations.investigation_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("incident_id", sa.Uuid(), sa.ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("proposal_id", sa.Uuid(), sa.ForeignKey("investigation_proposals.proposal_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("proposal_version", sa.Integer(), nullable=False), sa.Column("proposal_hash", sa.String(64), nullable=False),
        sa.Column("requested_at", T, nullable=False), sa.Column("approver_identity", sa.String(128), nullable=False),
        sa.Column("decision", sa.String(16), nullable=False), sa.Column("decided_at", T, nullable=False),
        sa.Column("comments", sa.String(1000)), sa.Column("authorization_context_json", J, nullable=False),
        sa.Column("audit_metadata_json", J, nullable=False),
        sa.UniqueConstraint("proposal_id", name="uq_proposal_decision"),
        sa.CheckConstraint("decision IN ('approved','rejected')", name="ck_proposal_approval_decision"))
    op.create_index("ix_proposal_approval_history", "investigation_proposal_approvals", ["investigation_id", "decided_at"])
    op.create_table("investigation_generations",
        sa.Column("generation_id", sa.Uuid(), primary_key=True),
        sa.Column("investigation_id", sa.Uuid(), sa.ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False),
        sa.Column("incident_id", sa.Uuid(), sa.ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False),
        sa.Column("task_id", sa.Uuid(), sa.ForeignKey("investigation_tasks.task_id", ondelete="CASCADE"), nullable=False),
        sa.Column("agent_name", sa.String(40), nullable=False), sa.Column("provider", sa.String(64), nullable=False),
        sa.Column("model_name", sa.String(128)), sa.Column("model_version", sa.String(128)),
        sa.Column("prompt_version", sa.String(64), nullable=False), sa.Column("generation_purpose", sa.String(32), nullable=False),
        sa.Column("started_at", T, nullable=False), sa.Column("duration_ms", sa.Float()),
        sa.Column("prompt_tokens", sa.Integer()), sa.Column("completion_tokens", sa.Integer()),
        sa.Column("outcome", sa.String(40), nullable=False), sa.Column("error_code", sa.String(64)),
        sa.Column("response_hash", sa.String(64)))
    op.create_index("ix_investigation_generation_task", "investigation_generations", ["task_id", "started_at"])


def downgrade() -> None:
    op.drop_table("investigation_generations")
    op.drop_table("investigation_proposal_approvals")
    op.drop_column("investigation_proposals", "content_hash")
    op.drop_column("investigation_proposals", "proposal_version")
    op.drop_column("investigation_proposals", "supporting_evidence_ids_json")
    op.drop_column("investigation_proposals", "contradicting_evidence_ids_json")
    op.drop_column("investigation_proposals", "expires_at")
