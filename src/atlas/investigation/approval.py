"""Local named approval identity and immutable proposal decision operations."""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
from uuid import UUID, uuid4

from sqlalchemy import select

from atlas.persistence.models import (InvestigationEvidenceRecord,
    InvestigationProposalApprovalRecord, InvestigationProposalRecord, InvestigationRecord,
    utc_now)
from atlas.metrics import investigation_metrics
from atlas.investigation.contracts import RemediationActionRequest
from atlas.detection import transition_incident
from atlas.telemetry import traced

ITERATIONS = 310_000


def password_verifier(password: str, salt_hex: str | None = None) -> tuple[str, str]:
    salt = bytes.fromhex(salt_hex) if salt_hex else secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, ITERATIONS).hex()
    return salt.hex(), digest


def authenticate_local_approver(settings, authorization: str | None) -> tuple[str, str] | None:
    if not authorization or not authorization.startswith("Basic ") or not settings.local_approvers_json:
        return None
    try:
        username, password = base64.b64decode(authorization[6:], validate=True).decode().split(":", 1)
        users = json.loads(settings.local_approvers_json)
        record = users.get(username)
        if not record:
            # Keep unknown-user timing close to the configured verifier path.
            password_verifier(password, "00112233445566778899aabbccddeeff")
            return None
        _, candidate = password_verifier(password, record["salt"])
        if not hmac.compare_digest(candidate, record["password_hash"]):
            return None
        return username, record["role"]
    except Exception:
        return None


def proposal_hash(row: InvestigationProposalRecord) -> str:
    payload = {"proposal_id": str(row.proposal_id), "investigation_id": str(row.investigation_id),
        "hypothesis_id": str(row.hypothesis_id), "target_services": row.target_services_json,
        "action_category": row.action_category, "explanation": row.explanation,
        "expected_effect": row.expected_effect, "risk": row.risk, "blast_radius": row.blast_radius,
        "prerequisites": row.prerequisites_json, "rollback_plan": row.rollback_plan,
        "evidence_ids": row.evidence_ids_json, "confidence_score": row.confidence_score,
        "supporting_evidence_ids": row.supporting_evidence_ids_json,
        "contradicting_evidence_ids": row.contradicting_evidence_ids_json,
        "limitations": row.limitations_json, "proposal_version": row.proposal_version}
    if getattr(row, "action_parameters_json", None):
        payload["action_parameters"] = row.action_parameters_json
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":"),
        default=str).encode()).hexdigest()


@traced("approval.decide", "atlas.approval")
def decide_proposal(session_factory, proposal_id: UUID, *, username: str, role: str,
                    decision: str, comments: str | None = None,
                    remote_addr: str | None = None, user_agent: str | None = None) -> dict:
    if role not in {"approver", "admin"}:
        raise PermissionError("approver role required")
    if decision not in {"approved", "rejected"}:
        raise ValueError("decision must be approved or rejected")
    investigation_metrics.increment("atlas_approval_requests_total")
    now = utc_now()
    expiration_reason = None
    with session_factory() as session, session.begin():
        current = session.scalar(select(InvestigationProposalRecord).where(
            InvestigationProposalRecord.proposal_id == proposal_id).with_for_update())
        if current is None:
            raise LookupError("proposal not found")
        if current.status in {"pending_approval", "proposed"}:
            if current.expires_at is not None and now >= current.expires_at:
                current.status = "expired"
                expiration_reason = "proposal has expired"
            elif not hmac.compare_digest(proposal_hash(current), current.content_hash):
                current.status = "expired"
                expiration_reason = "proposal content hash no longer matches its approved version"
            if expiration_reason:
                investigation_metrics.increment("atlas_approval_expired_proposals_total")
    if expiration_reason:
        raise ValueError(expiration_reason)
    with session_factory() as session, session.begin():
        proposal = session.scalar(select(InvestigationProposalRecord).where(
            InvestigationProposalRecord.proposal_id == proposal_id).with_for_update())
        if proposal is None:
            raise LookupError("proposal not found")
        if proposal.status not in {"pending_approval", "proposed"}:
            raise ValueError("proposal is expired, superseded or already decided")
        if proposal.expires_at is not None and now >= proposal.expires_at:
            raise ValueError("proposal has expired")
        existing = session.scalar(select(InvestigationProposalApprovalRecord).where(
            InvestigationProposalApprovalRecord.proposal_id == proposal_id))
        if existing:
            investigation_metrics.increment("atlas_approval_conflicts_total")
            raise ValueError("proposal already has an immutable decision")
        canonical_hash = proposal_hash(proposal)
        if not hmac.compare_digest(canonical_hash, proposal.content_hash):
            raise ValueError("proposal content hash no longer matches its approved version")
        if not proposal.evidence_ids_json:
            raise ValueError("proposal has no evidence and cannot be approved")
        stored_ids = {str(row.evidence_id) for row in session.scalars(select(
            InvestigationEvidenceRecord).where(
                InvestigationEvidenceRecord.investigation_id == proposal.investigation_id)).all()}
        if not set(proposal.evidence_ids_json).issubset(stored_ids):
            raise ValueError("proposal evidence references are invalid")
        incident_id = session.get(InvestigationRecord, proposal.investigation_id).incident_id
        session.add(InvestigationProposalApprovalRecord(approval_id=uuid4(),
            investigation_id=proposal.investigation_id, incident_id=session.get(
                InvestigationRecord, proposal.investigation_id).incident_id,
            proposal_id=proposal_id, proposal_version=proposal.proposal_version,
            proposal_hash=canonical_hash, requested_at=proposal.created_at,
            approver_identity=username, decision=decision, decided_at=now,
            comments=comments[:1000] if comments else None,
            authorization_context_json={"mechanism": "local_pbkdf2_basic", "role": role},
            audit_metadata_json={"remote_addr": remote_addr, "user_agent": (user_agent or "")[:256]}))
        proposal.status = decision
        if decision == "approved":
            investigation = session.get(InvestigationRecord, proposal.investigation_id)
            if investigation.state != "COMPLETED":
                raise ValueError("proposal approval requires a completed investigation")
            incident = session.get(__import__("atlas.persistence.models", fromlist=["IncidentRecord"]).IncidentRecord, incident_id)
            state = incident.status
            transitions = {"OPEN": "TRIAGED", "TRIAGED": "INVESTIGATING",
                "INVESTIGATING": "REVIEW_REQUIRED"}
            while state in transitions:
                next_state = transitions[state]
                transition_incident(session, incident_id, next_state, actor=username,
                    reason="authenticated approver reviewed the completed investigation and approved remediation",
                    occurred_at=now)
                state = next_state
            if state != "REVIEW_REQUIRED":
                raise ValueError("incident lifecycle is not eligible for remediation approval")
        investigation_metrics.increment("atlas_proposal_decisions_total")
        return {"proposal_id": str(proposal_id), "proposal_version": proposal.proposal_version,
            "proposal_hash": canonical_hash, "decision": decision,
            "approver_identity": username, "decided_at": now.isoformat()}


def approval_history(session_factory, investigation_id: UUID) -> list[dict]:
    with session_factory() as session:
        rows = session.scalars(select(InvestigationProposalApprovalRecord).where(
            InvestigationProposalApprovalRecord.investigation_id == investigation_id
        ).order_by(InvestigationProposalApprovalRecord.decided_at)).all()
        return [{"approval_id": str(row.approval_id), "proposal_id": str(row.proposal_id),
            "proposal_version": row.proposal_version, "proposal_hash": row.proposal_hash,
            "approver_identity": row.approver_identity, "decision": row.decision,
            "requested_at": row.requested_at.isoformat(), "decided_at": row.decided_at.isoformat(),
            "comments": row.comments, "authorization_context": row.authorization_context_json,
            "revoked_at": row.revoked_at.isoformat() if row.revoked_at else None,
            "revoked_by": row.revoked_by, "revocation_reason": row.revocation_reason}
            for row in rows]


def validate_action_request(session_factory, action: RemediationActionRequest) -> bool:
    """Validate a future executor request; deliberately has no execution side effect."""
    with session_factory() as session:
        approval = session.get(InvestigationProposalApprovalRecord, action.approval_id)
        proposal = session.get(InvestigationProposalRecord, action.proposal_id)
        if not approval or not proposal or approval.decision != "approved":
            return False
        expected = proposal_hash(proposal)
        if approval.revoked_at is not None or (proposal.expires_at is not None and utc_now() >= proposal.expires_at):
            return False
        if action.action_category == "review_maintained_runbook":
            evidence_ids = [UUID(value) for value in proposal.evidence_ids_json]
            evidence = session.scalars(select(InvestigationEvidenceRecord).where(
                InvestigationEvidenceRecord.evidence_id.in_(evidence_ids))).all()
            maintained_refs = {row.provenance_json.get("source_ref") for row in evidence
                if row.evidence_class == "retrieved_guidance" and row.provenance_json}
            if action.parameters.get("runbook_ref") not in maintained_refs:
                return False
        return bool(approval.proposal_id == proposal.proposal_id and
            approval.proposal_version == proposal.proposal_version == action.proposal_version and
            hmac.compare_digest(approval.proposal_hash, action.proposal_hash) and
            hmac.compare_digest(expected, action.proposal_hash) and
            action.action_category == proposal.action_category and
            tuple(action.target_services) == tuple(proposal.target_services_json) and
            (action.action_category == "review_maintained_runbook" or
                dict(action.parameters) == dict(proposal.action_parameters_json or {})) and
            proposal.status == "approved")
