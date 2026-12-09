"""Database-backed supervisor, lease queue, retry policy, and result persistence."""
from __future__ import annotations

import hashlib
import json
import logging
import random
import socket
import time
from dataclasses import replace
from concurrent.futures import FIRST_COMPLETED, Future, ThreadPoolExecutor, wait
from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5
from opentelemetry import trace

from sqlalchemy import func, select

from atlas.investigation import AGENT_VERSION, WORKFLOW_VERSION
from atlas.investigation.agents import run_specialist
from atlas.investigation.contracts import (AgentName, AgentResult, EvidenceDraft,
    HypothesisDraft, InvestigationSummary, ProposalDraft, TaskState,
    VerificationPlanDraft, WorkflowAgentResult, WorkflowState)
from atlas.investigation.provider import (DeterministicProvider, InvestigationProvider,
    configured_provider)
from atlas.investigation.approval import proposal_hash
from atlas.investigation.tools import InvestigationTools
from atlas.metrics import investigation_metrics
from atlas.persistence.models import (IncidentRecord, InvestigationAuditRecord,
    InvestigationEvidenceRecord, InvestigationHypothesisEvidenceRecord,
    InvestigationGenerationRecord, InvestigationHypothesisRecord, InvestigationProposalRecord,
    InvestigationRecord, InvestigationTaskAttemptRecord, InvestigationTaskRecord,
    InvestigationToolCallRecord, InvestigationVerificationPlanRecord, utc_now)
from atlas.settings import Settings
from atlas.telemetry import traced

logger = logging.getLogger("atlas.investigation.supervisor")
SPECIALISTS = (AgentName.TELEMETRY, AgentName.DEPENDENCY, AgentName.KNOWLEDGE)
ALL_AGENTS = (*SPECIALISTS, AgentName.SYNTHESIS, AgentName.REMEDIATION, AgentName.VERIFICATION)
TERMINAL_STATES = {WorkflowState.COMPLETED.value, WorkflowState.FAILED.value,
    WorkflowState.CANCELLED.value}
TRANSITIONS = {
    "CREATED": {"TRIAGING", "FAILED", "CANCELLED"},
    "TRIAGING": {"INVESTIGATING", "FAILED", "CANCELLED"},
    "INVESTIGATING": {"SYNTHESIZING", "WAITING_RETRY", "PARTIALLY_FAILED", "FAILED", "CANCELLED"},
    "SYNTHESIZING": {"RECOMMENDING", "WAITING_RETRY", "PARTIALLY_FAILED", "FAILED", "CANCELLED"},
    "RECOMMENDING": {"COMPLETED", "WAITING_RETRY", "PARTIALLY_FAILED", "FAILED", "CANCELLED"},
    "WAITING_RETRY": {"INVESTIGATING", "SYNTHESIZING", "RECOMMENDING", "PARTIALLY_FAILED", "FAILED", "CANCELLED"},
    "PARTIALLY_FAILED": {"WAITING_RETRY", "CANCELLED"},
    "COMPLETED": set(), "FAILED": set(), "CANCELLED": set(),
}


class InvestigationError(ValueError):
    pass


def _stable(namespace: str) -> UUID:
    return uuid5(NAMESPACE_URL, "atlas:investigation:" + namespace)


def _summary(row: InvestigationRecord) -> InvestigationSummary:
    return InvestigationSummary(investigation_id=row.investigation_id,
        incident_id=row.incident_id, state=WorkflowState(row.state),
        workflow_version=row.workflow_version, provider_mode=row.provider_mode,
        summary=row.summary, insufficient_evidence=row.insufficient_evidence,
        created_at=row.created_at, updated_at=row.updated_at,
        deadline_at=row.deadline_at, completed_at=row.completed_at)


def _audit(session, row: InvestigationRecord, new_state: str, actor: str, reason: str) -> None:
    old = row.state
    if new_state not in TRANSITIONS.get(old, set()):
        raise InvestigationError(f"invalid workflow transition {old} -> {new_state}")
    now = utc_now()
    row.state = new_state
    row.updated_at = now
    if new_state in TERMINAL_STATES:
        row.completed_at = now
    session.add(InvestigationAuditRecord(audit_id=uuid4(),
        investigation_id=row.investigation_id, from_state=old, to_state=new_state,
        actor=actor[:128], reason=reason[:500], occurred_at=now))
    investigation_metrics.increment("atlas_investigations_state_transitions_total")
    logger.info("investigation_state_transition", extra={"investigation_id": str(row.investigation_id),
        "incident_id": str(row.incident_id), "from_state": old, "to_state": new_state,
        "actor": actor})


def start_investigation(session_factory, incident_id: UUID, *, idempotency_key: str,
                        settings: Settings | None = None) -> tuple[InvestigationSummary, bool]:
    settings = settings or Settings()
    if not 1 <= len(idempotency_key) <= 128 or any(ord(char) < 32 for char in idempotency_key):
        raise InvestigationError("idempotency key must contain 1..128 printable characters")
    now = utc_now()
    inv_id = _stable(f"{incident_id}:{idempotency_key}")
    ollama_mode = settings.investigation_provider == "ollama"
    task_timeout = max(settings.investigation_task_timeout_seconds,
        settings.ollama_timeout_seconds * (settings.ollama_max_retries + 1) + 5
        ) if ollama_mode else settings.investigation_task_timeout_seconds
    deadline_seconds = max(settings.investigation_deadline_seconds,
        min(600, (task_timeout + 5) * len(ALL_AGENTS))) if ollama_mode else settings.investigation_deadline_seconds
    with session_factory() as session, session.begin():
        existing = session.scalar(select(InvestigationRecord).where(
            InvestigationRecord.incident_id == incident_id,
            InvestigationRecord.idempotency_key == idempotency_key))
        if existing:
            return _summary(existing), False
        incident = session.get(IncidentRecord, incident_id)
        if incident is None:
            raise LookupError("incident not found")
        if incident.status not in {"OPEN", "TRIAGED", "INVESTIGATING", "REVIEW_REQUIRED"}:
            raise InvestigationError("incident is not eligible for investigation in its current lifecycle state")
        configured_mode = "ollama_local" if ollama_mode else DeterministicProvider.mode
        provider_config = {"provider": "ollama" if configured_mode == "ollama_local" else "deterministic",
            "model": settings.ollama_model if configured_mode == "ollama_local" else None}
        row = InvestigationRecord(investigation_id=inv_id, incident_id=incident_id,
            idempotency_key=idempotency_key, state=WorkflowState.CREATED.value,
            workflow_version=WORKFLOW_VERSION,
            provider_mode=configured_mode, created_at=now, updated_at=now,
            deadline_at=now + timedelta(seconds=deadline_seconds),
            insufficient_evidence=False, result_json={"provider_config": provider_config})
        session.add(row)
        session.flush()
        for agent in ALL_AGENTS:
            session.add(InvestigationTaskRecord(task_id=_stable(f"{inv_id}:{agent.value}:primary"),
                investigation_id=inv_id, agent_name=agent.value, task_key="primary",
                status=TaskState.PENDING.value, attempt_count=0,
                max_attempts=settings.investigation_max_attempts,
                timeout_seconds=task_timeout,
                available_at=now, updated_at=now))
        session.add(InvestigationAuditRecord(audit_id=uuid4(),
            investigation_id=inv_id, from_state=None, to_state=WorkflowState.CREATED.value,
            actor="api_or_cli", reason="Investigation accepted; specialist tasks persisted.",
            occurred_at=now))
        investigation_metrics.increment("atlas_investigations_created_total")
    with session_factory() as session:
        return _summary(session.get(InvestigationRecord, inv_id)), True


def get_investigation(session_factory, investigation_id: UUID) -> InvestigationSummary:
    with session_factory() as session:
        row = session.get(InvestigationRecord, investigation_id)
        if row is None:
            raise LookupError("investigation not found")
        return _summary(row)


def _recover_expired(session, investigation: InvestigationRecord, now: datetime) -> int:
    tasks = session.scalars(select(InvestigationTaskRecord).where(
        InvestigationTaskRecord.investigation_id == investigation.investigation_id,
        InvestigationTaskRecord.status == TaskState.RUNNING.value,
        InvestigationTaskRecord.lease_until < now).with_for_update(skip_locked=True)).all()
    recovered = 0
    for task in tasks:
        attempt = session.scalar(select(InvestigationTaskAttemptRecord).where(
            InvestigationTaskAttemptRecord.task_id == task.task_id,
            InvestigationTaskAttemptRecord.attempt_number == task.attempt_count))
        if attempt and attempt.status == "running":
            attempt.status = "timed_out"
            attempt.completed_at = now
            attempt.error_type = "LeaseExpired"
        task.status = TaskState.RETRY_WAIT.value if task.attempt_count < task.max_attempts else TaskState.FAILED.value
        task.available_at = now
        task.lease_owner = task.lease_token = task.lease_until = None
        task.last_error_type = "LeaseExpired"
        task.updated_at = now
        recovered += 1
    if recovered:
        investigation_metrics.increment("atlas_investigation_recovered_tasks_total", recovered)
    return recovered


def _claim_tasks(session_factory, investigation_id: UUID, agent_names: tuple[AgentName, ...],
                 owner: str, now: datetime, provider_id: str) -> list[tuple[UUID, UUID, int, int]]:
    claimed = []
    with session_factory() as session, session.begin():
        names = [item.value for item in agent_names]
        tasks = session.scalars(select(InvestigationTaskRecord).where(
            InvestigationTaskRecord.investigation_id == investigation_id,
            InvestigationTaskRecord.agent_name.in_(names),
            InvestigationTaskRecord.status.in_((TaskState.PENDING.value, TaskState.RETRY_WAIT.value)),
            InvestigationTaskRecord.available_at <= now,
            InvestigationTaskRecord.attempt_count < InvestigationTaskRecord.max_attempts
        ).order_by(InvestigationTaskRecord.agent_name).limit(3)
            .with_for_update(skip_locked=True)).all()
        for task in tasks:
            task.attempt_count += 1
            task.status = TaskState.RUNNING.value
            task.lease_owner = owner
            task.lease_token = uuid4()
            task.lease_until = now + timedelta(seconds=task.timeout_seconds + 5)
            task.updated_at = now
            attempt = InvestigationTaskAttemptRecord(attempt_id=uuid4(),
                task_id=task.task_id, attempt_number=task.attempt_count,
                status="running", started_at=now, provider=provider_id,
                tool_call_count=0)
            session.add(attempt)
            claimed.append((task.task_id, task.lease_token, task.attempt_count, task.timeout_seconds))
    return claimed


def _specialist_result(tools: InvestigationTools, investigation_id: UUID,
                       incident_id: UUID, task_id: UUID, agent: AgentName) -> dict:
    result = run_specialist(agent, tools, investigation_id, incident_id, task_id)
    return result.model_dump(mode="json")


def _phase_output(session_factory, investigation_id: UUID, agent: AgentName,
                  tools: InvestigationTools, provider: InvestigationProvider) -> dict:
    task_id = _stable(f"{investigation_id}:{agent.value}:primary")
    started = utc_now()
    tools.bind_task(investigation_id, task_id, agent.value)
    with session_factory() as session:
        inv = session.get(InvestigationRecord, investigation_id)
        if inv is None:
            raise LookupError("investigation not found")
        incident_id = inv.incident_id
        specialist_tasks = session.scalars(select(InvestigationTaskRecord).where(
            InvestigationTaskRecord.investigation_id == investigation_id,
            InvestigationTaskRecord.agent_name.in_([item.value for item in SPECIALISTS]),
            InvestigationTaskRecord.status == TaskState.SUCCEEDED.value)).all()
        failed_specialists = session.scalars(select(InvestigationTaskRecord.agent_name).where(
            InvestigationTaskRecord.investigation_id == investigation_id,
            InvestigationTaskRecord.agent_name.in_([item.value for item in SPECIALISTS]),
            InvestigationTaskRecord.status == TaskState.FAILED.value)).all()
        findings: list[AgentFinding] = []
        for task in specialist_tasks:
            try:
                result = AgentResult.model_validate(task.result_json)
                findings.extend(result.findings)
            except Exception as exc:
                raise InvestigationError("stored specialist output failed contract validation") from exc
        evidence_rows = session.scalars(select(InvestigationEvidenceRecord).where(
            InvestigationEvidenceRecord.investigation_id == investigation_id)).all()
        evidence_map = {row.evidence_id: row for row in evidence_rows}
        hypotheses = session.scalars(select(InvestigationHypothesisRecord).where(
            InvestigationHypothesisRecord.investigation_id == investigation_id)
            .order_by(InvestigationHypothesisRecord.ranking)).all()

    def typed_output(**payload) -> dict:
        generation_metadata = dict(getattr(provider, "last_generation", {}))
        if hasattr(provider, "generation_history"):
            generation_metadata["attempts"] = list(provider.generation_history)
        return WorkflowAgentResult(investigation_id=investigation_id,
            incident_id=incident_id, agent_name=agent, agent_version=AGENT_VERSION,
            task_id=task_id, execution_status="succeeded", started_at=started,
            completed_at=utc_now(), provider=provider.provider_id,
            provider_mode=provider.mode, tool_call_count=0,
            generation_metadata=generation_metadata,
            **payload).model_dump(mode="json")

    if agent == AgentName.SYNTHESIS:
        drafts = provider.hypotheses(tuple(findings))
        if not drafts:
            raise InvestigationError("synthesizer returned no hypotheses")
        missing = sorted(set(failed_specialists))
        if missing:
            adjusted = []
            for draft in drafts:
                score = max(0., draft.confidence_score - .15 * len(missing))
                status = "supported" if draft.status.value == "supported" and score >= .50 else "inconclusive"
                adjusted.append(HypothesisDraft.model_validate({**draft.model_dump(mode="json"),
                    "confidence_score": score, "status": status,
                    "missing_information": list(draft.missing_information) +
                        [f"Specialist evidence is missing from {name}." for name in missing]}))
            drafts = tuple(adjusted)
        return typed_output(findings=tuple(findings),
            evidence_references=tuple(sorted({evidence_id for item in findings
                for evidence_id in item.evidence_ids}, key=str)),
            uncertainty=tuple(f"Specialist evidence is missing from {name}." for name in missing),
            hypotheses=tuple(drafts),
            insufficient_evidence=not any(item.status.value == "supported" for item in drafts),
            missing_specialists=tuple(missing))
    evidence_ids = tuple(row.evidence_id for row in evidence_rows)
    supported_hypotheses = []
    for row in hypotheses:
        if row.status == "supported":
            links = _hypothesis_links(session_factory, row.hypothesis_id)
            guidance = tuple(evidence_id for evidence_id, evidence_row in evidence_map.items()
                if evidence_row.evidence_class == "retrieved_guidance" and
                (evidence_row.service_id is None or evidence_row.service_id == row.suspected_service_id))
            supported_hypotheses.append((row, links, guidance))
    if agent == AgentName.REMEDIATION:
        proposals = []
        for row, links, guidance in supported_hypotheses[:3]:
            draft = _hypothesis_draft_from_row(row, links)
            hypothesis_evidence = tuple(link.evidence_id for link in links)
            guidance_facts = tuple({"evidence_id": str(evidence_id),
                "summary": evidence_map[evidence_id].summary,
                "source_hash": evidence_map[evidence_id].source_hash,
                "citation": evidence_map[evidence_id].citation,
                "source_ref": (evidence_map[evidence_id].provenance_json or {}).get("source_ref")}
                for evidence_id in guidance if evidence_id in evidence_map)
            proposal = provider.proposal(draft,
                tuple(dict.fromkeys((*hypothesis_evidence, *guidance))), guidance, guidance_facts)
            if proposal:
                proposals.append(proposal.model_dump(mode="json"))
        return typed_output(evidence_references=evidence_ids,
            proposals=tuple(ProposalDraft.model_validate(item) for item in proposals))
    if agent == AgentName.VERIFICATION:
        plans = []
        for row, links, _guidance in supported_hypotheses[:3]:
            draft = _hypothesis_draft_from_row(row, links)
            plan = provider.verification_plan(draft, tuple(findings))
            if plan:
                plans.append(plan.model_dump(mode="json"))
        return typed_output(evidence_references=evidence_ids,
            verification_plans=tuple(VerificationPlanDraft.model_validate(item) for item in plans))
    raise ValueError(f"unknown workflow task {agent}")


def _hypothesis_links(session_factory, hypothesis_id: UUID):
    from atlas.persistence.models import InvestigationHypothesisEvidenceRecord
    with session_factory() as session:
        return session.scalars(select(InvestigationHypothesisEvidenceRecord).where(
            InvestigationHypothesisEvidenceRecord.hypothesis_id == hypothesis_id)).all()


def _hypothesis_draft_from_row(row, links) -> HypothesisDraft:
    supporting = tuple(link.evidence_id for link in links
        if getattr(link, "relation", "supports") == "supports")
    contradicting = tuple(link.evidence_id for link in links
        if getattr(link, "relation", "supports") == "contradicts")
    return HypothesisDraft(hypothesis_key=row.hypothesis_key, title=row.title,
        explanation=row.explanation, suspected_service_id=row.suspected_service_id,
        candidate_incident_family=row.candidate_incident_family,
        confidence_score=row.confidence_score,
        confidence_interpretation=row.confidence_interpretation,
        causal_reasoning=row.causal_reasoning,
        assumptions=tuple(row.assumptions_json or ()),
        missing_information=tuple(row.missing_information_json or ()),
        supporting_evidence_ids=supporting, contradicting_evidence_ids=contradicting,
        ranking=row.ranking, status=row.status)


def _store_result(session_factory, *, investigation_id: UUID, task_id: UUID,
                  lease_token: UUID, attempt_number: int, result: dict,
                  evidence: tuple[EvidenceDraft, ...] = (), tools: InvestigationTools | None = None) -> bool:
    now = utc_now()
    # Validate every source before the atomic result transaction. A forged or stale
    # reference fails the task rather than becoming accepted investigation evidence.
    with session_factory() as session:
        task = session.get(InvestigationTaskRecord, task_id)
        if not task or task.lease_token != lease_token or task.status != TaskState.RUNNING.value:
            return False
        investigation = session.get(InvestigationRecord, investigation_id)
        if not investigation:
            return False
        incident_id = investigation.incident_id
    if evidence and tools:
        for item in evidence:
            if not tools.validate_source(investigation_id, incident_id, item):
                raise InvestigationError("evidence source provenance failed validation")
    with session_factory() as session:
        attempt_row = session.scalar(select(InvestigationTaskAttemptRecord).where(
            InvestigationTaskAttemptRecord.task_id == task_id,
            InvestigationTaskAttemptRecord.attempt_number == attempt_number))
        tool_count = int(session.scalar(select(func.count()).select_from(
            InvestigationToolCallRecord).where(
                InvestigationToolCallRecord.task_id == task_id,
                InvestigationToolCallRecord.occurred_at >= attempt_row.started_at)) or 0) if attempt_row else 0
    if "evidence" in result:
        try:
            agent_result = AgentResult.model_validate(result)
            result = agent_result.model_copy(update={"tool_call_count": tool_count}).model_dump(mode="json")
        except Exception:
            pass
    else:
        workflow_result = WorkflowAgentResult.model_validate(result)
        result = workflow_result.model_copy(update={"tool_call_count": tool_count}).model_dump(mode="json")
    with session_factory() as session, session.begin():
        task = session.get(InvestigationTaskRecord, task_id)
        if not task or task.lease_token != lease_token or task.status != TaskState.RUNNING.value:
            return False
        investigation = session.get(InvestigationRecord, investigation_id)
        if not investigation or investigation.state == WorkflowState.CANCELLED.value:
            return False
        if evidence:
            for item in evidence:
                prior = session.get(InvestigationEvidenceRecord, item.evidence_id)
                if prior:
                    if prior.investigation_id != investigation_id or prior.incident_id != incident_id:
                        raise InvestigationError("evidence ID is already bound to another incident")
                    continue
                session.add(InvestigationEvidenceRecord(evidence_id=item.evidence_id,
                    investigation_id=investigation_id, incident_id=incident_id, task_id=task_id,
                    source_type=item.source_type.value, source_id=item.source_id,
                    source_hash=item.source_hash, source_version=item.source_version,
                    service_id=item.service_id, environment_id=item.environment_id,
                    observed_at=item.observed_at, window_start=item.window_start,
                    window_end=item.window_end, summary=item.summary,
                    finding_supported=item.finding_supported, evidence_class=item.evidence_class.value,
                    finding_key=item.finding_key, attributes_json=item.attributes,
                    provenance_json=item.provenance, citation=item.citation))
        if "hypotheses" in result:
            _persist_hypotheses(session, investigation, result["hypotheses"])
            investigation.insufficient_evidence = bool(result.get("insufficient_evidence"))
            investigation.summary = ("Insufficient evidence to support a root-cause hypothesis."
                if investigation.insufficient_evidence else
                "Investigation produced ranked, evidence-linked root-cause hypotheses.")
        if "proposals" in result:
            _persist_proposals(session, investigation_id, result["proposals"])
        if "verification_plans" in result:
            _persist_plans(session, investigation_id, result["verification_plans"])
        _persist_generation_rows(session, investigation_id, incident_id, task_id,
            task.agent_name, result.get("generation_metadata") or {}, fallback_started=attempt_row.started_at if attempt_row else now)
        task.result_json = result
        task.status = TaskState.SUCCEEDED.value
        task.lease_owner = task.lease_token = task.lease_until = None
        task.updated_at = now
        attempt = session.scalar(select(InvestigationTaskAttemptRecord).where(
            InvestigationTaskAttemptRecord.task_id == task_id,
            InvestigationTaskAttemptRecord.attempt_number == attempt_number))
        if attempt:
            attempt.status = "succeeded"
            attempt.completed_at = now
            attempt.duration_ms = max(0., (now - attempt.started_at).total_seconds() * 1000)
            attempt.result_json = result
            attempt.tool_call_count = tool_count
    return True


def _persist_generation_rows(session, investigation_id: UUID, incident_id: UUID,
        task_id: UUID, agent_name: str, metadata: dict, *, fallback_started: datetime) -> None:
    events = metadata.get("attempts") or ([metadata] if metadata.get("provider") else [])
    for event in events:
        if not event.get("provider"):
            continue
        try:
            started = datetime.fromisoformat(event["started_at"]) if event.get("started_at") else fallback_started
        except (TypeError, ValueError):
            started = fallback_started
        session.add(InvestigationGenerationRecord(generation_id=uuid4(),
            investigation_id=investigation_id, incident_id=incident_id, task_id=task_id,
            agent_name=agent_name, provider=event["provider"], model_name=event.get("model"),
            model_version=event.get("model_version"),
            prompt_version=event.get("prompt_version", "unknown"),
            generation_purpose=event.get("purpose", agent_name), started_at=started,
            duration_ms=event.get("duration_ms"), prompt_tokens=event.get("prompt_tokens"),
            completion_tokens=event.get("completion_tokens"),
            outcome="succeeded" if event.get("outcome") == "succeeded" else "failed",
            error_code=event.get("error_code"), response_hash=event.get("response_hash")))


def _persist_hypotheses(session, investigation: InvestigationRecord, values: list[dict]) -> None:
    valid_ids = set(session.scalars(select(InvestigationEvidenceRecord.evidence_id).where(
        InvestigationEvidenceRecord.investigation_id == investigation.investigation_id,
        InvestigationEvidenceRecord.incident_id == investigation.incident_id)).all())
    for raw in values[:10]:
        draft = HypothesisDraft.model_validate(raw)
        refs = set(draft.supporting_evidence_ids + draft.contradicting_evidence_ids)
        if not refs.issubset(valid_ids):
            raise InvestigationError("hypothesis cites evidence outside its investigation")
        hypothesis_id = _stable(f"{investigation.investigation_id}:hypothesis:{draft.hypothesis_key}")
        row = session.get(InvestigationHypothesisRecord, hypothesis_id)
        if row is None:
            row = InvestigationHypothesisRecord(hypothesis_id=hypothesis_id,
                investigation_id=investigation.investigation_id, incident_id=investigation.incident_id,
                hypothesis_key=draft.hypothesis_key, title=draft.title,
                explanation=draft.explanation, suspected_service_id=draft.suspected_service_id,
                candidate_incident_family=draft.candidate_incident_family,
                confidence_score=draft.confidence_score,
                confidence_interpretation=draft.confidence_interpretation,
                causal_reasoning=draft.causal_reasoning, assumptions_json=list(draft.assumptions),
                missing_information_json=list(draft.missing_information),
                ranking=draft.ranking, status=draft.status.value)
            session.add(row)
        else:
            row.ranking, row.status = draft.ranking, draft.status.value
            row.confidence_score, row.causal_reasoning = draft.confidence_score, draft.causal_reasoning
        session.flush()
        session.query(InvestigationHypothesisEvidenceRecord).filter_by(hypothesis_id=hypothesis_id).delete()
        for evidence_id in draft.supporting_evidence_ids:
            session.add(InvestigationHypothesisEvidenceRecord(hypothesis_id=hypothesis_id,
                evidence_id=evidence_id, relation="supports"))
        for evidence_id in draft.contradicting_evidence_ids:
            session.add(InvestigationHypothesisEvidenceRecord(hypothesis_id=hypothesis_id,
                evidence_id=evidence_id, relation="contradicts"))


def _persist_proposals(session, investigation_id: UUID, values: list[dict]) -> None:
    rows = {row.hypothesis_key: row for row in session.scalars(select(
        InvestigationHypothesisRecord).where(
            InvestigationHypothesisRecord.investigation_id == investigation_id))}
    evidence_ids = set(session.scalars(select(InvestigationEvidenceRecord.evidence_id).where(
        InvestigationEvidenceRecord.investigation_id == investigation_id)).all())
    for raw in values[:5]:
        from atlas.investigation.contracts import ProposalDraft
        draft = ProposalDraft.model_validate(raw)
        hypothesis = rows.get(draft.hypothesis_key)
        if not hypothesis or hypothesis.status != "supported":
            raise InvestigationError("proposal references an unsupported hypothesis")
        if not set(draft.evidence_ids).issubset(evidence_ids):
            raise InvestigationError("proposal cites evidence outside its investigation")
        proposal_id = _stable(f"{investigation_id}:proposal:{draft.hypothesis_key}")
        if session.get(InvestigationProposalRecord, proposal_id):
            continue
        proposal = InvestigationProposalRecord(proposal_id=proposal_id,
            investigation_id=investigation_id, hypothesis_id=hypothesis.hypothesis_id,
            target_services_json=list(draft.target_services), action_category=draft.action_category,
            action_parameters_json=draft.action_parameters,
            explanation=draft.explanation, expected_effect=draft.expected_effect,
            risk=draft.risk, blast_radius=draft.blast_radius,
            prerequisites_json=list(draft.prerequisites), rollback_plan=draft.rollback_plan,
            evidence_ids_json=[str(item) for item in draft.evidence_ids],
            supporting_evidence_ids_json=[str(item) for item in draft.supporting_evidence_ids],
            contradicting_evidence_ids_json=[str(item) for item in draft.contradicting_evidence_ids],
            confidence_score=draft.confidence_score, limitations_json=list(draft.limitations),
            proposal_version=1, content_hash="", status="pending_approval",
            created_at=utc_now(), expires_at=utc_now() + timedelta(days=30))
        proposal.content_hash = proposal_hash(proposal)
        session.add(proposal)


def _persist_plans(session, investigation_id: UUID, values: list[dict]) -> None:
    hypotheses = {row.hypothesis_key: row for row in session.scalars(select(
        InvestigationHypothesisRecord).where(
            InvestigationHypothesisRecord.investigation_id == investigation_id))}
    proposals = {row.hypothesis_id: row for row in session.scalars(select(
        InvestigationProposalRecord).where(
            InvestigationProposalRecord.investigation_id == investigation_id))}
    for raw in values[:5]:
        from atlas.investigation.contracts import VerificationPlanDraft
        draft = VerificationPlanDraft.model_validate(raw)
        hypothesis = hypotheses.get(draft.hypothesis_key)
        if not hypothesis or hypothesis.status != "supported":
            raise InvestigationError("verification plan references an unsupported hypothesis")
        proposal = proposals.get(hypothesis.hypothesis_id)
        plan_id = _stable(f"{investigation_id}:verification:{draft.hypothesis_key}")
        if session.get(InvestigationVerificationPlanRecord, plan_id):
            continue
        session.add(InvestigationVerificationPlanRecord(plan_id=plan_id,
            investigation_id=investigation_id, hypothesis_id=hypothesis.hypothesis_id,
            proposal_id=proposal.proposal_id if proposal else None,
            target_services_json=list(draft.target_services), signals_json=list(draft.signals),
            expected_conditions_json=list(draft.expected_conditions),
            observation_seconds=draft.observation_seconds,
            minimum_samples=draft.minimum_samples,
            max_telemetry_age_seconds=draft.max_telemetry_age_seconds,
            consecutive_healthy_windows=draft.consecutive_healthy_windows,
            timeout_seconds=draft.timeout_seconds,
            failure_conditions_json=list(draft.failure_conditions),
            status="planned_not_executed"))


def _record_failure(session_factory, investigation_id: UUID, task_id: UUID,
                    lease_token: UUID, attempt_number: int, error_type: str,
                    started_at: datetime, *, retry_base: float, retry_max: float,
                    max_attempts: int, generation_metadata: dict | None = None) -> bool:
    now = utc_now()
    with session_factory() as session, session.begin():
        task = session.get(InvestigationTaskRecord, task_id)
        if not task or task.status != TaskState.RUNNING.value or task.lease_token != lease_token:
            return False
        investigation = session.get(InvestigationRecord, investigation_id)
        attempt = session.scalar(select(InvestigationTaskAttemptRecord).where(
            InvestigationTaskAttemptRecord.task_id == task_id,
            InvestigationTaskAttemptRecord.attempt_number == attempt_number))
        timed_out = error_type == "TaskTimeout"
        retryable = attempt_number < min(max_attempts, task.max_attempts)
        if retryable:
            delay = min(retry_max, retry_base * (2 ** max(0, attempt_number - 1)))
            delay *= random.uniform(.75, 1.25) if delay else 0
            task.status = TaskState.RETRY_WAIT.value
            task.available_at = now + timedelta(seconds=delay)
            attempt_status = "timed_out" if timed_out else "retry_wait"
            investigation_metrics.increment("atlas_investigation_retries_total")
        else:
            task.status = TaskState.FAILED.value
            attempt_status = "timed_out" if timed_out else "failed"
        task.last_error_type = error_type[:128]
        task.lease_owner = task.lease_token = task.lease_until = None
        task.updated_at = now
        if attempt:
            attempt.status = attempt_status
            attempt.error_type = error_type[:128]
            attempt.completed_at = now
            attempt.duration_ms = max(0., (now - attempt.started_at).total_seconds() * 1000)
        _persist_generation_rows(session, investigation_id, investigation.incident_id,
            task_id, task.agent_name, generation_metadata or {},
            fallback_started=attempt.started_at if attempt else now)
        investigation_metrics.increment("atlas_investigation_timeouts_total" if timed_out
            else "atlas_investigation_task_errors_total")
        logger.warning("investigation_task_attempt_failed", extra={"investigation_id": str(investigation_id),
            "task_id": str(task_id), "agent_name": task.agent_name, "attempt": attempt_number,
            "error_type": error_type, "will_retry": retryable})
    return True


def _execute_claimed_inner(session_factory, tools: InvestigationTools,
                     provider: InvestigationProvider, investigation_id: UUID,
                     claim, started_at: datetime) -> dict:
    task_id, lease_token, attempt_number, _timeout = claim
    if hasattr(provider, "begin_task"):
        provider.begin_task()
    with session_factory() as session:
        task = session.get(InvestigationTaskRecord, task_id)
        agent = AgentName(task.agent_name)
        incident_id = session.get(InvestigationRecord, investigation_id).incident_id
    if agent in SPECIALISTS:
        result = run_specialist(agent, tools, investigation_id, incident_id, task_id)
        if hasattr(provider, "enrich_specialist"):
            result = provider.enrich_specialist(result)
        value = result.model_dump(mode="json")
        result_model = AgentResult.model_validate(value)
        return {"result": value, "evidence": result_model.evidence, "task_id": task_id,
            "lease_token": lease_token, "attempt": attempt_number}
    value = _phase_output(session_factory, investigation_id, agent, tools, provider)
    value.update({"investigation_id": str(investigation_id), "incident_id": str(incident_id),
        "task_id": str(task_id), "execution_status": "succeeded",
        "uncertainty": [], "error_type": None})
    return {"result": value, "evidence": (), "task_id": task_id,
        "lease_token": lease_token, "attempt": attempt_number}


def _execute_claimed(session_factory, tools: InvestigationTools,
                     provider: InvestigationProvider, investigation_id: UUID,
                     claim, started_at: datetime) -> dict:
    try:
        return _execute_claimed_inner(session_factory, tools, provider,
            investigation_id, claim, started_at)
    except Exception as exc:
        try:
            metadata = dict(getattr(provider, "last_generation", {}))
            if hasattr(provider, "generation_history"):
                metadata["attempts"] = list(provider.generation_history)
            setattr(exc, "generation_metadata", metadata)
        except Exception:
            pass
        raise


def _run_parallel_phase(session_factory, tools: InvestigationTools,
                        provider: InvestigationProvider, investigation_id: UUID,
                        agents: tuple[AgentName, ...], settings: Settings,
                        deadline: datetime) -> None:
    owner = f"{socket.gethostname()}:{uuid4().hex[:12]}"
    claims = _claim_tasks(session_factory, investigation_id, agents, owner, utc_now(), provider.provider_id)
    if not claims:
        return
    bind = getattr(session_factory, "kw", {}).get("bind")
    if bind is not None and bind.dialect.name == "sqlite":
        # SQLite test fallback shares a StaticPool connection; execute/persist
        # each task before starting the next to avoid overlapping transactions.
        for claim in claims:
            started = time.monotonic()
            try:
                output = _execute_claimed(session_factory, tools, provider,
                    investigation_id, claim, utc_now())
                with session_factory() as session:
                    task_row = session.get(InvestigationTaskRecord, output["task_id"])
                    tools.bind_task(investigation_id, output["task_id"],
                        task_row.agent_name if task_row else "unknown")
                if time.monotonic() - started > claim[3] or utc_now() >= deadline:
                    raise TimeoutError("task deadline exceeded")
                stored = _store_result(session_factory, investigation_id=investigation_id,
                    task_id=output["task_id"], lease_token=output["lease_token"],
                    attempt_number=output["attempt"], result=output["result"],
                    evidence=output["evidence"], tools=tools)
                if stored:
                    investigation_metrics.increment("atlas_investigation_tasks_succeeded_total")
            except Exception as exc:
                _record_failure(session_factory, investigation_id, claim[0], claim[1],
                    claim[2], "TaskTimeout" if isinstance(exc, TimeoutError) else
                    getattr(exc, "code", type(exc).__name__),
                    utc_now(), retry_base=settings.investigation_retry_base_seconds,
                    retry_max=settings.investigation_retry_max_seconds,
                    max_attempts=settings.investigation_max_attempts,
                    generation_metadata=getattr(exc, "generation_metadata", {}))
        return
    executor = ThreadPoolExecutor(max_workers=min(settings.investigation_max_parallel_agents,
        len(claims)), thread_name_prefix="atlas-agent")
    futures: dict[Future, tuple] = {}
    submitted: dict[Future, float] = {}
    for claim in claims:
        future = executor.submit(_execute_claimed, session_factory, tools, provider,
            investigation_id, claim, utc_now())
        futures[future] = claim
        submitted[future] = time.monotonic()
    remaining = set(futures)
    try:
        while remaining:
            now_mono = time.monotonic()
            overall_left = max(0., (deadline - utc_now()).total_seconds())
            if overall_left <= 0:
                ready, expired = set(), set(remaining)
            else:
                until_timeout = min(max(0., futures[future][3] - (now_mono - submitted[future]))
                    for future in remaining)
                timeout = min(until_timeout, overall_left)
                ready, _ = wait(remaining, timeout=timeout, return_when=FIRST_COMPLETED)
                now_mono = time.monotonic()
                expired = {future for future in remaining
                    if now_mono - submitted[future] >= futures[future][3]}
                if overall_left <= timeout and not ready:
                    expired = set(remaining)
            for future in ready:
                remaining.discard(future)
                claim = futures[future]
                try:
                    output = future.result()
                    with session_factory() as session:
                        task_row = session.get(InvestigationTaskRecord, output["task_id"])
                        tools.bind_task(investigation_id, output["task_id"],
                            task_row.agent_name if task_row else "unknown")
                    stored = _store_result(session_factory,
                        investigation_id=investigation_id, task_id=output["task_id"],
                        lease_token=output["lease_token"], attempt_number=output["attempt"],
                        result=output["result"], evidence=output["evidence"], tools=tools)
                    if stored:
                        investigation_metrics.increment("atlas_investigation_tasks_succeeded_total")
                except Exception as exc:
                    _record_failure(session_factory, investigation_id, claim[0], claim[1],
                        claim[2], getattr(exc, "code", type(exc).__name__), utc_now(),
                        retry_base=settings.investigation_retry_base_seconds,
                        retry_max=settings.investigation_retry_max_seconds,
                        max_attempts=settings.investigation_max_attempts,
                        generation_metadata=getattr(exc, "generation_metadata", {}))
            for future in expired - ready:
                remaining.discard(future)
                claim = futures[future]
                future.cancel()
                _record_failure(session_factory, investigation_id, claim[0], claim[1],
                    claim[2], "TaskTimeout", utc_now(),
                    retry_base=settings.investigation_retry_base_seconds,
                    retry_max=settings.investigation_retry_max_seconds,
                    max_attempts=settings.investigation_max_attempts)
    finally:
        executor.shutdown(wait=False, cancel_futures=True)


def _task_states(session, investigation_id: UUID, agents: tuple[AgentName, ...]) -> dict[str, str]:
    rows = session.scalars(select(InvestigationTaskRecord).where(
        InvestigationTaskRecord.investigation_id == investigation_id,
        InvestigationTaskRecord.agent_name.in_([agent.value for agent in agents]))).all()
    return {row.agent_name: row.status for row in rows}


def _set_waiting(session_factory, investigation_id: UUID, current_state: str) -> None:
    with session_factory() as session, session.begin():
        row = session.get(InvestigationRecord, investigation_id)
        if row and row.state != WorkflowState.CANCELLED.value and row.state != WorkflowState.WAITING_RETRY.value:
            row.result_json = {**(row.result_json or {}), "resume_phase": current_state}
            _audit(session, row, WorkflowState.WAITING_RETRY.value, "supervisor",
                "At least one task is waiting for its bounded retry schedule.")


@traced("investigation.run", "atlas.investigation")
def run_investigation(session_factory, investigation_id: UUID, *,
                      settings: Settings | None = None,
                      tools: InvestigationTools | None = None,
                      provider: InvestigationProvider | None = None) -> InvestigationSummary:
    """Run available workflow phases once; due retries are handled on the next worker pass."""
    trace.get_current_span().set_attribute("atlas.investigation_id", str(investigation_id))
    settings = settings or Settings()
    if provider is None:
        with session_factory() as provider_session:
            stored = provider_session.get(InvestigationRecord, investigation_id)
            if stored and stored.provider_mode == "ollama_local":
                provider_config = (stored.result_json or {}).get("provider_config", {})
                settings = replace(settings, investigation_provider="ollama",
                    ollama_model=provider_config.get("model", settings.ollama_model))
            else:
                settings = replace(settings, investigation_provider="deterministic")
        provider = configured_provider(settings)
    tools = tools or InvestigationTools(session_factory)
    # SQLite is a unit-test fallback whose StaticPool shares one connection;
    # PostgreSQL uses the configured bounded parallel dispatch.
    bind = getattr(session_factory, "kw", {}).get("bind")
    if bind is not None and bind.dialect.name == "sqlite" and settings.investigation_max_parallel_agents > 1:
        settings = replace(settings, investigation_max_parallel_agents=1)
    started = time.perf_counter()
    with session_factory() as session, session.begin():
        investigation = session.get(InvestigationRecord, investigation_id)
        if investigation is None:
            raise LookupError("investigation not found")
        _recover_expired(session, investigation, utc_now())
        if investigation.state in TERMINAL_STATES:
            return _summary(investigation)
        if utc_now() >= investigation.deadline_at:
            for task in session.scalars(select(InvestigationTaskRecord).where(
                    InvestigationTaskRecord.investigation_id == investigation_id,
                    InvestigationTaskRecord.status.in_((TaskState.PENDING.value,
                        TaskState.RETRY_WAIT.value))).with_for_update()).all():
                task.status = TaskState.CANCELLED.value
            _audit(session, investigation, WorkflowState.FAILED.value, "supervisor",
                "Overall investigation deadline expired.")
            investigation_metrics.increment("atlas_investigations_failed_total")
            return _summary(investigation)
        if investigation.state == WorkflowState.CREATED.value:
            _audit(session, investigation, WorkflowState.TRIAGING.value, "supervisor",
                "Validate incident eligibility and durable specialist task plan.")
            incident = session.get(IncidentRecord, investigation.incident_id)
            if not incident or incident.status not in {"OPEN", "TRIAGED", "INVESTIGATING", "REVIEW_REQUIRED"}:
                _audit(session, investigation, WorkflowState.FAILED.value, "supervisor",
                    "Incident is absent or no longer eligible.")
                return _summary(investigation)
            _audit(session, investigation, WorkflowState.INVESTIGATING.value, "supervisor",
                "Telemetry, dependency, and knowledge tasks are ready for bounded dispatch.")
        elif investigation.state == WorkflowState.WAITING_RETRY.value:
            resume = (investigation.result_json or {}).get("resume_phase", WorkflowState.INVESTIGATING.value)
            _audit(session, investigation, str(resume), "supervisor",
                "Resume workflow from durable retry state.")
        current_state = investigation.state
        deadline = investigation.deadline_at

    current = get_investigation(session_factory, investigation_id)
    phase = current.state.value
    if phase == WorkflowState.INVESTIGATING.value:
        _run_parallel_phase(session_factory, tools, provider, investigation_id,
            SPECIALISTS, settings, deadline)
        with session_factory() as session:
            states = _task_states(session, investigation_id, SPECIALISTS)
        if any(state in {TaskState.PENDING.value, TaskState.RUNNING.value,
                         TaskState.RETRY_WAIT.value} for state in states.values()):
            _set_waiting(session_factory, investigation_id, WorkflowState.INVESTIGATING.value)
            return get_investigation(session_factory, investigation_id)
        with session_factory() as session, session.begin():
            investigation = session.get(InvestigationRecord, investigation_id)
            if investigation.state == WorkflowState.INVESTIGATING.value:
                _audit(session, investigation, WorkflowState.SYNTHESIZING.value, "supervisor",
                    "Specialists succeeded or recorded explicit terminal failures.")
        phase = WorkflowState.SYNTHESIZING.value

    if phase == WorkflowState.SYNTHESIZING.value:
        _run_parallel_phase(session_factory, tools, provider, investigation_id,
            (AgentName.SYNTHESIS,), settings, deadline)
        with session_factory() as session:
            states = _task_states(session, investigation_id, (AgentName.SYNTHESIS,))
            task = session.scalar(select(InvestigationTaskRecord).where(
                InvestigationTaskRecord.investigation_id == investigation_id,
                InvestigationTaskRecord.agent_name == AgentName.SYNTHESIS.value))
        if states.get(AgentName.SYNTHESIS.value) in {TaskState.RETRY_WAIT.value, TaskState.RUNNING.value}:
            _set_waiting(session_factory, investigation_id, WorkflowState.SYNTHESIZING.value)
            return get_investigation(session_factory, investigation_id)
        if task and task.status == TaskState.FAILED.value:
            with session_factory() as session, session.begin():
                investigation = session.get(InvestigationRecord, investigation_id)
                investigation.insufficient_evidence = True
                investigation.summary = "Insufficient evidence: structured synthesis did not pass bounded validation."
                _audit(session, investigation, WorkflowState.PARTIALLY_FAILED.value,
                    "supervisor", "Root-cause synthesis exhausted bounded retries; no unvalidated result was persisted.")
            return get_investigation(session_factory, investigation_id)
        with session_factory() as session, session.begin():
            investigation = session.get(InvestigationRecord, investigation_id)
            if investigation.insufficient_evidence:
                for agent in (AgentName.REMEDIATION, AgentName.VERIFICATION):
                    task = session.scalar(select(InvestigationTaskRecord).where(
                        InvestigationTaskRecord.investigation_id == investigation_id,
                        InvestigationTaskRecord.agent_name == agent.value))
                    if task and task.status == TaskState.PENDING.value:
                        task.status = TaskState.SKIPPED.value
                _audit(session, investigation, WorkflowState.RECOMMENDING.value, "supervisor",
                    "Downstream planning tasks skipped because evidence is insufficient.")
            else:
                _audit(session, investigation, WorkflowState.RECOMMENDING.value, "supervisor",
                    "Sufficient evidence exists for advisory planning.")
        phase = WorkflowState.RECOMMENDING.value

    if phase == WorkflowState.RECOMMENDING.value:
        with session_factory() as session:
            investigation = session.get(InvestigationRecord, investigation_id)
            insufficient = investigation.insufficient_evidence
        if not insufficient:
            _run_parallel_phase(session_factory, tools, provider, investigation_id,
                (AgentName.REMEDIATION, AgentName.VERIFICATION), settings, deadline)
        with session_factory() as session:
            states = _task_states(session, investigation_id,
                (AgentName.REMEDIATION, AgentName.VERIFICATION))
        if any(state in {TaskState.PENDING.value, TaskState.RUNNING.value,
                         TaskState.RETRY_WAIT.value} for state in states.values()):
            _set_waiting(session_factory, investigation_id, WorkflowState.RECOMMENDING.value)
            return get_investigation(session_factory, investigation_id)
        failed_specialists = False
        with session_factory() as session, session.begin():
            investigation = session.get(InvestigationRecord, investigation_id)
            specialist_states = _task_states(session, investigation_id, SPECIALISTS)
            downstream_states = _task_states(session, investigation_id,
                (AgentName.REMEDIATION, AgentName.VERIFICATION))
            failed_specialists = (TaskState.FAILED.value in specialist_states.values() or
                TaskState.FAILED.value in downstream_states.values())
            target = WorkflowState.PARTIALLY_FAILED.value if failed_specialists else WorkflowState.COMPLETED.value
            _audit(session, investigation, target, "supervisor",
                "Workflow complete with recorded partial failures." if failed_specialists
                else "All required workflow phases reached a persisted outcome.")
            investigation_metrics.increment("atlas_investigations_completed_total" if not failed_specialists
                else "atlas_investigations_partial_total")
        investigation_metrics.observe("atlas_investigation_duration_ms",
            (time.perf_counter() - started) * 1000)
    return get_investigation(session_factory, investigation_id)


def retry_investigation(session_factory, investigation_id: UUID, *,
                        task_id: UUID | None = None) -> int:
    now = utc_now()
    with session_factory() as session, session.begin():
        investigation = session.get(InvestigationRecord, investigation_id)
        if not investigation:
            raise LookupError("investigation not found")
        if investigation.state not in {WorkflowState.WAITING_RETRY.value,
                                       WorkflowState.PARTIALLY_FAILED.value}:
            raise InvestigationError("investigation has no retryable task")
        statement = select(InvestigationTaskRecord).where(
            InvestigationTaskRecord.investigation_id == investigation_id,
            InvestigationTaskRecord.status == TaskState.RETRY_WAIT.value,
            InvestigationTaskRecord.attempt_count < InvestigationTaskRecord.max_attempts)
        if task_id:
            statement = statement.where(InvestigationTaskRecord.task_id == task_id)
        rows = session.scalars(statement.with_for_update()).all()
        if not rows:
            raise InvestigationError("no failed task is eligible for another bounded attempt")
        for row in rows:
            row.available_at = now
            row.updated_at = now
        resume = (investigation.result_json or {}).get("resume_phase", WorkflowState.INVESTIGATING.value)
        if investigation.state != WorkflowState.WAITING_RETRY.value:
            _audit(session, investigation, WorkflowState.WAITING_RETRY.value, "operator",
                "An eligible retry was requested; task remains durable and immediately claimable.")
        else:
            session.add(InvestigationAuditRecord(audit_id=uuid4(),
                investigation_id=investigation_id, from_state=investigation.state,
                to_state=investigation.state, actor="operator",
                reason="Retry scheduled immediately by operator.", occurred_at=now))
        investigation.result_json = {**(investigation.result_json or {}), "resume_phase": resume}
        return len(rows)


def cancel_investigation(session_factory, investigation_id: UUID, *, actor: str = "operator") -> InvestigationSummary:
    with session_factory() as session, session.begin():
        investigation = session.get(InvestigationRecord, investigation_id)
        if not investigation:
            raise LookupError("investigation not found")
        for task in session.scalars(select(InvestigationTaskRecord).where(
                InvestigationTaskRecord.investigation_id == investigation_id,
                InvestigationTaskRecord.status.in_((TaskState.PENDING.value, TaskState.RETRY_WAIT.value,
                    TaskState.RUNNING.value))).with_for_update()).all():
            task.status = TaskState.CANCELLED.value
            task.lease_owner = task.lease_token = task.lease_until = None
            task.updated_at = utc_now()
        if investigation.state != WorkflowState.CANCELLED.value:
            _audit(session, investigation, WorkflowState.CANCELLED.value, actor,
                "Cancellation requested; pending and leased tasks were fenced.")
        return _summary(investigation)


def investigation_details(session_factory, investigation_id: UUID) -> dict:
    from atlas.investigation.contracts import InvestigationSummary
    with session_factory() as session:
        row = session.get(InvestigationRecord, investigation_id)
        if not row:
            raise LookupError("investigation not found")
        tasks = session.scalars(select(InvestigationTaskRecord).where(
            InvestigationTaskRecord.investigation_id == investigation_id)
            .order_by(InvestigationTaskRecord.agent_name)).all()
        attempts = session.execute(select(InvestigationTaskAttemptRecord,
            InvestigationTaskRecord.agent_name).join(InvestigationTaskRecord).where(
            InvestigationTaskRecord.investigation_id == investigation_id)
            .order_by(InvestigationTaskRecord.agent_name,
                InvestigationTaskAttemptRecord.attempt_number)).all()
        evidence = session.scalars(select(InvestigationEvidenceRecord).where(
            InvestigationEvidenceRecord.investigation_id == investigation_id)
            .order_by(InvestigationEvidenceRecord.observed_at)).all()
        hypotheses = session.scalars(select(InvestigationHypothesisRecord).where(
            InvestigationHypothesisRecord.investigation_id == investigation_id)
            .order_by(InvestigationHypothesisRecord.ranking)).all()
        links = session.scalars(select(InvestigationHypothesisEvidenceRecord).join(
            InvestigationHypothesisRecord).where(
            InvestigationHypothesisRecord.investigation_id == investigation_id)).all()
        proposals = session.scalars(select(InvestigationProposalRecord).where(
            InvestigationProposalRecord.investigation_id == investigation_id)).all()
        plans = session.scalars(select(InvestigationVerificationPlanRecord).where(
            InvestigationVerificationPlanRecord.investigation_id == investigation_id)).all()
        calls = session.scalars(select(InvestigationToolCallRecord).where(
            InvestigationToolCallRecord.investigation_id == investigation_id)).all()
        generations = session.scalars(select(InvestigationGenerationRecord).where(
            InvestigationGenerationRecord.investigation_id == investigation_id
        ).order_by(InvestigationGenerationRecord.started_at)).all()
        audit = session.scalars(select(InvestigationAuditRecord).where(
            InvestigationAuditRecord.investigation_id == investigation_id)
            .order_by(InvestigationAuditRecord.occurred_at)).all()
        return {"investigation": _summary(row).model_dump(mode="json"),
            "tasks": [{"task_id": str(task.task_id), "agent_name": task.agent_name,
                "status": task.status, "attempt_count": task.attempt_count,
                "max_attempts": task.max_attempts, "last_error_type": task.last_error_type,
                "result": task.result_json} for task in tasks],
            "attempts": [{"task_id": str(attempt.task_id), "agent_name": agent,
                "attempt_number": attempt.attempt_number, "status": attempt.status,
                "started_at": attempt.started_at.isoformat(),
                "completed_at": attempt.completed_at.isoformat() if attempt.completed_at else None,
                "duration_ms": attempt.duration_ms, "provider": attempt.provider,
                "tool_call_count": attempt.tool_call_count, "error_type": attempt.error_type}
                for attempt, agent in attempts],
            "evidence": [{"evidence_id": str(item.evidence_id),
                "source_type": item.source_type, "source_id": item.source_id,
                "source_hash": item.source_hash, "source_version": item.source_version,
                "service_id": item.service_id, "environment_id": item.environment_id,
                "observed_at": item.observed_at.isoformat() if item.observed_at else None,
                "summary": item.summary, "finding_supported": item.finding_supported,
                "evidence_class": item.evidence_class, "citation": item.citation,
                "provenance": item.provenance_json, "attributes": item.attributes_json}
                for item in evidence],
            "hypotheses": [{"hypothesis_id": str(item.hypothesis_id),
                "title": item.title, "explanation": item.explanation,
                "service_id": item.suspected_service_id, "family": item.candidate_incident_family,
                "confidence_score": item.confidence_score,
                "confidence_interpretation": item.confidence_interpretation,
                "causal_reasoning": item.causal_reasoning, "assumptions": item.assumptions_json,
                "missing_information": item.missing_information_json, "ranking": item.ranking,
                "status": item.status,
                "supporting_evidence_ids": [str(link.evidence_id) for link in links
                    if link.hypothesis_id == item.hypothesis_id and link.relation == "supports"],
                "contradicting_evidence_ids": [str(link.evidence_id) for link in links
                    if link.hypothesis_id == item.hypothesis_id and link.relation == "contradicts"]}
                for item in hypotheses],
            "proposals": [{"proposal_id": str(item.proposal_id),
                "hypothesis_id": str(item.hypothesis_id), "target_services": item.target_services_json,
                "action_category": item.action_category, "action_parameters": item.action_parameters_json,
                "explanation": item.explanation,
                "expected_effect": item.expected_effect, "risk": item.risk,
                "blast_radius": item.blast_radius, "prerequisites": item.prerequisites_json,
                "rollback_plan": item.rollback_plan, "evidence_ids": item.evidence_ids_json,
                "supporting_evidence_ids": item.supporting_evidence_ids_json,
                "contradicting_evidence_ids": item.contradicting_evidence_ids_json,
                "proposal_version": item.proposal_version, "content_hash": item.content_hash,
                "confidence_score": item.confidence_score, "limitations": item.limitations_json,
                "status": item.status} for item in proposals],
            "verification_plans": [{"plan_id": str(item.plan_id),
                "hypothesis_id": str(item.hypothesis_id), "proposal_id": str(item.proposal_id) if item.proposal_id else None,
                "target_services": item.target_services_json, "signals": item.signals_json,
                "expected_conditions": item.expected_conditions_json,
                "observation_seconds": item.observation_seconds,
                "minimum_samples": item.minimum_samples,
                "max_telemetry_age_seconds": item.max_telemetry_age_seconds,
                "consecutive_healthy_windows": item.consecutive_healthy_windows,
                "timeout_seconds": item.timeout_seconds,
                "failure_conditions": item.failure_conditions_json, "status": item.status} for item in plans],
            "tool_calls": [{"agent_name": item.agent_name, "tool_name": item.tool_name,
                "status": item.status, "result_count": item.result_count,
                "duration_ms": item.duration_ms, "occurred_at": item.occurred_at.isoformat()}
                for item in calls],
            "generations": [{"generation_id": str(item.generation_id),
                "task_id": str(item.task_id), "agent_name": item.agent_name,
                "provider": item.provider, "model_name": item.model_name,
                "model_version": item.model_version, "prompt_version": item.prompt_version,
                "purpose": item.generation_purpose, "duration_ms": item.duration_ms,
                "prompt_tokens": item.prompt_tokens, "completion_tokens": item.completion_tokens,
                "outcome": item.outcome, "error_code": item.error_code,
                "response_hash": item.response_hash} for item in generations],
            "audit": [{"from_state": item.from_state, "to_state": item.to_state,
                "actor": item.actor, "reason": item.reason, "occurred_at": item.occurred_at.isoformat()}
                for item in audit]}


def _persist_results_and_evidence(session_factory, investigation_id: UUID,
                                  task_id: UUID, lease_token: UUID,
                                  attempt: int, raw: dict, tools: InvestigationTools) -> bool:
    result = AgentResult.model_validate(raw)
    return _store_result(session_factory, investigation_id=investigation_id,
        task_id=task_id, lease_token=lease_token, attempt_number=attempt,
        result=result.model_dump(mode="json"), evidence=result.evidence, tools=tools)


def process_investigation(session_factory, investigation_id: UUID, *,
                          settings: Settings | None = None,
                          tools: InvestigationTools | None = None,
                          provider: InvestigationProvider | None = None) -> InvestigationSummary:
    """Compatibility alias emphasizing one bounded worker pass."""
    return run_investigation(session_factory, investigation_id, settings=settings,
        tools=tools, provider=provider)


def process_ready_investigations(session_factory, *, limit: int = 10,
                                 settings: Settings | None = None,
                                 tools: InvestigationTools | None = None,
                                 provider: InvestigationProvider | None = None) -> list[InvestigationSummary]:
    if not 1 <= limit <= 25:
        raise ValueError("worker batch limit must be between 1 and 25")
    settings = settings or Settings()
    with session_factory() as session:
        ids = session.scalars(select(InvestigationRecord.investigation_id).where(
            InvestigationRecord.state.in_((WorkflowState.CREATED.value,
                WorkflowState.INVESTIGATING.value, WorkflowState.SYNTHESIZING.value,
                WorkflowState.RECOMMENDING.value, WorkflowState.WAITING_RETRY.value)),
            InvestigationRecord.deadline_at > utc_now()).order_by(
                InvestigationRecord.created_at).limit(limit)).all()
    return [run_investigation(session_factory, item, settings=settings,
        tools=tools, provider=provider) for item in ids]


def task_queue_depth(session_factory) -> int:
    with session_factory() as session:
        return int(session.scalar(select(func.count()).select_from(InvestigationTaskRecord)
            .where(InvestigationTaskRecord.status.in_((TaskState.PENDING.value,
                TaskState.RETRY_WAIT.value)))) or 0)
