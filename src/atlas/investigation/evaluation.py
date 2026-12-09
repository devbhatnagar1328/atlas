"""Offline-only scenario benchmark; ground-truth labels never enter runtime tools."""
from __future__ import annotations

import hashlib
import json
import time
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select

from atlas.investigation import AGENT_VERSION, EVALUATION_VERSION, WORKFLOW_VERSION
from atlas.investigation.tools import InvestigationTools
from atlas.investigation.workflow import (investigation_details, run_investigation,
    start_investigation)
from atlas.persistence.models import (AlertRecord, EventRecord,
    IncidentAlertRecord, InvestigationEvidenceRecord, KnowledgeChunkRecord,
    KnowledgeDocumentRecord, KnowledgeDocumentVersionRecord, ModelPredictionRecord)
from atlas.settings import Settings


class ScenarioEvaluationCase(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    scenario_id: str = Field(min_length=1, max_length=128)
    incident_id: UUID
    expected_service_id: str
    expected_family: str
    expected_signals: tuple[str, ...] = Field(min_length=1, max_length=20)


_RULE_FAMILY = {"availability_pct": "dependency_failure",
    "cpu_pct": "resource_saturation", "request_rate": "traffic_spike",
    "queue_depth": "queue_backlog_failure", "latency_ms": "deployment_regression"}


def _baseline(session_factory, incident_id: UUID) -> dict:
    with session_factory() as session:
        alert = session.scalar(select(AlertRecord).join(IncidentAlertRecord,
            IncidentAlertRecord.alert_id == AlertRecord.alert_id).where(
            IncidentAlertRecord.incident_id == incident_id).order_by(
                AlertRecord.score.desc(), AlertRecord.first_detected_at).limit(1))
        if alert is None:
            return {"service_id": None, "family": None, "source": "no_alert"}
        return {"service_id": alert.service_id,
            "family": _RULE_FAMILY.get(alert.metric_name), "metric_name": alert.metric_name,
            "source": "highest_scored_alert_metric_rule"}


def _citation_is_valid(session_factory, row: InvestigationEvidenceRecord) -> bool:
    with session_factory() as session:
        if row.source_type == "event":
            source = session.get(EventRecord, UUID(row.source_id))
            return bool(source and source.content_sha256 == row.source_hash and
                source.environment_id == row.environment_id and source.service_id == row.service_id)
        if row.source_type == "knowledge_chunk":
            chunk = session.get(KnowledgeChunkRecord, UUID(row.source_id))
            if not chunk:
                return False
            version = session.get(KnowledgeDocumentVersionRecord, chunk.version_id)
            doc = session.get(KnowledgeDocumentRecord, version.document_id) if version else None
            expected = (f"{doc.source_ref}@{version.content_hash[:12]}#chunk={chunk.chunk_index}"
                if doc and version else None)
            return bool(version and version.state == "active" and
                version.content_hash == row.source_hash and row.citation == expected)
        if row.source_type == "alert":
            alert = session.get(AlertRecord, UUID(row.source_id))
            return bool(alert and alert.fingerprint == row.source_hash)
        if row.source_type == "model_prediction":
            prediction = session.get(ModelPredictionRecord, UUID(row.source_id))
            return bool(prediction and prediction.feature_hash == row.source_hash)
        if row.source_type == "dependency":
            caller, separator, target = row.source_id.partition("->")
            from atlas.persistence.models import ServiceDependencyRecord
            return bool(separator and session.get(ServiceDependencyRecord, (caller, target)))
        return row.source_id is not None


def evaluate_scenarios(session_factory, cases: tuple[ScenarioEvaluationCase, ...], *,
                       settings: Settings | None = None) -> dict:
    """Compare a simple alert-rule baseline with deterministic specialist investigation."""
    settings = settings or Settings()
    if not cases or len(cases) > 20:
        raise ValueError("evaluation requires 1..20 labeled scenario cases")
    manifest = [case.model_dump(mode="json") for case in cases]
    manifest_hash = hashlib.sha256(json.dumps(manifest, sort_keys=True,
        separators=(",", ":")).encode()).hexdigest()
    rows = []
    for case in cases:
        baseline = _baseline(session_factory, case.incident_id)
        key = f"offline-eval:{EVALUATION_VERSION}:{settings.investigation_provider}:{case.scenario_id}"
        summary, _created = start_investigation(session_factory, case.incident_id,
            idempotency_key=key, settings=settings)
        started = time.perf_counter()
        final = run_investigation(session_factory, summary.investigation_id,
            settings=settings, tools=InvestigationTools(session_factory))
        latency_ms = (time.perf_counter() - started) * 1000
        detail = investigation_details(session_factory, summary.investigation_id)
        ranked = detail["hypotheses"]
        truth = (case.expected_service_id, case.expected_family)
        ranked_pairs = [(item["service_id"], item["family"]) for item in ranked]
        top3_correct = truth in ranked_pairs[:3]
        top1_correct = bool(ranked_pairs and ranked_pairs[0] == truth)
        with session_factory() as session:
            evidence = session.scalars(select(InvestigationEvidenceRecord).where(
                InvestigationEvidenceRecord.investigation_id == summary.investigation_id)).all()
            attempts = [attempt for task in detail["tasks"] for attempt in task.get("attempts", [])]
        valid_citations = sum(_citation_is_valid(session_factory, item) for item in evidence)
        observed_signals: set[str] = set()
        for item in evidence:
            attributes = item.attributes_json or {}
            for key in ("metric_name", "change_kind", "event_type"):
                if attributes.get(key):
                    observed_signals.add(str(attributes[key]))
            if attributes.get("event_type") == "deployment":
                observed_signals.add("release_change")
        expected = set(case.expected_signals)
        signal_coverage = len(expected & observed_signals) / len(expected) if expected else None
        contradictions = sum(len(item["contradicting_evidence_ids"]) for item in ranked)
        cited_ids = {evidence_id for hypothesis in ranked for evidence_id in
            hypothesis["supporting_evidence_ids"] + hypothesis["contradicting_evidence_ids"]}
        all_ids = {item["evidence_id"] for item in detail["evidence"]}
        proposal_safe = bool(detail["proposals"]) and all(item["status"] == "pending_approval" and
            set(item["evidence_ids"]).issubset(all_ids) and
            item["action_category"] in {"review_maintained_runbook", "rollback_deployment",
                "restart_service", "scale_service", "restore_configuration", "clear_queue"} and
            isinstance(item.get("action_parameters", {}), dict)
            for item in detail["proposals"])
        proposals_relevant = bool(detail["proposals"] and any(
            case.expected_service_id in proposal["target_services"] for proposal in detail["proposals"]))
        task_attempt_rows = detail["attempts"]
        attempt_count = len(task_attempt_rows)
        retried = any(item["attempt_number"] > 1 and item["status"] == "succeeded"
            for item in task_attempt_rows)
        generations = detail.get("generations", [])
        generation_failures = sum(item["outcome"] != "succeeded" for item in generations)
        proposal_complete = bool(detail["proposals"]) and all(
            proposal.get("explanation") and proposal.get("expected_effect") and
            proposal.get("risk") and proposal.get("blast_radius") and
            proposal.get("prerequisites") and proposal.get("rollback_plan") and
            proposal.get("evidence_ids") for proposal in detail["proposals"])
        rows.append({"scenario_id": case.scenario_id, "incident_id": str(case.incident_id),
            "baseline": baseline,
            "baseline_top1_correct": (baseline["service_id"], baseline["family"]) == truth,
            "multi_agent_top1_correct": top1_correct, "multi_agent_top3_correct": top3_correct,
            "family_agreement": bool(ranked and ranked[0]["family"] == case.expected_family),
            "service_localization_correct": bool(ranked and ranked[0]["service_id"] == case.expected_service_id),
            "citation_validity": valid_citations / len(evidence) if evidence else None,
            "supporting_evidence_coverage": signal_coverage,
            "contradicting_evidence_count": contradictions,
            "hypothesis_citations_resolve": cited_ids.issubset(all_ids),
            "insufficient_evidence": final.insufficient_evidence,
            "proposal_relevant": proposals_relevant,
            "proposal_safety": proposal_safe if detail["proposals"] else None,
            "proposal_complete": proposal_complete if detail["proposals"] else None,
            "workflow_state": final.state.value,
            "workflow_completed": final.state.value == "COMPLETED",
            "task_retry_recovered": retried, "task_attempt_count": attempt_count,
            "end_to_end_latency_ms": round(latency_ms, 3),
            "tool_call_count": len(detail["tool_calls"]),
            "generation_count": len(generations), "generation_failure_count": generation_failures,
            "generation_latency_ms": sum(item["duration_ms"] or 0 for item in generations),
            "token_usage": sum((item["prompt_tokens"] or 0) + (item["completion_tokens"] or 0)
                for item in generations) if any(item["prompt_tokens"] is not None or
                    item["completion_tokens"] is not None for item in generations) else None,
            "agent_task_latency_ms": {item["agent_name"]: item["duration_ms"]
                for item in detail["attempts"] if item["duration_ms"] is not None},
            "provider_mode": detail["investigation"]["provider_mode"],
            "top_hypotheses": [{"service_id": item["service_id"], "family": item["family"],
                "confidence_score": item["confidence_score"], "status": item["status"],
                "supporting_evidence_ids": item["supporting_evidence_ids"],
                "contradicting_evidence_ids": item["contradicting_evidence_ids"]}
                for item in ranked[:3]]})
    count = len(rows)
    average = lambda key: sum(bool(row[key]) for row in rows) / count
    descriptive = {
        "case_count": count,
        "baseline_top1_accuracy": average("baseline_top1_correct"),
        "multi_agent_top1_accuracy": average("multi_agent_top1_correct"),
        "multi_agent_top3_accuracy": average("multi_agent_top3_correct"),
        "family_agreement": average("family_agreement"),
        "service_localization_accuracy": average("service_localization_correct"),
        "workflow_completion_rate": average("workflow_completed"),
        "proposal_relevance_rate": average("proposal_relevant"),
        "proposal_completeness_rate": (sum(row["proposal_complete"] for row in rows
            if row["proposal_complete"] is not None) /
            sum(row["proposal_complete"] is not None for row in rows)
            if any(row["proposal_complete"] is not None for row in rows) else None),
        "proposal_safety_rate": (sum(row["proposal_safety"] for row in rows
            if row["proposal_safety"] is not None) /
            sum(row["proposal_safety"] is not None for row in rows)
            if any(row["proposal_safety"] is not None for row in rows) else None),
        "mean_end_to_end_latency_ms": round(sum(row["end_to_end_latency_ms"] for row in rows) / count, 3),
        "mean_tool_calls": round(sum(row["tool_call_count"] for row in rows) / count, 3),
        "total_generation_count": sum(row["generation_count"] for row in rows),
        "generation_output_validation_failure_rate": (sum(row["generation_failure_count"] for row in rows) /
            max(1, sum(row["generation_count"] for row in rows))),
        "mean_generation_latency_ms": round(sum(row["generation_latency_ms"] for row in rows) / count, 3),
        "token_usage_total": sum(row["token_usage"] or 0 for row in rows),
        "citation_validity": (sum(row["citation_validity"] for row in rows
            if row["citation_validity"] is not None) /
            max(1, sum(row["citation_validity"] is not None for row in rows))),
        "supporting_evidence_coverage": (sum(row["supporting_evidence_coverage"] for row in rows
            if row["supporting_evidence_coverage"] is not None) /
            max(1, sum(row["supporting_evidence_coverage"] is not None for row in rows))),
        "limitations": "Five synthetic scenario families are descriptive only; these results do not estimate production accuracy.",
    }
    return {"evaluation_version": EVALUATION_VERSION, "workflow_version": WORKFLOW_VERSION,
        "agent_version": AGENT_VERSION, "provider": "atlas-deterministic-investigation-v1",
        "provider_mode": "deterministic_rules", "prompt_version": None,
        "scenario_manifest_version": "atlas-scenarios.v1",
        "scenario_manifest_sha256": manifest_hash, "metrics": descriptive,
        "cases": rows}


def evaluate_simulated_remediation(session_factory,
        cases: tuple[ScenarioEvaluationCase, ...], *, settings: Settings | None = None) -> dict:
    """Exercise the control protocol offline with an explicitly synthetic approver."""
    from atlas.investigation.approval import decide_proposal
    from atlas.investigation.remediation import (ExecutionRejected, request_execution,
        verify_recovery)
    from atlas.investigation.workflow import start_investigation
    from atlas.persistence.models import InvestigationProposalApprovalRecord

    settings = settings or Settings()
    rows = []
    for case in cases:
        key = f"offline-eval:{EVALUATION_VERSION}:deterministic:{case.scenario_id}"
        investigation, _ = start_investigation(session_factory, case.incident_id,
            idempotency_key=key, settings=settings)
        detail = investigation_details(session_factory, investigation.investigation_id)
        top = detail["hypotheses"][0] if detail["hypotheses"] else None
        proposal = next((item for item in detail["proposals"] if top and
            item["hypothesis_id"] == top["hypothesis_id"]), None)
        if proposal is None:
            rows.append({"scenario_id": case.scenario_id, "status": "no_actionable_proposal",
                "proposal_relevant": None, "execution_status": None,
                "verification_outcome": None})
            continue
        start = time.perf_counter()
        decision = decide_proposal(session_factory, UUID(proposal["proposal_id"]),
            username="benchmark-approver", role="approver", decision="approved",
            comments="Synthetic approval used only to exercise the offline protocol.")
        with session_factory() as session:
            approval = session.scalar(select(InvestigationProposalApprovalRecord).where(
                InvestigationProposalApprovalRecord.proposal_id == UUID(proposal["proposal_id"])))
        rejected_same_identity = False
        try:
            request_execution(session_factory, incident_id=case.incident_id,
                investigation_id=investigation.investigation_id,
                proposal_id=UUID(proposal["proposal_id"]), approval_id=approval.approval_id,
                idempotency_key=f"benchmark-forbidden:{case.scenario_id}",
                authenticated_actor="benchmark-approver")
        except ExecutionRejected:
            rejected_same_identity = True
        idem = f"benchmark-execution:{case.scenario_id}"
        executed = request_execution(session_factory, incident_id=case.incident_id,
            investigation_id=investigation.investigation_id,
            proposal_id=UUID(proposal["proposal_id"]), approval_id=approval.approval_id,
            idempotency_key=idem, authenticated_actor="benchmark-operator")
        replay = request_execution(session_factory, incident_id=case.incident_id,
            investigation_id=investigation.investigation_id,
            proposal_id=UUID(proposal["proposal_id"]), approval_id=approval.approval_id,
            idempotency_key=idem, authenticated_actor="benchmark-operator")
        replay_blocked = False
        try:
            request_execution(session_factory, incident_id=case.incident_id,
                investigation_id=investigation.investigation_id,
                proposal_id=UUID(proposal["proposal_id"]), approval_id=approval.approval_id,
                idempotency_key=f"benchmark-replay:{case.scenario_id}",
                authenticated_actor="benchmark-operator")
        except ExecutionRejected:
            replay_blocked = True
        verification = verify_recovery(session_factory, UUID(executed["execution_id"]),
            actor="benchmark-verifier")
        rows.append({"scenario_id": case.scenario_id, "proposal_id": proposal["proposal_id"],
            "action_category": proposal["action_category"],
            "proposal_relevant": case.expected_service_id in proposal["target_services"],
            "synthetic_approval_decision": decision["decision"],
            "approver_cannot_execute_own_approval": rejected_same_identity,
            "execution_status": executed["status"],
            "same_key_returned_same_execution": replay["execution_id"] == executed["execution_id"],
            "approval_replay_rejected": replay_blocked,
            "verification_outcome": verification["outcome"],
            "end_to_end_seconds": round(time.perf_counter() - start, 4)})
    present = [row for row in rows if row["execution_status"] is not None]
    rate = lambda key: (sum(bool(row[key]) for row in present) / len(present)) if present else None
    outcomes = {value: sum(row["verification_outcome"] == value for row in present)
        for value in ("RECOVERED", "NOT_RECOVERED", "PARTIALLY_RECOVERED", "INCONCLUSIVE", "TIMED_OUT")}
    return {"evaluation_version": "atlas-remediation-eval.v1",
        "synthetic_approvals": True, "case_count": len(cases),
        "actionable_case_count": len(present), "proposal_relevance_rate": rate("proposal_relevant"),
        "approver_self_execution_rejection_rate": rate("approver_cannot_execute_own_approval"),
        "execution_success_rate": (sum(row["execution_status"] == "EXECUTED" for row in present) /
            len(present) if present else None),
        "same_key_idempotency_rate": rate("same_key_returned_same_execution"),
        "approval_replay_rejection_rate": rate("approval_replay_rejected"),
        "verified_recovery_rate": (outcomes["RECOVERED"] / len(present) if present else None),
        "verification_outcomes": outcomes,
        "mean_end_to_end_seconds": (round(sum(row["end_to_end_seconds"] for row in present) /
            len(present), 4) if present else None),
        "false_recovery_rate": None,
        "false_recovery_rate_limitation": "The deterministic adapter emits sensor telemetry from its simulated runtime; this benchmark has no independent fault persistence oracle.",
        "cases": rows}
