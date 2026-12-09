"""Approval-bound simulated remediation and telemetry-only recovery verification."""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import time
from datetime import timedelta
from uuid import UUID, uuid4, uuid5, NAMESPACE_URL

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from opentelemetry import trace

from atlas.detection import InvalidTransition, transition_incident
from atlas.domain import EventEnvelope, EventType, TelemetryEvent
from atlas.investigation.approval import proposal_hash
from atlas.investigation.contracts import RemediationActionRequest
from atlas.metrics import investigation_metrics
from atlas.persistence.models import (
    AlertRecord, IncidentRecord, InvestigationProposalApprovalRecord,
    InvestigationProposalRecord, InvestigationRecord, InvestigationVerificationPlanRecord,
    RecoveryVerificationAuditRecord,
    RecoveryVerificationRecord, RemediationExecutionAttemptRecord,
    RemediationExecutionAuditRecord, RemediationExecutionRecord,
    ServiceRecord, SimulatedServiceStateRecord, SimulatorActionReceiptRecord,
    EventRecord, utc_now,
)
from atlas.persistence.models import ExecutionRejectionAuditRecord
from atlas.persistence.repository import ingest_events
from atlas.simulator import BASELINES
from atlas.telemetry import traced

logger = logging.getLogger("atlas.remediation")

EXECUTION_STATES = {"PENDING", "VALIDATING", "APPROVED_FOR_EXECUTION", "EXECUTING",
    "EXECUTED", "REJECTED", "FAILED", "TIMED_OUT", "CANCELLED",
    "PARTIALLY_COMPLETED", "UNCERTAIN"}
TERMINAL = {"EXECUTED", "REJECTED", "FAILED", "TIMED_OUT", "CANCELLED",
    "PARTIALLY_COMPLETED", "UNCERTAIN"}
VERIFIER_VERSION = "fresh-telemetry-v1"
EXECUTION_INTENT_TIMEOUT = timedelta(minutes=15)
METRIC_LIMITS = {"availability_pct": ("min", 99.0), "error_rate": ("max", .03),
    "latency_ms": ("max", 750.0), "cpu_pct": ("max", 95.0),
    "queue_depth": ("max", 30.0)}
UNITS = {"availability_pct": "percent", "cpu_pct": "percent", "error_rate": "ratio",
    "latency_ms": "ms", "queue_depth": "items", "request_rate": "requests_per_second"}


class ExecutionRejected(ValueError):
    pass


def _hash(value: dict) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
        default=str).encode()).hexdigest()


def _audit(session, execution_id, old, new, actor, reason, now):
    session.add(RemediationExecutionAuditRecord(audit_id=uuid4(), execution_id=execution_id,
        from_status=old, to_status=new, actor=actor, reason=reason, occurred_at=now))
    row = session.get(RemediationExecutionRecord, execution_id)
    logger.info("remediation_execution_transition", extra={
        "execution_id": str(execution_id),
        "incident_id": str(row.incident_id) if row else None,
        "investigation_id": str(row.investigation_id) if row else None,
        "proposal_id": str(row.proposal_id) if row else None,
        "approval_id": str(row.approval_id) if row else None,
        "from_status": old, "to_status": new, "actor": actor, "reason": reason[:200]})
    investigation_metrics.increment("atlas_execution_state_transitions_total")


def _snapshot(proposal, approval_id: UUID) -> dict:
    risk = {"rollback_deployment": "high", "scale_service": "moderate",
        "restart_service": "moderate", "restore_configuration": "high",
        "clear_queue": "moderate"}.get(proposal.action_category, "critical")
    return {"action_category": proposal.action_category,
        "target_services": list(proposal.target_services_json),
        "parameters": dict(proposal.action_parameters_json or {}),
        "preconditions": list(proposal.prerequisites_json), "expected_effect": proposal.expected_effect,
        "risk_classification": risk, "rollback_metadata": proposal.rollback_plan,
        "approval_id": str(approval_id), "proposal_id": str(proposal.proposal_id),
        "proposal_version": proposal.proposal_version, "proposal_hash": proposal.content_hash}


def _validate_bound_action(session, *, incident_id: UUID, investigation_id: UUID,
        proposal_id: UUID, approval_id: UUID, actor: str) -> tuple[InvestigationProposalRecord, RemediationActionRequest]:
    proposal = session.scalar(select(InvestigationProposalRecord).where(
        InvestigationProposalRecord.proposal_id == proposal_id).with_for_update())
    approval = session.scalar(select(InvestigationProposalApprovalRecord).where(
        InvestigationProposalApprovalRecord.approval_id == approval_id).with_for_update())
    investigation = session.get(InvestigationRecord, investigation_id)
    if not proposal or not approval or not investigation:
        raise ExecutionRejected("proposal, approval, or investigation does not exist")
    incident = session.get(IncidentRecord, incident_id)
    if not incident or investigation.incident_id != incident_id or approval.incident_id != incident_id:
        raise ExecutionRejected("incident and investigation references do not match the approval")
    if approval.proposal_id != proposal_id or approval.investigation_id != investigation_id:
        raise ExecutionRejected("approval is bound to a different proposal or investigation")
    if approval.decision != "approved" or proposal.status != "approved":
        raise ExecutionRejected("proposal does not have a current approved decision")
    if approval.revoked_at is not None:
        raise ExecutionRejected("approval has been revoked")
    if proposal.expires_at is not None and utc_now() >= proposal.expires_at:
        raise ExecutionRejected("proposal approval has expired")
    if approval.approver_identity == actor:
        # Separation of duties: execution needs an independently authenticated actor.
        raise ExecutionRejected("the approving identity cannot execute its own approval")
    context = approval.authorization_context_json or {}
    if context.get("mechanism") != "local_pbkdf2_basic" or context.get("role") not in {"approver", "admin"}:
        raise ExecutionRejected("approval was not issued by an authorized local approver")
    canonical = proposal_hash(proposal)
    if not hmac.compare_digest(canonical, proposal.content_hash) or not hmac.compare_digest(canonical, approval.proposal_hash):
        raise ExecutionRejected("proposal content no longer matches the approved immutable hash")
    if approval.proposal_version != proposal.proposal_version:
        raise ExecutionRejected("proposal version does not match approval")
    action = RemediationActionRequest(**_snapshot(proposal, approval_id),
        idempotency_key="validation-only")
    if not set(action.target_services).issubset(set(proposal.target_services_json)):
        raise ExecutionRejected("action target is outside the approved proposal")
    if len(action.target_services) != 1:
        raise ExecutionRejected("simulator actions require exactly one approved target service")
    if action.action_category not in {"rollback_deployment", "restart_service", "scale_service", "restore_configuration", "clear_queue"}:
        raise ExecutionRejected("action category is not executable by the simulator adapter")
    if proposal.action_category != action.action_category or dict(proposal.action_parameters_json or {}) != action.parameters:
        raise ExecutionRejected("action parameters differ from the approved proposal")
    if session.get(ServiceRecord, action.target_services[0]) is None:
        raise ExecutionRejected("target service is not in the service catalog")
    return proposal, action


def _simulator_apply(session_factory, execution_id: UUID, snapshot: dict, action_hash: str) -> dict:
    """Narrow idempotent adapter. It exposes no simulator internals or external controls."""
    category = snapshot["action_category"]
    service_id = snapshot["target_services"][0]
    params = snapshot["parameters"]
    with session_factory() as session, session.begin():
        existing = session.get(SimulatorActionReceiptRecord, execution_id)
        if existing:
            if not hmac.compare_digest(existing.action_hash, action_hash):
                raise ExecutionRejected("simulator execution ID was reused with a different action")
            return dict(existing.result_json)
        state = session.scalar(select(SimulatedServiceStateRecord).where(
            SimulatedServiceStateRecord.service_id == service_id).with_for_update())
        if state is None:
            state = SimulatedServiceStateRecord(service_id=service_id,
                deployment_version="v2.0", configuration_id="config-current", replicas=1,
                restart_generation=0, queue_depth=12.0, updated_at=utc_now())
            session.add(state)
            session.flush()
        before = {"deployment_version": state.deployment_version,
            "configuration_id": state.configuration_id,
            "restart_generation": state.restart_generation, "replicas": state.replicas,
            "queue_depth": state.queue_depth}
        if category == "rollback_deployment":
            if params.get("target_version") != "known-good":
                raise ExecutionRejected("rollback target is not a catalogued known-good version")
            state.deployment_version = "v1.0"
        elif category == "restart_service":
            state.restart_generation += 1
        elif category == "scale_service":
            replicas = params.get("replicas")
            if not isinstance(replicas, int) or not 1 <= replicas <= 8:
                raise ExecutionRejected("simulator replica count must be from 1 to 8")
            state.replicas = replicas
        elif category == "restore_configuration":
            if params.get("configuration_id") != "known-good":
                raise ExecutionRejected("configuration is not in the simulator's maintained catalog")
            state.configuration_id = "config-known-good"
        elif category == "clear_queue":
            if state.queue_depth <= 0:
                raise ExecutionRejected("queue clear precondition failed: target has no backlog")
            state.queue_depth = 0.0
        else:
            raise ExecutionRejected("unsupported simulator operation")
        state.last_execution_id = execution_id
        state.updated_at = utc_now()
        after = {"deployment_version": state.deployment_version,
            "configuration_id": state.configuration_id,
            "restart_generation": state.restart_generation, "replicas": state.replicas,
            "queue_depth": state.queue_depth}
        result = {"status": "applied", "service_id": service_id,
            "before": before, "after": after, "applied_at": state.updated_at.isoformat(),
            "telemetry_event_ids": []}
        session.add(SimulatorActionReceiptRecord(execution_id=execution_id,
            action_hash=action_hash, result_json=result, applied_at=state.updated_at))
        return result


def _emit_recovery_telemetry(session_factory, execution_id: UUID, incident_id: UUID,
        environment_id: str, service_id: str, action_snapshot: dict,
        applied_at: str) -> list[str]:
    """Model sensor readings after an allowlisted action from persisted pre-action telemetry."""
    from atlas.settings import Settings
    baseline = BASELINES.get(service_id)
    if baseline is None:
        raise ExecutionRejected("target service does not have a simulator telemetry profile")
    from datetime import datetime
    start = datetime.fromisoformat(applied_at)
    correlation = uuid5(NAMESPACE_URL, f"atlas:execution:{execution_id}")
    events = []
    metrics = ("availability_pct", "error_rate", "latency_ms", "cpu_pct", "queue_depth")
    values = dict(baseline)
    with session_factory() as session:
        recent = session.scalars(select(EventRecord).where(
            EventRecord.environment_id == environment_id,
            EventRecord.service_id == service_id, EventRecord.event_type == "telemetry",
            EventRecord.occurred_at < start,
            EventRecord.telemetry_metric_name.in_(metrics)
        ).order_by(EventRecord.occurred_at.desc()).limit(60)).all()
    observed = {}
    for row in recent:
        observed.setdefault(row.telemetry_metric_name, row.telemetry_value)
    values.update(observed)
    category = action_snapshot["action_category"]
    repaired_signals = {
        "rollback_deployment": {"error_rate", "latency_ms", "cpu_pct"},
        "restart_service": {"availability_pct", "error_rate", "latency_ms", "cpu_pct"},
        "scale_service": {"error_rate", "latency_ms", "cpu_pct", "queue_depth"},
        "restore_configuration": set(metrics),
        "clear_queue": {"queue_depth", "latency_ms"},
    }[category]
    for metric in repaired_signals:
        values[metric] = baseline[metric]
    if category == "clear_queue":
        values["queue_depth"] = 0.0
    for sample in range(3):
        for metric in metrics:
            event_id = uuid5(NAMESPACE_URL, f"atlas:execution:{execution_id}:sample:{sample}:{metric}")
            payload = TelemetryEvent(scenario_id="atlas-remediation", scenario_version="1.0",
                seed=0, sample_index=sample, phase="baseline", metric_name=metric,
                value=values[metric], unit=UNITS[metric])
            events.append(EventEnvelope(event_id=event_id, event_type=EventType.TELEMETRY,
                schema_version="1.0", occurred_at=start,
                producer="atlas-simulator", environment_id=environment_id,
                service_id=service_id, correlation_id=correlation, causation_id=execution_id,
                payload=payload))
    with session_factory() as session:
        ingest_events(session, events, topic=Settings().telemetry_topic)
    return [str(event.event_id) for event in events]


def request_execution(session_factory, *, incident_id: UUID, investigation_id: UUID,
        proposal_id: UUID, approval_id: UUID, idempotency_key: str,
        authenticated_actor: str) -> dict:
    if not idempotency_key or len(idempotency_key) > 128:
        raise ExecutionRejected("idempotency key must contain 1 to 128 characters")
    investigation_metrics.increment("atlas_execution_requests_total")
    try:
        with session_factory() as session, session.begin():
            existing = session.scalar(select(RemediationExecutionRecord).where(
                RemediationExecutionRecord.idempotency_key == idempotency_key).with_for_update())
            if existing:
                if (existing.incident_id != incident_id or existing.investigation_id != investigation_id
                        or existing.proposal_id != proposal_id or existing.approval_id != approval_id):
                    raise ExecutionRejected("idempotency key is already bound to a different action")
                investigation_metrics.increment("atlas_execution_idempotent_replays_total")
                existing_id = existing.execution_id
            else:
                existing_id = None
            if existing_id is None:
                consumed = session.scalar(select(RemediationExecutionRecord).where(
                    RemediationExecutionRecord.approval_id == approval_id).with_for_update())
                if consumed:
                    raise ExecutionRejected("approval has already been consumed by an execution")
                proposal, _action = _validate_bound_action(session, incident_id=incident_id,
                    investigation_id=investigation_id, proposal_id=proposal_id,
                    approval_id=approval_id, actor=authenticated_actor)
                execution_id = uuid4()
                snapshot = _snapshot(proposal, approval_id)
                snapshot["incident_id"] = str(incident_id)
                snapshot["investigation_id"] = str(investigation_id)
                canonical_action = _hash(snapshot)
                now = utc_now()
                row = RemediationExecutionRecord(execution_id=execution_id,
                    incident_id=incident_id, investigation_id=investigation_id,
                    proposal_id=proposal_id, approval_id=approval_id,
                    action_snapshot_json=snapshot, action_hash=canonical_action,
                    idempotency_key=idempotency_key, status="PENDING",
                    requested_by=authenticated_actor, created_at=now, result_json={})
                session.add(row)
                session.flush()
                _audit(session, execution_id, None, "PENDING", authenticated_actor,
                    "Execution intent recorded after approval validation", now)
                row.status = "VALIDATING"
                _audit(session, execution_id, "PENDING", "VALIDATING", authenticated_actor,
                    "Approval and action snapshot validated", now)
                row.status = "APPROVED_FOR_EXECUTION"
                _audit(session, execution_id, "VALIDATING", "APPROVED_FOR_EXECUTION",
                    authenticated_actor, "Exact action bound to the immutable approved proposal", now)
                incident = session.get(IncidentRecord, incident_id)
                if incident.status == "REVIEW_REQUIRED":
                    transition_incident(session, incident_id, "MITIGATING", actor=authenticated_actor,
                        reason="approved simulated remediation execution requested", occurred_at=now,
                        correlation_id=execution_id)
                elif incident.status not in {"MITIGATING", "VERIFYING"}:
                    raise ExecutionRejected(f"incident state {incident.status} is not eligible for mitigation")
            else:
                execution_id = existing_id
    except IntegrityError as exc:
        with session_factory() as session:
            existing = session.scalar(select(RemediationExecutionRecord).where(
                RemediationExecutionRecord.idempotency_key == idempotency_key))
        if existing and (existing.incident_id, existing.investigation_id, existing.proposal_id,
                existing.approval_id) == (incident_id, investigation_id, proposal_id, approval_id):
            investigation_metrics.increment("atlas_execution_idempotent_replays_total")
            return execution_details(session_factory, existing.execution_id)
        _record_rejected_request(session_factory, incident_id, investigation_id, proposal_id,
            approval_id, idempotency_key, authenticated_actor, "idempotency key conflict")
        investigation_metrics.increment("atlas_execution_rejected_total")
        raise ExecutionRejected("idempotency key conflicts with an existing execution") from exc
    except (ExecutionRejected, ValueError) as exc:
        with session_factory() as session, session.begin():
            session.add(ExecutionRejectionAuditRecord(rejection_id=uuid4(),
                requested_by=authenticated_actor, incident_id=incident_id,
                investigation_id=investigation_id, proposal_id=proposal_id,
                approval_id=approval_id, idempotency_key=idempotency_key,
                reason=str(exc)[:500], occurred_at=utc_now()))
        investigation_metrics.increment("atlas_execution_rejected_total")
        investigation_metrics.increment("atlas_execution_approval_validation_failures_total")
        raise ExecutionRejected(str(exc)) from exc
    if existing_id is not None:
        return execution_details(session_factory, execution_id)
    return run_execution(session_factory, execution_id, actor=authenticated_actor)


def _record_rejected_request(session_factory, incident_id, investigation_id, proposal_id,
        approval_id, idempotency_key, actor, reason):
    with session_factory() as session, session.begin():
        session.add(ExecutionRejectionAuditRecord(rejection_id=uuid4(),
            requested_by=actor, incident_id=incident_id, investigation_id=investigation_id,
            proposal_id=proposal_id, approval_id=approval_id, idempotency_key=idempotency_key,
            reason=reason[:500], occurred_at=utc_now()))


@traced("remediation.execute", "atlas.remediation")
def run_execution(session_factory, execution_id: UUID, *, actor: str = "atlas-execution-worker") -> dict:
    trace.get_current_span().set_attribute("atlas.execution_id", str(execution_id))
    now = utc_now()
    with session_factory() as session, session.begin():
        row = session.scalar(select(RemediationExecutionRecord).where(
            RemediationExecutionRecord.execution_id == execution_id).with_for_update())
        if row is None:
            raise LookupError("execution not found")
        if row.status == "EXECUTED":
            return execution_details(session_factory, execution_id)
        if row.status in {"PENDING", "VALIDATING", "APPROVED_FOR_EXECUTION"} and \
                now - row.created_at >= EXECUTION_INTENT_TIMEOUT:
            old = row.status
            row.status = "TIMED_OUT"
            row.completed_at = now
            row.result_json = {"reason": "execution intent expired before simulator dispatch"}
            _audit(session, execution_id, old, "TIMED_OUT", actor,
                "Durable execution intent exceeded its 15-minute dispatch deadline", now)
            return execution_details(session_factory, execution_id)
        if row.status == "UNCERTAIN":
            # Reconciliation is safe only by reading the adapter's durable receipt.
            receipt = session.get(SimulatorActionReceiptRecord, execution_id)
            if receipt is None:
                raise ExecutionRejected("uncertain execution has no simulator receipt; manual review required")
        elif row.status == "EXECUTING":
            receipt = session.get(SimulatorActionReceiptRecord, execution_id)
            if row.lease_expires_at and row.lease_expires_at > now:
                return execution_details(session_factory, execution_id)
            if receipt is None:
                row.status = "UNCERTAIN"
                row.completed_at = now
                row.result_json = {"reason": "execution lease expired without an adapter receipt"}
                attempt = session.scalar(select(RemediationExecutionAttemptRecord).where(
                    RemediationExecutionAttemptRecord.execution_id == execution_id).order_by(
                        RemediationExecutionAttemptRecord.attempt_number.desc()))
                if attempt and attempt.status == "RUNNING":
                    attempt.status = "UNCERTAIN"
                    attempt.completed_at = now
                    attempt.result_json = row.result_json
                _audit(session, execution_id, "EXECUTING", "UNCERTAIN", actor,
                    "Expired execution lease has no confirmed simulator receipt", now)
                return execution_details(session_factory, execution_id)
        elif row.status not in {"PENDING", "APPROVED_FOR_EXECUTION", "EXECUTING"}:
            return execution_details(session_factory, execution_id)
        if session.get(SimulatorActionReceiptRecord, execution_id) is None:
            try:
                proposal, _action = _validate_bound_action(session,
                    incident_id=row.incident_id, investigation_id=row.investigation_id,
                    proposal_id=row.proposal_id, approval_id=row.approval_id,
                    actor=row.requested_by)
                current_snapshot = _snapshot(proposal, row.approval_id)
                current_snapshot["incident_id"] = str(row.incident_id)
                current_snapshot["investigation_id"] = str(row.investigation_id)
                if not hmac.compare_digest(_hash(current_snapshot), row.action_hash):
                    raise ExecutionRejected("durable action snapshot does not match approved proposal")
            except ExecutionRejected as exc:
                old = row.status
                row.status = "REJECTED"
                row.completed_at = now
                row.result_json = {"reason": str(exc)}
                _audit(session, execution_id, old, "REJECTED", actor,
                    "Execution revalidation failed before simulator dispatch", now)
                return execution_details(session_factory, execution_id)
        old = row.status
        row.status = "EXECUTING"
        row.started_at = row.started_at or now
        row.lease_token = uuid4().hex
        lease_token = row.lease_token
        row.lease_expires_at = now + timedelta(minutes=2)
        _audit(session, execution_id, old, "EXECUTING", actor, "Simulator adapter call started", now)
        last = session.scalar(select(RemediationExecutionAttemptRecord).where(
            RemediationExecutionAttemptRecord.execution_id == execution_id).order_by(
                RemediationExecutionAttemptRecord.attempt_number.desc()))
        number = (last.attempt_number if last else 0) + 1
        attempt_id = uuid4()
        session.add(RemediationExecutionAttemptRecord(attempt_id=attempt_id,
            execution_id=execution_id, attempt_number=number, status="RUNNING",
            started_at=now, result_json={}))
        snapshot = dict(row.action_snapshot_json)
        action_hash = row.action_hash
        incident_id = row.incident_id
        environment = session.get(IncidentRecord, incident_id).environment_id
        service_id = snapshot["target_services"][0]
    adapter_started = time.perf_counter()
    try:
        adapter_result = _simulator_apply(session_factory, execution_id, snapshot, action_hash)
        event_ids = _emit_recovery_telemetry(session_factory, execution_id, incident_id,
            environment, service_id, snapshot, adapter_result["applied_at"])
        adapter_result["telemetry_event_ids"] = event_ids
        with session_factory() as session, session.begin():
            row = session.get(RemediationExecutionRecord, execution_id)
            attempt = session.get(RemediationExecutionAttemptRecord, attempt_id)
            now = utc_now()
            if row.lease_token != lease_token:
                attempt.status = "FENCED"
                attempt.completed_at = now
                attempt.result_json = {"reason": "worker lease was replaced; adapter receipt remains reconcilable"}
                return execution_details(session_factory, execution_id)
            attempt.status = "EXECUTED"
            attempt.completed_at = now
            attempt.result_json = adapter_result
            old = row.status
            row.status = "EXECUTED"
            row.completed_at = now
            row.result_json = adapter_result
            row.lease_token = None
            row.lease_expires_at = None
            _audit(session, execution_id, old, "EXECUTED", actor,
                "Allowlisted simulator action applied and telemetry persisted", now)
            incident = session.get(IncidentRecord, incident_id)
            if incident.status == "MITIGATING":
                transition_incident(session, incident_id, "VERIFYING", actor=actor,
                    reason="simulated action completed; awaiting independent telemetry verification",
                    occurred_at=now, correlation_id=execution_id)
        investigation_metrics.increment("atlas_execution_completed_total")
        investigation_metrics.observe("atlas_simulator_action_duration_seconds",
            time.perf_counter() - adapter_started)
    except ExecutionRejected as exc:
        with session_factory() as session, session.begin():
            row = session.get(RemediationExecutionRecord, execution_id)
            attempt = session.get(RemediationExecutionAttemptRecord, attempt_id)
            now = utc_now()
            if row.lease_token != lease_token:
                attempt.status = "FENCED"
                attempt.completed_at = now
                attempt.result_json = {"reason": "worker lease was replaced during simulator dispatch"}
                return execution_details(session_factory, execution_id)
            row.status = "REJECTED" if not row.result_json else "PARTIALLY_COMPLETED"
            row.completed_at = now
            row.result_json = {"error": str(exc)}
            attempt.status = row.status
            attempt.completed_at = now
            attempt.result_json = row.result_json
            _audit(session, execution_id, "EXECUTING", row.status, actor, str(exc), now)
            incident = session.get(IncidentRecord, row.incident_id)
            if row.status == "REJECTED" and incident.status == "MITIGATING":
                transition_incident(session, incident.incident_id, "REVIEW_REQUIRED",
                    actor=actor, reason="simulated action precondition failed before effect",
                    occurred_at=now, correlation_id=execution_id)
        investigation_metrics.increment("atlas_execution_rejected_total")
    except Exception as exc:
        # The adapter receipt may have committed before a later persistence error.
        with session_factory() as session, session.begin():
            row = session.get(RemediationExecutionRecord, execution_id)
            attempt = session.get(RemediationExecutionAttemptRecord, attempt_id)
            receipt = session.get(SimulatorActionReceiptRecord, execution_id)
            now = utc_now()
            row.status = "UNCERTAIN" if receipt else "FAILED"
            row.completed_at = now
            row.result_json = {"error_type": type(exc).__name__,
                "error": str(exc)[:500],
                "reason": "adapter receipt exists; reconcile" if receipt else "adapter effect not confirmed"}
            attempt.status = row.status
            attempt.completed_at = now
            attempt.result_json = row.result_json
            _audit(session, execution_id, "EXECUTING", row.status, actor,
                "Execution outcome requires reconciliation" if receipt else "Execution failed before confirmed effect", now)
            incident = session.get(IncidentRecord, row.incident_id)
            if not receipt and incident.status == "MITIGATING":
                transition_incident(session, incident.incident_id, "REVIEW_REQUIRED",
                    actor=actor, reason="execution failed before a confirmed simulator effect",
                    occurred_at=now, correlation_id=execution_id)
        investigation_metrics.increment("atlas_execution_uncertain_total" if receipt else "atlas_execution_failed_total")
    return execution_details(session_factory, execution_id)


def process_pending_executions(session_factory, *, limit: int = 10) -> list[dict]:
    """Recover durable intents and expired/uncertain idempotent adapter calls."""
    if not 1 <= limit <= 100:
        raise ValueError("execution worker limit must be from 1 to 100")
    now = utc_now()
    with session_factory() as session:
        rows = session.scalars(select(RemediationExecutionRecord).where(
            (RemediationExecutionRecord.status.in_(("PENDING", "VALIDATING", "APPROVED_FOR_EXECUTION"))) |
            ((RemediationExecutionRecord.status == "EXECUTING") &
                (RemediationExecutionRecord.lease_expires_at <= now)) |
            ((RemediationExecutionRecord.status == "UNCERTAIN") &
                (RemediationExecutionRecord.execution_id.in_(select(SimulatorActionReceiptRecord.execution_id))))
        ).order_by(RemediationExecutionRecord.created_at).limit(limit)).all()
        execution_ids = [row.execution_id for row in rows]
    return [run_execution(session_factory, execution_id) for execution_id in execution_ids]


def execution_details(session_factory, execution_id: UUID) -> dict:
    with session_factory() as session:
        row = session.get(RemediationExecutionRecord, execution_id)
        if row is None:
            raise LookupError("execution not found")
        attempts = session.scalars(select(RemediationExecutionAttemptRecord).where(
            RemediationExecutionAttemptRecord.execution_id == execution_id).order_by(
                RemediationExecutionAttemptRecord.attempt_number)).all()
        audits = session.scalars(select(RemediationExecutionAuditRecord).where(
            RemediationExecutionAuditRecord.execution_id == execution_id).order_by(
                RemediationExecutionAuditRecord.occurred_at)).all()
        return {"execution_id": str(row.execution_id), "action_id": str(row.execution_id),
            "incident_id": str(row.incident_id),
            "investigation_id": str(row.investigation_id), "proposal_id": str(row.proposal_id),
            "approval_id": str(row.approval_id), "action": row.action_snapshot_json,
            "action_hash": row.action_hash, "idempotency_key": row.idempotency_key,
            "status": row.status, "requested_by": row.requested_by,
            "created_at": row.created_at.isoformat(),
            "started_at": row.started_at.isoformat() if row.started_at else None,
            "completed_at": row.completed_at.isoformat() if row.completed_at else None,
            "result": row.result_json,
            "attempts": [{"attempt_number": a.attempt_number, "status": a.status,
                "started_at": a.started_at.isoformat(), "completed_at": a.completed_at.isoformat() if a.completed_at else None,
                "result": a.result_json} for a in attempts],
            "audit": [{"from_status": a.from_status, "to_status": a.to_status,
                "actor": a.actor, "reason": a.reason, "occurred_at": a.occurred_at.isoformat()} for a in audits]}


def cancel_execution(session_factory, execution_id: UUID, *, actor: str, reason: str) -> dict:
    with session_factory() as session, session.begin():
        row = session.scalar(select(RemediationExecutionRecord).where(
            RemediationExecutionRecord.execution_id == execution_id).with_for_update())
        if not row:
            raise LookupError("execution not found")
        if row.status not in {"PENDING", "VALIDATING", "APPROVED_FOR_EXECUTION"}:
            raise ExecutionRejected("execution can only be cancelled before simulator dispatch")
        old, now = row.status, utc_now()
        row.status = "CANCELLED"
        row.completed_at = now
        row.result_json = {"reason": reason[:500]}
        _audit(session, execution_id, old, "CANCELLED", actor, reason[:500], now)
    return execution_details(session_factory, execution_id)


@traced("verification.verify_recovery", "atlas.verification")
def verify_recovery(session_factory, execution_id: UUID, *, actor: str = "atlas-verifier",
        min_samples: int | None = None, max_age_seconds: int | None = None,
        consecutive_windows: int | None = None, timeout_seconds: int | None = None) -> dict:
    trace.get_current_span().set_attribute("atlas.execution_id", str(execution_id))
    if any(value is not None for value in (min_samples, max_age_seconds, consecutive_windows, timeout_seconds)) and (
            (min_samples is not None and not 1 <= min_samples <= 20) or
            (consecutive_windows is not None and not 1 <= consecutive_windows <= 10) or
            (max_age_seconds is not None and not 10 <= max_age_seconds <= 3600) or
            (timeout_seconds is not None and not 30 <= timeout_seconds <= 3600)):
        raise ValueError("verification bounds are outside supported limits")
    verification_started = time.perf_counter()
    with session_factory() as session:
        execution = session.get(RemediationExecutionRecord, execution_id)
        if execution is None:
            raise LookupError("execution not found")
        existing = session.scalar(select(RecoveryVerificationRecord).where(
            RecoveryVerificationRecord.execution_id == execution_id).order_by(
                RecoveryVerificationRecord.created_at.desc()))
        if existing and existing.outcome == "RECOVERED":
            return verification_details(session_factory, existing.verification_id)
        if execution.status != "EXECUTED" or not execution.completed_at:
            raise ExecutionRejected("only a confirmed completed execution can be verified")
        service_id = execution.action_snapshot_json["target_services"][0]
        incident_id, investigation_id = execution.incident_id, execution.investigation_id
        plan = session.scalar(select(InvestigationVerificationPlanRecord).where(
            InvestigationVerificationPlanRecord.investigation_id == investigation_id,
            InvestigationVerificationPlanRecord.proposal_id == execution.proposal_id).order_by(
                InvestigationVerificationPlanRecord.plan_id).limit(1))
        min_samples = min_samples if min_samples is not None else (plan.minimum_samples if plan else 3)
        max_age_seconds = max_age_seconds if max_age_seconds is not None else (plan.max_telemetry_age_seconds if plan else 90)
        consecutive_windows = consecutive_windows if consecutive_windows is not None else (plan.consecutive_healthy_windows if plan else 3)
        timeout_seconds = timeout_seconds if timeout_seconds is not None else (plan.timeout_seconds if plan else 300)
        observation_seconds = plan.observation_seconds if plan else 180
        plan_id = plan.plan_id if plan else None
        configured_signals = list(plan.signals_json) if plan else []
        expected_conditions = list(plan.expected_conditions_json) if plan else []
        failure_conditions = list(plan.failure_conditions_json) if plan else []
        # Start is recorded before adapter dispatch; telemetry is emitted after the
        # effect and can therefore be selected without depending on simulator flags.
        started = execution.started_at or execution.created_at
        cutoff = utc_now()
        observation_start = max(started, cutoff - timedelta(seconds=observation_seconds))
        baseline = BASELINES.get(service_id, {})
        thresholds = {"availability_pct": ("min", 99.0),
            "error_rate": ("max", max(.03, baseline.get("error_rate", .01) * 2)),
            "latency_ms": ("max", baseline.get("latency_ms", 500.0) * 1.5),
            "cpu_pct": ("max", min(95.0, baseline.get("cpu_pct", 50.0) + 30.0)),
            "queue_depth": ("max", max(5.0, baseline.get("queue_depth", 10.0) * 3))}
        plan_thresholds = {}
        for signal in configured_signals:
            metric, operator, threshold = signal.get("metric_name"), signal.get("operator"), signal.get("threshold")
            if metric in thresholds and operator in {"gte", "lte"} and isinstance(threshold, (int, float)):
                plan_thresholds[metric] = ("min" if operator == "gte" else "max", float(threshold))
        if plan_thresholds:
            thresholds = plan_thresholds
        events = session.scalars(select(EventRecord).where(
            EventRecord.environment_id == session.get(IncidentRecord, incident_id).environment_id,
            EventRecord.service_id == service_id, EventRecord.event_type == "telemetry",
            EventRecord.occurred_at > started, EventRecord.occurred_at >= observation_start,
            EventRecord.occurred_at <= cutoff,
            EventRecord.telemetry_metric_name.in_(thresholds.keys())
        ).order_by(EventRecord.occurred_at, EventRecord.event_id)).all()
    now = utc_now()
    unique = {row.event_id: row for row in events}
    rows = list(unique.values())
    latest = max((row.occurred_at for row in rows), default=None)
    stale = [row for row in rows if (now - row.occurred_at).total_seconds() > max_age_seconds]
    recent = [row for row in rows if row not in stale]
    conditions, missing = [], []
    failed_conditions = []
    healthy_counts = []
    for metric, (direction, limit) in thresholds.items():
        samples = [row for row in recent if row.telemetry_metric_name == metric]
        if len(samples) < min_samples:
            missing.append(f"{metric}: {len(samples)}/{min_samples} fresh unique samples")
            continue
        windowed = {}
        for row in samples:
            index = (row.payload_json or {}).get("sample_index")
            if isinstance(index, int):
                windowed[index] = row
        ordered_windows = [windowed[key] for key in sorted(windowed)]
        if len(ordered_windows) < min_samples or len(ordered_windows) < consecutive_windows:
            missing.append(f"{metric}: {len(ordered_windows)} unique sample windows; "
                f"need at least {max(min_samples, consecutive_windows)}")
            continue
        enough_windows = len(ordered_windows) >= consecutive_windows
        selected = ordered_windows[-consecutive_windows:] if enough_windows else ordered_windows
        consecutive = enough_windows and all(
            (selected[index].payload_json or {}).get("sample_index") + 1 ==
            (selected[index + 1].payload_json or {}).get("sample_index")
            for index in range(len(selected) - 1))
        if not consecutive:
            missing.append(f"{metric}: sample windows are not consecutive")
            continue
        good = enough_windows and all((row.telemetry_value >= limit if direction == "min" else row.telemetry_value <= limit)
            for row in selected) and consecutive
        values = [row.telemetry_value for row in selected]
        conditions.append({"metric": metric, "operator": direction, "threshold": limit,
            "sample_count": len(ordered_windows), "consecutive_windows": len(selected),
            "values": values, "passed": good})
        healthy_counts.append(good)
        if not good:
            failed_conditions.append(metric)
    elapsed = (now - started).total_seconds()
    if missing:
        outcome = "TIMED_OUT" if elapsed >= timeout_seconds else "INCONCLUSIVE"
        reasoning = "Verification lacked sufficient fresh telemetry" + (" before its deadline." if outcome == "INCONCLUSIVE" else " at its deadline.")
    elif healthy_counts and all(healthy_counts):
        outcome, reasoning = "RECOVERED", "All required signals met versioned thresholds for consecutive fresh observation windows."
    elif healthy_counts and any(healthy_counts):
        outcome, reasoning = "PARTIALLY_RECOVERED", "Some required signals recovered while at least one remained outside its threshold."
    else:
        outcome, reasoning = "NOT_RECOVERED", "Fresh telemetry shows one or more required signals remain outside recovery thresholds."
    if stale:
        reasoning += f" Excluded {len(stale)} stale telemetry event(s)."
    verification_id = uuid4()
    with session_factory() as session, session.begin():
        execution = session.get(RemediationExecutionRecord, execution_id)
        incident = session.get(IncidentRecord, incident_id)
        result = RecoveryVerificationRecord(verification_id=verification_id,
            execution_id=execution_id, incident_id=incident_id, investigation_id=investigation_id,
            plan_id=plan_id,
            outcome=outcome, observation_start=observation_start, observation_end=latest or now,
            event_ids_json=[str(row.event_id) for row in recent], conditions_json=conditions +
                [{"observation_window_seconds": observation_seconds,
                    "minimum_samples": min_samples,
                    "max_telemetry_age_seconds": max_age_seconds,
                    "consecutive_healthy_windows": consecutive_windows,
                    "timeout_seconds": timeout_seconds}] +
                [{"expected_condition": value} for value in expected_conditions] +
                [{"failure_condition": value} for value in failure_conditions],
            missing_data_json=missing + ([f"{len(stale)} stale samples excluded"] if stale else []),
            algorithm_version=VERIFIER_VERSION, reasoning=reasoning, created_at=now)
        session.add(result)
        session.flush()
        if plan_id:
            persisted_plan = session.get(InvestigationVerificationPlanRecord, plan_id)
            if persisted_plan and persisted_plan.status == "planned_not_executed":
                persisted_plan.status = "executed"
        session.add(RecoveryVerificationAuditRecord(audit_id=uuid4(),
            verification_id=verification_id, actor=actor,
            reason=f"Telemetry verification concluded {outcome}", occurred_at=now))
        if outcome == "RECOVERED" and incident.status == "VERIFYING":
            transition_incident(session, incident_id, "RESOLVED", actor=actor,
                reason="fresh telemetry verification recovered all required signals",
                occurred_at=now, correlation_id=verification_id)
        elif outcome in {"NOT_RECOVERED", "PARTIALLY_RECOVERED"} and incident.status == "VERIFYING":
            transition_incident(session, incident_id, "INVESTIGATING", actor=actor,
                reason=f"recovery verification {outcome.lower()}; new investigation or separately approved action required",
                occurred_at=now, correlation_id=verification_id)
        investigation_metrics.increment("atlas_verification_outcomes_total")
        outcome_metric = {
            "RECOVERED": "atlas_verification_recovered_total",
            "TIMED_OUT": "atlas_verification_timeout_total",
            "INCONCLUSIVE": "atlas_verification_inconclusive_total",
            "NOT_RECOVERED": "atlas_verification_not_recovered_total",
            "PARTIALLY_RECOVERED": "atlas_verification_partial_total",
        }.get(outcome, "atlas_verification_unknown_total")
        investigation_metrics.increment(outcome_metric)
        investigation_metrics.increment("atlas_verification_stale_telemetry_total", len(stale))
        investigation_metrics.increment("atlas_verification_missing_signal_total", len(missing))
        investigation_metrics.increment("atlas_verification_failed_condition_total", len(failed_conditions))
        investigation_metrics.observe("atlas_verification_latency_seconds",
            time.perf_counter() - verification_started)
        logger.info("recovery_verification_completed", extra={
            "verification_id": str(verification_id), "execution_id": str(execution_id),
            "incident_id": str(incident_id), "investigation_id": str(investigation_id),
            "outcome": outcome, "telemetry_event_count": len(recent),
            "stale_event_count": len(stale), "missing_signal_count": len(missing)})
    return verification_details(session_factory, verification_id)


def verification_details(session_factory, verification_id: UUID) -> dict:
    with session_factory() as session:
        row = session.get(RecoveryVerificationRecord, verification_id)
        if row is None:
            raise LookupError("verification not found")
        return {"verification_id": str(row.verification_id), "execution_id": str(row.execution_id),
            "plan_id": str(row.plan_id) if row.plan_id else None,
            "incident_id": str(row.incident_id), "investigation_id": str(row.investigation_id),
            "outcome": row.outcome, "observation_start": row.observation_start.isoformat(),
            "observation_end": row.observation_end.isoformat(), "event_ids": row.event_ids_json,
            "conditions": row.conditions_json, "missing_data": row.missing_data_json,
            "algorithm_version": row.algorithm_version, "reasoning": row.reasoning}


def revoke_approval(session_factory, approval_id: UUID, *, actor: str, reason: str):
    with session_factory() as session, session.begin():
        row = session.scalar(select(InvestigationProposalApprovalRecord).where(
            InvestigationProposalApprovalRecord.approval_id == approval_id).with_for_update())
        if not row:
            raise LookupError("approval not found")
        if row.revoked_at:
            raise ValueError("approval already revoked")
        row.revoked_at, row.revoked_by, row.revocation_reason = utc_now(), actor, reason[:500]
        return {"approval_id": str(approval_id), "revoked_at": row.revoked_at.isoformat(),
            "revoked_by": actor, "reason": row.revocation_reason}


def close_incident(session_factory, incident_id: UUID, *, actor: str, reason: str):
    with session_factory() as session, session.begin():
        incident = session.get(IncidentRecord, incident_id)
        if not incident:
            raise LookupError("incident not found")
        if incident.status != "RESOLVED":
            raise InvalidTransition("only a resolved incident can be closed")
        return transition_incident(session, incident_id, "CLOSED", actor=actor,
            reason=reason[:500]).incident_id
