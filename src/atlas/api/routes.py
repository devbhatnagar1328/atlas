"""HTTP handlers for validated, idempotent event ingestion."""

from __future__ import annotations

import hmac
import socket
from urllib.parse import urlparse
from dataclasses import replace
from uuid import UUID

from fastapi import APIRouter, Depends, Header, HTTPException, Request, Response, status
from sqlalchemy import func, select
from sqlalchemy.orm import Session
from opentelemetry import trace

from atlas.api.schemas import (
    BatchIngestionRequest,
    BatchIngestionResult,
    ErrorResult,
    ExecutionRequest,
    RevocationRequest,
    IncidentClosureRequest,
    EventIngestionResult,
    HealthResult,
)
from atlas.domain import EventEnvelope
from atlas.detection import InvalidTransition
from atlas.metrics import api_metrics, investigation_metrics
from atlas.persistence.models import (EventRecord, InboxRecord, InvestigationEvidenceRecord,
    InvestigationProposalRecord, InvestigationTaskRecord, OutboxRecord, utc_now,
    IncidentRecord, IncidentHistoryRecord, RecoveryVerificationRecord)
from atlas.investigation.contracts import (ApprovalDecisionRequest, InvestigationCreate,
    InvestigationSummary, RetryRequest)
from atlas.investigation.approval import (approval_history,
    authenticate_local_approver, decide_proposal)
from atlas.investigation.provider import OllamaProvider
from atlas.investigation.workflow import (InvestigationError, cancel_investigation,
    investigation_details, retry_investigation, start_investigation)
from atlas.investigation.remediation import (ExecutionRejected, close_incident,
    cancel_execution, execution_details, request_execution, revoke_approval, verification_details,
    verify_recovery)
from atlas.persistence.models import RemediationExecutionRecord
from atlas.persistence.repository import (
    EventConflictError,
    UnknownServiceError,
    get_event,
    ingest_events,
    outbox_backlog,
    ping_database,
)
from atlas.telemetry import current_trace_context


router = APIRouter()


def authorize_investigation_mutation(request: Request,
        authorization: str | None = Header(default=None)) -> None:
    expected = request.app.state.settings.investigation_api_token
    if expected is None:
        # Development mode is loopback-only by the atlas-api launcher.
        return
    supplied = authorization.removeprefix("Bearer ").strip() if authorization else ""
    if not authorization or not authorization.startswith("Bearer ") or not hmac.compare_digest(supplied, expected):
        raise HTTPException(status_code=401, detail="valid bearer token required",
            headers={"WWW-Authenticate": "Bearer"})


def require_approver(request: Request,
        authorization: str | None = Header(default=None)) -> tuple[str, str]:
    identity = authenticate_local_approver(request.app.state.settings, authorization)
    if not identity:
        raise HTTPException(status_code=401, detail="valid named approver credentials required",
            headers={"WWW-Authenticate": "Basic"})
    if identity[1] not in {"approver", "admin"}:
        raise HTTPException(status_code=403, detail="approver role required")
    return identity


def get_session(request: Request):
    factory = request.app.state.session_factory
    with factory() as session:
        yield session


@router.get("/health/live", response_model=HealthResult, response_model_exclude_unset=True)
def health_live() -> HealthResult:
    return HealthResult(status="ok")


@router.get("/health/ready", response_model=HealthResult, responses={503: {"model": ErrorResult}})
def health_ready(request: Request, session: Session = Depends(get_session)) -> HealthResult:
    try:
        ping_database(session)
    except Exception as exc:
        api_metrics.set_gauge("atlas_dependency_database_ready", 0)
        raise HTTPException(status_code=503, detail="database is not ready") from exc
    settings = request.app.state.settings
    # Kafka and the worker are reported as degradations: PostgreSQL's durable
    # outbox lets the API safely accept work while asynchronous processing recovers.
    components = {"process": "alive", "database": "ready"}
    kafka_host = settings.kafka_bootstrap_servers.split(",", 1)[0]
    if ":" in kafka_host:
        kafka_host, port_text = kafka_host.rsplit(":", 1)
        try:
            with socket.create_connection((kafka_host.strip("[]"), int(port_text)), timeout=0.2):
                components["kafka"] = "reachable"
        except (OSError, ValueError):
            components["kafka"] = "degraded"
    else:
        components["kafka"] = "unknown"
    api_metrics.set_gauge("atlas_dependency_database_ready", 1)
    api_metrics.set_gauge("atlas_dependency_kafka_ready", int(components["kafka"] == "reachable"))
    try:
        import http.client
        connection = http.client.HTTPConnection("127.0.0.1", settings.worker_metrics_port, timeout=0.2)
        connection.request("GET", "/health/ready")
        response = connection.getresponse()
        components["worker"] = "ready" if response.status == 200 else "degraded"
        connection.close()
    except OSError:
        components["worker"] = "degraded"
    api_metrics.set_gauge("atlas_dependency_worker_ready", int(components["worker"] == "ready"))
    try:
        connection = http.client.HTTPConnection(
            "127.0.0.1", settings.investigator_metrics_port, timeout=0.2)
        connection.request("GET", "/health/ready")
        response = connection.getresponse()
        components["investigator_worker"] = "ready" if response.status == 200 else "degraded"
        connection.close()
    except OSError:
        components["investigator_worker"] = "degraded"
    api_metrics.set_gauge("atlas_dependency_investigator_ready",
        int(components["investigator_worker"] == "ready"))
    components["local_llm"] = "optional_unconfigured"
    if settings.investigation_provider == "ollama":
        ollama = urlparse(settings.ollama_base_url)
        try:
            with socket.create_connection((ollama.hostname, ollama.port or 80), timeout=0.2):
                components["local_llm"] = "reachable"
        except OSError:
            components["local_llm"] = "unavailable_optional"
    api_metrics.set_gauge("atlas_dependency_local_llm_ready",
        int(components["local_llm"] in {"reachable", "optional_unconfigured"}))
    model_dir = __import__("os").getenv("ATLAS_MODEL_ARTIFACT_DIR", "artifacts/ml")
    from pathlib import Path
    components["ml_models"] = "artifact_candidate_present" if any(
        Path(model_dir).glob("*/*/model.joblib")) else "unavailable_optional"
    api_metrics.set_gauge("atlas_dependency_ml_artifacts_present",
        int(components["ml_models"] == "artifact_candidate_present"))
    components["retrieval"] = "database_backed"
    return HealthResult(status="ready", components=components)


@router.get("/v1/investigations/provider-health")
def investigation_provider_health(request: Request):
    settings = request.app.state.settings
    if settings.investigation_provider != "ollama":
        return {"provider": "deterministic", "mode": "deterministic_rules", "status": "ready"}
    provider = OllamaProvider(settings)
    try:
        result = provider.health()
    finally:
        provider.close()
    result["provider"] = "ollama"
    result["mode"] = "ollama_local"
    return result


@router.post(
    "/v1/events",
    response_model=EventIngestionResult,
    status_code=status.HTTP_202_ACCEPTED,
    responses={200: {"model": EventIngestionResult}, 409: {"model": ErrorResult}, 422: {"model": ErrorResult}},
)
def ingest_one(
    event: EventEnvelope,
    response: Response,
    request: Request,
    session: Session = Depends(get_session),
    _authorized: None = Depends(authorize_investigation_mutation),
) -> EventIngestionResult:
    try:
        outcome = ingest_events(session, [event], topic=request.app.state.settings.telemetry_topic,
            trace_context=current_trace_context())[0]
    except EventConflictError as exc:
        api_metrics.increment("atlas_rejected_events_total")
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except UnknownServiceError as exc:
        api_metrics.increment("atlas_rejected_events_total")
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if outcome.duplicate:
        api_metrics.increment("atlas_duplicate_submissions_total")
        response.status_code = status.HTTP_200_OK
    else:
        api_metrics.increment("atlas_accepted_events_total")
    trace.get_current_span().set_attribute("atlas.event_id", str(event.event_id))
    if event.service_id:
        trace.get_current_span().set_attribute("atlas.service_id", event.service_id)
    return EventIngestionResult(
        event_id=outcome.event_id,
        duplicate=outcome.duplicate,
        status="already_accepted" if outcome.duplicate else "accepted",
    )


@router.post(
    "/v1/events/batch",
    response_model=BatchIngestionResult,
    status_code=status.HTTP_202_ACCEPTED,
    responses={200: {"model": BatchIngestionResult}, 409: {"model": ErrorResult}, 422: {"model": ErrorResult}},
)
def ingest_batch(
    body: BatchIngestionRequest,
    response: Response,
    request: Request,
    session: Session = Depends(get_session),
    _authorized: None = Depends(authorize_investigation_mutation),
) -> BatchIngestionResult:
    if len(body.events) > request.app.state.settings.batch_max_events:
        api_metrics.increment("atlas_rejected_events_total", len(body.events))
        raise HTTPException(
            status_code=413,
            detail=f"batch exceeds configured maximum of {request.app.state.settings.batch_max_events} events",
        )
    try:
        outcomes = ingest_events(
            session,
            body.events,
            topic=request.app.state.settings.telemetry_topic,
            trace_context=current_trace_context(),
        )
    except EventConflictError as exc:
        api_metrics.increment("atlas_rejected_events_total", len(body.events))
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except UnknownServiceError as exc:
        api_metrics.increment("atlas_rejected_events_total", len(body.events))
        raise HTTPException(status_code=422, detail=str(exc)) from exc

    accepted = sum(not result.duplicate for result in outcomes)
    duplicates = len(outcomes) - accepted
    api_metrics.increment("atlas_accepted_events_total", accepted)
    api_metrics.increment("atlas_duplicate_submissions_total", duplicates)
    if accepted == 0:
        response.status_code = status.HTTP_200_OK
    return BatchIngestionResult(
        accepted=accepted,
        duplicates=duplicates,
        results=[
            EventIngestionResult(
                event_id=result.event_id,
                duplicate=result.duplicate,
                status="already_accepted" if result.duplicate else "accepted",
            )
            for result in outcomes
        ],
    )


@router.get("/v1/events/{event_id}", response_model=EventEnvelope, responses={404: {"model": ErrorResult}})
def read_event(event_id: UUID, session: Session = Depends(get_session)) -> EventEnvelope:
    event = get_event(session, event_id)
    if event is None:
        raise HTTPException(status_code=404, detail="event not found")
    return event


@router.get("/metrics", response_class=Response)
def metrics(request: Request, session: Session = Depends(get_session)) -> Response:
    pending, blocked = outbox_backlog(session)
    api_metrics.set_gauge("atlas_outbox_backlog", pending)
    api_metrics.set_gauge("atlas_outbox_blocked", blocked)
    api_metrics.set_gauge(
        "atlas_outbox_published_rows",
        float(session.scalar(select(func.count()).select_from(OutboxRecord).where(OutboxRecord.status == "published")) or 0),
    )
    api_metrics.set_gauge(
        "atlas_inbox_processed_rows",
        float(session.scalar(select(func.count()).select_from(InboxRecord)) or 0),
    )
    api_metrics.set_gauge(
        "atlas_persisted_event_rows",
        float(session.scalar(select(func.count()).select_from(EventRecord)) or 0),
    )
    queued_tasks = session.scalar(
        select(func.count()).select_from(InvestigationTaskRecord).where(
            InvestigationTaskRecord.status.in_(("pending", "retry_wait"))
        )
    ) or 0
    investigation_metrics.set_gauge("atlas_investigation_task_queue_depth", float(queued_tasks))
    content = api_metrics.render() + investigation_metrics.render()
    return Response(content=content, media_type="text/plain; version=0.0.4")


@router.post("/v1/incidents/{incident_id}/investigations",
    response_model=InvestigationSummary, status_code=status.HTTP_202_ACCEPTED)
def create_investigation(incident_id: UUID, body: InvestigationCreate,
        request: Request, _authorized: None = Depends(authorize_investigation_mutation)):
    try:
        settings = request.app.state.settings
        if body.provider_mode:
            settings = replace(settings, investigation_provider=body.provider_mode)
        result, _created = start_investigation(request.app.state.session_factory,
            incident_id, idempotency_key=body.idempotency_key,
            settings=settings)
        return result
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except InvestigationError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get("/v1/investigations/{investigation_id}")
def read_investigation(investigation_id: UUID, request: Request):
    try:
        return investigation_details(request.app.state.session_factory, investigation_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.get("/v1/investigations/{investigation_id}/tasks")
def read_investigation_tasks(investigation_id: UUID, request: Request):
    detail = read_investigation(investigation_id, request)
    return {"investigation_id": str(investigation_id), "tasks": detail["tasks"],
        "attempts": detail["attempts"]}


@router.get("/v1/investigations/{investigation_id}/evidence")
def read_investigation_evidence(investigation_id: UUID, request: Request):
    detail = read_investigation(investigation_id, request)
    return {"investigation_id": str(investigation_id), "evidence": detail["evidence"]}


@router.get("/v1/investigations/{investigation_id}/hypotheses")
def read_investigation_hypotheses(investigation_id: UUID, request: Request):
    detail = read_investigation(investigation_id, request)
    return {"investigation_id": str(investigation_id), "hypotheses": detail["hypotheses"]}


@router.get("/v1/investigations/{investigation_id}/proposals")
def read_investigation_proposals(investigation_id: UUID, request: Request):
    detail = read_investigation(investigation_id, request)
    return {"investigation_id": str(investigation_id), "proposals": detail["proposals"]}


@router.get("/v1/investigations/{investigation_id}/verification-plans")
def read_investigation_verification_plans(investigation_id: UUID, request: Request):
    detail = read_investigation(investigation_id, request)
    return {"investigation_id": str(investigation_id),
        "verification_plans": detail["verification_plans"]}


@router.post("/v1/investigations/{investigation_id}/retry")
def retry_investigation_route(investigation_id: UUID, body: RetryRequest,
        request: Request, _authorized: None = Depends(authorize_investigation_mutation)):
    try:
        count = retry_investigation(request.app.state.session_factory, investigation_id,
            task_id=body.task_id)
        return {"investigation_id": str(investigation_id), "scheduled_tasks": count}
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except InvestigationError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/v1/investigations/{investigation_id}/cancel")
def cancel_investigation_route(investigation_id: UUID, request: Request,
        _authorized: None = Depends(authorize_investigation_mutation)):
    try:
        return cancel_investigation(request.app.state.session_factory, investigation_id).model_dump(mode="json")
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except InvestigationError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get("/v1/approvals/proposals")
def pending_approval_proposals(request: Request,
        _identity: tuple[str, str] = Depends(require_approver)):
    now = utc_now()
    with request.app.state.session_factory() as session, session.begin():
        rows = session.scalars(select(InvestigationProposalRecord).where(
            InvestigationProposalRecord.status == "pending_approval"
        ).order_by(InvestigationProposalRecord.created_at).limit(200)).all()
        for row in rows:
            if row.expires_at is not None and now >= row.expires_at:
                row.status = "expired"
                investigation_metrics.increment("atlas_approval_expired_proposals_total")
        rows = [row for row in rows if row.status == "pending_approval"]
        return {"proposals": [{"proposal_id": str(row.proposal_id),
            "investigation_id": str(row.investigation_id), "status": row.status,
            "proposal_version": row.proposal_version, "content_hash": row.content_hash,
            "action_category": row.action_category, "action_parameters": row.action_parameters_json,
            "target_services": row.target_services_json,
            "explanation": row.explanation, "expected_effect": row.expected_effect,
            "risk": row.risk, "blast_radius": row.blast_radius,
            "evidence_ids": row.evidence_ids_json} for row in rows]}


@router.get("/v1/approvals/proposals/{proposal_id}")
def inspect_approval_proposal(proposal_id: UUID, request: Request,
        _identity: tuple[str, str] = Depends(require_approver)):
    with request.app.state.session_factory() as session:
        row = session.get(InvestigationProposalRecord, proposal_id)
        if row is None:
            raise HTTPException(status_code=404, detail="proposal not found")
        ids = [UUID(value) for value in row.evidence_ids_json]
        evidence = session.scalars(select(InvestigationEvidenceRecord).where(
            InvestigationEvidenceRecord.evidence_id.in_(ids))).all()
        return {"proposal": {"proposal_id": str(row.proposal_id),
            "investigation_id": str(row.investigation_id), "status": row.status,
            "proposal_version": row.proposal_version, "content_hash": row.content_hash,
            "action_category": row.action_category, "target_services": row.target_services_json,
            "action_parameters": row.action_parameters_json,
            "explanation": row.explanation, "expected_effect": row.expected_effect,
            "risk": row.risk, "blast_radius": row.blast_radius,
            "prerequisites": row.prerequisites_json, "rollback_plan": row.rollback_plan,
            "confidence_score": row.confidence_score, "evidence_ids": row.evidence_ids_json,
            "supporting_evidence_ids": row.supporting_evidence_ids_json,
            "contradicting_evidence_ids": row.contradicting_evidence_ids_json},
            "evidence": [{"evidence_id": str(item.evidence_id), "source_type": item.source_type,
                "source_id": item.source_id, "source_hash": item.source_hash,
                "citation": item.citation, "summary": item.summary,
                "finding_supported": item.finding_supported} for item in evidence]}


def _record_proposal_decision(proposal_id: UUID, body: ApprovalDecisionRequest,
        request: Request, identity: tuple[str, str], decision: str):
    try:
        return decide_proposal(request.app.state.session_factory, proposal_id,
            username=identity[0], role=identity[1], decision=decision,
            comments=body.comments, remote_addr=request.client.host if request.client else None,
            user_agent=request.headers.get("user-agent"))
    except LookupError as exc:
        raise HTTPException(status_code=404, detail="proposal not found") from exc
    except PermissionError as exc:
        raise HTTPException(status_code=403, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/v1/approvals/proposals/{proposal_id}/approve")
def approve_proposal(proposal_id: UUID, body: ApprovalDecisionRequest,
        request: Request, identity: tuple[str, str] = Depends(require_approver)):
    return _record_proposal_decision(proposal_id, body, request, identity, "approved")


@router.post("/v1/approvals/proposals/{proposal_id}/reject")
def reject_proposal(proposal_id: UUID, body: ApprovalDecisionRequest,
        request: Request, identity: tuple[str, str] = Depends(require_approver)):
    return _record_proposal_decision(proposal_id, body, request, identity, "rejected")


@router.post("/v1/approvals/{approval_id}/revoke")
def revoke_proposal_approval(approval_id: UUID, body: RevocationRequest, request: Request,
        identity: tuple[str, str] = Depends(require_approver)):
    if identity[1] != "admin":
        raise HTTPException(status_code=403, detail="admin role required to revoke approval")
    try:
        return revoke_approval(request.app.state.session_factory, approval_id,
            actor=identity[0], reason=body.reason)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get("/v1/incidents/{incident_id}/executions")
def incident_executions(incident_id: UUID, request: Request,
        _identity: tuple[str, str] = Depends(require_approver)):
    with request.app.state.session_factory() as session:
        rows = session.scalars(select(RemediationExecutionRecord).where(
            RemediationExecutionRecord.incident_id == incident_id).order_by(
                RemediationExecutionRecord.created_at)).all()
        return {"incident_id": str(incident_id), "executions": [
            execution_details(request.app.state.session_factory, row.execution_id) for row in rows]}


@router.get("/v1/incidents/{incident_id}/recovery-status")
def incident_recovery_status(incident_id: UUID, request: Request,
        _identity: tuple[str, str] = Depends(require_approver)):
    with request.app.state.session_factory() as session:
        incident = session.get(IncidentRecord, incident_id)
        if incident is None:
            raise HTTPException(status_code=404, detail="incident not found")
        executions = session.scalars(select(RemediationExecutionRecord).where(
            RemediationExecutionRecord.incident_id == incident_id).order_by(
                RemediationExecutionRecord.created_at.desc()).limit(10)).all()
        verifications = session.scalars(select(RecoveryVerificationRecord).where(
            RecoveryVerificationRecord.incident_id == incident_id).order_by(
                RecoveryVerificationRecord.created_at.desc()).limit(10)).all()
        history = session.scalars(select(IncidentHistoryRecord).where(
            IncidentHistoryRecord.incident_id == incident_id).order_by(
                IncidentHistoryRecord.occurred_at)).all()
        return {"incident_id": str(incident_id), "incident_state": incident.status,
            "executions": [execution_details(request.app.state.session_factory, item.execution_id) for item in executions],
            "verifications": [verification_details(request.app.state.session_factory, item.verification_id) for item in verifications],
            "lifecycle_history": [{"previous_state": item.previous_state,
                "new_state": item.new_state, "actor": item.actor,
                "reason": item.reason, "occurred_at": item.occurred_at.isoformat(),
                "correlation_id": str(item.correlation_id) if item.correlation_id else None}
                for item in history]}


@router.post("/v1/executions")
def execute_approved_proposal(body: ExecutionRequest, request: Request,
        identity: tuple[str, str] = Depends(require_approver)):
    try:
        return request_execution(request.app.state.session_factory,
            incident_id=body.incident_id, investigation_id=body.investigation_id,
            proposal_id=body.proposal_id, approval_id=body.approval_id,
            idempotency_key=body.idempotency_key, authenticated_actor=identity[0])
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except (ExecutionRejected, ValueError) as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get("/v1/executions/{execution_id}")
def read_execution(execution_id: UUID, request: Request,
        _identity: tuple[str, str] = Depends(require_approver)):
    try:
        return execution_details(request.app.state.session_factory, execution_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.post("/v1/executions/{execution_id}/cancel")
def cancel_remediation_execution(execution_id: UUID, body: RevocationRequest,
        request: Request, identity: tuple[str, str] = Depends(require_approver)):
    try:
        return cancel_execution(request.app.state.session_factory, execution_id,
            actor=identity[0], reason=body.reason)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ExecutionRejected as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/v1/executions/{execution_id}/verify")
def start_recovery_verification(execution_id: UUID, request: Request,
        identity: tuple[str, str] = Depends(require_approver)):
    try:
        return verify_recovery(request.app.state.session_factory, execution_id,
            actor=identity[0])
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ExecutionRejected as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get("/v1/verifications/{verification_id}")
def read_recovery_verification(verification_id: UUID, request: Request,
        _identity: tuple[str, str] = Depends(require_approver)):
    try:
        return verification_details(request.app.state.session_factory, verification_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc


@router.post("/v1/incidents/{incident_id}/close")
def close_resolved_incident(incident_id: UUID, body: IncidentClosureRequest,
        request: Request, identity: tuple[str, str] = Depends(require_approver)):
    try:
        close_incident(request.app.state.session_factory, incident_id,
            actor=identity[0], reason=body.reason)
        return {"incident_id": str(incident_id), "status": "CLOSED"}
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except InvalidTransition as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.get("/v1/investigations/{investigation_id}/approval-history")
def read_approval_history(investigation_id: UUID, request: Request,
        _identity: tuple[str, str] = Depends(require_approver)):
    return {"investigation_id": str(investigation_id),
        "approvals": approval_history(request.app.state.session_factory, investigation_id)}
