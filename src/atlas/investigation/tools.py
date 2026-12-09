"""Narrow read-only operational tools with bounded queries and audit metadata."""
from __future__ import annotations

import hashlib
import json
import logging
import time
from contextvars import ContextVar
from datetime import datetime, timedelta, timezone
from uuid import UUID, uuid4

from sqlalchemy import and_, or_, select

from atlas.investigation import TOOL_VERSION
from atlas.investigation.contracts import (AlertContext, ChangeFact, DependencyFact,
    IncidentContext, SourceType, TelemetryPoint)
from atlas.knowledge.embedding import Embedder
from atlas.knowledge.retrieval import KnowledgeRetriever
from atlas.knowledge.schemas import KnowledgeType, RetrievalMode, RetrievalQuery
from atlas.persistence.models import (AlertRecord, DetectionResultRecord, EventRecord,
    IncidentAlertRecord, IncidentRecord, IncidentServiceRecord,
    InvestigationToolCallRecord, KnowledgeChunkRecord, KnowledgeDocumentRecord,
    KnowledgeDocumentVersionRecord, KnowledgeEmbeddingRecord, ModelPredictionRecord,
    ServiceDependencyRecord, ServiceRecord, utc_now)

logger = logging.getLogger("atlas.investigation.tools")
MAX_SERVICES = 20
MAX_TELEMETRY_ROWS = 500
MAX_CHANGES = 100
MAX_KNOWLEDGE_HITS = 20
MAX_WINDOW = timedelta(hours=2)


class ToolInputError(ValueError):
    """Rejected an out-of-policy typed tool request."""


class InvestigationTools:
    """Agents receive this capability object, never a Session or arbitrary query API."""

    def __init__(self, session_factory, *, embedder: Embedder | None = None):
        self.session_factory = session_factory
        self.embedder = embedder
        self._task_context: ContextVar[tuple[UUID, UUID, str] | None] = ContextVar(
            "atlas_investigation_tool_task", default=None)

    def bind_task(self, investigation_id: UUID, task_id: UUID, agent_name: str) -> None:
        self._task_context.set((investigation_id, task_id, agent_name))

    def _invoke(self, name: str, arguments: dict, action):
        context = self._task_context.get()
        started = time.perf_counter()
        digest = hashlib.sha256(json.dumps(arguments, sort_keys=True, default=str,
            separators=(",", ":")).encode()).hexdigest()
        status, count = "succeeded", 0
        try:
            result = action()
            count = len(result) if hasattr(result, "__len__") else 1
            return result
        except Exception:
            status = "failed"
            raise
        finally:
            elapsed = (time.perf_counter() - started) * 1000
            if context:
                investigation_id, task_id, agent_name = context
                with self.session_factory() as session, session.begin():
                    session.add(InvestigationToolCallRecord(tool_call_id=uuid4(),
                        investigation_id=investigation_id, task_id=task_id,
                        agent_name=agent_name, tool_name=name, arguments_sha256=digest,
                        status=status, result_count=count, duration_ms=elapsed,
                        occurred_at=utc_now()))
            logger.info("investigation_tool_call", extra={"investigation_id": str(context[0]) if context else None,
                "task_id": str(context[1]) if context else None, "agent_name": context[2] if context else "unbound",
                "tool_name": name, "status": status, "result_count": count,
                "duration_ms": round(elapsed, 2), "tool_version": TOOL_VERSION})

    @staticmethod
    def _bounded_scope(service_ids: tuple[str, ...], start: datetime, end: datetime) -> None:
        if not service_ids or len(service_ids) > MAX_SERVICES:
            raise ToolInputError(f"service scope must contain 1..{MAX_SERVICES} services")
        if start.tzinfo is None or end.tzinfo is None or start.utcoffset() != timedelta(0) or end.utcoffset() != timedelta(0):
            raise ToolInputError("time scope must be UTC-aware")
        if end <= start or end - start > MAX_WINDOW:
            raise ToolInputError("time scope must be positive and no longer than two hours")

    def incident_context(self, investigation_id: UUID, incident_id: UUID) -> IncidentContext:
        def read():
            with self.session_factory() as session:
                incident = session.get(IncidentRecord, incident_id)
                if incident is None:
                    raise LookupError("incident not found")
                services = tuple(sorted(session.scalars(select(IncidentServiceRecord.service_id)
                    .where(IncidentServiceRecord.incident_id == incident_id).limit(MAX_SERVICES)).all()))
                alerts = session.execute(select(AlertRecord).join(IncidentAlertRecord,
                    IncidentAlertRecord.alert_id == AlertRecord.alert_id).where(
                    IncidentAlertRecord.incident_id == incident_id).order_by(
                    AlertRecord.first_detected_at).limit(100)).scalars().all()
                alert_context = tuple(AlertContext(alert_id=row.alert_id, service_id=row.service_id,
                    fingerprint=row.fingerprint,
                    metric_name=row.metric_name, observed_value=row.observed_value,
                    baseline_value=row.baseline_value, score=row.score, severity=row.severity_signal,
                    window_start=row.window_start, window_end=row.window_end, status=row.status,
                    explanation=row.explanation[:500]) for row in alerts)
                start = max(incident.first_observed_at - timedelta(minutes=10),
                    incident.last_updated_at - MAX_WINDOW + timedelta(minutes=10))
                end = min(incident.last_updated_at + timedelta(minutes=10), start + MAX_WINDOW)
                return IncidentContext(investigation_id=investigation_id, incident_id=incident_id,
                    environment_id=incident.environment_id, title=incident.title[:160],
                    summary=incident.summary[:1000], first_observed_at=incident.first_observed_at,
                    last_updated_at=incident.last_updated_at, service_ids=services,
                    alerts=alert_context, window_start=start, window_end=end)
        return self._invoke("get_incident_and_alert_context",
            {"investigation_id": investigation_id, "incident_id": incident_id}, read)

    def telemetry(self, context: IncidentContext, service_ids: tuple[str, ...] | None = None) -> tuple[TelemetryPoint, ...]:
        scoped = tuple(sorted(set(service_ids or context.service_ids)))
        self._bounded_scope(scoped, context.window_start, context.window_end)
        def read():
            with self.session_factory() as session:
                rows = session.execute(select(EventRecord, DetectionResultRecord).outerjoin(
                    DetectionResultRecord, and_(DetectionResultRecord.event_id == EventRecord.event_id,
                        DetectionResultRecord.detector_version == "1.0")).where(
                    EventRecord.first_consumed_at.is_not(None),
                    EventRecord.event_type == "telemetry",
                    EventRecord.environment_id == context.environment_id,
                    EventRecord.service_id.in_(scoped),
                    EventRecord.occurred_at >= context.window_start,
                    EventRecord.occurred_at <= context.window_end,
                    EventRecord.telemetry_metric_name.is_not(None),
                    EventRecord.telemetry_value.is_not(None)
                ).order_by(EventRecord.occurred_at).limit(MAX_TELEMETRY_ROWS)).all()
                return tuple(TelemetryPoint(event_id=event.event_id, service_id=event.service_id,
                    environment_id=event.environment_id, metric_name=event.telemetry_metric_name,
                    value=event.telemetry_value, occurred_at=event.occurred_at,
                    content_sha256=event.content_sha256, baseline_median=detection.baseline_median if detection else None,
                    is_anomalous=bool(detection and detection.is_anomalous)) for event, detection in rows)
        return self._invoke("query_bounded_telemetry", {"environment_id": context.environment_id,
            "service_ids": scoped, "start": context.window_start, "end": context.window_end,
            "limit": MAX_TELEMETRY_ROWS}, read)

    def changes(self, context: IncidentContext, service_ids: tuple[str, ...] | None = None) -> tuple[ChangeFact, ...]:
        scoped = tuple(sorted(set(service_ids or context.service_ids)))
        self._bounded_scope(scoped, context.window_start, context.window_end)
        def read():
            with self.session_factory() as session:
                rows = session.scalars(select(EventRecord).where(
                    EventRecord.first_consumed_at.is_not(None),
                    EventRecord.event_type.in_(("change", "deployment")),
                    EventRecord.environment_id == context.environment_id,
                    EventRecord.service_id.in_(scoped),
                    EventRecord.occurred_at >= context.window_start,
                    EventRecord.occurred_at <= context.window_end
                ).order_by(EventRecord.occurred_at).limit(MAX_CHANGES)).all()
                safe = []
                for row in rows:
                    payload = row.payload_json or {}
                    # These fields are simulator labels or descriptions derived
                    # from scenario ground truth; do not expose them to agents.
                    safe.append(ChangeFact(event_id=row.event_id, service_id=row.service_id,
                        event_type=row.event_type, change_kind=payload.get("change_kind"),
                        previous_version=payload.get("previous_version"),
                        new_version=payload.get("new_version"), occurred_at=row.occurred_at,
                        content_sha256=row.content_sha256))
                return tuple(safe)
        return self._invoke("get_filtered_change_records", {"environment_id": context.environment_id,
            "service_ids": scoped, "start": context.window_start, "end": context.window_end,
            "limit": MAX_CHANGES}, read)

    def dependencies(self, context: IncidentContext) -> tuple[DependencyFact, ...]:
        if not context.service_ids or len(context.service_ids) > MAX_SERVICES:
            raise ToolInputError("incident service scope is empty or too large")
        def read():
            with self.session_factory() as session:
                direct = session.execute(select(ServiceDependencyRecord).where(or_(
                    ServiceDependencyRecord.service_id.in_(context.service_ids),
                    ServiceDependencyRecord.depends_on_service_id.in_(context.service_ids)
                )).limit(100)).scalars().all()
                service_ids = set(context.service_ids)
                service_ids.update(row.service_id for row in direct)
                service_ids.update(row.depends_on_service_id for row in direct)
                services = {row.service_id: row for row in session.scalars(select(ServiceRecord)
                    .where(ServiceRecord.service_id.in_(service_ids))).all()}
                return tuple(DependencyFact(service_id=edge.service_id,
                    depends_on_service_id=edge.depends_on_service_id,
                    dependency_type=edge.dependency_type,
                    service_criticality=services[edge.service_id].criticality,
                    dependency_criticality=services[edge.depends_on_service_id].criticality)
                    for edge in direct if edge.service_id in services and edge.depends_on_service_id in services)
        return self._invoke("inspect_service_dependency_graph", {"service_ids": context.service_ids}, read)

    def predictions(self, context: IncidentContext) -> tuple[dict, ...]:
        def read():
            with self.session_factory() as session:
                rows = session.scalars(select(ModelPredictionRecord).where(
                    ModelPredictionRecord.predicted_at >= context.window_start - timedelta(minutes=10),
                    ModelPredictionRecord.predicted_at <= context.window_end + timedelta(minutes=10)
                ).order_by(ModelPredictionRecord.predicted_at.desc()).limit(20)).all()
                return tuple({"prediction_id": row.prediction_id, "task": row.task,
                    "model_version": row.model_version, "feature_schema_version": row.feature_schema_version,
                    "predicted_at": row.predicted_at, "observation_start": row.observation_start,
                    "observation_end": row.observation_end,
                    "output": {key: value for key, value in (row.output_json or {}).items()
                        if key in {"status", "prediction", "probabilities", "reason"}},
                    "feature_hash": row.feature_hash} for row in rows)
        return self._invoke("get_advisory_model_predictions", {"start": context.window_start,
            "end": context.window_end}, read)

    def knowledge(self, context: IncidentContext, query_text: str) -> tuple:
        if not query_text or len(query_text) > 700:
            raise ToolInputError("knowledge query must contain 1..700 characters")
        def read():
            with self.session_factory() as session:
                retriever = KnowledgeRetriever(session, self.embedder)
                query = RetrievalQuery(query_text=query_text[:700],
                    service_ids=context.service_ids[:MAX_SERVICES],
                    environment_id=context.environment_id, time_start=context.window_start,
                    time_end=context.window_end, result_count=MAX_KNOWLEDGE_HITS)
                hits = retriever.retrieve(query, mode=RetrievalMode.HYBRID).hits
                accepted = []
                for hit in hits:
                    if hit.source_type.value == "change_record" and hit.source_ref.startswith("event:"):
                        try:
                            source_event_id = UUID(hit.source_ref.removeprefix("event:"))
                        except ValueError:
                            continue
                        source_event = session.get(EventRecord, source_event_id)
                        if source_event and "scenario_id" in (source_event.payload_json or {}):
                            continue
                    accepted.append(hit)
                return tuple(accepted[:MAX_KNOWLEDGE_HITS])
        return self._invoke("search_hybrid_knowledge", {"query_hash": hashlib.sha256(query_text.encode()).hexdigest(),
            "environment_id": context.environment_id, "service_ids": context.service_ids,
            "limit": MAX_KNOWLEDGE_HITS}, read)

    def validate_source(self, investigation_id: UUID, incident_id: UUID, draft) -> bool:
        def read():
            with self.session_factory() as session:
                kind, source_id = draft.source_type, draft.source_id
                if draft.environment_id and draft.environment_id != session.get(
                        IncidentRecord, incident_id).environment_id:
                    return False
                if kind == SourceType.EVENT:
                    row = session.get(EventRecord, UUID(source_id))
                    incident = session.get(IncidentRecord, incident_id)
                    incident_services = set(session.scalars(select(IncidentServiceRecord.service_id)
                        .where(IncidentServiceRecord.incident_id == incident_id)).all())
                    earliest = max(incident.first_observed_at - timedelta(minutes=10),
                        incident.last_updated_at - MAX_WINDOW + timedelta(minutes=10))
                    latest = min(incident.last_updated_at + timedelta(minutes=10), earliest + MAX_WINDOW)
                    return bool(row and row.content_sha256 == draft.source_hash and
                        row.environment_id == incident.environment_id and
                        row.occurred_at >= earliest and row.occurred_at <= latest and
                        row.service_id in incident_services and
                        (draft.service_id is None or row.service_id == draft.service_id))
                if kind == SourceType.ALERT:
                    row = session.get(AlertRecord, UUID(source_id))
                    return bool(row and session.get(IncidentAlertRecord, (incident_id, row.alert_id)) and
                        (draft.source_hash is None or draft.source_hash == row.fingerprint))
                if kind == SourceType.DETECTION:
                    event_text, _, version = source_id.partition(":")
                    row = session.get(DetectionResultRecord, (UUID(event_text), version))
                    event = session.get(EventRecord, row.event_id) if row else None
                    incident = session.get(IncidentRecord, incident_id)
                    incident_services = set(session.scalars(select(IncidentServiceRecord.service_id)
                        .where(IncidentServiceRecord.incident_id == incident_id)).all())
                    return bool(event and event.environment_id == incident.environment_id and
                        event.service_id in incident_services and event.occurred_at >= draft.window_start and
                        event.occurred_at <= draft.window_end)
                if kind == SourceType.MODEL_PREDICTION:
                    row = session.get(ModelPredictionRecord, UUID(source_id))
                    return bool(row and row.feature_hash == draft.source_hash and
                        row.predicted_at >= draft.window_start and row.predicted_at <= draft.window_end)
                if kind == SourceType.SERVICE:
                    return session.get(ServiceRecord, source_id) is not None
                if kind == SourceType.DEPENDENCY:
                    caller, separator, dependency = source_id.partition("->")
                    return bool(separator and session.get(ServiceDependencyRecord, (caller, dependency)))
                if kind == SourceType.KNOWLEDGE_CHUNK:
                    row = session.get(KnowledgeChunkRecord, UUID(source_id))
                    if row is None:
                        return False
                    version = session.get(KnowledgeDocumentVersionRecord, row.version_id)
                    if not version or version.content_hash != draft.source_hash or version.state != "active":
                        return False
                    doc = session.get(KnowledgeDocumentRecord, version.document_id)
                    if doc is None:
                        return False
                    expected = f"{doc.source_ref}@{version.content_hash[:12]}#chunk={row.chunk_index}"
                    incident = session.get(IncidentRecord, incident_id)
                    incident_services = set(session.scalars(select(IncidentServiceRecord.service_id)
                        .where(IncidentServiceRecord.incident_id == incident_id)).all())
                    return bool(doc and draft.citation == expected and
                        (version.service_id is None or version.service_id in incident_services) and
                        (version.environment_id is None or version.environment_id == incident.environment_id) and
                        (version.observed_at is None or draft.window_start <= version.observed_at <= draft.window_end))
                if kind == SourceType.HISTORICAL_INCIDENT:
                    row = session.get(IncidentRecord, UUID(source_id))
                    return bool(row and row.status in {"RESOLVED", "CLOSED"})
                return False
        # Provenance checks are an internal persistence guard applied after an
        # agent returns. They are not agent tool calls and do not consume the
        # agent's bounded tool-call budget.
        return read()
