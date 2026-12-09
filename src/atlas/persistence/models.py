"""SQLAlchemy tables for the event, outbox, and inbox foundations."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import UUID

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    JSON,
    String,
    Text,
    TypeDecorator,
    UniqueConstraint,
    Uuid,
    func,
    Float,
    Boolean,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import TSVECTOR
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column
from pgvector.sqlalchemy import Vector


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


class UTCDateTime(TypeDecorator[datetime]):
    """Keep UTC awareness on SQLite test databases as well as PostgreSQL."""

    impl = DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(self, value: datetime | None, dialect: Any) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise ValueError("database timestamps must be timezone-aware UTC")
        return value.astimezone(timezone.utc)

    def process_result_value(self, value: datetime | None, dialect: Any) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)


class Base(DeclarativeBase):
    pass


PayloadJSON = JSON().with_variant(JSONB(), "postgresql")


class ServiceRecord(Base):
    __tablename__ = "services"
    __table_args__ = (
        CheckConstraint(
            "criticality IN ('critical', 'high', 'medium', 'low')", name="ck_service_criticality"
        ),
    )

    service_id: Mapped[str] = mapped_column(String(63), primary_key=True)
    display_name: Mapped[str] = mapped_column(String(100), nullable=False)
    criticality: Mapped[str] = mapped_column(String(16), nullable=False)
    owner_team: Mapped[str] = mapped_column(String(63), nullable=False)


class ServiceDependencyRecord(Base):
    __tablename__ = "service_dependencies"
    __table_args__ = (
        ForeignKeyConstraint(["service_id"], ["services.service_id"], ondelete="CASCADE"),
        ForeignKeyConstraint(["depends_on_service_id"], ["services.service_id"], ondelete="CASCADE"),
        CheckConstraint("service_id <> depends_on_service_id", name="ck_dependency_not_self"),
        CheckConstraint(
            "dependency_type IN ('synchronous', 'asynchronous', 'storage')",
            name="ck_dependency_type",
        ),
        Index("ix_service_dependencies_target", "depends_on_service_id"),
    )

    service_id: Mapped[str] = mapped_column(String(63), primary_key=True)
    depends_on_service_id: Mapped[str] = mapped_column(String(63), primary_key=True)
    dependency_type: Mapped[str] = mapped_column(String(16), nullable=False)


class EventRecord(Base):
    """One canonical copy of an accepted or consumed envelope."""

    __tablename__ = "events"
    __table_args__ = (
        CheckConstraint(
            "event_type IN ('telemetry', 'deployment', 'change')", name="ck_event_type"
        ),
        Index("ix_events_occurred_at", "occurred_at"),
        Index("ix_events_service_occurred", "service_id", "occurred_at"),
        Index("ix_events_correlation", "correlation_id"),
    )

    event_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    event_type: Mapped[str] = mapped_column(String(32), nullable=False)
    schema_version: Mapped[str] = mapped_column(String(16), nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    producer: Mapped[str] = mapped_column(String(63), nullable=False)
    environment_id: Mapped[str] = mapped_column(String(63), nullable=False)
    service_id: Mapped[str | None] = mapped_column(
        String(63), ForeignKey("services.service_id", ondelete="RESTRICT"), nullable=True
    )
    correlation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), nullable=False)
    causation_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    telemetry_metric_name: Mapped[str | None] = mapped_column(String(63), nullable=True)
    telemetry_value: Mapped[float | None] = mapped_column(Float, nullable=True)
    payload_json: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, nullable=False)
    content_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    accepted_at: Mapped[datetime] = mapped_column(
        UTCDateTime(), default=utc_now, server_default=func.now(), nullable=False
    )
    first_consumed_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)


class OutboxRecord(Base):
    """Publication state referencing its event, without duplicating its payload."""

    __tablename__ = "outbox"
    __table_args__ = (
        CheckConstraint(
            "status IN ('pending', 'leased', 'published', 'blocked')", name="ck_outbox_status"
        ),
        CheckConstraint("attempts >= 0", name="ck_outbox_attempts_nonnegative"),
        Index("ix_outbox_ready", "status", "available_at", "created_at"),
    )

    event_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("events.event_id", ondelete="CASCADE"), primary_key=True
    )
    topic: Mapped[str] = mapped_column(String(249), nullable=False)
    message_key: Mapped[str] = mapped_column(String(128), nullable=False)
    trace_context_json: Mapped[dict[str, Any] | None] = mapped_column(PayloadJSON, nullable=True)
    status: Mapped[str] = mapped_column(
        String(16), default="pending", server_default="pending", nullable=False
    )
    attempts: Mapped[int] = mapped_column(Integer, default=0, server_default="0", nullable=False)
    available_at: Mapped[datetime] = mapped_column(
        UTCDateTime(), default=utc_now, server_default=func.now(), nullable=False
    )
    lease_until: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    lease_token: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        UTCDateTime(), default=utc_now, server_default=func.now(), nullable=False
    )
    published_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)


class InboxRecord(Base):
    """Durable consumer deduplication key and source Kafka position."""

    __tablename__ = "inbox"
    __table_args__ = (
        UniqueConstraint(
            "consumer_name", "source_topic", "source_partition", "source_offset",
            name="uq_inbox_source_position",
        ),
        Index("ix_inbox_processed_at", "processed_at"),
        CheckConstraint("source_partition >= 0", name="ck_inbox_partition_nonnegative"),
        CheckConstraint("source_offset >= 0", name="ck_inbox_offset_nonnegative"),
    )

    consumer_name: Mapped[str] = mapped_column(String(128), primary_key=True)
    event_id: Mapped[UUID] = mapped_column(
        Uuid(as_uuid=True), ForeignKey("events.event_id", ondelete="CASCADE"), primary_key=True
    )
    source_topic: Mapped[str] = mapped_column(String(249), nullable=False)
    source_partition: Mapped[int] = mapped_column(Integer, nullable=False)
    source_offset: Mapped[int] = mapped_column(Integer, nullable=False)
    processed_at: Mapped[datetime] = mapped_column(
        UTCDateTime(), default=utc_now, server_default=func.now(), nullable=False
    )


class DetectionResultRecord(Base):
    __tablename__ = "detection_results"
    __table_args__ = (UniqueConstraint("event_id", "detector_version", name="uq_detection_event_version"),)
    event_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("events.event_id", ondelete="CASCADE"), primary_key=True)
    detector_version: Mapped[str] = mapped_column(String(32), primary_key=True)
    status: Mapped[str] = mapped_column(String(24), nullable=False)
    observed_value: Mapped[float] = mapped_column(Float, nullable=False)
    baseline_median: Mapped[float | None] = mapped_column(Float, nullable=True)
    baseline_mad: Mapped[float | None] = mapped_column(Float, nullable=True)
    robust_score: Mapped[float | None] = mapped_column(Float, nullable=True)
    is_outlier: Mapped[bool] = mapped_column(default=False, nullable=False)
    is_anomalous: Mapped[bool] = mapped_column(nullable=False)
    explanation: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), default=utc_now, nullable=False)


class AlertRecord(Base):
    __tablename__ = "alerts"
    __table_args__ = (UniqueConstraint("fingerprint", name="uq_alert_fingerprint"), Index("ix_alerts_env_service_status", "environment_id", "service_id", "status"))
    alert_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    fingerprint: Mapped[str] = mapped_column(String(128), nullable=False)
    environment_id: Mapped[str] = mapped_column(String(63), nullable=False)
    service_id: Mapped[str] = mapped_column(String(63), ForeignKey("services.service_id", ondelete="RESTRICT"), nullable=False)
    detector_name: Mapped[str] = mapped_column(String(63), nullable=False)
    detector_version: Mapped[str] = mapped_column(String(32), nullable=False)
    detector_config: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, nullable=False)
    metric_name: Mapped[str] = mapped_column(String(63), nullable=False)
    observed_value: Mapped[float] = mapped_column(Float, nullable=False)
    baseline_value: Mapped[float] = mapped_column(Float, nullable=False)
    score: Mapped[float] = mapped_column(Float, nullable=False)
    severity_signal: Mapped[str] = mapped_column(String(16), nullable=False)
    window_start: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    window_end: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    first_detected_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    last_updated_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    status: Mapped[str] = mapped_column(String(16), default="open", nullable=False)
    explanation: Mapped[str] = mapped_column(Text, nullable=False)


class AlertEventRecord(Base):
    __tablename__ = "alert_events"
    alert_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("alerts.alert_id", ondelete="CASCADE"), primary_key=True)
    event_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("events.event_id", ondelete="RESTRICT"), primary_key=True)
    relation: Mapped[str] = mapped_column(String(16), default="support", nullable=False)


class IncidentRecord(Base):
    __tablename__ = "incidents"
    incident_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    environment_id: Mapped[str] = mapped_column(String(63), nullable=False)
    title: Mapped[str] = mapped_column(String(160), nullable=False)
    summary: Mapped[str] = mapped_column(Text, nullable=False)
    incident_type: Mapped[str] = mapped_column(String(40), nullable=False)
    severity: Mapped[str] = mapped_column(String(8), nullable=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False)
    first_observed_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    last_updated_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    correlation_rationale: Mapped[str] = mapped_column(Text, nullable=False)
    trace_context_json: Mapped[dict[str, Any] | None] = mapped_column(PayloadJSON, nullable=True)


class IncidentAlertRecord(Base):
    __tablename__ = "incident_alerts"
    incident_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="CASCADE"), primary_key=True)
    alert_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("alerts.alert_id", ondelete="RESTRICT"), primary_key=True)
    rationale: Mapped[str] = mapped_column(Text, nullable=False)


class IncidentServiceRecord(Base):
    __tablename__ = "incident_services"
    incident_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="CASCADE"), primary_key=True)
    service_id: Mapped[str] = mapped_column(String(63), ForeignKey("services.service_id", ondelete="RESTRICT"), primary_key=True)


class IncidentHistoryRecord(Base):
    __tablename__ = "incident_history"
    history_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    incident_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False, index=True)
    previous_state: Mapped[str | None] = mapped_column(String(24), nullable=True)
    new_state: Mapped[str] = mapped_column(String(24), nullable=False)
    actor: Mapped[str] = mapped_column(String(128), nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    reason: Mapped[str] = mapped_column(Text, nullable=False)
    correlation_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)


class ModelPredictionRecord(Base):
    __tablename__ = "model_predictions"
    __table_args__ = (Index("ix_model_predictions_task_time", "task", "predicted_at"),)
    prediction_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    task: Mapped[str] = mapped_column(String(40), nullable=False)
    model_version: Mapped[str] = mapped_column(String(64), nullable=False)
    feature_schema_version: Mapped[str] = mapped_column(String(64), nullable=False)
    predicted_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    observation_start: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    observation_end: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    feature_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    output_json: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, nullable=False)


class KnowledgeDocumentRecord(Base):
    """Stable identity for an original local file or source-system record."""
    __tablename__ = "knowledge_documents"
    __table_args__ = (UniqueConstraint("document_type", "source_ref", name="uq_knowledge_source"),
                      Index("ix_knowledge_documents_type", "document_type"))
    document_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    document_type: Mapped[str] = mapped_column(String(32), nullable=False)
    source_ref: Mapped[str] = mapped_column(String(512), nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)


class KnowledgeDocumentVersionRecord(Base):
    """Immutable content/metadata snapshot; source records remain authoritative."""
    __tablename__ = "knowledge_document_versions"
    __table_args__ = (
        UniqueConstraint("document_id", "content_hash", "schema_version", name="uq_knowledge_doc_hash"),
        Index("ix_knowledge_versions_state", "state", "observed_at"),
        Index("uq_knowledge_one_active_version", "document_id", unique=True,
            postgresql_where=text("state = 'active'"), sqlite_where=text("state = 'active'")),
        CheckConstraint("state IN ('active', 'superseded', 'deleted')", name="ck_knowledge_version_state"),
        CheckConstraint("trust_level IN ('maintained', 'source_record', 'generated_metadata', 'derived_summary')", name="ck_knowledge_trust"),
    )
    version_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    document_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("knowledge_documents.document_id", ondelete="RESTRICT"), nullable=False)
    version_number: Mapped[int] = mapped_column(Integer, nullable=False)
    schema_version: Mapped[str] = mapped_column(String(16), nullable=False)
    title: Mapped[str] = mapped_column(String(240), nullable=False)
    body: Mapped[str] = mapped_column(Text, nullable=False)
    service_id: Mapped[str | None] = mapped_column(String(63), ForeignKey("services.service_id", ondelete="RESTRICT"), nullable=True)
    environment_id: Mapped[str | None] = mapped_column(String(63), nullable=True)
    incident_family: Mapped[str | None] = mapped_column(String(40), nullable=True)
    severity: Mapped[str | None] = mapped_column(String(8), nullable=True)
    tags_json: Mapped[list[str]] = mapped_column(PayloadJSON, default=list, nullable=False)
    metadata_json: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, default=dict, nullable=False)
    source_version: Mapped[str] = mapped_column(String(128), nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    source_created_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    source_updated_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    observed_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    ingested_at: Mapped[datetime] = mapped_column(UTCDateTime(), default=utc_now, nullable=False)
    trust_level: Mapped[str] = mapped_column(String(24), nullable=False)
    provenance_json: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, default=dict, nullable=False)
    state: Mapped[str] = mapped_column(String(16), default="active", nullable=False)


class KnowledgeEmbeddingRecord(Base):
    """Content-addressed cache lets re-indexing reuse identical local embeddings."""
    __tablename__ = "knowledge_embedding_cache"
    model_version: Mapped[str] = mapped_column(String(128), primary_key=True)
    text_hash: Mapped[str] = mapped_column(String(64), primary_key=True)
    dimensions: Mapped[int] = mapped_column(Integer, nullable=False)
    embedding: Mapped[list[float]] = mapped_column(Vector(384).with_variant(JSON(), "sqlite"), nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), default=utc_now, nullable=False)


class KnowledgeChunkRecord(Base):
    __tablename__ = "knowledge_chunks"
    __table_args__ = (
        UniqueConstraint("version_id", "chunker_version", "chunk_index", name="uq_knowledge_chunk_order"),
        ForeignKeyConstraint(["embedding_model_version", "embedding_text_hash"],
            ["knowledge_embedding_cache.model_version", "knowledge_embedding_cache.text_hash"],
            ondelete="SET NULL"),
        Index("ix_knowledge_chunks_version", "version_id", "chunker_version"),
    )
    chunk_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    version_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("knowledge_document_versions.version_id", ondelete="CASCADE"), nullable=False)
    chunker_version: Mapped[str] = mapped_column(String(32), nullable=False)
    chunk_index: Mapped[int] = mapped_column(Integer, nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    section_path: Mapped[list[str]] = mapped_column(PayloadJSON, default=list, nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    embedding_model_version: Mapped[str | None] = mapped_column(String(128), nullable=True)
    embedding_text_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    search_vector: Mapped[str | None] = mapped_column(TSVECTOR().with_variant(Text(), "sqlite"), nullable=True)


class KnowledgeIngestionRunRecord(Base):
    __tablename__ = "knowledge_ingestion_runs"
    run_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    source_name: Mapped[str] = mapped_column(String(32), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    started_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    finished_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    documents_seen: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    documents_added: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    documents_updated: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    documents_unchanged: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    failed_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    manifest_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    chunker_version: Mapped[str] = mapped_column(String(32), nullable=False)
    embedding_model_version: Mapped[str] = mapped_column(String(128), nullable=False)


class KnowledgeIngestionFailureRecord(Base):
    __tablename__ = "knowledge_ingestion_failures"
    failure_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    run_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("knowledge_ingestion_runs.run_id", ondelete="CASCADE"), nullable=False, index=True)
    source_ref: Mapped[str] = mapped_column(String(512), nullable=False)
    error_type: Mapped[str] = mapped_column(String(128), nullable=False)
    error_message: Mapped[str] = mapped_column(String(512), nullable=False)
    retryable: Mapped[bool] = mapped_column(Boolean, nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime(), default=utc_now, nullable=False)


class InvestigationRecord(Base):
    """Durable supervisor-owned workflow for one incident investigation request."""
    __tablename__ = "investigations"
    __table_args__ = (
        UniqueConstraint("incident_id", "idempotency_key", name="uq_investigation_request"),
        CheckConstraint("state IN ('CREATED','TRIAGING','INVESTIGATING','SYNTHESIZING','RECOMMENDING','WAITING_RETRY','PARTIALLY_FAILED','COMPLETED','FAILED','CANCELLED')", name="ck_investigation_state"),
        Index("ix_investigations_state_updated", "state", "updated_at"),
        Index("ix_investigations_incident", "incident_id", "created_at"),
    )
    investigation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    incident_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False)
    state: Mapped[str] = mapped_column(String(24), nullable=False)
    workflow_version: Mapped[str] = mapped_column(String(32), nullable=False)
    provider_mode: Mapped[str] = mapped_column(String(24), nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    deadline_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    insufficient_evidence: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    result_json: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, default=dict, nullable=False)


class InvestigationTaskRecord(Base):
    """Idempotent task queue row with a fenced worker lease."""
    __tablename__ = "investigation_tasks"
    __table_args__ = (
        UniqueConstraint("investigation_id", "agent_name", "task_key", name="uq_investigation_task_key"),
        CheckConstraint("status IN ('pending','running','retry_wait','succeeded','failed','skipped','cancelled')", name="ck_investigation_task_status"),
        Index("ix_investigation_tasks_claim", "status", "available_at", "lease_until"),
        Index("ix_investigation_tasks_investigation", "investigation_id", "agent_name"),
    )
    task_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    investigation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False)
    agent_name: Mapped[str] = mapped_column(String(40), nullable=False)
    task_key: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    attempt_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False)
    timeout_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    available_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    lease_owner: Mapped[str | None] = mapped_column(String(128), nullable=True)
    lease_token: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    lease_until: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    result_json: Mapped[dict[str, Any] | None] = mapped_column(PayloadJSON, nullable=True)
    last_error_type: Mapped[str | None] = mapped_column(String(128), nullable=True)


class InvestigationTaskAttemptRecord(Base):
    __tablename__ = "investigation_task_attempts"
    __table_args__ = (
        UniqueConstraint("task_id", "attempt_number", name="uq_investigation_task_attempt"),
        CheckConstraint("status IN ('running','succeeded','retry_wait','failed','timed_out','cancelled')", name="ck_investigation_attempt_status"),
        Index("ix_investigation_attempt_task", "task_id", "started_at"),
    )
    attempt_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    task_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigation_tasks.task_id", ondelete="CASCADE"), nullable=False)
    attempt_number: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    started_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    duration_ms: Mapped[float | None] = mapped_column(Float, nullable=True)
    provider: Mapped[str] = mapped_column(String(64), nullable=False)
    tool_call_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    result_json: Mapped[dict[str, Any] | None] = mapped_column(PayloadJSON, nullable=True)
    error_type: Mapped[str | None] = mapped_column(String(128), nullable=True)


class InvestigationEvidenceRecord(Base):
    __tablename__ = "investigation_evidence"
    __table_args__ = (
        UniqueConstraint("investigation_id", "source_type", "source_id", "finding_key", name="uq_investigation_evidence_source"),
        CheckConstraint("evidence_class IN ('observed_fact','retrieved_guidance','historical_fact','hypothesis')", name="ck_investigation_evidence_class"),
        Index("ix_investigation_evidence_investigation", "investigation_id", "service_id", "observed_at"),
    )
    evidence_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    investigation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False)
    incident_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False)
    task_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigation_tasks.task_id", ondelete="RESTRICT"), nullable=False)
    source_type: Mapped[str] = mapped_column(String(32), nullable=False)
    source_id: Mapped[str] = mapped_column(String(256), nullable=False)
    source_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    source_version: Mapped[str | None] = mapped_column(String(128), nullable=True)
    service_id: Mapped[str | None] = mapped_column(String(63), nullable=True)
    environment_id: Mapped[str | None] = mapped_column(String(63), nullable=True)
    observed_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    window_start: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    window_end: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    summary: Mapped[str] = mapped_column(String(1200), nullable=False)
    finding_supported: Mapped[str] = mapped_column(String(500), nullable=False)
    evidence_class: Mapped[str] = mapped_column(String(24), nullable=False)
    finding_key: Mapped[str] = mapped_column(String(96), nullable=False)
    attributes_json: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, default=dict, nullable=False)
    provenance_json: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, default=dict, nullable=False)
    citation: Mapped[str | None] = mapped_column(String(768), nullable=True)


class InvestigationHypothesisRecord(Base):
    __tablename__ = "investigation_hypotheses"
    __table_args__ = (
        CheckConstraint("status IN ('proposed','supported','rejected','inconclusive')", name="ck_investigation_hypothesis_status"),
        CheckConstraint("confidence_score >= 0 AND confidence_score <= 1", name="ck_investigation_hypothesis_confidence"),
        UniqueConstraint("investigation_id", "hypothesis_key", name="uq_investigation_hypothesis_key"),
        Index("ix_investigation_hypothesis_rank", "investigation_id", "ranking"),
    )
    hypothesis_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    investigation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False)
    incident_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False)
    hypothesis_key: Mapped[str] = mapped_column(String(128), nullable=False)
    title: Mapped[str] = mapped_column(String(200), nullable=False)
    explanation: Mapped[str] = mapped_column(Text, nullable=False)
    suspected_service_id: Mapped[str | None] = mapped_column(String(63), nullable=True)
    candidate_incident_family: Mapped[str | None] = mapped_column(String(40), nullable=True)
    confidence_score: Mapped[float] = mapped_column(Float, nullable=False)
    confidence_interpretation: Mapped[str] = mapped_column(String(200), nullable=False)
    causal_reasoning: Mapped[str] = mapped_column(Text, nullable=False)
    assumptions_json: Mapped[list[str]] = mapped_column(PayloadJSON, default=list, nullable=False)
    missing_information_json: Mapped[list[str]] = mapped_column(PayloadJSON, default=list, nullable=False)
    ranking: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)


class InvestigationHypothesisEvidenceRecord(Base):
    __tablename__ = "investigation_hypothesis_evidence"
    __table_args__ = (CheckConstraint("relation IN ('supports','contradicts')", name="ck_hypothesis_evidence_relation"),)
    hypothesis_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigation_hypotheses.hypothesis_id", ondelete="CASCADE"), primary_key=True)
    evidence_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigation_evidence.evidence_id", ondelete="RESTRICT"), primary_key=True)
    relation: Mapped[str] = mapped_column(String(16), nullable=False)


class InvestigationProposalRecord(Base):
    __tablename__ = "investigation_proposals"
    __table_args__ = (
        CheckConstraint("status IN ('proposed','pending_approval','approved','rejected','expired')", name="ck_investigation_proposal_status"),
        Index("ix_investigation_proposals_investigation", "investigation_id"),
    )
    proposal_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    investigation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False)
    hypothesis_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigation_hypotheses.hypothesis_id", ondelete="RESTRICT"), nullable=False)
    target_services_json: Mapped[list[str]] = mapped_column(PayloadJSON, nullable=False)
    action_category: Mapped[str] = mapped_column(String(64), nullable=False)
    action_parameters_json: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, default=dict, nullable=False)
    explanation: Mapped[str] = mapped_column(Text, nullable=False)
    expected_effect: Mapped[str] = mapped_column(Text, nullable=False)
    risk: Mapped[str] = mapped_column(String(500), nullable=False)
    blast_radius: Mapped[str] = mapped_column(String(500), nullable=False)
    prerequisites_json: Mapped[list[str]] = mapped_column(PayloadJSON, nullable=False)
    rollback_plan: Mapped[str] = mapped_column(Text, nullable=False)
    evidence_ids_json: Mapped[list[str]] = mapped_column(PayloadJSON, nullable=False)
    supporting_evidence_ids_json: Mapped[list[str]] = mapped_column(PayloadJSON, default=list, nullable=False)
    contradicting_evidence_ids_json: Mapped[list[str]] = mapped_column(PayloadJSON, default=list, nullable=False)
    confidence_score: Mapped[float] = mapped_column(Float, nullable=False)
    limitations_json: Mapped[list[str]] = mapped_column(PayloadJSON, nullable=False)
    proposal_version: Mapped[int] = mapped_column(Integer, default=1, nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    expires_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)


class InvestigationProposalApprovalRecord(Base):
    __tablename__ = "investigation_proposal_approvals"
    __table_args__ = (
        UniqueConstraint("proposal_id", name="uq_proposal_decision"),
        CheckConstraint("decision IN ('approved','rejected')", name="ck_proposal_approval_decision"),
        Index("ix_proposal_approval_history", "investigation_id", "decided_at"),
    )
    approval_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    investigation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigations.investigation_id", ondelete="RESTRICT"), nullable=False)
    incident_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False)
    proposal_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigation_proposals.proposal_id", ondelete="RESTRICT"), nullable=False)
    proposal_version: Mapped[int] = mapped_column(Integer, nullable=False)
    proposal_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    requested_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    approver_identity: Mapped[str] = mapped_column(String(128), nullable=False)
    decision: Mapped[str] = mapped_column(String(16), nullable=False)
    decided_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    comments: Mapped[str | None] = mapped_column(String(1000), nullable=True)
    authorization_context_json: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, nullable=False)
    audit_metadata_json: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, nullable=False)
    revoked_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    revoked_by: Mapped[str | None] = mapped_column(String(128), nullable=True)
    revocation_reason: Mapped[str | None] = mapped_column(String(500), nullable=True)


class RemediationExecutionRecord(Base):
    __tablename__ = "remediation_executions"
    __table_args__ = (
        UniqueConstraint("idempotency_key", name="uq_execution_idempotency_key"),
        UniqueConstraint("approval_id", name="uq_execution_approval_consumed"),
        CheckConstraint("status IN ('PENDING','VALIDATING','APPROVED_FOR_EXECUTION','EXECUTING','EXECUTED','REJECTED','FAILED','TIMED_OUT','CANCELLED','PARTIALLY_COMPLETED','UNCERTAIN')", name="ck_execution_status"),
        Index("ix_remediation_execution_incident", "incident_id", "created_at"),
    )
    execution_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    incident_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False)
    investigation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigations.investigation_id", ondelete="RESTRICT"), nullable=False)
    proposal_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigation_proposals.proposal_id", ondelete="RESTRICT"), nullable=False)
    approval_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigation_proposal_approvals.approval_id", ondelete="RESTRICT"), nullable=False)
    action_snapshot_json: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, nullable=False)
    action_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    requested_by: Mapped[str] = mapped_column(String(128), nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    started_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    completed_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    result_json: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, default=dict, nullable=False)
    lease_token: Mapped[str | None] = mapped_column(String(64), nullable=True)
    lease_expires_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)


class RemediationExecutionAttemptRecord(Base):
    __tablename__ = "remediation_execution_attempts"
    attempt_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    execution_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("remediation_executions.execution_id", ondelete="CASCADE"), nullable=False, index=True)
    attempt_number: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    started_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(UTCDateTime(), nullable=True)
    result_json: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, default=dict, nullable=False)


class RemediationExecutionAuditRecord(Base):
    __tablename__ = "remediation_execution_audit"
    audit_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    execution_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("remediation_executions.execution_id", ondelete="CASCADE"), nullable=False, index=True)
    from_status: Mapped[str | None] = mapped_column(String(32), nullable=True)
    to_status: Mapped[str] = mapped_column(String(32), nullable=False)
    actor: Mapped[str] = mapped_column(String(128), nullable=False)
    reason: Mapped[str] = mapped_column(String(500), nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)


class ExecutionRejectionAuditRecord(Base):
    __tablename__ = "execution_rejection_audit"
    rejection_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    requested_by: Mapped[str] = mapped_column(String(128), nullable=False)
    incident_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    investigation_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    proposal_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    approval_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    idempotency_key: Mapped[str | None] = mapped_column(String(128), nullable=True)
    reason: Mapped[str] = mapped_column(String(500), nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)


class SimulatedServiceStateRecord(Base):
    __tablename__ = "simulated_service_states"
    service_id: Mapped[str] = mapped_column(String(63), ForeignKey("services.service_id", ondelete="RESTRICT"), primary_key=True)
    deployment_version: Mapped[str] = mapped_column(String(64), nullable=False)
    configuration_id: Mapped[str] = mapped_column(String(64), nullable=False)
    restart_generation: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    replicas: Mapped[int] = mapped_column(Integer, nullable=False)
    queue_depth: Mapped[float] = mapped_column(Float, nullable=False)
    last_execution_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)


class SimulatorActionReceiptRecord(Base):
    __tablename__ = "simulator_action_receipts"
    execution_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    action_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    result_json: Mapped[dict[str, Any]] = mapped_column(PayloadJSON, nullable=False)
    applied_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)


class RecoveryVerificationRecord(Base):
    __tablename__ = "recovery_verifications"
    __table_args__ = (Index("ix_verification_execution_created", "execution_id", "created_at"),)
    verification_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    execution_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("remediation_executions.execution_id", ondelete="RESTRICT"), nullable=False)
    plan_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigation_verification_plans.plan_id", ondelete="RESTRICT"), nullable=True)
    incident_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False)
    investigation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigations.investigation_id", ondelete="RESTRICT"), nullable=False)
    outcome: Mapped[str] = mapped_column(String(24), nullable=False)
    observation_start: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    observation_end: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    event_ids_json: Mapped[list[str]] = mapped_column(PayloadJSON, nullable=False)
    conditions_json: Mapped[list[dict[str, Any]]] = mapped_column(PayloadJSON, nullable=False)
    missing_data_json: Mapped[list[str]] = mapped_column(PayloadJSON, nullable=False)
    algorithm_version: Mapped[str] = mapped_column(String(32), nullable=False)
    reasoning: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)


class RecoveryVerificationAuditRecord(Base):
    __tablename__ = "recovery_verification_audit"
    audit_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    verification_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("recovery_verifications.verification_id", ondelete="CASCADE"), nullable=False)
    actor: Mapped[str] = mapped_column(String(128), nullable=False)
    reason: Mapped[str] = mapped_column(String(500), nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)


class InvestigationGenerationRecord(Base):
    __tablename__ = "investigation_generations"
    __table_args__ = (
        Index("ix_investigation_generation_task", "task_id", "started_at"),
    )
    generation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    investigation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False)
    incident_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("incidents.incident_id", ondelete="RESTRICT"), nullable=False)
    task_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigation_tasks.task_id", ondelete="CASCADE"), nullable=False)
    agent_name: Mapped[str] = mapped_column(String(40), nullable=False)
    provider: Mapped[str] = mapped_column(String(64), nullable=False)
    model_name: Mapped[str | None] = mapped_column(String(128), nullable=True)
    model_version: Mapped[str | None] = mapped_column(String(128), nullable=True)
    prompt_version: Mapped[str] = mapped_column(String(64), nullable=False)
    generation_purpose: Mapped[str] = mapped_column(String(32), nullable=False)
    started_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
    duration_ms: Mapped[float | None] = mapped_column(Float, nullable=True)
    prompt_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True)
    completion_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True)
    outcome: Mapped[str] = mapped_column(String(40), nullable=False)
    error_code: Mapped[str | None] = mapped_column(String(64), nullable=True)
    response_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)


class InvestigationVerificationPlanRecord(Base):
    __tablename__ = "investigation_verification_plans"
    __table_args__ = (Index("ix_investigation_verification_plans_investigation", "investigation_id"),)
    plan_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    investigation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False)
    hypothesis_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigation_hypotheses.hypothesis_id", ondelete="RESTRICT"), nullable=False)
    proposal_id: Mapped[UUID | None] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigation_proposals.proposal_id", ondelete="RESTRICT"), nullable=True)
    target_services_json: Mapped[list[str]] = mapped_column(PayloadJSON, nullable=False)
    signals_json: Mapped[list[dict[str, Any]]] = mapped_column(PayloadJSON, nullable=False)
    expected_conditions_json: Mapped[list[str]] = mapped_column(PayloadJSON, nullable=False)
    observation_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    minimum_samples: Mapped[int] = mapped_column(Integer, default=3, nullable=False)
    max_telemetry_age_seconds: Mapped[int] = mapped_column(Integer, default=90, nullable=False)
    consecutive_healthy_windows: Mapped[int] = mapped_column(Integer, default=3, nullable=False)
    timeout_seconds: Mapped[int] = mapped_column(Integer, default=300, nullable=False)
    failure_conditions_json: Mapped[list[str]] = mapped_column(PayloadJSON, nullable=False)
    status: Mapped[str] = mapped_column(String(24), default="planned_not_executed", nullable=False)


class InvestigationAuditRecord(Base):
    __tablename__ = "investigation_audit"
    audit_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    investigation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False, index=True)
    from_state: Mapped[str | None] = mapped_column(String(24), nullable=True)
    to_state: Mapped[str] = mapped_column(String(24), nullable=False)
    actor: Mapped[str] = mapped_column(String(128), nullable=False)
    reason: Mapped[str] = mapped_column(String(500), nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)


class InvestigationToolCallRecord(Base):
    __tablename__ = "investigation_tool_calls"
    tool_call_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), primary_key=True)
    investigation_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigations.investigation_id", ondelete="CASCADE"), nullable=False, index=True)
    task_id: Mapped[UUID] = mapped_column(Uuid(as_uuid=True), ForeignKey("investigation_tasks.task_id", ondelete="CASCADE"), nullable=False)
    agent_name: Mapped[str] = mapped_column(String(40), nullable=False)
    tool_name: Mapped[str] = mapped_column(String(64), nullable=False)
    arguments_sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    result_count: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    duration_ms: Mapped[float] = mapped_column(Float, nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(UTCDateTime(), nullable=False)
