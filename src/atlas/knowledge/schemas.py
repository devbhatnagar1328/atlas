"""Typed knowledge documents and deterministic retrieval contracts."""
from __future__ import annotations

from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from atlas.knowledge import DOCUMENT_SCHEMA_VERSION


class KnowledgeType(StrEnum):
    RUNBOOK = "runbook"
    SERVICE_DOCUMENTATION = "service_documentation"
    CHANGE_RECORD = "change_record"
    HISTORICAL_INCIDENT = "historical_incident"
    TELEMETRY_SUMMARY = "telemetry_summary"


class KnowledgeState(StrEnum):
    ACTIVE = "active"
    SUPERSEDED = "superseded"
    DELETED = "deleted"


class TrustLevel(StrEnum):
    MAINTAINED = "maintained"
    SOURCE_RECORD = "source_record"
    GENERATED_METADATA = "generated_metadata"
    DERIVED_SUMMARY = "derived_summary"


class KnowledgeDocument(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    document_type: KnowledgeType
    title: str = Field(min_length=1, max_length=240)
    body: str = Field(min_length=1, max_length=2_000_000)
    source_ref: str = Field(min_length=1, max_length=512)
    source_version: str = Field(min_length=1, max_length=128)
    service_id: str | None = Field(default=None, max_length=63)
    environment_id: str | None = Field(default=None, max_length=63)
    incident_family: str | None = Field(default=None, max_length=40)
    severity: str | None = Field(default=None, max_length=8)
    tags: tuple[str, ...] = Field(default=(), max_length=32)
    metadata: dict[str, Any] = Field(default_factory=dict)
    provenance: dict[str, Any] = Field(default_factory=dict)
    trust_level: TrustLevel
    source_created_at: datetime | None = None
    source_updated_at: datetime | None = None
    observed_at: datetime | None = None
    schema_version: str = DOCUMENT_SCHEMA_VERSION

    @field_validator("source_ref", "source_version")
    @classmethod
    def reject_control_chars(cls, value: str) -> str:
        if any(ord(char) < 32 for char in value):
            raise ValueError("source identifiers may not contain control characters")
        return value

    @field_validator("source_created_at", "source_updated_at", "observed_at")
    @classmethod
    def timestamps_must_be_utc(cls, value: datetime | None) -> datetime | None:
        if value is not None and (value.tzinfo is None or value.utcoffset() != timedelta(0)):
            raise ValueError("knowledge timestamps must be timezone-aware UTC")
        return value


class RetrievalMode(StrEnum):
    LEXICAL = "lexical"
    VECTOR = "vector"
    HYBRID = "hybrid"


class RetrievalQuery(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    query_text: str = Field(min_length=1, max_length=1000)
    service_ids: tuple[str, ...] = Field(default=(), max_length=20)
    environment_id: str | None = Field(default=None, max_length=63)
    document_types: tuple[KnowledgeType, ...] = Field(default=(), max_length=5)
    incident_family: str | None = Field(default=None, max_length=40)
    time_start: datetime | None = None
    time_end: datetime | None = None
    result_count: int = Field(default=5, ge=1, le=50)
    include_superseded: bool = False

    @model_validator(mode="after")
    def validate_time_range(self) -> RetrievalQuery:
        for value in (self.time_start, self.time_end):
            if value is not None and (value.tzinfo is None or value.utcoffset() != timedelta(0)):
                raise ValueError("time filters must be timezone-aware UTC")
        if self.time_start and self.time_end and self.time_start > self.time_end:
            raise ValueError("time_start must be no later than time_end")
        return self


class RetrievalHit(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    document_id: UUID
    version_id: UUID
    chunk_id: UUID
    title: str
    source_type: KnowledgeType
    excerpt: str
    section_path: tuple[str, ...]
    source_ref: str
    source_version: str
    source_hash: str
    state: KnowledgeState
    trust_level: TrustLevel
    evidence_category: str
    citation: str
    retrieval_method: RetrievalMode
    rank: int
    lexical_rank: int | None = None
    vector_rank: int | None = None
    rrf_score: float | None = None
    lexical_score: float | None = None
    vector_distance: float | None = None


class RetrievalResponse(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    mode: RetrievalMode
    backend: str
    degraded: bool = False
    degraded_reason: str | None = None
    hits: tuple[RetrievalHit, ...]
