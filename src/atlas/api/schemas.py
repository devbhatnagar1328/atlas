"""HTTP request and response schemas, separate from storage models."""

from __future__ import annotations

from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from atlas.domain import EventEnvelope


class BatchIngestionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    events: list[EventEnvelope] = Field(min_length=1, max_length=100)


class EventIngestionResult(BaseModel):
    event_id: UUID
    duplicate: bool
    status: str


class BatchIngestionResult(BaseModel):
    accepted: int
    duplicates: int
    results: list[EventIngestionResult]


class HealthResult(BaseModel):
    status: str
    components: dict[str, str] = Field(default_factory=dict)


class ExecutionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    incident_id: UUID
    investigation_id: UUID
    proposal_id: UUID
    approval_id: UUID
    idempotency_key: str = Field(min_length=1, max_length=128)


class RevocationRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    reason: str = Field(min_length=1, max_length=500)


class IncidentClosureRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    reason: str = Field(min_length=1, max_length=500)


class ErrorResult(BaseModel):
    detail: str
