"""Infrastructure-independent domain models and event contracts."""

from __future__ import annotations

from datetime import datetime, timedelta
from enum import StrEnum
from typing import Annotated, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


IDENTIFIER_PATTERN = r"^[a-z][a-z0-9_-]{0,62}$"
SUPPORTED_SCHEMA_VERSION = "1.0"
Identifier = Annotated[str, Field(pattern=IDENTIFIER_PATTERN)]


class DomainModel(BaseModel):
    """Strict immutable base for validated domain data."""

    model_config = ConfigDict(extra="forbid", frozen=True, str_strip_whitespace=True)


class IncidentType(StrEnum):
    DEPLOYMENT_REGRESSION = "deployment_regression"
    DEPENDENCY_FAILURE = "dependency_failure"
    RESOURCE_SATURATION = "resource_saturation"
    TRAFFIC_SPIKE = "traffic_spike"
    QUEUE_BACKLOG_FAILURE = "queue_backlog_failure"


class IncidentSeverity(StrEnum):
    SEV1 = "sev1"
    SEV2 = "sev2"
    SEV3 = "sev3"
    SEV4 = "sev4"


class EventType(StrEnum):
    TELEMETRY = "telemetry"
    DEPLOYMENT = "deployment"
    CHANGE = "change"


class EvidenceKind(StrEnum):
    TELEMETRY = "telemetry"
    DEPLOYMENT = "deployment"
    CHANGE = "change"


class ChangeKind(StrEnum):
    DEPLOYMENT = "deployment"
    DEPENDENCY_FAILURE = "dependency_failure"
    RESOURCE_PRESSURE = "resource_pressure"
    TRAFFIC_INCREASE = "traffic_increase"
    QUEUE_PROCESSING_FAILURE = "queue_processing_failure"


class Service(DomainModel):
    """A simulated deployable service."""

    service_id: Identifier
    display_name: str = Field(min_length=1, max_length=100)
    criticality: Literal["critical", "high", "medium", "low"]
    owner_team: Identifier


class ServiceDependency(DomainModel):
    """A directed dependency: ``service_id`` depends on ``depends_on_service_id``."""

    service_id: Identifier
    depends_on_service_id: Identifier
    dependency_type: Literal["synchronous", "asynchronous", "storage"] = "synchronous"

    @model_validator(mode="after")
    def dependency_is_not_self_referential(self) -> ServiceDependency:
        if self.service_id == self.depends_on_service_id:
            raise ValueError("a service cannot depend on itself")
        return self


class TelemetryEvent(DomainModel):
    """A single measured service signal at a point in time."""

    scenario_id: Identifier
    scenario_version: str = Field(pattern=r"^\d+\.\d+$")
    seed: int = Field(ge=0)
    sample_index: int = Field(ge=0)
    phase: Literal["baseline", "fault", "recovery"]
    metric_name: Identifier
    value: float = Field(allow_inf_nan=False)
    unit: str = Field(min_length=1, max_length=32)


class DeploymentEvent(DomainModel):
    """A deployment change emitted by the simulator."""

    scenario_id: Identifier
    scenario_version: str = Field(pattern=r"^\d+\.\d+$")
    seed: int = Field(ge=0)
    change_id: UUID
    service_id: Identifier
    previous_version: str = Field(min_length=1, max_length=64)
    new_version: str = Field(min_length=1, max_length=64)
    outcome: Literal["simulated"] = "simulated"


class ChangeEvent(DomainModel):
    """A non-deployment fault-injection or configuration change."""

    scenario_id: Identifier
    scenario_version: str = Field(pattern=r"^\d+\.\d+$")
    seed: int = Field(ge=0)
    change_id: UUID
    change_kind: ChangeKind
    target_service_id: Identifier
    description: str = Field(min_length=1, max_length=240)


EventPayload = TelemetryEvent | DeploymentEvent | ChangeEvent


class EventEnvelope(DomainModel):
    """Versioned transport-neutral wrapper around a domain event payload."""

    event_id: UUID
    event_type: EventType
    schema_version: str
    occurred_at: datetime
    producer: Identifier
    environment_id: Identifier
    service_id: Identifier | None = None
    correlation_id: UUID
    causation_id: UUID | None = None
    payload: EventPayload

    @field_validator("occurred_at")
    @classmethod
    def timestamp_must_be_utc(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() != timedelta(0):
            raise ValueError("occurred_at must be timezone-aware UTC")
        return value

    @field_validator("schema_version")
    @classmethod
    def schema_version_must_be_supported(cls, value: str) -> str:
        if value != SUPPORTED_SCHEMA_VERSION:
            raise ValueError(
                f"unsupported schema_version {value!r}; supported version is "
                f"{SUPPORTED_SCHEMA_VERSION!r}"
            )
        return value

    @model_validator(mode="after")
    def type_matches_payload(self) -> EventEnvelope:
        expected = {
            EventType.TELEMETRY: TelemetryEvent,
            EventType.DEPLOYMENT: DeploymentEvent,
            EventType.CHANGE: ChangeEvent,
        }[self.event_type]
        if not isinstance(self.payload, expected):
            raise ValueError(
                f"event_type {self.event_type.value!r} requires {expected.__name__} payload"
            )
        payload_service_id = getattr(self.payload, "service_id", None)
        if isinstance(self.payload, ChangeEvent):
            payload_service_id = self.payload.target_service_id
        if self.service_id is not None and payload_service_id is not None:
            if self.service_id != payload_service_id:
                raise ValueError("envelope service_id must match payload service")
        return self


class ExpectedEvidence(DomainModel):
    """Evidence category and signal that a scenario should produce."""

    kind: EvidenceKind
    service_id: Identifier
    signal: Identifier
    description: str = Field(min_length=1, max_length=240)


class RecoveryCondition(DomainModel):
    """A measurable condition required to call simulated recovery successful."""

    service_id: Identifier
    metric_name: Identifier
    operator: Literal["lte", "gte"]
    threshold: float = Field(allow_inf_nan=False)
    consecutive_samples: int = Field(default=2, ge=1, le=20)


class ScenarioDefinition(DomainModel):
    """Ground-truth specification for one deterministic fault scenario."""

    scenario_id: Identifier
    version: str = Field(pattern=r"^\d+\.\d+$")
    title: str = Field(min_length=1, max_length=120)
    incident_type: IncidentType
    root_cause: str = Field(min_length=1, max_length=240)
    root_cause_service_id: Identifier
    affected_service_ids: tuple[Identifier, ...] = Field(min_length=1)
    downstream_service_ids: tuple[Identifier, ...] = ()
    fault_onset_seconds: int = Field(ge=1)
    fault_duration_seconds: int = Field(ge=1)
    expected_evidence: tuple[ExpectedEvidence, ...] = Field(min_length=1)
    expected_severity: IncidentSeverity
    impact: str = Field(min_length=1, max_length=400)
    recovery_conditions: tuple[RecoveryCondition, ...] = Field(min_length=1)
    seed: int = Field(ge=0)

    @model_validator(mode="after")
    def validate_service_membership(self) -> ScenarioDefinition:
        affected = set(self.affected_service_ids)
        if len(affected) != len(self.affected_service_ids):
            raise ValueError("affected_service_ids must be unique")
        if self.root_cause_service_id not in affected:
            raise ValueError("root cause service must be included in affected services")
        if not set(self.downstream_service_ids).issubset(affected):
            raise ValueError("downstream services must be included in affected services")
        if self.root_cause_service_id in self.downstream_service_ids:
            raise ValueError("root cause service cannot also be downstream")
        if any(item.service_id not in affected for item in self.expected_evidence):
            raise ValueError("expected evidence services must be affected services")
        if any(item.service_id not in affected for item in self.recovery_conditions):
            raise ValueError("recovery condition services must be affected services")
        return self
