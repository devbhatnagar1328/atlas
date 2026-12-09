"""Strict Pydantic contracts shared by tools, agents, persistence and API."""
from __future__ import annotations

from datetime import datetime, timedelta
from enum import StrEnum
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, model_validator


def simulated_action_spec(family: str | None) -> tuple[str, dict[str, Any]]:
    """Map a supported incident family to fixed simulator parameters."""
    return {
        "deployment_regression": ("rollback_deployment", {"target_version": "known-good"}),
        "resource_saturation": ("restart_service", {}),
        "queue_backlog_failure": ("clear_queue", {}),
        "dependency_failure": ("restart_service", {}),
        "traffic_spike": ("scale_service", {"replicas": 2}),
    }.get(family, ("restart_service", {}))


class WorkflowState(StrEnum):
    CREATED = "CREATED"
    TRIAGING = "TRIAGING"
    INVESTIGATING = "INVESTIGATING"
    SYNTHESIZING = "SYNTHESIZING"
    RECOMMENDING = "RECOMMENDING"
    WAITING_RETRY = "WAITING_RETRY"
    PARTIALLY_FAILED = "PARTIALLY_FAILED"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class TaskState(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    RETRY_WAIT = "retry_wait"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    SKIPPED = "skipped"
    CANCELLED = "cancelled"


class AgentName(StrEnum):
    TELEMETRY = "telemetry_investigator"
    DEPENDENCY = "dependency_investigator"
    KNOWLEDGE = "knowledge_investigator"
    SYNTHESIS = "root_cause_synthesizer"
    REMEDIATION = "remediation_recommender"
    VERIFICATION = "verification_planner"


class SourceType(StrEnum):
    EVENT = "event"
    ALERT = "alert"
    DETECTION = "detection"
    MODEL_PREDICTION = "model_prediction"
    SERVICE = "service"
    DEPENDENCY = "dependency"
    KNOWLEDGE_CHUNK = "knowledge_chunk"
    HISTORICAL_INCIDENT = "historical_incident"


class EvidenceClass(StrEnum):
    OBSERVED_FACT = "observed_fact"
    RETRIEVED_GUIDANCE = "retrieved_guidance"
    HISTORICAL_FACT = "historical_fact"
    HYPOTHESIS = "hypothesis"


class HypothesisStatus(StrEnum):
    PROPOSED = "proposed"
    SUPPORTED = "supported"
    REJECTED = "rejected"
    INCONCLUSIVE = "inconclusive"


class EvidenceDraft(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    evidence_id: UUID
    source_type: SourceType
    source_id: str = Field(min_length=1, max_length=256)
    source_hash: str | None = Field(default=None, max_length=64)
    source_version: str | None = Field(default=None, max_length=128)
    service_id: str | None = Field(default=None, max_length=63)
    environment_id: str | None = Field(default=None, max_length=63)
    observed_at: datetime | None = None
    window_start: datetime | None = None
    window_end: datetime | None = None
    summary: str = Field(min_length=1, max_length=1200)
    finding_supported: str = Field(min_length=1, max_length=500)
    evidence_class: EvidenceClass
    finding_key: str = Field(min_length=1, max_length=96)
    attributes: dict[str, Any] = Field(default_factory=dict)
    provenance: dict[str, Any] = Field(default_factory=dict)
    citation: str | None = Field(default=None, max_length=768)

    @model_validator(mode="after")
    def valid_utc_range(self):
        for value in (self.observed_at, self.window_start, self.window_end):
            if value is not None and (value.tzinfo is None or value.utcoffset() != timedelta(0)):
                raise ValueError("evidence timestamps must be UTC-aware")
        if self.window_start and self.window_end and self.window_start > self.window_end:
            raise ValueError("evidence window_start must be no later than window_end")
        return self


class AgentFinding(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    finding_id: UUID
    finding_key: str = Field(min_length=1, max_length=96)
    summary: str = Field(min_length=1, max_length=500)
    interpretation: str = Field(min_length=1, max_length=500)
    service_id: str | None = Field(default=None, max_length=63)
    candidate_family: str | None = Field(default=None, max_length=40)
    evidence_ids: tuple[UUID, ...] = Field(default=(), max_length=40)
    attributes: dict[str, Any] = Field(default_factory=dict)


class AgentResult(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    investigation_id: UUID
    incident_id: UUID
    agent_name: AgentName
    agent_version: str = Field(min_length=1, max_length=40)
    task_id: UUID
    execution_status: str = Field(pattern=r"^(succeeded|failed|timed_out)$")
    started_at: datetime
    completed_at: datetime
    findings: tuple[AgentFinding, ...] = Field(default=(), max_length=100)
    evidence: tuple[EvidenceDraft, ...] = Field(default=(), max_length=200)
    evidence_references: tuple[UUID, ...] = Field(default=(), max_length=500)
    uncertainty: tuple[str, ...] = Field(default=(), max_length=30)
    error_type: str | None = Field(default=None, max_length=128)
    provider: str = Field(default="deterministic", max_length=64)
    tool_call_count: int = Field(default=0, ge=0, le=100)
    generation_metadata: dict[str, Any] = Field(default_factory=dict)

    @model_validator(mode="after")
    def valid_result(self):
        if self.started_at.tzinfo is None or self.completed_at.tzinfo is None:
            raise ValueError("agent result timestamps must be timezone-aware")
        if self.completed_at < self.started_at:
            raise ValueError("agent completion cannot precede start")
        evidence_ids = {item.evidence_id for item in self.evidence}
        if not set(self.evidence_references).issubset(evidence_ids):
            raise ValueError("agent result contains an evidence reference not in its evidence batch")
        if any(not set(finding.evidence_ids).issubset(evidence_ids) for finding in self.findings):
            raise ValueError("agent finding references evidence outside its result")
        if self.execution_status == "succeeded" and self.error_type:
            raise ValueError("successful result cannot contain an error type")
        return self


class HypothesisDraft(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    hypothesis_key: str = Field(min_length=1, max_length=128)
    title: str = Field(min_length=1, max_length=200)
    explanation: str = Field(min_length=1, max_length=2000)
    suspected_service_id: str | None = Field(default=None, max_length=63)
    candidate_incident_family: str | None = Field(default=None, max_length=40)
    confidence_score: float = Field(ge=0, le=1)
    confidence_interpretation: str = Field(min_length=1, max_length=200)
    causal_reasoning: str = Field(min_length=1, max_length=3000)
    assumptions: tuple[str, ...] = Field(default=(), max_length=20)
    missing_information: tuple[str, ...] = Field(default=(), max_length=20)
    supporting_evidence_ids: tuple[UUID, ...] = Field(default=(), max_length=100)
    contradicting_evidence_ids: tuple[UUID, ...] = Field(default=(), max_length=100)
    ranking: int = Field(ge=1, le=20)
    status: HypothesisStatus

    @model_validator(mode="after")
    def no_overlap(self):
        if set(self.supporting_evidence_ids) & set(self.contradicting_evidence_ids):
            raise ValueError("evidence cannot both support and contradict a hypothesis")
        if self.status == HypothesisStatus.SUPPORTED and not self.supporting_evidence_ids:
            raise ValueError("supported hypothesis requires supporting evidence")
        return self


class ProposalDraft(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    hypothesis_key: str
    target_services: tuple[str, ...] = Field(min_length=1, max_length=20)
    action_category: str = Field(min_length=1, max_length=64)
    action_parameters: dict[str, Any] = Field(default_factory=dict, max_length=10)
    explanation: str = Field(min_length=1, max_length=2000)
    expected_effect: str = Field(min_length=1, max_length=1000)
    risk: str = Field(min_length=1, max_length=500)
    blast_radius: str = Field(min_length=1, max_length=500)
    prerequisites: tuple[str, ...] = Field(default=(), max_length=20)
    rollback_plan: str = Field(min_length=1, max_length=2000)
    evidence_ids: tuple[UUID, ...] = Field(min_length=1, max_length=100)
    supporting_evidence_ids: tuple[UUID, ...] = Field(default=(), max_length=100)
    contradicting_evidence_ids: tuple[UUID, ...] = Field(default=(), max_length=100)
    confidence_score: float = Field(ge=0, le=1)
    limitations: tuple[str, ...] = Field(default=(), max_length=20)
    status: str = Field(default="proposed", pattern=r"^proposed$")

    @model_validator(mode="after")
    def valid_evidence_scope(self):
        all_ids = set(self.evidence_ids)
        if not set(self.supporting_evidence_ids + self.contradicting_evidence_ids).issubset(all_ids):
            raise ValueError("proposal support and contradiction references must be in evidence_ids")
        if set(self.supporting_evidence_ids) & set(self.contradicting_evidence_ids):
            raise ValueError("proposal evidence cannot both support and contradict")
        return self


class VerificationPlanDraft(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    hypothesis_key: str
    target_services: tuple[str, ...] = Field(min_length=1, max_length=20)
    signals: tuple[dict[str, Any], ...] = Field(min_length=1, max_length=20)
    expected_conditions: tuple[str, ...] = Field(min_length=1, max_length=20)
    observation_seconds: int = Field(ge=60, le=3600)
    minimum_samples: int = Field(default=3, ge=2, le=20)
    max_telemetry_age_seconds: int = Field(default=90, ge=10, le=3600)
    consecutive_healthy_windows: int = Field(default=3, ge=2, le=10)
    timeout_seconds: int = Field(default=300, ge=30, le=3600)
    failure_conditions: tuple[str, ...] = Field(min_length=1, max_length=20)
    status: str = Field(default="planned_not_executed", pattern=r"^planned_not_executed$")


class WorkflowAgentResult(BaseModel):
    """Typed contract for synthesis and downstream planning task outputs."""
    model_config = ConfigDict(extra="forbid", frozen=True)
    investigation_id: UUID
    incident_id: UUID
    agent_name: AgentName
    agent_version: str = Field(min_length=1, max_length=40)
    task_id: UUID
    execution_status: str = Field(pattern=r"^(succeeded|failed|timed_out)$")
    started_at: datetime
    completed_at: datetime
    findings: tuple[AgentFinding, ...] = Field(default=(), max_length=100)
    evidence_references: tuple[UUID, ...] = Field(default=(), max_length=500)
    uncertainty: tuple[str, ...] = Field(default=(), max_length=30)
    error_type: str | None = Field(default=None, max_length=128)
    provider: str = Field(min_length=1, max_length=64)
    provider_mode: str = Field(min_length=1, max_length=40)
    tool_call_count: int = Field(default=0, ge=0, le=100)
    generation_metadata: dict[str, Any] = Field(default_factory=dict)
    hypotheses: tuple[HypothesisDraft, ...] = Field(default=(), max_length=10)
    proposals: tuple[ProposalDraft, ...] = Field(default=(), max_length=10)
    verification_plans: tuple[VerificationPlanDraft, ...] = Field(default=(), max_length=10)
    insufficient_evidence: bool = False
    missing_specialists: tuple[str, ...] = Field(default=(), max_length=10)

    @model_validator(mode="after")
    def valid_result(self):
        if self.started_at.tzinfo is None or self.completed_at.tzinfo is None:
            raise ValueError("workflow agent timestamps must be timezone-aware")
        if self.completed_at < self.started_at:
            raise ValueError("workflow agent completion cannot precede start")
        if self.execution_status == "succeeded" and self.error_type:
            raise ValueError("successful result cannot contain an error type")
        return self


class InvestigationCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    idempotency_key: str = Field(min_length=1, max_length=128)
    provider_mode: str | None = Field(default=None, pattern=r"^(deterministic|ollama)$")


class RetryRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    task_id: UUID | None = None


class ApprovalDecisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    comments: str | None = Field(default=None, max_length=1000)


class RemediationActionRequest(BaseModel):
    """Validation contract for a future executor; no current route executes it."""
    model_config = ConfigDict(extra="forbid", frozen=True)
    action_category: str = Field(pattern=r"^(review_maintained_runbook|rollback_deployment|scale_service|restart_service|restore_configuration|clear_queue)$")
    target_services: tuple[str, ...] = Field(min_length=1, max_length=10)
    parameters: dict[str, Any] = Field(default_factory=dict, max_length=10)
    preconditions: tuple[str, ...] = Field(min_length=1, max_length=20)
    risk_classification: str = Field(pattern=r"^(low|moderate|high|critical)$")
    expected_effect: str | None = Field(default=None, max_length=1000)
    rollback_metadata: str = Field(min_length=1, max_length=1000)
    approval_id: UUID
    proposal_id: UUID
    proposal_version: int = Field(ge=1)
    proposal_hash: str = Field(pattern=r"^[a-f0-9]{64}$")
    idempotency_key: str = Field(min_length=1, max_length=128)

    @model_validator(mode="after")
    def category_parameters(self):
        required = {"review_maintained_runbook": {"runbook_ref"}, "rollback_deployment": {"target_version"},
            "scale_service": {"replicas"}, "restart_service": set(),
            "restore_configuration": {"configuration_id"}, "clear_queue": set()}[self.action_category]
        if not required.issubset(self.parameters):
            raise ValueError("action parameters are incomplete for its allowlisted category")
        if set(self.parameters) - (required | {"change_ticket"}):
            raise ValueError("action contains parameters outside its category allowlist")
        if self.action_category == "scale_service" and not (
                isinstance(self.parameters.get("replicas"), int) and
                1 <= self.parameters["replicas"] <= 100):
            raise ValueError("scale_service replicas must be an integer from 1 to 100")
        if self.action_category == "rollback_deployment" and not (
                isinstance(self.parameters.get("target_version"), str) and
                1 <= len(self.parameters["target_version"]) <= 128):
            raise ValueError("rollback target_version must be a bounded string")
        for key in ("target_version", "configuration_id"):
            if key in self.parameters and (not isinstance(self.parameters[key], str) or not 1 <= len(self.parameters[key]) <= 128):
                raise ValueError(f"{key} must be a bounded string")
        if self.action_category == "review_maintained_runbook" and (not isinstance(self.parameters["runbook_ref"], str) or not 1 <= len(self.parameters["runbook_ref"]) <= 512):
            raise ValueError("runbook_ref must be a bounded string")
        return self


class InvestigationSummary(BaseModel):
    model_config = ConfigDict(extra="forbid")
    investigation_id: UUID
    incident_id: UUID
    state: WorkflowState
    workflow_version: str
    provider_mode: str
    summary: str | None
    insufficient_evidence: bool
    created_at: datetime
    updated_at: datetime
    deadline_at: datetime
    completed_at: datetime | None


class AlertContext(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    alert_id: UUID
    fingerprint: str
    service_id: str
    metric_name: str
    observed_value: float
    baseline_value: float
    score: float
    severity: str
    window_start: datetime
    window_end: datetime
    status: str
    explanation: str = Field(max_length=500)


class IncidentContext(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    investigation_id: UUID
    incident_id: UUID
    environment_id: str
    title: str
    summary: str = Field(max_length=1000)
    first_observed_at: datetime
    last_updated_at: datetime
    service_ids: tuple[str, ...] = Field(max_length=20)
    alerts: tuple[AlertContext, ...] = Field(max_length=100)
    window_start: datetime
    window_end: datetime


class TelemetryPoint(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    event_id: UUID
    service_id: str
    environment_id: str
    metric_name: str
    value: float
    occurred_at: datetime
    content_sha256: str
    baseline_median: float | None = None
    is_anomalous: bool = False


class ChangeFact(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    event_id: UUID
    service_id: str
    event_type: str
    change_kind: str | None = None
    previous_version: str | None = None
    new_version: str | None = None
    occurred_at: datetime
    content_sha256: str


class DependencyFact(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    service_id: str
    depends_on_service_id: str
    dependency_type: str
    service_criticality: str
    dependency_criticality: str
