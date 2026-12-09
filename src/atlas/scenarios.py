"""Versioned deterministic ground-truth scenarios."""

from atlas.domain import (
    ChangeKind,
    EvidenceKind,
    ExpectedEvidence,
    IncidentSeverity,
    IncidentType,
    RecoveryCondition,
    ScenarioDefinition,
)
from atlas.topology import DEPENDENCIES, SERVICES, downstream_services, validate_dependency_graph


validate_dependency_graph(SERVICES, DEPENDENCIES)


def _scenario(
    *,
    scenario_id: str,
    title: str,
    incident_type: IncidentType,
    root_cause: str,
    service_id: str,
    evidence: tuple[ExpectedEvidence, ...],
    severity: IncidentSeverity,
    impact: str,
    recovery: tuple[RecoveryCondition, ...],
    seed: int,
) -> ScenarioDefinition:
    downstream = downstream_services(service_id, SERVICES, DEPENDENCIES)
    affected = (service_id, *downstream)
    return ScenarioDefinition(
        scenario_id=scenario_id,
        version="1.0",
        title=title,
        incident_type=incident_type,
        root_cause=root_cause,
        root_cause_service_id=service_id,
        affected_service_ids=affected,
        downstream_service_ids=downstream,
        fault_onset_seconds=180,
        fault_duration_seconds=120,
        expected_evidence=evidence,
        expected_severity=severity,
        impact=impact,
        recovery_conditions=recovery,
        seed=seed,
    )


SCENARIOS: dict[str, ScenarioDefinition] = {
    "deployment-regression-inventory": _scenario(
        scenario_id="deployment-regression-inventory",
        title="Inventory deployment increases latency and errors",
        incident_type=IncidentType.DEPLOYMENT_REGRESSION,
        root_cause="A newly deployed inventory release causes slow and failing reads.",
        service_id="inventory",
        evidence=(
            ExpectedEvidence(kind=EvidenceKind.DEPLOYMENT, service_id="inventory", signal="release_change", description="Inventory version changes at fault onset."),
            ExpectedEvidence(kind=EvidenceKind.TELEMETRY, service_id="inventory", signal="latency_ms", description="Inventory latency rises sharply after the deployment."),
            ExpectedEvidence(kind=EvidenceKind.TELEMETRY, service_id="inventory", signal="error_rate", description="Inventory errors rise sharply after the deployment."),
        ),
        severity=IncidentSeverity.SEV2,
        impact="Checkout requests that require inventory are slower and may fail.",
        recovery=(RecoveryCondition(service_id="inventory", metric_name="error_rate", operator="lte", threshold=0.05),),
        seed=1101,
    ),
    "dependency-failure-database": _scenario(
        scenario_id="dependency-failure-database",
        title="Database dependency becomes unavailable",
        incident_type=IncidentType.DEPENDENCY_FAILURE,
        root_cause="The shared database stops serving requests, affecting dependent services.",
        service_id="database",
        evidence=(
            ExpectedEvidence(kind=EvidenceKind.CHANGE, service_id="database", signal=ChangeKind.DEPENDENCY_FAILURE.value, description="Simulator injects a database dependency failure at fault onset."),
            ExpectedEvidence(kind=EvidenceKind.TELEMETRY, service_id="database", signal="availability_pct", description="Database availability drops during the failure."),
            ExpectedEvidence(kind=EvidenceKind.TELEMETRY, service_id="checkout", signal="error_rate", description="Dependent checkout error rate increases."),
        ),
        severity=IncidentSeverity.SEV1,
        impact="Multiple customer-facing services cannot complete database-backed work.",
        recovery=(RecoveryCondition(service_id="database", metric_name="availability_pct", operator="gte", threshold=99.0),),
        seed=2202,
    ),
    "resource-saturation-checkout": _scenario(
        scenario_id="resource-saturation-checkout",
        title="Checkout CPU saturation degrades requests",
        incident_type=IncidentType.RESOURCE_SATURATION,
        root_cause="Checkout CPU utilization saturates and causes elevated latency and errors.",
        service_id="checkout",
        evidence=(
            ExpectedEvidence(kind=EvidenceKind.CHANGE, service_id="checkout", signal=ChangeKind.RESOURCE_PRESSURE.value, description="Simulator injects resource pressure at fault onset."),
            ExpectedEvidence(kind=EvidenceKind.TELEMETRY, service_id="checkout", signal="cpu_pct", description="Checkout CPU approaches saturation."),
            ExpectedEvidence(kind=EvidenceKind.TELEMETRY, service_id="checkout", signal="latency_ms", description="Checkout latency increases during saturation."),
        ),
        severity=IncidentSeverity.SEV2,
        impact="Checkout is partially degraded while resource pressure persists.",
        recovery=(RecoveryCondition(service_id="checkout", metric_name="cpu_pct", operator="lte", threshold=75.0),),
        seed=3303,
    ),
    "traffic-spike-checkout": _scenario(
        scenario_id="traffic-spike-checkout",
        title="Traffic surge overwhelms checkout capacity",
        incident_type=IncidentType.TRAFFIC_SPIKE,
        root_cause="A sudden request surge exceeds checkout's normal processing capacity.",
        service_id="checkout",
        evidence=(
            ExpectedEvidence(kind=EvidenceKind.CHANGE, service_id="checkout", signal=ChangeKind.TRAFFIC_INCREASE.value, description="Simulator injects a traffic increase at fault onset."),
            ExpectedEvidence(kind=EvidenceKind.TELEMETRY, service_id="checkout", signal="request_rate", description="Checkout request rate rises well above baseline."),
            ExpectedEvidence(kind=EvidenceKind.TELEMETRY, service_id="checkout", signal="queue_depth", description="Checkout queue depth grows during the surge."),
        ),
        severity=IncidentSeverity.SEV2,
        impact="Checkout requests queue and response times increase for users.",
        recovery=(RecoveryCondition(service_id="checkout", metric_name="request_rate", operator="lte", threshold=130.0),),
        seed=4404,
    ),
    "queue-backlog-notifications": _scenario(
        scenario_id="queue-backlog-notifications",
        title="Notification workers stop draining their queue",
        incident_type=IncidentType.QUEUE_BACKLOG_FAILURE,
        root_cause="Notification processing slows, causing a growing asynchronous work backlog.",
        service_id="notifications",
        evidence=(
            ExpectedEvidence(kind=EvidenceKind.CHANGE, service_id="notifications", signal=ChangeKind.QUEUE_PROCESSING_FAILURE.value, description="Simulator injects a queue-processing failure at fault onset."),
            ExpectedEvidence(kind=EvidenceKind.TELEMETRY, service_id="notifications", signal="queue_depth", description="Notification queue depth grows throughout the fault."),
            ExpectedEvidence(kind=EvidenceKind.TELEMETRY, service_id="notifications", signal="latency_ms", description="Notification processing latency increases."),
        ),
        severity=IncidentSeverity.SEV3,
        impact="Notifications are delayed while synchronous checkout remains available.",
        recovery=(RecoveryCondition(service_id="notifications", metric_name="queue_depth", operator="lte", threshold=20.0),),
        seed=5505,
    ),
}


def get_scenario(scenario_id: str) -> ScenarioDefinition:
    """Return a known scenario by stable ID."""

    try:
        return SCENARIOS[scenario_id]
    except KeyError as exc:
        raise ValueError(f"unknown scenario {scenario_id!r}; choose from {', '.join(SCENARIOS)}") from exc
