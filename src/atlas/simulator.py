"""Deterministic event generation, kept separate from domain serialization."""

from __future__ import annotations

import json
import random
from datetime import datetime, timedelta, timezone
from uuid import NAMESPACE_URL, UUID, uuid5

from pydantic import Field

from atlas.domain import (
    ChangeEvent,
    ChangeKind,
    DeploymentEvent,
    EventEnvelope,
    EventType,
    ScenarioDefinition,
    TelemetryEvent,
)
from atlas.domain import DomainModel
from atlas.topology import DEPENDENCIES, SERVICES


DEFAULT_START = datetime(2025, 1, 1, tzinfo=timezone.utc)
ENVIRONMENT_ID = "atlas-local"
PRODUCER = "atlas-simulator"
METRICS: tuple[tuple[str, str], ...] = (
    ("availability_pct", "percent"),
    ("cpu_pct", "percent"),
    ("error_rate", "ratio"),
    ("latency_ms", "ms"),
    ("queue_depth", "items"),
    ("request_rate", "requests_per_second"),
)
BASELINES: dict[str, dict[str, float]] = {
    "checkout": {"availability_pct": 100.0, "cpu_pct": 42.0, "error_rate": 0.01, "latency_ms": 120.0, "queue_depth": 8.0, "request_rate": 100.0},
    "inventory": {"availability_pct": 100.0, "cpu_pct": 35.0, "error_rate": 0.01, "latency_ms": 70.0, "queue_depth": 3.0, "request_rate": 55.0},
    "payments": {"availability_pct": 100.0, "cpu_pct": 38.0, "error_rate": 0.01, "latency_ms": 160.0, "queue_depth": 2.0, "request_rate": 40.0},
    "authentication": {"availability_pct": 100.0, "cpu_pct": 28.0, "error_rate": 0.005, "latency_ms": 35.0, "queue_depth": 1.0, "request_rate": 75.0},
    "users": {"availability_pct": 100.0, "cpu_pct": 25.0, "error_rate": 0.005, "latency_ms": 45.0, "queue_depth": 1.0, "request_rate": 28.0},
    "database": {"availability_pct": 100.0, "cpu_pct": 48.0, "error_rate": 0.005, "latency_ms": 12.0, "queue_depth": 4.0, "request_rate": 220.0},
    "notifications": {"availability_pct": 100.0, "cpu_pct": 22.0, "error_rate": 0.005, "latency_ms": 90.0, "queue_depth": 12.0, "request_rate": 16.0},
}


class SimulationConfig(DomainModel):
    """Sampling controls that affect both event values and event identity."""

    sampling_interval_seconds: int = Field(default=30, ge=5, le=3600)
    post_recovery_seconds: int = Field(default=120, ge=0, le=86400)
    environment_id: str = Field(default=ENVIRONMENT_ID, pattern=r"^[a-z][a-z0-9_-]{0,62}$")


def _scenario_namespace(scenario: ScenarioDefinition, config: SimulationConfig, start_at: datetime) -> UUID:
    identity = {
        "scenario": scenario.model_dump(mode="json"),
        "config": config.model_dump(mode="json"),
        "start_at": start_at.isoformat(),
    }
    return uuid5(NAMESPACE_URL, json.dumps(identity, sort_keys=True, separators=(",", ":")))


def _event_id(namespace: UUID, key: str) -> UUID:
    return uuid5(namespace, key)


def _fault_change_kind(scenario: ScenarioDefinition) -> ChangeKind:
    return {
        "deployment_regression": ChangeKind.DEPLOYMENT,
        "dependency_failure": ChangeKind.DEPENDENCY_FAILURE,
        "resource_saturation": ChangeKind.RESOURCE_PRESSURE,
        "traffic_spike": ChangeKind.TRAFFIC_INCREASE,
        "queue_backlog_failure": ChangeKind.QUEUE_PROCESSING_FAILURE,
    }[scenario.incident_type.value]


def _signals(
    scenario: ScenarioDefinition,
    service_id: str,
    offset_seconds: int,
    rng: random.Random,
) -> dict[str, float]:
    base = BASELINES[service_id]
    signals = {
        "availability_pct": base["availability_pct"] + rng.uniform(-0.03, 0.0),
        "cpu_pct": base["cpu_pct"] + rng.uniform(-2.0, 2.0),
        "error_rate": max(0.0, base["error_rate"] + rng.uniform(-0.003, 0.003)),
        "latency_ms": max(1.0, base["latency_ms"] + rng.uniform(-5.0, 5.0)),
        "queue_depth": max(0.0, base["queue_depth"] + rng.uniform(-1.0, 1.0)),
        "request_rate": max(0.0, base["request_rate"] + rng.uniform(-3.0, 3.0)),
    }
    onset = scenario.fault_onset_seconds
    recovery = onset + scenario.fault_duration_seconds
    if offset_seconds < onset or offset_seconds >= recovery:
        return {key: round(value, 4) for key, value in signals.items()}

    target = scenario.root_cause_service_id
    downstream = set(scenario.downstream_service_ids)
    direct_effect = service_id == target
    propagated_effect = service_id in downstream
    kind = scenario.incident_type.value

    if kind == "deployment_regression":
        if direct_effect:
            signals["latency_ms"] *= 4.5
            signals["error_rate"] = 0.34
            signals["cpu_pct"] += 14.0
        elif propagated_effect and service_id == "checkout":
            signals["latency_ms"] *= 2.1
            signals["error_rate"] += 0.10
    elif kind == "dependency_failure":
        if direct_effect:
            signals.update(availability_pct=0.0, cpu_pct=4.0, error_rate=0.98, latency_ms=5000.0, queue_depth=0.0)
        elif propagated_effect:
            signals["latency_ms"] *= 3.0
            signals["error_rate"] = min(0.9, signals["error_rate"] + 0.48)
            signals["availability_pct"] = 65.0
    elif kind == "resource_saturation":
        if direct_effect:
            signals["cpu_pct"] = 97.0 + rng.uniform(-1.0, 1.0)
            signals["latency_ms"] *= 3.2
            signals["error_rate"] += 0.16
        elif propagated_effect and service_id == "database":
            signals["cpu_pct"] += 14.0
            signals["latency_ms"] *= 1.5
    elif kind == "traffic_spike":
        if direct_effect:
            signals["request_rate"] *= 4.2
            signals["cpu_pct"] += 38.0
            signals["queue_depth"] += 75.0
            signals["latency_ms"] *= 2.4
            signals["error_rate"] += 0.08
        elif propagated_effect:
            signals["request_rate"] *= 1.7
            signals["cpu_pct"] += 12.0
            signals["latency_ms"] *= 1.35
    elif kind == "queue_backlog_failure":
        if direct_effect:
            elapsed = offset_seconds - onset
            signals["queue_depth"] = base["queue_depth"] + 110.0 + elapsed * 0.9
            signals["latency_ms"] *= 8.0
            signals["cpu_pct"] = max(8.0, signals["cpu_pct"] - 8.0)
        elif propagated_effect and service_id == "checkout":
            # Asynchronous notification lag is visible, but does not imply checkout failure.
            signals["queue_depth"] += 2.0

    return {key: round(max(0.0, value), 4) for key, value in signals.items()}


def simulate_scenario(
    scenario: ScenarioDefinition,
    config: SimulationConfig | None = None,
    *,
    start_at: datetime = DEFAULT_START,
) -> list[EventEnvelope]:
    """Generate a reproducible, chronologically ordered event stream.

    The timeline begins at ``start_at``. Fault onset is a scenario-relative
    offset, and recovery begins after ``fault_duration_seconds``. The first
    post-recovery sample is emitted at the recovery boundary.
    """

    config = config or SimulationConfig()
    if start_at.tzinfo is None or start_at.utcoffset() != timedelta(0):
        raise ValueError("start_at must be timezone-aware UTC")
    service_ids = {service.service_id for service in SERVICES}
    unknown = set(scenario.affected_service_ids) - service_ids
    if unknown:
        raise ValueError(f"scenario references services absent from topology: {sorted(unknown)}")

    namespace = _scenario_namespace(scenario, config, start_at)
    correlation_id = _event_id(namespace, "correlation")
    change_id = _event_id(namespace, "fault-change")
    change_event_id = _event_id(
        namespace,
        "deployment" if scenario.incident_type.value == "deployment_regression" else "change",
    )
    onset = scenario.fault_onset_seconds
    recovery = onset + scenario.fault_duration_seconds
    end = recovery + config.post_recovery_seconds
    offsets = set(range(0, end + 1, config.sampling_interval_seconds))
    offsets.update((onset, recovery, end))
    ordered_offsets = sorted(offset for offset in offsets if offset <= end)
    rng = random.Random(scenario.seed)
    events: list[EventEnvelope] = []

    for offset in ordered_offsets:
        occurred_at = start_at + timedelta(seconds=offset)
        if offset == onset:
            kind = _fault_change_kind(scenario)
            change = ChangeEvent(
                scenario_id=scenario.scenario_id,
                scenario_version=scenario.version,
                seed=scenario.seed,
                change_id=change_id,
                change_kind=kind,
                target_service_id=scenario.root_cause_service_id,
                description=scenario.root_cause,
            )
            if scenario.incident_type.value == "deployment_regression":
                payload = DeploymentEvent(
                    scenario_id=scenario.scenario_id,
                    scenario_version=scenario.version,
                    seed=scenario.seed,
                    change_id=change_id,
                    service_id=scenario.root_cause_service_id,
                    previous_version="1.4.2",
                    new_version="1.5.0",
                )
                events.append(
                    EventEnvelope(
                        event_id=change_event_id,
                        event_type=EventType.DEPLOYMENT,
                        schema_version="1.0",
                        occurred_at=occurred_at,
                        producer=PRODUCER,
                        environment_id=config.environment_id,
                        service_id=payload.service_id,
                        correlation_id=correlation_id,
                        causation_id=None,
                        payload=payload,
                    )
                )
            else:
                events.append(
                    EventEnvelope(
                        event_id=change_event_id,
                        event_type=EventType.CHANGE,
                        schema_version="1.0",
                        occurred_at=occurred_at,
                        producer=PRODUCER,
                        environment_id=config.environment_id,
                        service_id=change.target_service_id,
                        correlation_id=correlation_id,
                        causation_id=None,
                        payload=change,
                    )
                )

        sample_index = ordered_offsets.index(offset)
        if offset < onset:
            phase = "baseline"
        elif offset < recovery:
            phase = "fault"
        else:
            phase = "recovery"
        for service in sorted(SERVICES, key=lambda item: item.service_id):
            metrics = _signals(scenario, service.service_id, offset, rng)
            for metric_name, unit in METRICS:
                payload = TelemetryEvent(
                    scenario_id=scenario.scenario_id,
                    scenario_version=scenario.version,
                    seed=scenario.seed,
                    sample_index=sample_index,
                    phase=phase,
                    metric_name=metric_name,
                    value=metrics[metric_name],
                    unit=unit,
                )
                events.append(
                    EventEnvelope(
                        event_id=_event_id(
                            namespace,
                            f"telemetry:{offset}:{service.service_id}:{metric_name}",
                        ),
                        event_type=EventType.TELEMETRY,
                        schema_version="1.0",
                        occurred_at=occurred_at,
                        producer=PRODUCER,
                        environment_id=config.environment_id,
                        service_id=service.service_id,
                        correlation_id=correlation_id,
                        causation_id=change_event_id if offset >= onset else None,
                        payload=payload,
                    )
                )
    return events
