from datetime import datetime, timezone
from uuid import uuid4

import pytest
from pydantic import ValidationError

from atlas.domain import (
    EventEnvelope,
    EventType,
    IncidentSeverity,
    IncidentType,
    ScenarioDefinition,
    Service,
    ServiceDependency,
    TelemetryEvent,
)
from atlas.scenarios import SCENARIOS


def telemetry_payload() -> TelemetryEvent:
    return TelemetryEvent(
        scenario_id="traffic-spike-checkout",
        scenario_version="1.0",
        seed=3,
        sample_index=0,
        phase="baseline",
        metric_name="latency_ms",
        value=12.5,
        unit="ms",
    )


def envelope_data(**overrides):
    return {
        "event_id": uuid4(),
        "event_type": EventType.TELEMETRY,
        "schema_version": "1.0",
        "occurred_at": datetime(2025, 1, 1, tzinfo=timezone.utc),
        "producer": "atlas-simulator",
        "environment_id": "atlas-local",
        "service_id": "checkout",
        "correlation_id": uuid4(),
        "payload": telemetry_payload(),
        **overrides,
    }


def test_service_and_dependency_models_validate():
    assert Service(service_id="checkout", display_name="Checkout", criticality="critical", owner_team="commerce")
    with pytest.raises(ValidationError):
        Service(service_id="Invalid ID", display_name="bad", criticality="critical", owner_team="commerce")
    with pytest.raises(ValidationError):
        ServiceDependency(service_id="checkout", depends_on_service_id="checkout")


def test_incident_enums_are_explicit():
    assert IncidentType("traffic_spike") is IncidentType.TRAFFIC_SPIKE
    assert IncidentSeverity("sev1") is IncidentSeverity.SEV1


def test_envelope_accepts_valid_payload():
    envelope = EventEnvelope.model_validate(envelope_data())
    assert envelope.payload.metric_name == "latency_ms"


@pytest.mark.parametrize(
    "overrides",
    [
        {"schema_version": "2.0"},
        {"occurred_at": datetime(2025, 1, 1)},
        {"occurred_at": datetime(2025, 1, 1, tzinfo=timezone.utc).astimezone()},
        {"event_type": EventType.DEPLOYMENT},
        {"producer": "Bad Producer"},
    ],
)
def test_invalid_envelopes_are_rejected(overrides):
    with pytest.raises(ValidationError):
        EventEnvelope.model_validate(envelope_data(**overrides))


def test_non_finite_telemetry_is_rejected():
    with pytest.raises(ValidationError):
        TelemetryEvent(
            scenario_id="traffic-spike-checkout",
            scenario_version="1.0",
            seed=1,
            sample_index=0,
            phase="baseline",
            metric_name="latency_ms",
            value=float("nan"),
            unit="ms",
        )


def test_scenario_rejects_downstream_not_in_affected():
    original = SCENARIOS["traffic-spike-checkout"]
    raw = original.model_dump()
    raw["downstream_service_ids"] = ("database",)
    with pytest.raises(ValidationError):
        ScenarioDefinition.model_validate(raw)
