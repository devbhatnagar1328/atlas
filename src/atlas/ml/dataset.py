"""Offline labels and grouped datasets built from existing simulator contracts."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from atlas.domain import EventType, TelemetryEvent
from atlas.ml.features import DEFAULT_CADENCE_SECONDS, LOOKBACK_SECONDS, extract_features
from atlas.scenarios import SCENARIOS
from atlas.simulator import simulate_scenario
from atlas.topology import SERVICES

FAILURE_HORIZON_SECONDS = 30 * 60
SEVERITY_ORDER = ("sev1", "sev2", "sev3", "sev4")


@dataclass(frozen=True)
class Sample:
    features: dict[str, float | None]
    label: str
    group: str
    scenario_id: str
    seed: int
    prediction_at: datetime


@dataclass(frozen=True)
class DatasetBundle:
    classification: tuple[Sample, ...]
    severity: tuple[Sample, ...]
    failure_risk: tuple[Sample, ...]
    failure_risk_censored: int
    scenario_manifest: tuple[dict[str, Any], ...]
    lookback_seconds: int = LOOKBACK_SECONDS
    cadence_seconds: int = DEFAULT_CADENCE_SECONDS


def build_datasets(*, lookback_seconds: int = LOOKBACK_SECONDS,
                   cadence_seconds: int = DEFAULT_CADENCE_SECONDS) -> DatasetBundle:
    """Generate features from past telemetry; labels are attached only afterward.

    Incident/severity rows represent the root service at each fault sample. The
    split group is a complete scenario run, never an individual telemetry row.
    """
    classification: list[Sample] = []
    severity: list[Sample] = []
    risk: list[Sample] = []
    censored = 0
    manifest = []
    for scenario_id, scenario in sorted(SCENARIOS.items()):
        events = simulate_scenario(scenario)
        telemetry = [e for e in events if e.event_type == EventType.TELEMETRY and
                     isinstance(e.payload, TelemetryEvent)]
        manifest.append({"scenario_id": scenario_id, "scenario_version": scenario.version,
            "seed": scenario.seed, "event_count": len(events), "run_group": scenario_id,
            "start": min(e.occurred_at for e in events).isoformat(),
            "end": max(e.occurred_at for e in events).isoformat()})

        root_fault_times = sorted({e.occurred_at for e in telemetry
            if e.service_id == scenario.root_cause_service_id and e.payload.phase == "fault"})
        for prediction_at in root_fault_times:
            # Feature extraction is strictly before prediction_at. phase is read
            # only here, after features, to select supervised target rows.
            feature = extract_features(events, scenario.root_cause_service_id, prediction_at,
                lookback_seconds=lookback_seconds, cadence_seconds=cadence_seconds)
            classification.append(Sample(feature, scenario.incident_type.value, scenario_id,
                scenario_id, scenario.seed, prediction_at))
            severity.append(Sample(feature, scenario.expected_severity.value, scenario_id,
                scenario_id, scenario.seed, prediction_at))

        times = sorted({e.occurred_at for e in telemetry})
        end = max(e.occurred_at for e in events)
        start = min(e.occurred_at for e in events)
        for prediction_at in times:
            if prediction_at + timedelta(seconds=FAILURE_HORIZON_SECONDS) > end:
                censored += len(SERVICES)
                continue
            for service in SERVICES:
                failure_at = start + timedelta(seconds=scenario.fault_onset_seconds)
                future_failure = (service.service_id in scenario.affected_service_ids and
                    prediction_at < failure_at <= prediction_at + timedelta(seconds=FAILURE_HORIZON_SECONDS))
                label = "failure_within_30m" if future_failure else "no_failure_within_30m"
                risk.append(Sample(extract_features(events, service.service_id, prediction_at,
                    lookback_seconds=lookback_seconds, cadence_seconds=cadence_seconds), label,
                    scenario_id, scenario_id, scenario.seed, prediction_at))

    return DatasetBundle(tuple(classification), tuple(severity), tuple(risk), censored, tuple(manifest),
        lookback_seconds, cadence_seconds)
