from datetime import datetime, timedelta, timezone

import pytest

from atlas.domain import ChangeEvent, DeploymentEvent, EventType, TelemetryEvent
from atlas.scenarios import SCENARIOS
from atlas.simulator import SimulationConfig, simulate_scenario


@pytest.mark.parametrize("scenario_id", sorted(SCENARIOS))
def test_same_scenario_and_configuration_produce_identical_events(scenario_id):
    scenario = SCENARIOS[scenario_id]
    first = simulate_scenario(scenario)
    second = simulate_scenario(scenario)
    assert [event.model_dump(mode="json") for event in first] == [
        event.model_dump(mode="json") for event in second
    ]


def test_changed_seed_changes_stochastic_baseline_but_stays_reproducible():
    scenario = SCENARIOS["traffic-spike-checkout"]
    changed = scenario.model_copy(update={"seed": scenario.seed + 1})
    first = simulate_scenario(changed)
    second = simulate_scenario(changed)
    assert [event.model_dump(mode="json") for event in first] == [
        event.model_dump(mode="json") for event in second
    ]
    original = simulate_scenario(scenario)
    assert first[0].payload.value != original[0].payload.value


def test_configuration_and_start_time_are_part_of_deterministic_output():
    scenario = SCENARIOS["resource-saturation-checkout"]
    normal = simulate_scenario(scenario)
    changed = simulate_scenario(scenario, SimulationConfig(sampling_interval_seconds=20))
    assert normal[0].event_id != changed[0].event_id
    later = simulate_scenario(scenario, start_at=datetime(2025, 2, 1, tzinfo=timezone.utc))
    assert normal[0].occurred_at != later[0].occurred_at
    with pytest.raises(ValueError, match="UTC"):
        simulate_scenario(scenario, start_at=datetime(2025, 1, 1))


@pytest.mark.parametrize("scenario_id", sorted(SCENARIOS))
def test_events_are_utc_ordered_and_fault_starts_at_expected_time(scenario_id):
    scenario = SCENARIOS[scenario_id]
    events = simulate_scenario(scenario)
    assert events == sorted(events, key=lambda event: event.occurred_at)
    assert all(event.occurred_at.utcoffset() == timedelta(0) for event in events)
    telemetry = [event for event in events if event.event_type is EventType.TELEMETRY]
    onset = events[0].occurred_at + timedelta(seconds=scenario.fault_onset_seconds)
    assert any(event.occurred_at == onset for event in telemetry)
    assert all(event.payload.phase == "baseline" for event in telemetry if event.occurred_at < onset)
    assert any(event.payload.phase == "fault" for event in telemetry if event.occurred_at == onset)
    assert any(event.payload.phase == "recovery" for event in telemetry if event.occurred_at > onset + timedelta(seconds=scenario.fault_duration_seconds))


def test_scenario_ground_truth_is_attached_to_generated_events():
    for scenario in SCENARIOS.values():
        events = simulate_scenario(scenario)
        assert all(event.correlation_id == events[0].correlation_id for event in events)
        assert all(event.payload.scenario_id == scenario.scenario_id for event in events)
        assert {event.payload.seed for event in events} == {scenario.seed}
        change_events = [event for event in events if event.event_type in (EventType.CHANGE, EventType.DEPLOYMENT)]
        assert len(change_events) == 1
        assert change_events[0].occurred_at == events[0].occurred_at + timedelta(seconds=scenario.fault_onset_seconds)
        assert len({event.event_id for event in events}) == len(events)
        assert all(
            event.causation_id == change_events[0].event_id
            for event in events
            if event.event_type is EventType.TELEMETRY
            and event.occurred_at >= change_events[0].occurred_at
        )
        assert scenario.expected_severity is not None
        assert scenario.root_cause_service_id in scenario.affected_service_ids


def test_fault_families_have_distinguishable_root_signals():
    def fault_values(scenario_id: str, service_id: str, metric: str) -> list[float]:
        return [
            event.payload.value
            for event in simulate_scenario(SCENARIOS[scenario_id])
            if isinstance(event.payload, TelemetryEvent)
            and event.service_id == service_id
            and event.payload.metric_name == metric
            and event.payload.phase == "fault"
        ]

    assert max(fault_values("deployment-regression-inventory", "inventory", "error_rate")) > 0.3
    assert min(fault_values("dependency-failure-database", "database", "availability_pct")) == 0.0
    assert max(fault_values("resource-saturation-checkout", "checkout", "cpu_pct")) >= 96.0
    assert max(fault_values("traffic-spike-checkout", "checkout", "request_rate")) > 400.0
    assert max(fault_values("queue-backlog-notifications", "notifications", "queue_depth")) > 200.0


def test_deployment_scenario_emits_deployment_evidence_only_for_deployment_regression():
    deployment_events = [
        event
        for scenario in SCENARIOS.values()
        for event in simulate_scenario(scenario)
        if isinstance(event.payload, DeploymentEvent)
    ]
    assert len(deployment_events) == 1
    assert deployment_events[0].payload.service_id == "inventory"
    assert all(
        isinstance(event.payload, (ChangeEvent, DeploymentEvent))
        for scenario in SCENARIOS.values()
        for event in simulate_scenario(scenario)
        if event.event_type in (EventType.CHANGE, EventType.DEPLOYMENT)
    )


def test_recovery_conditions_are_satisfied_by_recovered_baselines():
    for scenario in SCENARIOS.values():
        events = simulate_scenario(scenario)
        for condition in scenario.recovery_conditions:
            observations = [
                event.payload.value
                for event in events
                if isinstance(event.payload, TelemetryEvent)
                and event.service_id == condition.service_id
                and event.payload.metric_name == condition.metric_name
                and event.payload.phase == "recovery"
            ]
            assert len(observations) >= condition.consecutive_samples
            tail = observations[-condition.consecutive_samples :]
            if condition.operator == "lte":
                assert all(value <= condition.threshold for value in tail)
            else:
                assert all(value >= condition.threshold for value in tail)


def test_event_envelope_serialization_round_trip():
    for event in simulate_scenario(SCENARIOS["deployment-regression-inventory"]):
        decoded = type(event).model_validate_json(event.model_dump_json())
        assert decoded == event
