import pytest

from atlas.domain import Service, ServiceDependency
from atlas.scenarios import SCENARIOS
from atlas.topology import DEPENDENCIES, SERVICES, downstream_services, validate_dependency_graph


def test_initial_service_environment_is_complete():
    assert {service.service_id for service in SERVICES} == {
        "checkout", "inventory", "payments", "authentication", "users", "database", "notifications"
    }


def test_dependency_graph_is_valid_and_database_blast_radius_is_transitive():
    validate_dependency_graph(SERVICES, DEPENDENCIES)
    assert downstream_services("database", SERVICES, DEPENDENCIES) == (
        "authentication", "checkout", "inventory", "notifications", "payments", "users"
    )


def test_dependency_graph_rejects_unknown_nodes_duplicates_and_cycles():
    one = Service(service_id="alpha", display_name="A", criticality="low", owner_team="team")
    two = Service(service_id="beta", display_name="B", criticality="low", owner_team="team")
    edge = ServiceDependency(service_id="alpha", depends_on_service_id="beta")
    with pytest.raises(ValueError, match="unknown service"):
        validate_dependency_graph((one,), (edge,))
    with pytest.raises(ValueError, match="duplicate"):
        validate_dependency_graph((one, two), (edge, edge))
    reverse = ServiceDependency(service_id="beta", depends_on_service_id="alpha")
    with pytest.raises(ValueError, match="cycle"):
        validate_dependency_graph((one, two), (edge, reverse))


def test_all_five_scenarios_exist_and_cover_incident_families():
    assert len(SCENARIOS) == 5
    assert {scenario.incident_type.value for scenario in SCENARIOS.values()} == {
        "deployment_regression", "dependency_failure", "resource_saturation", "traffic_spike", "queue_backlog_failure"
    }
    for scenario in SCENARIOS.values():
        assert scenario.root_cause_service_id in scenario.affected_service_ids
        assert scenario.fault_onset_seconds > 0
        assert scenario.expected_evidence
        assert scenario.recovery_conditions


def test_scenario_affected_services_match_topology():
    for scenario in SCENARIOS.values():
        expected_downstream = downstream_services(scenario.root_cause_service_id, SERVICES, DEPENDENCIES)
        assert scenario.downstream_service_ids == expected_downstream
        assert set(scenario.affected_service_ids) == {scenario.root_cause_service_id, *expected_downstream}
