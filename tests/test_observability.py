from __future__ import annotations

import pytest
from opentelemetry import trace
from fastapi.testclient import TestClient
import json

from atlas.metrics import Metrics
from atlas.telemetry import kafka_consumer_context
from atlas.settings import Settings
from atlas.performance import _percentile
from atlas.api.app import create_app
from atlas.scenarios import SCENARIOS
from atlas.simulator import simulate_scenario
from pathlib import Path
from atlas.persistence.repository import ingest_events, claim_outbox


def test_prometheus_histogram_has_bounded_buckets_and_cumulative_counts():
    metrics = Metrics()
    metrics.observe("atlas_demo_duration_seconds", 0.02)
    metrics.observe("atlas_demo_duration_seconds", 0.2)
    output = metrics.render()
    assert "# TYPE atlas_demo_duration_seconds histogram" in output
    assert 'atlas_demo_duration_seconds_bucket{le="0.025"} 1' in output
    assert 'atlas_demo_duration_seconds_bucket{le="+Inf"} 2' in output
    assert "atlas_demo_duration_seconds_count 2" in output
    assert "incident_id" not in output


def test_performance_percentiles_use_nearest_rank_and_handle_empty_samples():
    assert _percentile([3., 1., 2.], .5) == 2.
    assert _percentile([1., 2., 3.], .95) == 3.
    assert _percentile([], .95) is None


def test_w3c_context_is_extracted_for_kafka_processing():
    header = b"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    with kafka_consumer_context([("traceparent", header)]):
        span_context = trace.get_current_span().get_span_context()
        assert span_context.is_valid
        assert f"{span_context.trace_id:032x}" == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert not trace.get_current_span().get_span_context().is_valid


def test_trace_context_survives_outbox_claim(database):
    _, sessions = database
    event = simulate_scenario(SCENARIOS["deployment-regression-inventory"])[0]
    context = {"traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}
    with sessions() as session:
        ingest_events(session, [event], topic="telemetry.events", trace_context=context)
    with sessions() as session:
        claimed = claim_outbox(session, batch_size=1, lease_seconds=30)
    assert claimed[0].trace_context == context


def test_production_settings_reject_development_credentials():
    with pytest.raises(ValueError, match="explicit non-default database URL"):
        Settings(environment="production")


def test_production_settings_require_mutation_and_approver_authentication():
    with pytest.raises(ValueError, match="ATLAS_INVESTIGATION_API_TOKEN"):
        Settings(environment="production", database_url="postgresql+psycopg://user:secret@db/atlas")


def test_production_ingestion_requires_bearer_token(database):
    engine, sessions = database
    settings = Settings(environment="production",
        database_url="postgresql+psycopg://atlas-app:unique-secret@db/atlas",
        investigation_api_token="a-production-like-token-long-enough",
        local_approvers_json=json.dumps({"operator": {"role": "approver",
            "salt": "0123456789abcdef0123456789abcdef",
            "password_hash": "0" * 64}}))
    app = create_app(settings, engine=engine, session_factory=sessions)
    event = simulate_scenario(SCENARIOS["deployment-regression-inventory"])[0]
    with TestClient(app) as client:
        payload = event.model_dump(mode="json")
        assert client.post("/v1/events", json=payload).status_code == 401
        accepted = client.post("/v1/events", json=payload,
            headers={"Authorization": "Bearer a-production-like-token-long-enough"})
        assert accepted.status_code == 202


def test_readiness_reports_optional_and_degraded_dependencies(client, monkeypatch):
    import http.client
    import socket

    def unavailable(*_args, **_kwargs):
        raise OSError("unavailable")

    monkeypatch.setattr(socket, "create_connection", unavailable)
    monkeypatch.setattr(http.client, "HTTPConnection", unavailable)
    response = client.get("/health/ready")
    assert response.status_code == 200
    body = response.json()
    assert body["status"] == "ready"
    assert body["components"]["database"] == "ready"
    assert body["components"]["worker"] == "degraded"
    assert body["components"]["investigator_worker"] == "degraded"
    assert body["components"]["local_llm"] == "optional_unconfigured"


def test_database_outage_fails_application_readiness(client, monkeypatch):
    import atlas.api.routes as routes

    def database_unavailable(_session):
        raise OSError("database unavailable")

    monkeypatch.setattr(routes, "ping_database", database_unavailable)
    response = client.get("/health/ready")
    assert response.status_code == 503
    assert response.json() == {"detail": "database is not ready"}


def test_grafana_has_six_valid_operational_dashboards():
    paths = sorted(Path("observability/grafana/dashboards").glob("*.json"))
    dashboards = [json.loads(path.read_text()) for path in paths]
    assert len(dashboards) == 6
    assert len({item["title"] for item in dashboards}) == 6
    assert all(item["panels"] for item in dashboards)

