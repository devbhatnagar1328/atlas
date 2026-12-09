from __future__ import annotations

from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError

from atlas.domain import EventEnvelope
from atlas.persistence.models import EventRecord, InboxRecord, OutboxRecord
from atlas.api.app import create_app
from atlas.settings import Settings
from fastapi.testclient import TestClient
from atlas.persistence.repository import persist_consumed_event
from atlas.scenarios import SCENARIOS
from atlas.simulator import simulate_scenario


def sample_events(count: int = 2) -> list[EventEnvelope]:
    return simulate_scenario(SCENARIOS["deployment-regression-inventory"])[:count]


def test_api_health_and_readiness(client):
    assert client.get("/health/live").json() == {"status": "ok"}
    ready = client.get("/health/ready").json()
    assert ready["status"] == "ready"
    assert ready["components"]["database"] == "ready"


def test_single_event_persists_canonical_event_and_outbox_atomically(client, database):
    event = sample_events(1)[0]
    response = client.post("/v1/events", json=event.model_dump(mode="json"))
    assert response.status_code == 202
    assert response.json()["duplicate"] is False
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(EventRecord)) == 1
        assert session.scalar(select(func.count()).select_from(OutboxRecord)) == 1
        row = session.get(EventRecord, event.event_id)
        assert row.payload_json["metric_name"] == event.payload.metric_name
        assert row.content_sha256
        assert session.get(OutboxRecord, event.event_id).topic == "telemetry.events"


def test_batch_ingestion_and_exact_duplicate_are_idempotent(client, database):
    events = sample_events(3)
    body = {"events": [event.model_dump(mode="json") for event in events]}
    first = client.post("/v1/events/batch", json=body)
    second = client.post("/v1/events/batch", json=body)
    assert first.status_code == 202
    assert first.json()["accepted"] == 3
    assert second.status_code == 200
    assert second.json()["duplicates"] == 3
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(EventRecord)) == 3
        assert session.scalar(select(func.count()).select_from(OutboxRecord)) == 3


def test_same_event_id_with_different_content_is_conflict(client, database):
    event = sample_events(1)[0]
    assert client.post("/v1/events", json=event.model_dump(mode="json")).status_code == 202
    changed_payload = event.payload.model_copy(update={"value": event.payload.value + 7})
    changed = event.model_copy(update={"payload": changed_payload})
    response = client.post("/v1/events", json=changed.model_dump(mode="json"))
    assert response.status_code == 409
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(EventRecord)) == 1
        assert session.scalar(select(func.count()).select_from(OutboxRecord)) == 1


def test_api_submission_repairs_outbox_for_previously_consumed_event(client, database):
    event = sample_events(1)[0]
    with database[1]() as session:
        assert persist_consumed_event(
            session,
            event,
            consumer_name="external-source",
            source_topic="telemetry.events",
            source_partition=0,
            source_offset=1,
        )
    response = client.post("/v1/events", json=event.model_dump(mode="json"))
    assert response.status_code == 200
    assert response.json()["duplicate"] is True
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(EventRecord)) == 1
        assert session.scalar(select(func.count()).select_from(OutboxRecord)) == 1


def test_batch_conflict_rolls_back_all_rows_and_outbox_entries(client, database):
    first = sample_events(1)[0]
    conflicting = first.model_copy(
        update={"payload": first.payload.model_copy(update={"value": first.payload.value + 1})}
    )
    response = client.post(
        "/v1/events/batch",
        json={"events": [first.model_dump(mode="json"), conflicting.model_dump(mode="json")]},
    )
    assert response.status_code == 409
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(EventRecord)) == 0
        assert session.scalar(select(func.count()).select_from(OutboxRecord)) == 0


def test_malformed_event_is_rejected_and_not_persisted(client, database):
    response = client.post("/v1/events", json={"event_id": str(uuid4()), "event_type": "bad"})
    assert response.status_code == 422
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(EventRecord)) == 0
    assert "atlas_rejected_events_total" in client.get("/metrics").text


def test_unknown_service_rejected(client, database):
    event = sample_events(1)[0].model_copy(update={"service_id": "unknown-service"})
    response = client.post("/v1/events", json=event.model_dump(mode="json"))
    assert response.status_code == 422


def test_retrieve_event_round_trips_typed_envelope(client):
    event = sample_events(1)[0]
    assert client.post("/v1/events", json=event.model_dump(mode="json")).status_code == 202
    response = client.get(f"/v1/events/{event.event_id}")
    assert response.status_code == 200
    assert EventEnvelope.model_validate(response.json()) == event
    assert client.get(f"/v1/events/{uuid4()}").status_code == 404


def test_batch_and_raw_request_limits(client, database):
    assert client.post("/v1/events/batch", json={"events": []}).status_code == 422
    response = client.post("/v1/events", content=b"x" * 1_048_577)
    assert response.status_code == 413


def test_configured_batch_limit_is_enforced_before_persistence(database):
    engine, sessions = database
    app = create_app(
        Settings(database_url="sqlite:///:memory:", batch_max_events=1),
        engine=engine,
        session_factory=sessions,
    )
    with TestClient(app) as limited_client:
        events = sample_events(2)
        response = limited_client.post(
            "/v1/events/batch",
            json={"events": [event.model_dump(mode="json") for event in events]},
        )
    assert response.status_code == 413
    with sessions() as session:
        assert session.scalar(select(func.count()).select_from(EventRecord)) == 0
        assert session.scalar(select(func.count()).select_from(OutboxRecord)) == 0


def test_simulator_events_can_be_submitted_in_batches(client, database):
    events = simulate_scenario(SCENARIOS["queue-backlog-notifications"])
    for offset in range(0, len(events), 100):
        batch = events[offset : offset + 100]
        response = client.post(
            "/v1/events/batch",
            json={"events": [event.model_dump(mode="json") for event in batch]},
        )
        assert response.status_code == 202
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(EventRecord)) == len(events)
        assert session.scalar(select(func.count()).select_from(OutboxRecord)) == len(events)


def test_inbox_table_is_not_populated_by_http_ingestion(client, database):
    event = sample_events(1)[0]
    client.post("/v1/events", json=event.model_dump(mode="json"))
    with database[1]() as session:
        assert session.scalar(select(func.count()).select_from(InboxRecord)) == 0


def test_database_constraints_reject_orphan_outbox_and_invalid_status(database):
    _, sessions = database
    with sessions() as session:
        session.add(
            OutboxRecord(
                event_id=uuid4(),
                topic="telemetry.events",
                message_key="checkout",
                status="pending",
            )
        )
        with pytest.raises(IntegrityError):
            session.commit()

    event = sample_events(1)[0]
    with sessions() as session:
        session.add(
            EventRecord(
                event_id=event.event_id,
                event_type=event.event_type.value,
                schema_version=event.schema_version,
                occurred_at=event.occurred_at,
                producer=event.producer,
                environment_id=event.environment_id,
                service_id=event.service_id,
                correlation_id=event.correlation_id,
                causation_id=event.causation_id,
                payload_json=event.payload.model_dump(mode="json"),
                content_sha256="a" * 64,
            )
        )
        session.commit()
    with sessions() as session:
        session.add(
            OutboxRecord(
                event_id=event.event_id,
                topic="telemetry.events",
                message_key="checkout",
                status="not-a-state",
            )
        )
        with pytest.raises(IntegrityError):
            session.commit()


def test_event_service_reference_is_a_foreign_key(database):
    foreign_keys = EventRecord.__table__.c.service_id.foreign_keys
    assert {key.target_fullname for key in foreign_keys} == {"services.service_id"}
