from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest
from sqlalchemy import select

from atlas.detection import InvalidTransition, process_telemetry, robust_stats, transition_incident
from atlas.domain import EventEnvelope, EventType, TelemetryEvent
from atlas.persistence.models import (AlertEventRecord, AlertRecord, DetectionResultRecord,
    EventRecord, IncidentHistoryRecord, IncidentRecord)
from atlas.persistence.repository import persist_consumed_event


def envelope(service, metric, value, at, index):
    event_id = uuid4()
    return EventEnvelope(event_id=event_id, event_type=EventType.TELEMETRY, schema_version="1.0",
        occurred_at=at, producer="test", environment_id="test", service_id=service,
        correlation_id=uuid4(), payload=TelemetryEvent(scenario_id="test", scenario_version="1.0",
        seed=0, sample_index=index, phase="baseline", metric_name=metric, value=value, unit="ms"))


def test_robust_score_and_zero_mad_floor():
    stats = robust_stats([10, 10, 10, 10, 10], 30, "latency_ms")
    assert stats.median == 10
    assert stats.mad == 0
    assert stats.score == 4


def test_detector_warmup_persistence_and_idempotency(database):
    _, sessions = database
    at = datetime(2025, 1, 1, tzinfo=timezone.utc)
    with sessions() as session:
        for i, value in enumerate([100, 101, 100, 99, 100, 200, 210]):
            event = envelope("checkout", "latency_ms", value, at + timedelta(seconds=30*i), i)
            persist_consumed_event(session, event, consumer_name="test", source_topic="t",
                source_partition=0, source_offset=i, on_new_delivery=process_telemetry)
        assert session.scalar(select(DetectionResultRecord).where(DetectionResultRecord.status == "warmup"))
        alerts = session.scalars(select(AlertRecord)).all()
        assert len(alerts) == 1
        refs = session.scalars(select(AlertEventRecord)).all()
        assert len(refs) == 1
    duplicate = envelope("checkout", "latency_ms", 210, at + timedelta(seconds=180), 7)
    with sessions() as session:
        persist_consumed_event(session, duplicate, consumer_name="test", source_topic="t",
            source_partition=0, source_offset=7, on_new_delivery=process_telemetry)
        persist_consumed_event(session, duplicate, consumer_name="test", source_topic="t",
            source_partition=0, source_offset=8, on_new_delivery=process_telemetry)
        assert len(session.scalars(select(AlertRecord)).all()) == 1


def test_incident_lifecycle_and_append_only_history(database):
    _, sessions = database
    now = datetime.now(timezone.utc)
    incident_id = uuid4()
    with sessions() as session, session.begin():
        session.add(IncidentRecord(incident_id=incident_id, environment_id="test", title="test",
            summary="test", incident_type="unknown", severity="sev4", status="OPEN",
            first_observed_at=now, last_updated_at=now, correlation_rationale="test"))
    with sessions() as session, session.begin():
        transition_incident(session, incident_id, "TRIAGED", actor="operator", reason="reviewed")
        for state in ("INVESTIGATING", "REVIEW_REQUIRED", "MITIGATING", "VERIFYING", "RESOLVED", "OPEN"):
            transition_incident(session, incident_id, state, actor="operator", reason="checked")
    with sessions() as session:
        incident = session.get(IncidentRecord, incident_id)
        assert incident.status == "OPEN"
        assert len(session.scalars(select(IncidentHistoryRecord).where(
            IncidentHistoryRecord.incident_id == incident_id)).all()) == 7
        with pytest.raises(InvalidTransition):
            transition_incident(session, incident_id, "CLOSED", actor="operator", reason="skip")
