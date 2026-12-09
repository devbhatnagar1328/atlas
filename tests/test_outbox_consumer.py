from __future__ import annotations

import base64
import json
from contextlib import nullcontext
from types import SimpleNamespace

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import OperationalError

from atlas.domain import EventEnvelope
from atlas.messaging.consumer import EventConsumer, OffsetCommitError
from atlas.messaging.outbox import OutboxRelay
from atlas.metrics import worker_metrics
from atlas.persistence.models import EventRecord, InboxRecord, OutboxRecord
from atlas.persistence.repository import ingest_events
from atlas.scenarios import SCENARIOS
from atlas.settings import Settings
from atlas.simulator import simulate_scenario


class FakePublisher:
    def __init__(self, *, fail_times: int = 0) -> None:
        self.fail_times = fail_times
        self.messages: list[tuple[str, bytes, bytes]] = []

    def publish(self, topic: str, *, key: bytes, value: bytes, timeout: float = 10.0) -> None:
        if self.fail_times:
            self.fail_times -= 1
            raise RuntimeError("broker unavailable")
        self.messages.append((topic, key, value))


def make_record(event: EventEnvelope, *, value: bytes | None = None):
    return SimpleNamespace(
        topic="telemetry.events",
        partition=1,
        offset=42,
        key=str(event.event_id).encode(),
        value=value if value is not None else event.model_dump_json().encode(),
    )


def test_outbox_relay_publishes_then_marks_acknowledged_message(database):
    engine, sessions = database
    event = simulate_scenario(SCENARIOS["traffic-spike-checkout"])[0]
    with sessions() as session:
        ingest_events(session, [event], topic="telemetry.events")
    publisher = FakePublisher()
    relay = OutboxRelay(sessions, publisher, Settings(outbox_batch_size=10))
    assert relay.run_once() == 1
    assert len(publisher.messages) == 1
    topic, key, value = publisher.messages[0]
    assert topic == "telemetry.events"
    assert key == b"authentication"
    assert EventEnvelope.model_validate_json(value) == event
    with sessions() as session:
        outbox = session.get(OutboxRecord, event.event_id)
        assert outbox.status == "published"
        assert outbox.published_at is not None
        assert outbox.attempts == 1


def test_outbox_failure_backs_off_then_blocks_without_losing_record(database):
    _, sessions = database
    event = simulate_scenario(SCENARIOS["traffic-spike-checkout"])[0]
    with sessions() as session:
        ingest_events(session, [event], topic="telemetry.events")
    settings = Settings(outbox_batch_size=2, outbox_max_attempts=2)
    publisher = FakePublisher(fail_times=2)
    relay = OutboxRelay(sessions, publisher, settings, retry_base_seconds=0)
    assert relay.run_once() == 1
    with sessions() as session:
        row = session.get(OutboxRecord, event.event_id)
        assert row.status == "pending"
        assert row.attempts == 1
    assert relay.run_once() == 1
    with sessions() as session:
        row = session.get(OutboxRecord, event.event_id)
        assert row.status == "blocked"
        assert row.attempts == 2
        assert row.last_error
        assert session.get(EventRecord, event.event_id) is not None
    assert worker_metrics.render().find("atlas_outbox_publish_failures_total 2") >= 0


def test_blocked_outbox_record_can_be_explicitly_requeued(database):
    _, sessions = database
    event = simulate_scenario(SCENARIOS["traffic-spike-checkout"])[0]
    with sessions() as session:
        ingest_events(session, [event], topic="telemetry.events")
        row = session.get(OutboxRecord, event.event_id)
        row.status = "blocked"
        row.attempts = 8
        session.commit()
    publisher = FakePublisher()
    relay = OutboxRelay(sessions, publisher, Settings())
    from atlas.persistence.repository import requeue_blocked_outbox

    with sessions() as session:
        assert requeue_blocked_outbox(session, event.event_id) == 1
    assert relay.run_once() == 1
    with sessions() as session:
        assert session.get(OutboxRecord, event.event_id).status == "published"


def test_consumer_inbox_deduplicates_redelivery(database):
    _, sessions = database
    event = simulate_scenario(SCENARIOS["dependency-failure-database"])[0]
    with sessions() as session:
        ingest_events(session, [event], topic="telemetry.events")
    processor = EventConsumer(sessions, FakePublisher(), Settings(), consumer_name="test-consumer")
    record = make_record(event)
    assert processor.process_record(record) == "processed"
    assert processor.process_record(record) == "duplicate"
    with sessions() as session:
        assert session.scalar(select(func.count()).select_from(EventRecord)) == 1
        assert session.scalar(select(func.count()).select_from(InboxRecord)) == 1


def test_database_commit_then_offset_failure_replays_as_duplicate(database):
    _, sessions = database
    event = simulate_scenario(SCENARIOS["resource-saturation-checkout"])[0]
    with sessions() as session:
        ingest_events(session, [event], topic="telemetry.events")
    processor = EventConsumer(sessions, FakePublisher(), Settings(), consumer_name="offset-test")
    record = make_record(event)
    with pytest.raises(OffsetCommitError):
        processor.process_and_commit(record, lambda: (_ for _ in ()).throw(RuntimeError("commit failed")))
    assert processor.process_and_commit(record, lambda: None) == "duplicate"
    with sessions() as session:
        assert session.scalar(select(func.count()).select_from(InboxRecord)) == 1


def test_malformed_message_goes_to_dead_letter_before_offset_commit():
    publisher = FakePublisher()
    processor = EventConsumer(None, publisher, Settings(), consumer_name="poison-test")
    record = SimpleNamespace(topic="telemetry.events", partition=0, offset=9, key=b"bad", value=b"not json")
    committed = []
    assert processor.process_and_commit(record, lambda: committed.append(True)) == "dead_letter"
    assert committed == [True]
    topic, key, value = publisher.messages[0]
    dead_letter = json.loads(value)
    assert topic == "dead-letter.events"
    assert dead_letter["source"]["offset"] == 9
    assert base64.b64decode(dead_letter["original_payload"]) == b"not json"


def test_database_retries_are_bounded_then_dead_lettered(monkeypatch):
    attempts = []

    def fail(*args, **kwargs):
        attempts.append(1)
        raise OperationalError("insert", {}, RuntimeError("db offline"))

    monkeypatch.setattr("atlas.messaging.consumer.persist_consumed_event", fail)
    publisher = FakePublisher()
    processor = EventConsumer(
        lambda: nullcontext(object()),
        publisher,
        Settings(consumer_max_attempts=3),
        retry_delay_seconds=0,
    )
    event = simulate_scenario(SCENARIOS["traffic-spike-checkout"])[0]
    assert processor.process_record(make_record(event)) == "dead_letter"
    assert len(attempts) == 3
    assert len(publisher.messages) == 1


def test_dead_letter_publish_failure_does_not_commit_offset():
    publisher = FakePublisher(fail_times=1)
    processor = EventConsumer(None, publisher, Settings())
    record = SimpleNamespace(topic="telemetry.events", partition=0, offset=2, key=None, value=b"bad")
    committed = []
    with pytest.raises(RuntimeError, match="broker unavailable"):
        processor.process_and_commit(record, lambda: committed.append(True))
    assert committed == []
