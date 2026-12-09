from __future__ import annotations

import os
import time
from uuid import uuid4

import pytest
from kafka import KafkaConsumer
from sqlalchemy import select

from atlas.domain import EventEnvelope
from atlas.messaging.consumer import EventConsumer
from atlas.messaging.kafka_client import KafkaPublisher
from atlas.messaging.outbox import OutboxRelay
from atlas.persistence.db import make_engine, make_session_factory
from atlas.persistence.models import InboxRecord, OutboxRecord
from atlas.persistence.repository import ingest_events
from atlas.scenarios import SCENARIOS
from atlas.settings import Settings
from atlas.simulator import simulate_scenario


POSTGRES_URL = os.getenv("ATLAS_TEST_POSTGRES_URL")
KAFKA_SERVERS = os.getenv("ATLAS_TEST_KAFKA_BOOTSTRAP_SERVERS")
pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not POSTGRES_URL or not KAFKA_SERVERS,
        reason="set ATLAS_TEST_POSTGRES_URL and ATLAS_TEST_KAFKA_BOOTSTRAP_SERVERS",
    ),
]


def test_postgres_outbox_kafka_inbox_end_to_end():
    settings = Settings(
        database_url=POSTGRES_URL,
        kafka_bootstrap_servers=KAFKA_SERVERS,
        consumer_group=f"atlas-integration-{uuid4()}",
        outbox_batch_size=1,
    )
    engine = make_engine(settings.database_url)
    sessions = make_session_factory(engine)
    publisher = KafkaPublisher(settings)
    consumer = KafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap_servers.split(","),
        group_id=settings.consumer_group,
        enable_auto_commit=False,
        auto_offset_reset="latest",
        max_poll_records=1,
    )
    event = simulate_scenario(SCENARIOS["resource-saturation-checkout"])[0].model_copy(
        update={"event_id": uuid4(), "correlation_id": uuid4()}
    )
    try:
        with sessions() as session:
            ingest_events(session, [event], topic=settings.telemetry_topic)
        consumer.subscribe([settings.telemetry_topic])
        deadline = time.monotonic() + 15
        while not consumer.assignment() and time.monotonic() < deadline:
            consumer.poll(timeout_ms=250, max_records=1)
        partitions = list(consumer.assignment())
        assert partitions, "consumer did not receive a partition assignment"
        consumer.seek_to_end(*partitions)

        relay = OutboxRelay(sessions, publisher, settings)
        while True:
            with sessions() as session:
                row = session.get(OutboxRecord, event.event_id)
                if row.status == "published":
                    break
            relay.run_once()
            if time.monotonic() >= deadline:
                pytest.fail("outbox event was not published")

        processor = EventConsumer(sessions, publisher, settings)
        found = None
        while time.monotonic() < deadline and found is None:
            for batch in consumer.poll(timeout_ms=500, max_records=10).values():
                for record in batch:
                    try:
                        candidate = EventEnvelope.model_validate_json(record.value)
                    except Exception:
                        continue
                    if candidate.event_id == event.event_id:
                        found = record
                        break
        assert found is not None, "published event was not observed by consumer"
        assert processor.process_and_commit(found, consumer.commit) == "processed"
        with sessions() as session:
            assert session.scalar(
                select(InboxRecord).where(
                    InboxRecord.consumer_name == settings.consumer_group,
                    InboxRecord.event_id == event.event_id,
                )
            ) is not None
    finally:
        consumer.close(autocommit=False)
        publisher.close()
        engine.dispose()
