"""Small Kafka client adapters; the API itself does not connect to Kafka."""

from __future__ import annotations

from kafka import KafkaProducer

from atlas.settings import Settings


class KafkaPublisher:
    def __init__(self, settings: Settings) -> None:
        self._producer = KafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_servers.split(","),
            acks="all",
            retries=0,
            max_block_ms=5000,
            request_timeout_ms=8000,
            value_serializer=None,
            key_serializer=None,
        )

    def publish(self, topic: str, *, key: bytes, value: bytes, timeout: float = 10.0,
                headers: list[tuple[str, bytes]] | None = None) -> None:
        self._producer.send(topic, key=key, value=value, headers=headers or []).get(timeout=timeout)

    def close(self, timeout: float = 5.0) -> None:
        self._producer.flush(timeout=timeout)
        self._producer.close(timeout=timeout)


def create_event_consumer(settings: Settings):
    from kafka import KafkaConsumer

    return KafkaConsumer(
        settings.telemetry_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers.split(","),
        group_id=settings.consumer_group,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=1,
        consumer_timeout_ms=1000,
        key_deserializer=None,
        value_deserializer=None,
    )
