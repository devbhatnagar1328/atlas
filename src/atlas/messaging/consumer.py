"""Manual-commit Kafka consumer with database inbox deduplication and dead letters."""

from __future__ import annotations

import base64
import json
import logging
import time
from datetime import datetime, timezone
from typing import Callable, Protocol
from sqlalchemy.orm import Session

from pydantic import ValidationError
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from atlas.domain import EventEnvelope
from atlas.metrics import worker_metrics
from atlas.persistence.repository import (
    EventConflictError,
    UnknownServiceError,
    persist_consumed_event,
)
from atlas.settings import Settings
from atlas.telemetry import kafka_consumer_context, tracer


logger = logging.getLogger("atlas.consumer")


class Publisher(Protocol):
    def publish(self, topic: str, *, key: bytes, value: bytes, timeout: float = 10.0) -> None: ...


class OffsetCommitError(RuntimeError):
    """Offset commit failed; stop this consumer to prevent skipping the record."""


class EventConsumer:
    def __init__(
        self,
        session_factory: sessionmaker,
        dead_letter_publisher: Publisher,
        settings: Settings,
        *,
        consumer_name: str | None = None,
        retry_delay_seconds: float = 0.05,
        on_new_delivery: Callable[[Session, EventEnvelope], None] | None = None,
    ) -> None:
        self.session_factory = session_factory
        self.dead_letter_publisher = dead_letter_publisher
        self.settings = settings
        self.consumer_name = consumer_name or settings.consumer_group
        self.retry_delay_seconds = retry_delay_seconds
        self.on_new_delivery = on_new_delivery

    def _dead_letter(self, record, exc: Exception) -> None:
        original = bytes(record.value or b"")
        message = {
            "source": {
                "topic": record.topic,
                "partition": record.partition,
                "offset": record.offset,
                "key_base64": base64.b64encode(record.key or b"").decode("ascii"),
            },
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "error": {"type": type(exc).__name__, "message": "bounded consumer processing rejected the record"},
            "content_encoding": "base64",
            "original_payload": base64.b64encode(original).decode("ascii"),
        }
        event_id = "unknown"
        try:
            decoded = json.loads(original)
            event_id = str(decoded.get("event_id", "unknown"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            pass
        self.dead_letter_publisher.publish(
            self.settings.dead_letter_topic,
            key=event_id.encode("utf-8"),
            value=json.dumps(message, separators=(",", ":")).encode("utf-8"),
        )
        worker_metrics.increment("atlas_dead_letter_events_total")
        logger.error(
            "event_sent_to_dead_letter",
            extra={"event_id": event_id, "source_topic": record.topic, "error_type": type(exc).__name__},
        )

    def process_record(self, record) -> str:
        """Persist a record or durably publish it to dead letter before returning."""

        try:
            event = EventEnvelope.model_validate_json(record.value)
        except (ValidationError, ValueError, UnicodeDecodeError) as exc:
            self._dead_letter(record, exc)
            worker_metrics.increment("atlas_consumer_failures_total")
            return "dead_letter"

        for attempt in range(1, self.settings.consumer_max_attempts + 1):
            try:
                with self.session_factory() as session:
                    first_delivery = persist_consumed_event(
                        session,
                        event,
                        consumer_name=self.consumer_name,
                        source_topic=record.topic,
                        source_partition=record.partition,
                        source_offset=record.offset,
                        on_new_delivery=self.on_new_delivery,
                    )
                if first_delivery:
                    worker_metrics.increment("atlas_consumer_processed_total")
                    logger.info(
                        "event_consumed",
                        extra={"event_id": str(event.event_id), "offset": record.offset},
                    )
                    return "processed"
                worker_metrics.increment("atlas_consumer_duplicates_total")
                logger.info("event_delivery_deduplicated", extra={"event_id": str(event.event_id)})
                return "duplicate"
            except (EventConflictError, UnknownServiceError) as exc:
                self._dead_letter(record, exc)
                worker_metrics.increment("atlas_consumer_failures_total")
                return "dead_letter"
            except SQLAlchemyError as exc:
                worker_metrics.increment("atlas_consumer_retry_total")
                logger.warning(
                    "consumer_database_attempt_failed",
                    extra={"attempt": attempt, "max_attempts": self.settings.consumer_max_attempts},
                )
                if attempt == self.settings.consumer_max_attempts:
                    self._dead_letter(record, exc)
                    worker_metrics.increment("atlas_consumer_failures_total")
                    return "dead_letter"
                time.sleep(self.retry_delay_seconds * (2 ** (attempt - 1)))
        raise AssertionError("consumer retry loop exited unexpectedly")

    def process_and_commit(self, record, commit: Callable[[], None]) -> str:
        started = time.perf_counter()
        try:
            with kafka_consumer_context(getattr(record, "headers", None)):
                with tracer("atlas.worker").start_as_current_span("kafka.consume") as span:
                    span.set_attribute("messaging.destination.name", record.topic)
                    span.set_attribute("messaging.kafka.offset", int(record.offset))
                    outcome = self.process_record(record)
                    commit()
            worker_metrics.observe("atlas_event_processing_duration_seconds",
                time.perf_counter() - started)
            worker_metrics.increment("atlas_events_processed_total")
            return outcome
        except Exception as exc:
            if isinstance(exc, OffsetCommitError):
                raise
            # Offset commit failure must preserve its existing stop-and-replay behavior.
            if "outcome" in locals() and outcome in {"processed", "duplicate", "dead_letter"}:
                worker_metrics.increment("atlas_offset_commit_failures_total")
                logger.error("consumer_offset_commit_failed", extra={
                    "topic": record.topic, "partition": record.partition,
                    "offset": record.offset, "error_type": type(exc).__name__})
                raise OffsetCommitError(
                    "offset commit failed after processing; stop and restart to replay safely"
                ) from exc
            raise

    def run(self, consumer) -> None:
        """Consume serially: a failed offset commit terminates before later offsets."""

        try:
            while True:
                batches = consumer.poll(timeout_ms=1000, max_records=1)
                for _partition, records in batches.items():
                    for record in records:
                        self.process_and_commit(record, consumer.commit)
                lag = 0
                for partition in consumer.assignment():
                    try:
                        highwater = consumer.highwater(partition)
                        position = consumer.position(partition)
                    except Exception:
                        continue
                    if highwater is not None and position is not None:
                        lag += max(0, highwater - position)
                worker_metrics.set_gauge("atlas_consumer_lag_records", lag)
        finally:
            consumer.close(autocommit=False)

