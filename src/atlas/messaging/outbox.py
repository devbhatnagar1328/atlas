"""Lease-based transactional outbox relay with bounded retries."""

from __future__ import annotations

import logging
import inspect
import threading
import time
from typing import Protocol

from sqlalchemy.orm import sessionmaker

from atlas.metrics import worker_metrics
from atlas.persistence.repository import (
    claim_outbox,
    mark_outbox_failed,
    mark_outbox_published,
    outbox_backlog,
)
from atlas.settings import Settings
from atlas.telemetry import attach_trace_context, kafka_trace_headers, tracer


logger = logging.getLogger("atlas.outbox")


class Publisher(Protocol):
    def publish(self, topic: str, *, key: bytes, value: bytes, timeout: float = 10.0) -> None: ...


class OutboxRelay:
    def __init__(
        self,
        session_factory: sessionmaker,
        publisher: Publisher,
        settings: Settings,
        *,
        idle_seconds: float = 0.5,
        retry_base_seconds: float = 1.0,
    ) -> None:
        self.session_factory = session_factory
        self.publisher = publisher
        self.settings = settings
        self.idle_seconds = idle_seconds
        self.retry_base_seconds = retry_base_seconds

    def run_once(self, stop_event: threading.Event | None = None) -> int:
        with self.session_factory() as session:
            claimed = claim_outbox(
                session,
                batch_size=self.settings.outbox_batch_size,
                lease_seconds=self.settings.outbox_lease_seconds,
            )
        processed = 0
        for message in claimed:
            if stop_event is not None and stop_event.is_set():
                break
            processed += 1
            try:
                started = time.perf_counter()
                with attach_trace_context(message.trace_context):
                    with tracer("atlas.worker").start_as_current_span("outbox.publish") as span:
                        span.set_attribute("messaging.destination.name", message.topic)
                        span.set_attribute("atlas.event_id", str(message.event_id))
                        publish = self.publisher.publish
                        if "headers" in inspect.signature(publish).parameters:
                            publish(message.topic, key=message.key, value=message.value,
                                headers=kafka_trace_headers())
                        else:
                            publish(message.topic, key=message.key, value=message.value)
                worker_metrics.observe("atlas_outbox_publish_duration_seconds",
                    time.perf_counter() - started)
            except Exception as exc:
                with self.session_factory() as session:
                    state = mark_outbox_failed(
                        session,
                        event_id=message.event_id,
                        lease_token=message.lease_token,
                        error=f"{type(exc).__name__}: broker publication failed",
                        max_attempts=self.settings.outbox_max_attempts,
                        base_backoff_seconds=self.retry_base_seconds,
                    )
                worker_metrics.increment("atlas_outbox_publish_failures_total")
                logger.warning(
                    "outbox_publish_failed",
                    extra={"event_id": str(message.event_id), "state": state},
                )
                continue

            with self.session_factory() as session:
                marked = mark_outbox_published(
                    session, event_id=message.event_id, lease_token=message.lease_token
                )
            if marked:
                worker_metrics.increment("atlas_outbox_published_total")
                logger.info("outbox_published", extra={"event_id": str(message.event_id)})
        with self.session_factory() as session:
            pending, blocked = outbox_backlog(session)
        worker_metrics.set_gauge("atlas_outbox_backlog", pending)
        worker_metrics.set_gauge("atlas_outbox_blocked", blocked)
        return processed

    def run(self, stop_event: threading.Event) -> None:
        while not stop_event.is_set():
            try:
                processed = self.run_once(stop_event)
            except Exception as exc:
                worker_metrics.increment("atlas_outbox_relay_errors_total")
                logger.error("outbox_relay_iteration_failed",
                    extra={"error_type": type(exc).__name__})
                processed = 0
            if processed == 0:
                stop_event.wait(self.idle_seconds)
